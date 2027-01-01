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

# JSON index design: write path, TTL and index compaction

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 6, 7, 8; section numbers are shared by all the documents.

## 6. Write path

`Group.handles`: `UPDATE` only. `COMPACTION` and `CLEANUP` are not handled, no flush observer or sstable component is
produced, and `notifyIndexerAboutRowsInFullyExpiredSSTables` returns false.

The four ideas of this section:

| Idea | Rule | Section |
| :--- | :--- | :--- |
| Versions | documents are compared with Cassandra's own rules, so the order of arrival does not matter | 6.2 |
| Refresh entry | when the index cannot decide, it reads the base row | 6.3 |
| Epoch | every document says which memtable holds its version, until an sstable does | 6.5 |
| Gap | a shard that did not index every write of a memtable reads them later from the sstable of that memtable | 6.5 |

### 6.1 Inputs

The version of a document comes only from:

- the `PartitionUpdate` given to `prepareWrite`: its JSON cell (a value, an expiring value or a cell tombstone) and
  its partition deletion, which is what a CQL `DELETE` produces on these tables. Row deletions and range tombstones
  are not reachable from CQL here; they are handled the same way. When an update carries both a deletion and a cell,
  the winner of section 6.2 is kept. An update with neither gets an empty handle and is ignored;
- a **base read by the indexer**, for a refresh entry (section 6.3);
- a **scan** of sstables by a build ([section 9](05-BUILDS-LIFECYCLE.md)).

The callbacks a memtable makes on the `Indexer` (`insertRow`, `updateRow`, `partitionDelete`) are **not used**. They
can be repeated for one write (`AtomicBTreePartition.addAll` retries), they can be missing for an update that loses to
what the memtable holds, and they pass cells that live in the memtable's memory. The update itself has none of these
problems: one that loses in the memtable also loses in the index, on its version. The row liveness is ignored: it does
not shadow cells.

### 6.2 Versions and last write wins

Writes arrive out of order (hints, repair, replay, build). The index decides with **Cassandra's own rules**, from the
version of the entry and the version the document stores in `_ver`. Applied in this order:

1. A stored tombstone or expired document that is **purgeable** (section 7) loses to any write. A document admitted
   this way is marked `_late` when its timestamp is not above the one it replaces, or is older than the index
   retention. Section 7 lists every case of `_late`.
2. Higher timestamp wins. A deletion wins over a value with the same timestamp; of two deletions with the same
   timestamp, the higher deletion time is kept. **An incoming deletion that wins is always applied**, also when it is
   already purgeable, except in the case of rule 7.
3. Same timestamp, two values: tombstone, then expiring, then live; then the higher local deletion time; then the
   lower TTL. A legacy expiring cell (an invalid deletion time, which the version records as never expiring, with its
   TTL) against another expiring cell of the same timestamp is still tied: rule 5.
4. Same timestamp, expiration and value hash: the same write again. It is skipped when the stored epoch is 0 or has
   ended (an sstable holds this version, section 6.5) or is not older than the entry's epoch. Otherwise the document is
   written again with the entry's epoch, so it never keeps an open epoch older than its own; it keeps its `_late`. In a
   range that waits for a checked build ([section 9.1](05-BUILDS-LIFECYCLE.md)) it is always written again: after the
   loss of a journal the stored epoch proves nothing.
5. Still tied (same timestamp, different values): the index does not hold the values to compare them, and the base row
   has the winner. The document becomes a **placeholder that keeps no version** (section 6.5) and a refresh entry is
   enqueued: the key stays a candidate until the winner is indexed, whatever happens in between.
6. An entry that reaches a **placeholder** (`_reindex`, section 6.5) is compared with the version the placeholder
   keeps:
   - the same version: the base table has it. The document is indexed and the placeholder is gone; it keeps the
     `_late` of the placeholder, which a placeholder that keeps a version keeps from the document it replaced;
   - a version that wins under rules 2 and 3: it wins over everything the index ever saw for the key, because a
     placeholder that may stand for a write the index did not see keeps no version. The same;
   - a version that loses or ties, or a placeholder that keeps no version: the placeholder stays, and a refresh entry
     is enqueued. During commit log replay none is: the background task of section 6.5 covers it.
7. **The index may hold a deletion longer than the base table.** The base row decides, through a refresh entry, when:
   - a write or scan entry loses to a `_late` document, or to a tombstone whose `_ldt` is older than
     `now − gc_grace_seconds` (the table's current value), or to an expired document written before that time: the base
     table may have purged that deletion and accepted the write. A compaction turns an expired value into a deletion of
     the time of its write, so a TTL longer than `gc_grace_seconds` leaves no grace after the expiration;
   - an entry that is itself such a deletion, or such an expired value, would replace a document that is not one: the
     sstable read by a build may already be compacted away, with the deletion purged.

   In both cases a placeholder takes the place of the stored document at once. The stored deletion would hide the row,
   and the stored value would be counted, if the refresh entry were dropped. When the row that the refresh entry reads
   is still such a deletion, a placeholder is stored, not the deletion: a compaction that started before older rows
   came, from a stream or an import, does not see them; it purges the deletion after that read, and the older rows are
   back without a write. With a very short `gc_grace_seconds` the deletions read this way leave placeholders, which
   every query checks against the row.

Rules 2 to 6 end with the same document whatever the order of arrival. Rule 1 does not: it can leave a stale live
document, which the matcher rejects, but aggregations can differ between replicas because of it.

In a shard that is being built from nothing, rule 1 is off and nothing is purged (section 8.1), and an entry of the
scan that finds no stored version is not marked `_late`: no deletion can have been purged there.

### 6.3 Indexer queues

```mermaid
sequenceDiagram
  participant W as write thread
  participant Q as queue of the shard
  participant I as indexer thread
  participant L as shard (Lucene)
  W->>Q: prepareWrite: reserve space, or note that there is none
  W->>W: commit log, memtable
  W->>Q: completed: enqueue the entry (key, cell or deletion, epoch), or drop it and mark a gap
  I->>Q: take
  I->>L: look up the stored version (map, bloom, reader)
  I->>L: apply section 6.2 with one atomic update
```

**Two kinds of entries.**

- A **write entry** carries the key, the version and the value or deletion. **It owns heap memory**: the value buffer
  of the `PartitionUpdate` is kept when it is on heap, not pooled, and its array is not more than twice the value;
  otherwise it is copied on the write thread. It never points into a memtable, whose memory (`offheap_objects` by
  default) is freed after the flush. Its bytes are charged to `queue_space`.
- A **refresh entry** carries the key only, about 100 bytes. When the indexer thread dequeues it, in the key's own
  order, it reads the base row and replaces the stored document with what it read, unconditionally. A base tombstone
  becomes a tombstone document; no base data at all deletes the document. This is correct because every entry already
  applied for the key was enqueued after its memtable update, so the read sees those writes; a write the read does not
  see enqueues its own entry behind, or marks a gap.

**The read of a refresh entry.**

- A full-partition read of the JSON column with `SinglePartitionReadCommand.queryMemtableAndDisk`, inside a
  `ReadExecutionController`: memtables, sstables and **tombstones included**. It does not go through the client read
  path, so there is no removal of purgeable tombstones, no tombstone threshold and no client metric. (The method
  updates the table's sstables-per-read histogram; that is accepted.) Expiration is not evaluated: versions are
  stored, queries evaluate them.
- **The document is stamped with the source of the winning version.** The read uses the variant that takes a
  transformation per source, which notes the version each memtable and sstable supplied. The epoch is 0 when an
  sstable holds the winning version, otherwise the epoch of the memtable that holds it, the oldest one when several
  do. The epoch current when the entry was enqueued or applied plays no part.
- **An error** (a corrupt sstable, an I/O error) never blocks or fails the shard, and never drops the key. The
  document becomes a placeholder **without a version** (section 6.5), counted in a metric: the entry may stand for a
  write whose version the index never saw. The background task tries it again with a back-off from 1 minute to 1 hour.
  The error itself follows the disk failure policy, as for any read.

**Who enqueues refresh entries.**

| Producer | Belongs to a write | Space |
| :--- | :--- | :--- |
| A memtable update that failed (below); rule 7 of section 6.2 for a write entry | yes: it carries the epoch of the write, and the flush of that memtable waits for it | `refresh_queue_space`; when that is full the entry is dropped and a gap is marked |
| Rule 7 for a scan entry | no: a scan entry has no epoch. It belongs to its window or source scan (below) | the same space; when it is full the document becomes a placeholder **without a version** (section 6.5), which is durable and which the background task finds |
| Rules 5 and 6 of section 6.2 | no: the placeholder is durable | the same space; dropped when it is full, the background task of section 6.5 finds the placeholder |
| Keys a coordinator found stale ([section 10.4](06-READ-PATH.md)) | no | at most half of `refresh_queue_space`; dropped beyond it |
| Placeholders (section 6.5); the documents a checked build finds newer than the base row, marked, or without one ([section 9.1](05-BUILDS-LIFECYCLE.md)) | no | background tasks that produce at the pace of the indexer, inside `build_queue_space`; they wait |

- **Coalesced**: a key has at most one pending refresh entry until its read starts. It keeps the oldest enqueue time of
  the requests it stands for, and the **lowest and the highest epoch** of the writes among them; a request without a
  write changes neither. A flush waits for the entry until the lowest epoch has passed. A gap for epoch E (section
  6.5) drops the entry only when both are E and no window waits for it; when only the lowest is E, it is raised to the
  next epoch; otherwise the entry stays as it is.
- **A window waits for its refresh entries**: those that rule 7 asked for its scan entries and those of a checked build,
  coalesced ones included. It commits, and is recorded as `built`, only when they have been applied
  ([section 9.1](05-BUILDS-LIFECYCLE.md)); until then its range is pending. A source scan does the same.
- A refresh entry costs more than the write it stands for (section 6.7), so refresh entries have a bounded share of
  indexer time, `refresh_share` (default 10%), exceeded only when no live write is waiting or a flush waits for them.
  An overloaded shard therefore never turns writes into refresh entries: it marks a gap. Each shard counts the
  indexer time of its batches by kind of entry, an entry of the build lane as a build entry, each base read going to
  the kind of its entry, and halves the counts each time they add up to a second, so the shares follow the load of
  the last seconds. The shares are checked once per batch: a lane that goes before the live one gives at most its
  share of the entries of the batch before the live writes, and the rest after them.

**Pressure.** Queues are bounded **in time**, from the measured service time of each kind of entry. The pressure on a
shard is the highest of:

- the time one indexer thread needs to drain the shard's queue, over a third of `flush_wait_timeout`;
- the time all the queues of the node need, over the indexer threads together, against the same third. Without this
  term thirty shards, each within its own bound, would take longer than the timeout on eight threads;
- the bytes used by the table over its share of `queue_space`, what it holds and what it can still take. Every table
  is guaranteed an equal share of half of it, never less than its `max_document_bytes` + 128 KiB for the key and the
  overhead, and competes for the rest, so one table cannot close the queue of another. `CREATE INDEX` is refused when
  these minimums would add up to more than that half ([section 20](09-OPERATIONS.md)). An entry larger than the space
  left is taken when its table has nothing queued;
- the merge backlog: of the segments that a merge can still reduce, those below half of `max_segment_size`, the ones
  beyond what the merge policy allows for their bytes; the smallest of them give its bytes. A fully merged shard has
  none, whatever the size of its flushes, so the backlog measures how far the merges lag. The merge policy leaves the
  larger segments alone, so a large shard is not behind because of them. The term is 100% when the backlog is above
  1.5 × the **effective backlog limit** (below), which closes admission, and 0 below.

What a shard **reports to the coordinators** has one more term: how long its oldest live write has really waited, over
the same third. An estimate can be too low, as for a shard that has just become slow or whose thread is stuck, and the
shard drops the writes that come once one has waited long enough (below). With this term admission closes after 6 to 8
seconds of real waiting at the latest, well before.

**The estimate of the time of an entry** is the mean over the last entries of its kind that the shard applied: their
times are halved once they pass a third of `flush_wait_timeout`, 10 seconds of indexer time by default. Each kind is
measured by itself, so the work of a build does not shorten the measure of the writes. It has to be that long: the batch
that fills the buffer of the shard writes out a segment, on the thread of the indexer. With documents of 4 KB that is
one batch of 10 in 300, and it takes 0.4 seconds on an idle machine and 0.8 on a busy one, more than a third of the time
of the shard. Over one second the estimate was too low between two such batches and several times too high after one.

A kind that a shard has not measured counts for the average service time of the node, 100 µs while nothing is
measured. One batch at most doubles the estimate, from that average for the first one. This matters only while the
measure is short: neither a cold start nor a pause at the start closes admission by itself. The limits of the estimate:

- a pause of the process counts in full once the measure is long: 3 seconds of it in the batches of both threads of a
  shard make the estimate 1.5 to 2.3 times as long, until the shard has worked for two windows;
- **a shard that becomes slower for good**: after 8 batches in a row that take over twice their estimated time the
  measure starts again from the present estimate, as the many fast entries of before would stay in the mean for long.
  The batches that write out a segment come alone and do not do that. By a simulation with 2,000 to 5,000 writes per
  second, a shard 10 times slower holds 6 to 7 seconds of work when admission closes, 2 to 6 seconds after the change.
  One 100 times slower holds 110 to 250 seconds of it, since its 8 batches alone last 5: more than a flush waits for,
  which then leaves the shard out, and more than the ceiling (below).

The shares of the lanes have a window of their own, of one second. A refresh entry whose read waits for a stalled
directory is no work of the shard until the stall ends.

The second and the fourth term, and the real waiting, are measured once a second by the indexer pool, with the
statistics of the shards; the first and the third are kept ready by the threads that change them. A write reads them all
without a lock.

A shard is **full** at 100% on the first or the third term, or on the second for the shards that hold more than the
average of it. A serving shard also **counts as full** when its merge backlog passes 3 × the effective backlog limit,
until it is back under 1.5 times. Admission does not protect one slow replica, or a remote datacenter, and without this
limit their segments, and the files they map, would grow until the node has no mapping left for its sstables.

**The effective backlog limit** is one value for all the shards of a node, because merge threads and disks are shared
and all the shards can fall behind together. It is the smaller of `max_merge_backlog_segments` and the largest value for
which the node stays inside both budgets when every serving shard stands at 3 times the limit and every shard that does
not serve yet at the limit:

> (budget in segments − segments that do not count in the backlog) / (3 × serving shards + shards not serving yet),
> rounded down

The budgets count every segment: those that do not count in the backlog are the large ones and the small ones that the
merge policy allows.

| Budget | In segments |
| :--- | :--- |
| Maps: `max_mapped_files_percent` of the `vm.max_map_count` read at startup. The rest is the reserve for the sstables and their SAI components | divided by 25 maps per segment |
| Reader state: 1/8 of the heap | divided by the average reader state per segment of the open shards, 1 MB while no segment is open for reading |

- It is computed at startup, whenever the number of open shards of the node changes, and once a minute, because new
  paths and large segments change it too; the shards of a generation or of a rebuild count as soon as they are open.
- **It is never below 10**, a margin over the lag of the merges of the lowest tiers: with a lower limit, that lag
  would close admission (section 6.7). What would add shards for which even 10 does not fit is
  refused: `CREATE INDEX`, by the coordinator after checking its own node; a split; a generation build and a rebuild
  beside a serving shard, with an error that names the two budgets, what each needs and what it has. They must fit while
  they are built, with the large segments of the shards they replace, and once they serve. Existing shards are still
  opened, and the initial shards and the replacements of lost shards created ([section 12](05-BUILDS-LIFECYCLE.md)); the
  node then reports `ShardLimitReached`, and logs a warning at startup.
- The metric `MergeBacklogLimit` gives the value. Section 6.7 has it for the reference nodes.

**A live write that has its room is queued unless the oldest live write of its shard has waited as long as a flush waits
for the shard.** That is the **ceiling**: `flush_wait_timeout` less the 5 seconds of the record (section 6.5), 25
seconds by default. It follows the setting. It is time that has really passed since that write was queued, by the
monotonic clock, looked at when the next one is queued. A **pause of the whole process**, such as a very long garbage
collection or a frozen machine, does not count: the time between two ticks of the pool, one a second, counts for 2
seconds at the most. Over the ceiling, the new write is dropped with a gap; `EntriesDroppedOverCeiling` counts these,
and the reason in `json_index_status` gives their number.

- **One ceiling for all of them**: client writes, whichever node or datacenter coordinates them, Paxos commits, hints,
  the batchlog, read repair and refresh entries. A gap drops every write of its memtable, so a lower ceiling for some,
  such as hints, would lose the others too.
- **Why not the estimate**: it is what admission, the flushes and the builds go by, but it can be wrong, and a gap makes
  the node refuse the queries of a slice until its rows are built. When the estimate alone is high nothing is dropped:
  what is queued is late, not lost, and with several replicas the writes go on although one of them is slow.
- **Why there is one**: beyond it no flush could wait for the shard, and a slow replica would answer queries from an
  index that is minutes old.
- **What bounds the queue below it**: `queue_space` for the memory. The replay of the commit log does not get longer: a
  flush waits at most its own time, then leaves the shard out, and a restart builds its sstables.
- **Why the shard is late does not count**: a disk that is stalled (below) for as long as the ceiling makes the shard
  drop the next write too, however few it holds. A refresh entry is dropped over the ceiling as a write is, but its own
  waiting does not count, as its read can wait for the disk of another directory.
- **It is also dropped** without room in its space (`queue_space`, or `refresh_queue_space` for a refresh entry), as a
  large document can be (`max_document_bytes`), when the merge backlog of the shard is full, when the shard has failed
  or closed, and when it has a gap for the memtable of the write.

A shard whose merge backlog is full drops every live entry: once what is queued has been applied, no new segment is made
until the merges have caught up.

- **Builds stop earlier.** Builds into the shard, the other tasks inside `build_queue_space` and the replacements of the
  purge pass wait while the backlog is above the effective limit, or the shard is full. Admission closes only at 1.5
  times, so a build alone does not close it. The limit of 3 times thus concerns live entries.
- **A shard that does not serve yet**, of a generation under construction or built beside a serving shard, counts as
  full above the effective limit itself, until it is back at it. Live entries beyond that leave a gap, which the build
  repairs ([section 9.1](05-BUILDS-LIFECYCLE.md)). Its windows wait as said above and go on: they do not fail, or the
  segments of a build could make its own windows fail again and again. The wait ends: with its merges done a shard has
  no backlog, and the merges are asked for as below. They need a share of the merge rate: the merges of a build do not
  start while a live merge of a shard above the limit waits or runs in the same data directory (section 6.7).
- **A full shard holds no build thread.** No window is started for a full shard; a window that meets one that serves
  gives its thread back, and the slice stays pending. Otherwise a few full shards would stop the builds of all the
  others.
- A shard that is being built beside a serving one reports no pressure.
- A shard that a truncate empties has no backlog from the start of the truncate: the writes queued meanwhile are not
  dropped for the segments that it deletes.
- **A full shard merges without a write.** Lucene looks for merges after a flush that wrote something, after a merge and
  on `maybeMerge()`, not when a writer is opened; and a full shard flushes nothing. The index therefore calls
  `maybeMerge()` when it opens a writer, and again at every tick of the refresh scheduler while the shard counts as full
  and has no merge pending or running.

A vector insert queue that is full ([section 14.2](07-SEARCH.md)) counts as service time of the shard that feeds it:
the shard leaves the run list of the indexer threads until the insert queue is half empty, and they take other shards;
no thread waits.

**Admission.** Overload is refused in one place, on the coordinator, before the write is applied anywhere. **A replica
never refuses a write because of the index**: overload of the index never leaves the base table of a replica behind and
never creates a hint.

| Write | Shard under pressure |
| :--- | :--- |
| Client write, **on its coordinator**, in `Index.admitWrite` | refused with `OverloadedException` when **more than half of the key's replicas in the coordinator's datacenter** are at or above `admission_high_mark` (default 60%), or when one of them has little room left (below): nothing is persisted on any replica, nothing is hinted, the client backs off |
| Commit log replay (`FOR_COMMITLOG_REPLAY`) | waits for space while the shard makes progress: nothing else uses the mutation stage then. It waits too while the shard is full by the time it needs, so what a flush finds queued fits in its wait; only the merge backlog drops an entry that has its room, whatever the ceiling of the live writes. The writes of a table get their space in the order in which they asked, so small ones do not hold up a large one for ever. When a directory the shard needs is stalled (below), or when the shard has applied nothing for `flush_wait_timeout`, measured per shard and not per entry, the entry is dropped and marks a gap, as for any other write: a stuck index disk does not stop the node from starting. Another shard of the table that is stuck gets a gap for the epochs it holds, which gives its space to the writes of the healthy shards |
| Every other write that reaches a replica: client writes, hints, batchlog, read repair, Paxos commits, streams through the write path | applied, and never waits. Without room, or over the ceiling (above), the entry is dropped and the shard has a **gap** (section 6.5) |

- **When it is tested.** A statement or a batch calls `Index.admitWrite` before its first message, a logged batch before
  its batchlog write. An LWT calls it once, **before its Paxos round**, whether or not its condition would hold: a
  refusal costs no round and does not disturb the other writers of the partition. Only its documents are checked, by
  `Index.validate`, inside the round: after the prepare and the read, before the proposal.
- **Reported pressure.** A replica whose shard is at or above `admission_high_mark` adds to its response the table, the
  token slice of the shard and the pressure, as an entry of the message's custom parameters, which older nodes skip
  ([section 13](10-PROJECT.md), C9). Every response to a client write carries it, those of Paxos commits included: a
  table written only by LWTs has no other. Hints and read repair need none, and the answer of the leader of a counter
  write carries nothing. The entry is not sent to a node older than 4.0. An index takes part only when
  `Index.reportsPressure()` is true. The entry has the key `index.pressure` and this value:

  | Field | Type |
  | :--- | :--- |
  | version of the layout, 1 | 1 byte |
  | number of items, one per shard above the mark or that does not serve its slice | unsigned vint |
  | item: its length, the bytes that follow up to the next item | unsigned vint |
  | item: table id | 16 bytes |
  | item: token slice, start (exclusive) and end (inclusive), each as its length and its bytes in the token factory of the table's partitioner | 2 × (unsigned vint + 8 bytes for Murmur3) |
  | item: pressure in percent | unsigned vint |
  | item: whether to refuse the writes for this replica alone (below) | 1 byte, 0 or 1 |
  | item: whether the index serves the reads of the slice (below) | 1 byte, 0 or 1 |

  The first byte is the version of the layout: a reader ignores the whole value when it does not know the version, and
  a writer changes it only for a change that older readers cannot skip. Each item starts with its length. A reader
  ignores the bytes of an item after the fields it knows, an item of a table it does not have, and the bytes of the
  value after the last item. A value takes at most 2 KiB: beyond, the items of the lowest pressures are dropped and
  counted, those of slices that are not served after all the others.

  A coordinator keeps the last value per replica, table and slice for
  `admission_pressure_ttl` (default 1 s), also from an answer that comes after the write has ended. A refused write
  brings no answer, so once per `admission_pressure_ttl` the writes of one round trip pass and renew the values: for
  each slice, and on each coordinator, which learns only from the answers to its own writes.
- **What counts.** A coordinator that is a replica reads the pressure of its own shard directly, and it counts as one
  report like the others. A replica without a report in the last `admission_pressure_ttl`, a joining node and the
  replicas of other datacenters do not count. A coordinator whose datacenter has no replica of the table refuses
  nothing.
  - **A replica whose index has failed** (`BUILD_FAILED`), **that is down**, as the failure detector of the coordinator
    sees it at the write, **or that does not serve the slice of the key**, as its shard dropped writes that are not
    built yet (section 6.5), answers no query of the key, so the others must be kept from failing too: it counts as
    overloaded, but only once another replica is over the mark. Alone it never closes admission, or the writes would be
    refused until its rows are built or the node is back. What one that failed or is down reported before counts for
    nothing. A replica tells that it does not serve a slice with each answer to a write of the slice, whatever its
    pressure; for its other slices it counts by its pressure.
  - **A replica that does not serve the slice and is over the mark** counts by its pressure, as one that serves it: it
    builds the rows only once its pressure falls (section 6.5), so the writes are refused no longer than that lasts, and
    accepting them would make it drop more.
  - **An index that is being built** otherwise does not count for that. Its replica counts by its pressure, as any
    other. The same holds for one whose reads an operator has disabled (`disable_reads`, section 8.2), which reports the
    same: it takes every write and serves again later, so the switch changes no admission.
  - With RF 3, and the replicas in the order that suits:

    | Failed, down, or not serving the slice and under the mark | Over the mark, serving the slice or not | Under it | Writes |
    | :--- | :--- | :--- | :--- |
    | 0 | 1 | 2 | accepted |
    | 0 | 2 | 1 | refused |
    | 1 | 0 | 2 | accepted |
    | 1 | 1 | 1 | refused |
    | 2 | 0 | 1 | accepted |
    | 2 | 1 | 0 | refused |

    So two replicas that do not serve the slice and are over the mark refuse the writes until one is under it. With RF 1
    a write is refused by the pressure of the only replica, also while it does not serve the slice, and never once its
    index has failed. With RF 2 one replica over the mark is not more than half, so the writes go on; one failed or
    down and the other over it refuse. So while a node is stopped, for a rolling restart too, the writes are refused as
    soon as one replica more is over the mark.
- **One replica with little room left**. A replica whose table holds 80% of what it can hold in `queue_space` asks for
  the refusal of its writes, whatever the other replicas are: a write that finds no room is dropped, and its slice is
  refused until it is built. It asks until the table is back under `admission_high_mark`, and **for 30 seconds at
  most**; after that the replica counts by its pressure as above, and it asks again only once the table has been under
  the mark. So a replica that stays full does not hold up the writes, and falls behind alone as below, but one that
  empties its queue each time slows the writes down to about its own speed. A coordinator does not listen to a replica
  that is down or whose index has failed. The answers carry the request for the token slices written, and the space is
  one for all the shards of the table on the node, so all its slices ask in the end. The two numbers are constants, in
  `SpaceAdmission`; with a mark over 80% the mark is the limit. `AdmissionClosedForSpace` is the time that it lasted.
- **A minority falls behind alone.** One slow replica of three, or an overloaded remote datacenter, does not close
  admission. **What it costs**: the slow replica queues up to its ceiling, then drops writes, and refuses the queries of
  the slices of the shards that did, until it has built their rows again: it does that by itself once it is no longer
  slow (section 6.5). Meanwhile the two others answer at `LOCAL_QUORUM`, index queries fail at `ALL`, and **no other
  replica may fail or stop**: with two gone, index queries fail at `LOCAL_QUORUM` too. From then on the writes are
  refused as soon as one of the two is over the mark. Its base table stays complete, and nothing is hinted. **With RF 2
  one slow replica is enough**: once it refuses a slice, the index queries that need it fail at `LOCAL_QUORUM`, which
  needs both.
- **Measured under a load that saturates the nodes**, with RF 3, on three nodes of 4 CPUs and a heap of 3 GB each, so 96
  MiB of `queue_space`, on one machine that other work kept busy, documents of 4 KB, 64 clients at `LOCAL_QUORUM`, 10
  minutes for each run:
  - with three equal nodes, run three times: no node dropped a write, and the counts were exact. The nodes took 1,920 to
    1,970 writes per second and refused 57 to 58 of 100. Up to two replicas had their writes refused for the room of
    their table alone, for 4 to 123 seconds in all. Without that rule one of the three nodes failed in some of the runs,
    for want of room;
  - with one node cut to 1 CPU after a minute, that node dropped writes half a minute later, at the ceiling, and the two
    others dropped nothing. This was measured when an index failed for a dropped write, before the node built such rows
    by itself (section 6.5). The counts stayed exact at `LOCAL_QUORUM`, and failed at `ALL`;
  - with one node stopped after a minute and started again three minutes later, run twice: no node dropped a write, and
    55 to 56 of 100 were refused while it was down, 57 to 60 before and after. **Until its hints had arrived,
    `json_index_count` was short by the rows written while it was down** when that node answered it, as it asks one
    replica only ([section 10.5](06-READ-PATH.md)). Once they had, the node counted every accepted write alone. The
    hints of the three minutes took half an hour, with `hinted_handoff_throttle` at three times its default for most of
    it. Since then such a node is left out of the counts and the sorts until it has its hints
    ([section 10.6](06-READ-PATH.md)); this load was not run again with that rule.

  Of the queries with `"refresh": "wait_for"`, 5 to 21 of 100 failed in each run, as the writes before them were not
  visible after `refresh_max_interval_ms`. A client is to keep its rate under the one at which
  `WritesRefusedByCoordinator` grows for long; a larger `queue_space` gives a replica that is behind for a while more
  time.
- **A coordinator of another datacenter** counts the replicas of its own only. It never refuses a write for the
  replicas here, which take it up to their ceiling as any other: a datacenter that receives its load from another one
  is not protected by admission.
- A test covers every constant of `WriteOptions`, and fails when one is added.
- Metrics: `WritesRefusedByCoordinator`, `AdmissionClosedForSpace`, `EntriesDropped`, `Gaps`.

**Completion.** `prepareWrite` returns a handle with the entry and its reservation, or with no reservation when the
queue is full. `indexerFor` takes the handle and notes the epoch of the memtable it receives.
`UpdateTransaction.completed(boolean success)` runs in a `finally` around the memtable put in
`ColumnFamilyStore.apply`, inside the write order group; when `newUpdateTransaction` throws, it completes with failure
the indexers it had already created:

- success: the put returned, even if `apply` fails after it (cache invalidation, metrics, write hooks). The entry is
  enqueued, once per write whatever callbacks the memtable made;
- failure, after the put started: a **refresh entry** is enqueued instead. An exception can follow a memtable update
  that did succeed (memory accounting, flush signalling), so forgetting the write could lose what the memtable holds;
- failure before the put (another index threw in `indexerFor`): the reservation is released. `newUpdateTransaction`
  completes the indexers it already created;
- no handle (the index became writable during the write): a refresh entry.

An entry is therefore in the queue only after its memtable update, and a queue never holds an entry that nobody will
complete. A handle that is never taken (another index threw in `prepareWrite`, the commit log append failed) is
released by `abortWrite`. As a backstop, closing the write context completes with failure any handle taken and not
completed.

- **No entry of a memtable is enqueued after the flush of that memtable has passed its write barrier**, because
  completion runs inside the write order group. The same holds for its gap marks.
- **Invariant: an indexer thread never waits**, directly or through a task it waits for, for a flush of any table, the
  end of an epoch, memtable space (so it never writes through the write path of Cassandra), a write barrier, the
  completion of a write, or a vector insert queue. Without it, a commit log replay that waits for queue space inside
  the write order group could deadlock with a flush that waits for that group: the barrier of the write order is
  shared by every table, so such a wait holds back the flush of every table of the node.
- **No write waits on a mutation-stage thread**: hints, read repair, Paxos commits and client writes share that stage.
- The write thread parses nothing and never calls Lucene.

**Indexer threads** (`indexer_threads`, default half of the cores) form a pool that serves tables in turn, then the
shards of a table in turn. A shard's queue is drained by **one thread at a time**; two for a shard above half of
`shard_target_size`; as many as are idle for a shard being built, which does not serve. The entries are divided between
them by key hash, in batches: entries of a key are applied in order without a key lock, and a serving shard has one or
two Lucene indexing buffers. **The division changes only when no entry of the shard is taken and not yet applied**:
otherwise a refresh entry could write the row it read over a newer write applied by the key's new thread.
The threads of a shard share its set of dedicated paths: looking a path up, testing whether the shard is full and adding
the path are **one atomic step** ([section 4.5](02-DOCUMENT-MODEL.md)).

- **A stuck disk must not take every thread.** With several data directories, the shards of one directory never occupy
  the last indexer thread. A directory is **stalled** when a batch, a base read, a commit or a refresh runs in it and
  nothing has progressed there for 10 seconds, measured by the detector below. Progress is one of: a batch applied; an
  I/O call completed (a write, a sync or a link; no call is large: every big file is synced in steps, section 6.5); at
  least 1 ms of CPU time used between two ticks of the detector by one of the threads that work there.
  - *Why the CPU time.* Reads are not reported, since most go through a mapped file, and a refresh or a commit resolves
    the documents replaced against every segment without a write. Measured on 2 million small documents in 40 segments,
    on a file system in memory, with the machine busy:

    | Keys replaced | Refresh | Longest time without an I/O call completed |
    | :--- | :--- | :--- |
    | 5,000 | 0.25 s | 0.16 s |
    | 50,000 | 1.7 s | 0.7 s |
    | 200,000 | 4.9 s | 1.6 s |
    | 500,000 | 14.6 s | 4.2 s |

    A shard can hold more keys than that, and a cold cache makes it longer. A false stall is costly: a flush that waits
    stops waiting, and the shard gets a gap, which drops what it has queued. A thread blocked in a read or a write uses
    no CPU time at all, so a dead disk is still found, also when every thread is held in a read, which is why the rule
    is not "held inside a reported call".
  - *Why 1 ms.* A thread that only wakes up to look again is not progress. Measured per second: 0.02 to 0.1 ms when it
    wakes every second; 0.4 to 1.25 ms every 50 ms, where one of three threads reached 1 ms in 6 of 40 seconds; 2.1 to
    2.6 ms every 10 ms; 5 to 6 ms for a thread that reads 4 KiB 100 times. So **a counted thread never waits for less
    than a second at a time**: one that did would look alive for ever, and a flush would stop only after
    `flush_wait_timeout`. The waits on the paths of a batch, a refresh and a commit keep to it: Lucene waits a second
    while it holds back the writers of a full buffer, and once, for a bounded time, for the merges of a commit, which
    the merge policy never asks for. A merge that pauses for its rate looks again every 50 ms, but it then writes, and
    is blocked like the others when the disk is dead. A higher minimum would not allow shorter waits, and would take
    more slow disks for dead: a cold read of a mapped page costs about 50 us, so 1 ms is about 20 reads per second of
    one thread. A directory where every thread reads more slowly than that for 10 seconds, with no write and no batch,
    is still taken for stalled: an overloaded hard disk or a throttled network volume.
  - *Which threads.* The indexer threads, from the permit of their batch to its end, and in a base read; the thread of a
    commit; the thread of a refresh; that of a truncate while it empties a shard; and the threads that merge in the
    directory, whose CPU time counts although a merge alone never stalls it, as it may wait for its turn to write. They
    are also those that hold a lock of a shard for long: the lock of its refreshes (indexer threads, refreshes), of its
    commits (commits), and those of the `IndexWriter` (all of them). The other holders of these locks, a search that
    opens a reader and the tick of the scheduler, neither compute nor read under them. An operation that is added later
    and locks the writer for long (a split) must be counted too (`IndexerPool.workStarted`): otherwise the threads that
    wait for it look blocked. A forced merge must not: its caller looks again every 50 ms, without a lock, so it would
    hide a dead disk, and its merges are counted already.
  - *A merge can hide a stuck commit for a while.* As long as one merge of the directory computes, the directory is not
    stalled, though every write there is held. It ends by itself, since a merge has to write: the stall comes up to the
    longest time that a merge computes without a write later, measured at 0.23 s for 400,000 documents and 0.57 s for 2
    million, in memory. Meanwhile each flush waits for its own limit instead of about 10 seconds, and then leaves the
    gap that it would have left anyway; with several data directories, the threads held there keep their permits of
    `parse_space`, so documents above the share of a thread can hold most of that space from the healthy directories.
  - *Without the CPU time* of the threads, when the JVM does not tell it or it is disabled, only the first two count; a
    warning says so at the start. The detector asks for it only for a directory where nothing else progressed, at each
    tick of a second: 0.4 ms for 64 threads.

  A thread that took a shard of the directory before the stall gives its batch back to the head of its lanes instead of
  applying it there. A stalled directory takes **one thread at a time, a probe**, once no thread is left in it, and the
  stall ends only with a batch applied or an I/O call completed there: a thread computes before it finds that the disk
  is still stuck, so its CPU time does not end it, and neither does a thread that leaves after a call that failed. So a
  dead disk never holds more than one thread. A probe that does not progress for 10 seconds gives its permit back too.
  With a single directory nothing can be spared: a stuck disk stops the indexing of every table of the node, and gaps
  open.
- **A refresh entry may read another disk**: shards do not move when the disk boundaries change. The base reads of a
  batch are done before its permit is taken, so the permit counts the documents they read and no permit is held in a
  read. The batch is cut to its bound with the rows read: once one more would pass it, the read stops, and the refresh
  entries left out go back to their places in their lanes. A thread in a base read counts as a thread of each directory
  of the sstables it reads, beside the one of its shard, and with several directories the reads of one never take the
  last thread. A stalled directory takes one read at a time, a probe, and after a probe that failed the next one waits
  a second; only a read that succeeds ends the stall, and a directory without shards is kept while it is stalled. A
  refresh entry that is not started stays queued, out of its lane, until a stall starts or ends, a thread leaves such a
  directory, after a read or a batch, or, after a probe that failed, until the next tick; then it goes back to its
  place. When it carries an epoch, the flush does not wait for it and leaves a gap.
- **Batches that follow each other do not hold back the reads refused in their directory.** With two indexer threads,
  one that applies batches there without a pause is always back before the read of another one starts. So once it has
  left, the batches leave one more place free in the directory, with two threads the only one, until one batch of a
  shard with refused reads has been served or a thread starts a read elsewhere, which may take long, and for a second
  at most. Each time, a shard tries again as many of its refused reads as a batch holds, and the others only once some
  of these have started. Measured with 1,040 reads of 200 us in a directory with batches of 1 ms all the time and two
  threads: 0.3 s and 3,000 tries, where trying them all after each batch had 406 done after 30 s and 21 million tries.
  When the reads go by turns to that directory and to a disk that takes 20 ms, the place kept costs 40% of the batches:
  5,400 in 10 s, beside 930 reads, where without it there are 9,200, beside 650 to 740 reads.
- **The documents built at once are limited**, because a parsed tree takes several times its text, and the description
  of the document with the Lucene fields that the engine makes of it up to 470 times. The engine makes those fields
  while the description is still held, so both count. Measured on JDK 21 with references of 4 bytes (compressed oops)
  and of 8 bytes; the 16 bytes for the hash of an array or an object are in the tree, so hashing adds nothing:

  | Text | Tree, with the decoded characters | Description and its Lucene fields |
  | :--- | :--- | :--- |
  | records of about 100 bytes, 3.5 MB, limits at their maximum | 35 / 42 MB, 10 / 12 times the text | 98 / 138 MB |
  | arrays nested 998 deep, 0.5 MB | 15 / 17 MB, 30 / 34 times | 16 / 21 MB |
  | objects of 9 numbers, 1.8 MB, limits at their maximum | 55 / 69 MB, 30 / 37 times | 124 / 173 MB |
  | 20 KB, 10,000 digits | 0.08 / 0.12 MB | 7.0 / 9.3 MB |
  | 40 KB, 10,000 numbers at a sort path | 1.1 / 1.3 MB | 9.5 / 12.8 MB |
  | 1 MB, 250,000 numbers at a sort path, limits at their maximum | 27 / 32 MB | 236 / 315 MB |
  | 16 MB, strings of 100 characters, limits at their maximum | 58 / 61 MB | 136 / 176 MB |

  An indexed value takes up to 700 bytes with references of 4 bytes and 930 with references of 8: its terms, the element
  of its array and its `_any` term, each also as a Lucene field. A scalar at a sort path takes up to 260 and 350 bytes
  more. The strings add at most 3 times their bytes. The key, its `_id` fields and the missing sort keys add up to 23 KB
  with a key of 64 KB and 64 sort paths, 29 KB with references of 8 bytes. While the text is parsed, the parser's
  buffers and the decoded characters take up to 6 times the text when it is one long string that is not Latin-1.

  Before it parses a document an indexer thread takes **one permit for the heap of the tree and of the description**, a
  bound that needs only the length of the text and the limits, and returns it with the document. With `b` bytes of text,
  `P` = `max_parsed_values`, `I` = `max_indexed_values` and `s` sort paths, in bytes:

  | | References of 4 bytes | References of 8 bytes |
  | :--- | :--- | :--- |
  | tree, with the decoded characters and the peak of the parse | min(32 × `b`, 6 × `b` + 200 × `P`) | min(38 × `b`, 6 × `b` + 280 × `P`) |
  | description and its Lucene fields | 3 × `b` + 780 × min(`I`, `b`/2) + 280 × min(`s` × `I`, `P`, `b`/2) + 12,000 + 200 × `s` | 3 × `b` + 1,050 × min(`I`, `b`/2) + 380 × min(`s` × `I`, `P`, `b`/2) + 14,000 + 280 × `s` |

  A value takes at least two bytes of text. The node chooses the set at startup by the size of a reference that the
  JVM uses. The bound and the space are `long`: they pass 2^31 bytes. The bounds were compared with 90 texts,
  from 2 bytes to 16 MB, at the default limits and at their maximum, with keys of up to 64 KB and up to 64 sort paths:
  none is above them. The worst share of the bound that a shape reaches:

  | Part | References of 4 bytes | References of 8 bytes |
  | :--- | :--- | :--- |
  | tree | 93%: arrays nested 998 deep | 97%: objects of 9 numbers |
  | description | 89%: 250,000 numbers at paths of 64 bytes | 88%: the same |
  | description, with a sort path | 88%: 250,000 numbers | 87%: the same |
  | description of a tiny document, key of 64 KB, 64 sort paths | 88% | 85% |

  **Analyzed text** adds, once for the document when the table has indexes with an analyzer, the largest of their
  buffers: 10 × `b`, for a string that is one token, computed from how they grow, and what the filters of the chain hold
  for the longest token, at most 64 MiB. A filter holds 8 bytes for each character of a token, more when it makes the
  token longer, and 608 for each one of several tokens, as many times as the filters before it multiply them (measured
  with each part of the list of [section 5.5](03-CQL.md)). Each index then adds `n` × 75 + min(`e` × `b`, `n` × 8,192),
  or `n` × 110 with references of 8 bytes in place of `n` × 75, where `n` = min(`max_analyzed_tokens`, `e` × `b`) is the
  number of tokens, and twice that when it lists several paths. `e` bounds the tokens, and their bytes, that the
  analyzer makes of a byte of text: 2 for `standard`, and for a chain the product of the bounds of its parts, such as
  that of the lengths of the grams of `nGram`. Measured on words from 1 byte to 100 KB, the tokens reach 82% of their
  bound, 81% with references of 8 bytes, with 20,000 words of one byte. The warning of `CREATE INDEX` for a bound over
  256 MB counts the analyzers of the table, also when an index with an analyzer is created.

  Vectors are not in the bound: they get their term with their phase. The space is **`parse_space` bytes of heap**. A
  document whose bound is above the whole space is parsed alone. Documents without a sort path that fit at once, however
  many threads there are, with references of 4 bytes and the default `parse_space`, for a table without an analyzer:

  | Text | Bound, default limits | 4 GB heap (120 MiB of space) | 31 GB heap (930 MiB) | Bound, maximum limits | 4 GB | 31 GB |
  | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
  | 1 KB | 0.44 MB | 287 | 2,231 | 0.44 MB | 287 | 2,231 |
  | 10 KB | 4.3 MB | 29 | 228 | 4.3 MB | 29 | 228 |
  | 100 KB | 11 MB | 11 | 86 | 43 MB | 2 | 22 |
  | 1 MB | 37 MB | 3 | 26 | 230 MB | alone | 4 |
  | 4 MB | 64 MB | 1 | 15 | 281 MB | alone | 3 |
  | 16 MB | not indexed | | | 389 MB | alone | 2 |

  With references of 8 bytes the bounds are 1.2 to 1.35 times as large. So the default limits stop no thread of a
  small heap (4 threads) up to 500 KB of text. With the limits at their maximum one document can take more than the
  space: 459 MB with sort paths, 572 MB with references of 8 bytes, on a heap of any size. `CREATE INDEX` warns when the
  bound of a document of `max_document_bytes` with 64 sort paths is above 256 MB.

  An indexer thread takes **one permit per batch**, for the sum of the bounds of its documents, which are described
  together and applied in one call to the engine; a batch takes documents as long as their bounds fit in the space
  over the indexer threads, and at least one. The permit is taken before the shard's writer is touched and returned
  once the batch is applied, so no thread that holds one waits for another. Permits are granted in the order of the
  requests, and a thread waits once for its permit, keeping its place, so small texts do not overtake a large one for
  ever. When a directory stalls, the permits held inside it are given back, so they cannot stop the other threads. A
  permit is returned once: a thread whose permit was given back returns nothing.
- **Validation has a space of its own** on the coordinator, of the same size as `parse_space` and without a setting of
  its own. `Index.validate` parses client input on the thread of the request: before it parses a text it takes a permit
  for the bound of the tree alone, peak of the parse included, since it makes no description, in the order of the
  requests, and it returns it when the document is accepted or rejected. It waits at most the time left of the request;
  then the write is refused with `OverloadedException`, before anything is sent. Indexer threads never hold these
  permits, so a stuck disk on their side cannot hold client writes. A text over `max_document_bytes` is rejected without
  a permit.
- A queue has four lanes: entries of a memtable being flushed (its write entries, then the refresh entries that carry
  its epoch, which the flush waits for too), live writes, refresh entries, then build, stream and rescan entries. Each
  lane keeps the order of arrival, also of the entries a flush moves into it. Two entries of one key can therefore be
  applied out of their arrival order only across lanes. That is safe: write
  entries are compared by version; a write entry that reaches a placeholder without a version leaves it and asks for
  a refresh entry (section 6.2, rule 6), also when the placeholder was queued after it; refresh entries read the base
  row when they are applied; and a purge replacement checks that the stored version is still the one it saw. A batch
  that ends at an entry that does not fit in its bound takes nothing more of that bucket from a later lane.
- **Builds have a guaranteed share** of indexer time (`build_share`, default 20%), raised to 50% for a shard whose
  absence makes ranges not indexed, so a rebuild finishes under sustained live load. They wait when their space
  (`build_queue_space`) is full, and for the merge backlog of the shard as said under *Pressure*, so a build alone
  does not make client writes fail.
- Range operations (cleanup, split, truncate, purge) put a **barrier** in the queues of the shards they touch. A
  barrier covers every lane and counts entries taken by a thread but not yet applied. The flush wait counts the same.
  A batch taken and not applied (its directory stalled, the indexer stopped) goes back to the head of its lanes, so
  the barriers behind it wait. Entries are routed by token **when they are queued**, to the queue of their shard: an
  operation that changes the shards of a slice (a split, a merge, a truncate that replaces them) moves the entries
  queued for the old shards to the queues of the new ones, by token, behind its barrier. An alert is raised when a barrier waits
  longer than `flush_wait_timeout`.
- **Every replacement of a document goes through the shard's queue**: writes, refreshes, and the purge pass's
  replacement of expired documents (section 8.1).
- A shard whose thread makes **no progress** for `shard_stall_timeout` is failed (section 6.6). The detector adds the
  intervals between its own ticks, each counted at most twice its period, so a long GC pause or a suspended machine
  does not fail the shards. A shard behind a barrier (a split, a merge, a relocation) or a full vector insert queue is
  not stalled.

**Lookup** of the stored version of a key, in this order (the reverse order could miss a key when a refresh publishes
between the two steps):

1. the in-memory map of the keys written since the last refresh of the shard (two maps swapped at refresh). It holds the
   version, the epoch, the marks, and per vector index the vector id, its hash and the id that the document names in the
   last view, from which the refresh changes the live vectors ([section 14.2](07-SEARCH.md)). Search threads read it too
   ([section 10.4](06-READ-PATH.md)): it is a concurrent map. A key enters it once its document is applied, so the
   refresh that removes it shows the document. With a vector index the indexer thread also makes the keys and the vector
   ids of a batch known to the refresh **before** it applies the batch (section 14.2). A shard's share of
   `version_map_space` is an equal part for each open shard of the node; when the keys entered since the last refresh
   reach it, the indexer thread that applied them refreshes the shard, after waiting for a refresh that runs. The share
   bounds the keys entered since the last refresh: those entered before it are held too until it returns, so a shard
   holds up to twice its share. The heap of an entry is counted from the measured sizes of its objects, each copy of the
   key included, and its node in the map at the fullest table (a resize in progress and bins of colliding hashes are not
   counted);
2. per segment of the shard's reader: the `_pk` bloom filter, then a term seek only where the bloom answers "maybe".
   The reader shows tombstone documents (hard live documents, not the soft-delete view). It is acquired after the
   map is read, and again when a refresh has returned since it was acquired.

Within a batch a key is looked up first in the changes of the batch: only its last change reaches the engine.

**Update.** Deleting the old document and adding the new one must be **one atomic operation**: a commit or a refresh
between two separate calls could expose, or after a crash persist, a key with no document. The indexer uses Lucene's
`updateDocuments` with a delete term on `_pk` (a delete query on the term and the full key for hashed keys), which
Lucene guarantees atomic for readers and commits. Lucene resolves the delete terms of a refresh with a sorted ceiling
seek per segment, which the bloom filter cannot answer: each update costs about 0.4 to 0.5 µs per segment at the next
refresh, whatever the filter says (measured with 2 million documents: 12 µs per update against 4 µs per add with one
segment, 28 µs against 2.6 µs with 50). When the lookup has proved the key absent there is nothing to delete, and the
document is added without a delete term; for a present key, a delete term and a delete query on the key are measured
before one is chosen. A deletion writes a **tombstone document**: system fields only, with `_vord` −1 for each vector
index, soft-deleted from the start.

**Merges never run on indexer or flush threads.** Each shard's writer has a merge scheduler that only submits to the
node-wide merge executor and never stalls its caller; back-pressure comes from the shard's own backlog of segments,
through its pressure. The scheduler checks for aborts, so `deleteAll` and a split do not wait for a 5 GiB merge. The
executor runs the smallest merges first, with a slot reserved for them, under one rate limiter per data directory
(section 8.1).

### 6.4 Visibility

Near-real-time, as in OpenSearch. A shared scheduler ticks every `refresh_interval_ms` (default 1000), and each tick
refreshes the serving shards that have changes. A trickle of writes therefore makes one tiny segment per second in each
shard that it reaches, an estimated one small merge every ten seconds. `refresh_min_bytes` (default 0) avoids it on a
node with many shards that take few writes each: a shard with less than that pending waits for `refresh_max_interval_ms`
(default 5000), and so do its writes. A shard that is being built is refreshed by memory only: when a quarter of its
share of `indexing_buffer_space` or its share of `version_map_space` is used, which also refreshes a serving shard
early. It is a quarter because the engine writes a segment itself, without a refresh, before the whole share of the
buffer is used, and may do so from half of it on. A merge that has ended since the last refresh counts as something
pending after `refresh_max_interval_ms`, on any shard: until a refresh, the reader holds the files and the heap of the
segments that were merged, up to twice the shard on a table that turned cold. A search never refreshes.

**The bound.** A write applied to its shard is visible to every index query, sorted or not, after the next tick, at most
`refresh_interval_ms` later, and the refreshes that this tick runs in its data directory up to the one of its shard: one
second and a few milliseconds with the defaults on a node with few shards. Its time in the queue comes before. When a
refresh still runs in the directory at a tick, of the previous one or for a query that waits, the write waits for the
first tick after its end. Above 0 `refresh_min_bytes` puts `refresh_max_interval_ms` and a tick in place of the
interval. A refresh for a `"refresh": "wait_for"` query, below, does not restart the interval. Each replica counts by
itself. Metrics expose the queue delay and the refresh lag. The scheduler works on one shard at a time per data
directory: the shards of a directory that a tick finds due are refreshed one after the other, those over their memory
first, then the longest without a refresh, and those of a directory whose refresh still runs wait for a later tick. So
no shard starves: one with few changes waits at most the rest of the round of its directory that runs, a tick and the
shards before it in its own round. A round has no limit of its own: with 300 due shards at 50 ms each that is 15 + 1 +
15 = 31 seconds, and 5 + 1 more when `refresh_min_bytes` makes it wait for `refresh_max_interval_ms`. A refresh on a
stuck disk holds one thread and the other directories go on; it is logged once it has run for 10 seconds, and counts as
work in its directory for the detector of stalls (section 6.3), as a commit does. It stalls the directory **only when
nothing else progresses there**: a batch applied to any of its shards is progress of the whole directory, so with a
trickle of writes only the log and the refresh lag tell of it, until the detector looks at each shard (row 3.5b of the
plan). Every tick also asks each engine whether it has failed, since a merge fails without a caller. The version map
share of a shard is never below the keys of four batches, about 55 KiB ([09](09-OPERATIONS.md)), so that the shards of a
node with many of them are not refreshed at every batch.

- A delete or update not visible yet: the stale hit is rejected by the matcher on the base row.
- A new row, or a row that starts matching: missed until visible, even at `QUORUM` after a `QUORUM` write.

Two ways around the lag:

- a query restricted to a partition key in CQL, or by a top-level `_id` equality, never uses Lucene;
- `"refresh": "wait_for"`. The coordinator sends, with each replica request, **the time elapsed since the query
  started**; the replica computes `T = its own clock − elapsed`, so no clock is compared across nodes, and network
  delay only makes `T` later, which is safe. Each shard publishes a watermark, "every write enqueued before T is
  visible", which also advances on an idle shard.
  - **Only writes hold the watermark**: the write entries, and the refresh entries that stand for a write. The entries
    of a build, whatever it builds, do not, nor do the refresh entries without a write: until such a row is read, the
    document stored hides no row. So a request never waits for a build, and a shard to which only a build has applied
    something needs no refresh for it. A write whose row a build had applied before it changes nothing, but is waited
    for as any other.
  - **The time that a replica uses.** A request that carries no elapsed time waits for `T` = the time at which the
    replica looks at it. This is later than the start of the query, so it is safe too, but each round and each page of
    a statement waits again when writes go on, about `refresh_wait_delay_ms` each time. The elapsed time comes with
    the row and byte limits of a request (row 4.3 of the plan). A query that waits sends all its ranges in the first
    round: the coordinator does not estimate its matches, since the writes that it waits for are missing from an
    estimate.
  - **Parking.** A request that arrives before the watermark passes `T` is parked **without a thread**. The test runs
    before the read opens its execution controller, at every place where a replica starts a request: the read verb
    handler, the local read of the coordinator, and the search verb. The request is submitted again to the read stage
    when every shard it needs has passed `T`, with its tracing session, client warnings, sensors and original
    deadline.
  - **A shard with nothing pending answers at once**: when it has applied no write since its last refresh and holds none
    queued before `T`, its watermark passes `T` without a refresh.
  - **A parked request asks for a refresh**: `refresh_wait_delay_ms` (default 50) after the first request starts to
    wait, the scheduler refreshes the shards waited for whose entries are applied, whatever they have pending. All the
    requests that wait by then share that refresh. A request that arrives while a refresh runs waits for the next one,
    a delay later. A query just after a write therefore waits about the delay and the refreshes of the shards that it
    reads, one after the other in a data directory, not a `refresh_interval_ms`. The search thread itself still never
    refreshes. While something they wait for is not applied, or the data directory of the shard is busy with a
    refresh, the scheduler looks again after the delay, or after 10 ms when the delay is lower.
  - **What it costs.** A shard is refreshed for parked requests at most once per delay: at most 1000 /
    `refresh_wait_delay_ms` = 20 more small segments per second, only while requests wait for that shard and writes
    reach it. A shard that takes no write makes none. With 10 segments per merge this is an estimated 2 more small
    merges per second for the shard, each of them of what was written in half a second. The regular refreshes go
    on at every tick, for what was written since. Each refresh also copies the live-document bitsets of the segments
    that lost a document since the last one, up to 125 MB on a dense node whose updates touch the whole key space
    ([section 18.1](08-SCALABILITY.md)): raise the delay there.
  - **Known cost beside a build.** While client writes and a build reach a shard together, each refresh that shows the
    writes also writes out what the build has applied since the last one. Measured on a loaded development machine, with
    300,000 documents of 870 bytes, 2 shards, at most 200 writes per second and the build of a sort path: a refresh of
    a shard takes 190 ms instead of 16 ms (medians), a request about 410 ms instead of 90 ms, and a read of 15 pages
    5 s instead of 0.9 s. Requests without `wait_for`, and those with it when only the build writes, are not slower.
    Row 8.3d of the plan lowers it.
  - **How it is pushed back.** A shard whose merge backlog is over the effective limit (section 6.3) is not refreshed
    after the delay: its requests wait for the ticks, one refresh per `refresh_interval_ms`, until the merges have
    caught up. The backlog closes admission only above 1.5 times the limit and makes the shard full above 3 times, so
    the refreshes for parked requests slow down well before a write is refused or dropped.
  - **Pages.** Each page is a request of its own and waits only for what was queued when it is asked: about a delay
    while writes go on, nothing otherwise. The paging state carries nothing for it.
  - **Limits.** At most `refresh_wait_max_requests` parked requests, for at most `refresh_max_interval_ms` each, and
    never beyond their own deadline; beyond either limit the replica fails the read with `INDEX_OVERLOADED` and the
    coordinator tries another one. **Until row 4.3 of the plan the query fails.** The coordinator gives an attempt
    that much more time before it moves it ([section 10.3](06-READ-PATH.md)). A parked request whose deadline expires
    times out as a read does, and `drain` fails the parked ones.
  - **What the wait does not count in.** The time that a replica takes to answer such a query is no sample of the
    dynamic snitch, which would rank a healthy replica as slow for the reads of every table; and the time parked does
    not make the query a slow one in the slow query log.
  - **A shard with a gap** (section 6.5), its flushed sstables still pending included, **or a failed shard**, has no
    entry for some acknowledged writes, which it dropped: a dropped entry does not hold the watermark. So its watermark
    proves nothing: for `wait_for` its range counts as not indexed. Another replica is searched, and the query fails
    with its reason when none is left. **Until row 4.3 of the plan the replica refuses the whole read, and the query
    fails.**

  What it gives: for an **unsorted** filter at a level whose replicas overlap those of the write, a query sees the
  writes acknowledged before it started. For a search-verb query it waits on the one replica searched, which may not
  have received the write. It has no effect on point reads, which need none. For a replication factor of 3:

  | Level of the write / of the query | The query sees the write |
  | :--- | :--- |
  | `QUORUM` / `QUORUM`, `ALL` / `ONE`, `ONE` / `ALL` | always |
  | `LOCAL_QUORUM` / `LOCAL_QUORUM` | always in the datacenter of the write; not from another one |
  | `ONE` / `ONE` | **not guaranteed**: the replica asked may not have received the write, so it has nothing to wait for. Always with a replication factor of 1 |
  | a lightweight transaction | by the level of its commit, not by the serial one |

### 6.5 Durability

The base table decides what survives a crash: sstables, plus what the commit log replays. The index must end with the
same rows, whatever each shard had committed. Three notions do it: epochs, placeholders and gaps.

**Epochs.** Each memtable of the table has an **epoch**, a 64-bit number made of a boot counter (high 32 bits) and a
sequence (low 32 bits). It is given the first time the index sees the memtable, following the order of the table's
list of live memtables. Every document carries in `_epoch` the memtable its version came from:

| Document written from | `_epoch` |
| :--- | :--- |
| a write entry | the epoch of the memtable the write went to |
| a refresh entry | the source of the winning version, as read: 0 for an sstable, otherwise that memtable (section 6.3) |
| a scan of sstables | 0 |
| nothing: a placeholder | 0 |

An epoch is in one of three states:

| State | Meaning | How it gets there |
| :--- | :--- | :--- |
| **open** | the versions of this memtable are not in an sstable yet: a crash can lose them | the initial state. The epoch of a failed flush stays open until the node restarts and replays its data (below) |
| **confirmed** | its data is in live sstables, and every shard either indexed it durably or is recorded with a gap or as not committed | its flush record is durable, the flush transaction has committed and its sstables are in the table's tracker, which happens a moment later |
| **retired** | nothing will ever confirm it, and no document carries it | a memtable that was clean, when it is discarded; a memtable dropped by a truncate, when the truncate is recorded as applied ([section 12](05-BUILDS-LIFECYCLE.md)); every epoch of earlier boots, once startup has committed their placeholders in every shard |

Confirmed and retired epochs have **ended**. The set of ended epochs stays small: a low-water mark, every epoch up to
it having ended, and the ended epochs above it. The mark passes every epoch of the earlier boots at each start; within
a boot only a failed flush holds it back. A clean memtable and a truncate are seen through
`MemtableDiscardedNotification`, because `Flush.flushMemtable` returns before the index task and without a transaction
in both cases.

**Gaps.** A shard has a gap for an epoch when it did not receive, or did not keep, every write of that memtable. The
data is not lost: it is in the memtable, then in its sstable. So the rule is:

> The sstables of an epoch are **pending** for every token slice that has a gap for it, and no later commit of the shard
> covers them. Only their build does ([section 9.2](05-BUILDS-LIFECYCLE.md)). They are pending too for a slice that is
> recorded as not committed (*A flush that stops waiting* below), until its shard commits.

| A gap opens when | Epochs it covers |
| :--- | :--- |
| an entry is dropped because the queue is full, or because the shard is failed or paused (section 6.6) | the epoch of the write |
| a flush finds the data directory of the shard stalled, or its task fails | the epoch being flushed |
| an empty shard is created for an existing table, by a build or in place of a lost one ([section 9.1](05-BUILDS-LIFECYCLE.md)) | every open epoch after a **write-order barrier**, for the target of the shard: the epoch of a failed flush is in no sstable that a build could read |
| a closed shard is opened again at its last commit: it was failed or paused, or the index was disabled (section 8.2) | every open epoch, up to and including the one current after a **write-order barrier** |

- **Opening a closed shard: the gap is marked before the queue takes any entry.** The state of a shard and its marks
  change under the lock of the journal's state ([section 9.3](05-BUILDS-LIFECYCLE.md)), and the hook of a flush reads
  both under it:
  1. the writer is opened at the last commit, with a call of `maybeMerge()` (section 6.3), and the shard goes from
     *closed* to *opening*. An opening shard still drops
     every entry and marks its gap, also when the index was disabled until now, and every hook still lists it;
  2. a barrier on `Keyspace.writeOrder` is issued and awaited: no write that saw a disabled index is still running;
  3. in one step under the lock, the gap is marked for every epoch open at that instant and the shard starts to take
     entries.

  So a flush whose hook runs before step 3 lists the shard because it is not open, and one whose hook runs later lists
  it because of the mark. An epoch is left out of step 3 only when flush step 2 (below) had ended for the shard with a
  successful commit, or with nothing to commit: its last commit holds all of it. A gap marked for an open epoch whose
  `flush` record is already written, as a truncate can do, is recorded by a `pending` record that names its sstables.
  The gap does not cover the entries of a build, which have epoch 0: a window or source scan that was running for the
  shard when it closed has failed, and its range stays pending ([section 9.1](05-BUILDS-LIFECYCLE.md)).
  **An empty shard that serves in place of a corrupt one** on a running node goes through the same states: it is
  *opening* from the record that adds it until step 3 ([section 9.1](05-BUILDS-LIFECYCLE.md)).
- **A flush that stops waiting for a shard opens no gap in memory.** The shard has every write of the epoch, queued or
  applied; only their commit is late. The `flush` record lists the token range of the shard all the same, as for a
  gap, because a crash before that commit would lose what the commit log no longer has:
  - **Nothing is dropped.** The entries stay queued, are applied and committed, and the index goes on serving. A build
    that reads the same rows later finds them in the shard and changes nothing (section 6.2).
  - **Memory.** An entry holds its own copy of the value, not the memtable, and keeps its room in `queue_space` and its
    share of the pressure of its shard until it is applied. So a slow disk holds at most `queue_space`, and the
    admission of section 6.3 refuses new writes. A write that it lets pass and that finds no room is dropped, and the
    slice of its shard is refused until it is built (*Builds of the gaps* below).
  - **What ends the pending entries: the commit of the shard.** The entries of epoch E end for the slice of a shard,
    without a build, once all of this holds:
    1. the epoch is confirmed;
    2. the shard holds no entry of an epoch up to E, those parked for a stalled directory included;
    3. a commit that started after that has succeeded;
    4. the shard has not failed, and misses no write that it dropped, of any epoch; nor was it emptied since the wait
       ended;
    5. the shard has had no gap for the epoch, also when the gap came after the end of the epoch: a gap raises a refresh
       entry that stands for a later write too, which then no longer counts for rule 2, although its row is not read.

    A `built` record of the sstables of the flush, a source scan of that slice, says so. It ends nothing that was
    recorded after the `flush` record, such as a gap. The index looks once a second, only while such a flush is left,
    and asks for the commit itself: a table without writes does not wait for its next flush. For a shard that
    breaks rule 4 or 5, but has not failed, the sstables are built (*Builds of the gaps* below).
  - **A stop before that commit, or a crash before that record,** leaves the entries: the start builds the sstables, and
    reports the slices of these shards not indexed until then, as for a gap. A crash between the commit and the record
    costs that build, and loses nothing. A stop looks at the commits once more before it closes the shards, and waits
    for none.
  - **Limit: an sstable over `build_window_bytes` (2 GiB) that is compacted before the shard commits costs a build of the
    index at the next start.** A compacted sstable of at most that size stays referenced until its entries end, up to
    `build_threads` × `build_window_bytes` in all, and its disk space is not given back until then. A larger one, or one
    over that total, is gone: what was pending for it becomes a range to check, which no commit ends. So the next start
    empties the shards that the sstable met and builds them: all of them for an sstable that covers the ring. The same
    holds for an sstable of any size when the node, after the compaction, stops before the commit or crashes before the
    record, as the reference is in memory only. The node refuses its index queries until the build ends; the answers are
    right before and after.
- **While a shard has a gap for an epoch, the other entries of that epoch are dropped too**, queued ones included:
  their sstable will be scanned for the shard anyway. This frees an overloaded shard at once instead of making it read
  each row. Entries of later epochs are queued as usual, so the shard is current again from the next memtable on.
- **A gap opens admission again for the rest of its epoch**, since nothing is queued; only a merge backlog keeps it
  closed. This is intended: refusing writes until an sstable is indexed would turn a late index into a table that
  rejects writes. The entries of the next epoch are queued and counted, so a load that is still too high closes
  admission again.
- When the pressure of the shard is back under `admission_high_mark`, the index asks for a flush of the table, so that
  the gap does not last as long as a slow memtable; at most once per `gap_flush_min_interval` (default 1 minute), and
  not while a memtable of the table is flushed, writes of any table wait for memtable space, or no build would read the
  sstable: until the start has replayed the commit log, and after `nodetool stop`. `GapFlushes` counts them.
- **In memory first, then in the flush record.** A write that is dropped marks its gap on the mutation thread, in
  memory, with no disk access; only the first drop of a shard in an epoch takes the lock. The mark becomes durable in
  the flush record of its epoch. Until that record exists the commit log still holds the writes, and a crash replays
  them in a new epoch. No separate journal record is needed. The mark is cleared only when the epoch ends: a flush that
  aborts keeps it.
- **A gap of a failed flush lasts until the node restarts**: no flush record will ever end that epoch. The base table
  needs the restart too, because the commit log segments of that memtable cannot be released. An alert names it
  (`GapsNeedRestart`). A shard that had committed all of that epoch has no gap for it (above).
- The token range of the shard is reported **not indexed** ([section 10.6](06-READ-PATH.md)) from the first mark until
  the builds of all the sstables of the gap have committed. A shard that is being built beside a serving one has gaps of
  its own, which are pending for that shard only and not reported. A gap of an epoch that is retired disappears with it.
  The gap that a truncate opens is reported by its size ([section 12](05-BUILDS-LIFECYCLE.md)).

**In the journal** ([section 9.3](05-BUILDS-LIFECYCLE.md) has its form, its records and the rules when it cannot be
written) this section relies on:

| Record | What it says here | Written |
| :--- | :--- | :--- |
| `flush` | the epoch, its sstables (possibly none), the token ranges with a gap for each target (the serving generation, one being built, a shard being built beside a serving one) | synced **before** the flush transaction commits, or still queued when the wait for it ended (flush step 3). One record ends the epoch and makes its sstables pending for the gaps. The epoch is confirmed when the transaction has committed and the sstables are in the tracker |
| `confirmed` | the flush transaction of the epoch has committed and its sstables are live | without a sync of its own: when it is lost, startup finds out from the live sstables |
| `retired` | an epoch that nothing will confirm (a clean memtable; a truncate retires its epochs in its own record), or every boot up to one | the first without a sync of its own; a boot after the placeholders are committed |
| `built` | a pending sstable is indexed for some ranges | after the commit of the shards that hold them |
| `pending` | a gap marked after the `flush` record of its epoch | with the mark |
| `settings` | the kill switch, `pause` | section 8.2 |

Gaps are recorded as token ranges, not as shard numbers, so a split or a merge changes nothing.

**Flush.** `getBlockingFlushTask(Memtable, BooleanSupplier)` runs after the write barrier of the memtable, on a flush
thread the whole node shares, while the sstable writers of the flush work on others, so the index does as little as
possible there; it can ask whether these writers have finished ([section 13](10-PROJECT.md), C50). When the memtable is
switched out, the shards start writing their indexing buffers on the indexer threads. Then, for epoch E:

1. wait until no queue holds an entry of an epoch up to E, refresh entries that belong to a write included;
2. ask the index's **commit executor** (`commit_threads`) to commit every shard that applied entries since its last
   commit, in parallel per data directory. Lucene's commit runs and syncs on its caller, so it must not be the flush
   thread: one stuck disk would stop the flushes of every table;
3. the flush thread waits for the index at most `flush_wait_timeout` (default 30 s) **in total**: 5 seconds are kept for
   the record of step 4, the rest is for steps 1 and 2. This memtable, and those flushed after it, give their memory
   back only when this flush ends, and a write parked for memtable space would time out and be hinted. So:
   - the wait for steps 1 and 2 also ends when writes of any table have been parked for memtable space for 500 ms
     without interruption **and the sstable writers of this flush have finished**. Before that the end of the wait would
     free nothing: a short park is the normal back-pressure of Cassandra;
   - the wait for the record ends too: once a write is parked, whenever that happens, the record has at most 1 second
     more, and none once one copy of the journal has synced it;
   - commit log replay, in which no client waits, ends neither wait.

   **When the wait for steps 1 and 2 ends, the shards that are behind are left out**: the record of step 4 lists them,
   and what they have queued for E stays queued (*Gaps* above). They are not failed;
4. when the sstables are written, the lifecycle hook writes the `flush` record. Its ranges with a gap are those of the
   shards left out by step 3, of those that have a mark for E (a dropped entry, a shard opened again) and those that are
   not open: failed, paused, disabled or opening;
5. the flush transaction commits, the tracker receives the sstables, E is confirmed once the record is durable.

The times of the two waits together stay within `flush_wait_timeout`; the sstables may take longer to write, and the
record has its 5 seconds all the same. It never has more, also when the shards left more: a stuck journal would
otherwise hold every flush thread of the node, those of the tables without an index too, for the whole time. A record that the flush did not wait for stays queued, and E ends once it is
durable. A hook that fails, or that came before the index listened to the table, leaves a flush without a record: it is
written when the tracker has received the sstables, with a gap for every shard. A memtable dropped by a truncate has its
epoch retired once the shards are empty.

**Builds of the gaps.** A node builds what its shards dropped while it runs:

- **What is refused**: the slice of the shard, from before the first dropped write is lost until its rows are visible
  again. The index stays built and answers for the other slices; `SlicesBeingHealed` counts the refused ones, and
  `json_index_status` has the reason. A read that waits for the writes before it (`"refresh": "wait_for"`) fails only
  when it needs a refused slice.
- **What is built**: the sstables of the flushes of the gaps, for the slice of the shard alone, as those that the table
  receives ([section 9.1](05-BUILDS-LIFECYCLE.md)). They have the deletions too, and the version rules (section 6.2)
  keep what the shard got since. The index looks once a second while something is left, and gives an sstable to the
  builds once the pressure of the shard is under 50%, or under `admission_high_mark` less 10 points when that is lower,
  from which a build waits. A table has one build at a time, so a slice has one too. It takes from the limit of the
  compactions as the others.
- **What the table no longer has**: an sstable that waits for its build can be compacted meanwhile, and the build still
  reads it. The compaction may have purged a deletion that hides older values from the build but no longer from the
  table. So the row of each key that such an sstable has is read from the table instead, as for a refresh entry: one
  base read per key of the sstables that left each time that they are built, whatever is compacted meanwhile, in the
  lane of the builds. The same holds for a key found in several sstables, one of them read by a compaction that already
  ran, when the scan finds a deletion that may be purged.
- **A shard that comes back under pressure during its build** holds that build, the only one of the table, and one of
  `build_threads`. When its scan could queue no row for 30 seconds and another build of the table or of the node waits,
  or a scan of the same build whose shard is not under pressure, the scan ends, and the next build of the table goes on
  from the row that the shard did not take. The `built` record comes after the last row, so a crash builds the sstables
  from their start. The same holds for the sstables of a stream or an import, which go on counting for `build_threads` ×
  `build_window_bytes`: over it the whole table is built instead ([section 9.1](05-BUILDS-LIFECYCLE.md)). **A build of
  a whole slice does not give way**: `nodetool rebuild_index` and the build of an empty shard hold the other builds of
  the table, and their threads, for as long as the pressure lasts.
- **When the slice is served again**: once the shard has no gap for an epoch that has not ended and nothing is pending
  for a gap in the slice. This is decided with the lock of the queue held, under which a write is dropped and its gap is
  marked in one step: a write dropped meanwhile keeps the slice refused, and its sstable is built after its flush.
- **Under a load that stays too high** the shard drops writes of each memtable, and its slice stays refused. The flushes
  asked for do not grow with the load, as there is one per `gap_flush_min_interval` at most.
- **What it does not end**: a shard that has failed; an sstable that a compaction replaced before its build, when it was
  over `build_window_bytes` or over the total of those that are kept; a failed flush; a build stopped with
  `nodetool stop`. The cures are in [section 21](09-OPERATIONS.md).
- **`nodetool rebuild_index`** builds the whole table, whose flush ends the gaps, and empties the shards only when they
  miss what no build finds. It fails as soon as a shard drops a write of a memtable that it does not flush; the node
  then builds those rows as above.
- A truncate ends the builds, and nothing is given to them until the shards are empty.

The reason of a refused slice tells how many writes the shard dropped for other writes of the same memtable that it
misses. That includes a healthy shard whose refresh entry of E waits for a stalled directory. Commit log replay is known
by the options of the replayed writes: it runs from the first of them until another write reaches a table with an index,
and meanwhile a parked write does not end the wait of a flush.

- **A task that fails** gives a gap for E to every shard that is not done, and fails every shard when it does not know
  E yet, as nothing else covers their writes of the memtable. It may hand the failure to `JVMStabilityInspector`, and
  so may a commit that fails, once its shard has failed: the task waits for the commits only by polling, until its
  deadline, and the disk failure policies stop the transports or the process, they never flush.

- **The index task never throws, and the hook never fails the flush.**
- **It does not hold the flush threads for a stuck disk.**
  - A shard that needs more time to apply what it holds than the flush can wait is left out at once, without a wait:
    what it holds stays queued. The estimate is that of the first term of the pressure, for one indexer thread, taken
    when the flush starts.
  - A shard that a flush left out is not waited for by the next ones until a commit that started since then leaves
    nothing it had applied uncommitted **and** the shard is back under 100%. So a table that stays slow does not hold a
    flush thread again at each of its flushes. Nor is any shard of a stalled directory
    (section 6.3), whatever the table: it gets its gap at once. The end of the wait asks for that commit, which runs
    after the commit that may be running, so one slow commit is left out by few flushes. A commit that has nothing to
    write is no progress of its directory. A flush that is already waiting stops waiting for the shards of a directory
    when it stalls. Their commits stay submitted.
  - At most `memtable_flush_writers − 1` flush threads (at least one) wait for JSON indexes for the whole time. Any
    other waits a third of `flush_wait_timeout`, the work a queue may hold, plus 10 seconds for the commits: 20 seconds
    with the default, and never more than step 3 allows. Then it leaves out the unfinished shards. Tables that flush
    together on healthy disks, with a pressure below `admission_high_mark`, thus leave out none.
  - With the defaults (`flush_wait_timeout` 30 seconds, of which the record keeps 5): one data directory gives 2 flush
    writers, one of which waits for the shards up to 25 seconds and the other up to 20; several data directories give
    1 writer, which waits up to 25 seconds, with the startup warning. The short wait is shorter than the long one only
    above a `flush_wait_timeout` of 22.5 seconds: at its least value, 15 seconds, both are 10 seconds. Either way a
    flush thread waits for the index at most `flush_wait_timeout`, the record included.
  - **Limit: with one flush writer the flushes of the other tables, those without an index too, can wait up to
    `flush_wait_timeout` (30 seconds) behind a slow table**: 25 seconds for its shards and 5 for the record. It happens
    once: the flushes after it leave the slow shard out at once, until it has recovered. That holds for a shard with too
    much queued and for one with slow commits, as a flush counts what the last commit of the shard took. So a single slow
    commit leaves the shard out of one more flush: its sstables stay pending until the commit that this flush asks for,
    and nothing is lost. A write parked for memtable space ends the wait for the shards sooner, 500 ms later, once the
    sstables of the flush are written.
- **What it costs other tables.** Every flush of an indexed table holds its flush thread while the queues drain and the
  shards commit: an estimated 2 to 5 seconds for 8 to 26 shards on 8 commit threads. With `memtable_flush_writers` at
  1, **the default with more than one data directory**, every other table of the node waits behind it, about 10 seconds
  when a disk gets stuck and up to `flush_wait_timeout` when one is slow. Use at least 2: the startup check warns when
  a JSON index exists and the value is 1.
- A commit syncs the files it has not synced yet: the shard's directory remembers what it already synced, where Lucene
  would call `fsync` on every file of every segment again. It writes and syncs a new live-documents file for each
  segment that received deletions. **The directory syncs any file larger than 64 MiB in steps of that size, as it is
  written**, whoever writes it: a refresh, a flush for memory, a merge. **The output of a merge is synced on the merge
  thread**, completely before the merged segment is published. A commit is thus left with the small files of the
  refreshes, and its time does not depend on merges. `setMaxFullFlushMergeWaitMillis(0)` is set: by default Lucene waits
  up to 500 ms for merges in each commit, for each shard.
- **The end of the wait for the `flush` record is not a failure of the journal.** The flush proceeds, the record stays
  queued, the indexes stay queryable, and E is confirmed when the record is durable. Only a journal copy that has not
  synced the record `flush_wait_timeout` after it was queued is dropped from use; the record is then durable with the
  other copy.
- **If the `flush` record cannot be written** on any copy, or no copy has synced it in that time, the journal is
  unavailable and the table's JSON indexes are not queryable until it works again
  ([section 9.3](05-BUILDS-LIFECYCLE.md)). E is not confirmed before that. After a crash in this state the documents
  of E become placeholders, and its sstable is unknown to the journal, so it is built, and the node refuses the
  index queries until then ([section 9.2](05-BUILDS-LIFECYCLE.md)).

**Startup.** The index registers synchronously when the table is opened, before commit log replay; the sstables are
already loaded. A failure there marks the index failed and returns; it never stops the node. **Outside the daemon**
(offline tools, client mode, a table opened without its sstables) the index registers as an inert instance: no
journal, no shard, no writer, no thread, no notification handled ([section 12](05-BUILDS-LIFECYCLE.md)).
[Section 9.3](05-BUILDS-LIFECYCLE.md) lists every step on the journal and the files; the order of those that matter
here:

1. **Choose the journal and start a new file** with the new boot counter, synced before any shard is opened.
2. **Resolve the `flush` records** without `confirmed`. When their sstables are live, or were live, the
   epoch is confirmed and the ranges with a gap are pending. They were live when a later record names them: as inputs of
   a `replace`, in a `drop` or the list of a truncate, or as read by a `built`; a pending entry proves nothing.
   Otherwise the flush never happened: the record is ignored, with the entries that name its sstables, and the epoch
   stays open. A gap of the earlier boot needs no other form: its epochs either have a `flush` record or are replayed.
3. **Open the shards** at their last commit. One with no attempts left stays failed, for the operator, whether its files
   are corrupt or not. Of the others, one that cannot be opened, or that is marked failed with corrupt files, is
   discarded and replaced by an empty one, to be built; one marked failed without corruption is opened at its last
   commit.
4. **Placeholders.** In each shard find the documents whose epoch belongs to an earlier boot and is still open (a
   points query on `_epoch`), replace each by a placeholder, and commit. When **every** shard has committed or was
   discarded, write `retired` for the earlier boots: from here no document carries an open epoch of an earlier boot.
5. Compare the live sstables with the known ones: what differs is pending.
6. Accept writes. Commit log replay goes through the indexer as ordinary writes, in epochs of the new boot.
7. In the background: the builds of what is pending, and refresh entries for the placeholders that are left.

- **The boot counter is never used twice**: a reused one would put new documents under epochs that have already ended.
  It is one more than the highest found in the journal, in the commits of all the shards and in the vector store
  manifests, whether the journal is lost or not. When step 1 cannot write it, the index is disabled for the table until
  the next start; the node starts, and the next start finds the sstables it does not know.
- A crash during startup is safe at each step: the epochs not retired are examined again, and placeholders have epoch
  0.
- **A discarded shard is built from nothing**, never reopened, so it cannot bring back a retired epoch.
- When the index is disabled no shard is opened, no epoch is retired, and `enable` runs steps 3 to 5 first.
- When the journal is lost, step 4 creates no placeholder: a checked build compares every range with the base table
  instead ([section 9.3](05-BUILDS-LIFECYCLE.md)), which corrects those documents as well; the ranges are not indexed
  meanwhile.

**Placeholders.** A document of an open epoch may describe a write the base table lost (a crash during a flush,
periodic commit log sync, `durable_writes = false`). The index cannot tell, and must not keep it as a winner: it could
reject older data that is live in the base table. A placeholder makes the key a candidate of every filter query, and
it is durable.

| Field | Value |
| :--- | :--- |
| `_pk`, `_token` | as before |
| `_recheck`, `_reindex` | set |
| `_ver` | **kept**, except after a tie (rule 5), after a failed refresh read or a refresh of a scan entry that found no space (section 6.3), or for a key that had no document: when replay delivers the same version, the write was not lost and the document is simply indexed again (rule 6). After a crash only the writes really lost need a base read |
| `_ldt`, `_pb` | `Long.MAX_VALUE`: live for the expiration filter and for segment-level skips, never purged |
| `_epoch` | 0 |
| `_vord:*`, `_vvh:*` | kept, so that an unchanged vector is not inserted again ([section 14.2](07-SEARCH.md)). For a key that had no document: `_vord` is −1, "no vector". For a document that predates the vector index: taken from the backfill file, as [section 4.2](02-DOCUMENT-MODEL.md) says |

- The cost of startup step 4 is linear in the placeholders: about the writes of one or two memtables. A shard with
  more than `max_startup_placeholders` (default 5 million, about a minute of work) is failed and rebuilt instead.
- **A background task has their rows read again** (section 6.3 creates some too): it goes through the placeholders of
  each shard once the commit log has been replayed, then a minute after the end of each round, and enqueues refresh
  entries at the pace of the indexer. When a round has read every row and leaves more than half of the placeholders, the
  wait doubles, up to an hour. A shard with too much to do ends the round; the next one, after a minute, goes on from
  there. So does a shard that applies nothing, as on a stuck disk, with a wait that doubles.
- **How long a placeholder lives**: until the next write of its key, the replay of its write, the emptying of its shard,
  or its background read, whichever is first. `nodetool rebuild_index` starts that read at once in every shard, whatever
  it has to do, and ends after it, or fails when a shard takes or applies nothing for minutes. A shard that is not
  overloaded has each row read once within the first round. After it stay only the placeholders whose read keeps failing, tried again at least once an hour, and those of a
  deletion that the table may purge (rule 7 of section 6.2), until a compaction has purged it. Meanwhile, filters and
  sorts check the row; a count that reads no row counts the placeholder.
- **They do not count toward `max_rejected_candidates`; they have a bound per request.** Each shard keeps their counts
  in memory for 256 equal token slices. When the ranges of a request hold more than `max_recheck_rows` (default 1,000;
  what else a sort counts in it is in [section 10.4](06-READ-PATH.md)), the replica reports the slices with the
  most as **not indexed** until the rest fits, on both read paths, so that another replica serves them
  ([section 10.6](06-READ-PATH.md)).
- Vector and BM25 search cannot return a placeholder's row at its right rank ([section 3.2](01-ARCHITECTURE.md)).

**Crash points.** Every row is a fault-injection test: after the restart the index must agree with the base table.

| Crash | State found | Outcome |
| :--- | :--- | :--- |
| Before the commit log append, or before the entry is enqueued | nothing indexed | replay decides |
| After an entry is dropped, before the flush of its epoch | the gap was in memory only; the epoch is open | replay delivers the write again; the documents of the epoch are placeholders |
| During the flush wait, or between two shard commits | epoch open | committed documents of the epoch become placeholders; replay restores those whose write survived |
| After the shard commits, before the `flush` record | the same | the same |
| After the `flush` record, before the flush transaction commits | record without live sstables | record ignored, epoch open: the same |
| After the transaction commits, before `confirmed` is durable | record with live sstables | confirmed at step 2; pending for the ranges with a gap |
| As above, and the sstable was already compacted | a later record names it (step 2) | confirmed; the ranges with a gap stay pending |
| The flush of epoch E fails, E+1 is flushed and confirmed, then a crash | E open below the highest ended epoch | documents of E become placeholders, those of E+1 are kept, E is replayed |
| A refresh entry enqueued in epoch 5 reads a write W of epoch 6; 5 is confirmed; W is lost with the unsynced commit log | the document is stamped 6, which is open | placeholder; the refresh reads the older row that survived |
| A shard fails in epoch 7 and is reopened at its commit of epoch 6; 7 is flushed, then a crash | the `flush` record of 7 lists the shard | its sstable is pending for the shard, the range not indexed until built |
| The same, crash before 7 is flushed | epoch 7 open | replay delivers all of 7 to the shard |
| The commit of a shard fails during the flush of E, the shard is opened again before the hook of E, E is confirmed, then a crash | the `flush` record of E lists the shard: it was opening, or marked for E | its sstable is pending for the shard |
| Between the steps of opening a closed shard | *opening* was in memory only | the records written meanwhile list the shard; the epochs without a record are replayed |
| Between the steps of `enable` | the journal still says disabled | the node starts disabled, and every flush record lists every range. `enable` is given again |
| `enable` while a flush is between its index task and its hook, then a crash | the `flush` record lists every shard, not open or marked | pending for all shards |
| The journal was unavailable during a flush, or no copy had synced the `flush` record, still queued, when the flush went on | the sstable is live and unknown, the epoch open | documents of the epoch become placeholders; the sstable is pending, and the node refuses the index queries until it is built |
| A shard being built beside a serving one had a gap | the record names the shard being built as the target | pending for that shard only; the serving range is not affected |
| A shard with a gap was split or merged | the ranges of the gap are in the record; before that, both halves, or the merged shard, inherit the marks | pending for the same tokens |
| A flush failed while a shard had a gap for its epoch | the epoch is open, the gap was in memory | the gap is gone, replay delivers the epoch |
| A truncate ran while a shard was failed or paused, or the index disabled | `truncate applied` replaces each shard that was not open by an empty one ([section 12](05-BUILDS-LIFECYCLE.md)) | no truncated document comes back |
| During startup, before `retired` is durable | some shards have placeholders, some not | steps 2 to 4 run again for the same boots, with a higher counter |
| During replay | documents of the new boot in open epochs | placeholders at the next start, and replay again |
| While placeholders are being refreshed | placeholders not refreshed yet are durable | the background task continues |
| During the build of a pending sstable, or between its commit and `built` | still pending | built again; it is idempotent |
| A pending sstable was compacted away, a deletion in it purged with the rows it shadowed, and the crash released it | the base table has no trace of the key; the index still holds the shadowed row | the ranges get a **checked** build, which also visits the documents of the index ([section 9.3](05-BUILDS-LIFECYCLE.md)): the row is refreshed and deleted |
| Unsynced commit log tail, `durable_writes = false` | documents ahead of the base table | placeholders: the epoch was open |
| A tombstone of an open epoch is lost by the base table | the index had not purged what it replaced (section 7) | placeholder; the refresh reads the older row |
| While disabled, or between `enable` and the next flush | flush records list every range | pending for all shards; the open epoch is replayed |

A restart after a crash with only a few ended epochs, a truncated memtable or a failed flush leaves nothing behind:
every epoch of the earlier boot is retired at startup step 4, so tombstones stay purgeable and the next restart starts
clean.

### 6.6 Failures

| Failure | Behaviour |
| :--- | :--- |
| Invalid JSON, a document over a limit | rejected by `Index.validate` on the coordinator. A document that reaches the indexer anyway is indexed as [section 4.5](02-DOCUMENT-MODEL.md) says (invalid JSON: system fields only, no `_doc`) |
| The document of a row cannot be made (an unexpected exception, not an `Error`), or Lucene rejects it without closing the writer | a **rejected document** is indexed for the key: the system fields, with its own version and epoch, and `_recheck` (and `_vord` −1 when a vector index exists). It is not a placeholder: no `_reindex`, no refresh, not counted with them. The ordinary rules apply to the next write |
| The indexers or a commit are **slow** | nothing fails: coordinators refuse client writes when a majority of the local replicas is slow, a write without room or over the ceiling of its shard leaves a gap, and a flush leaves out the shard that it cannot wait for (sections 6.3, 6.5) |
| Tragic `IndexWriter` event, a failed commit or merge, corruption found by a search, a thread without progress for `shard_stall_timeout`, the document limit of a shard | the **shard** is failed |
| Low disk space | below |
| I/O error on the index files | the shard is failed; a real disk error also goes to the disk failure policy. A checksum or format error in an index file does not |
| Damaged key or version files | Lucene checks the full checksum of the terms and doc values files only in a merge and in `verify`; when a segment is opened it checks their headers and footers (the filter file of `_pk` is checked whole). Until the check, a damaged block of `_pk` can hide a key, and its update becomes a duplicate document; a damaged `_ver` can make the index skip a write. After a restart the key and version files of every segment of the last commit are verified in the background, rate-limited like merges; a mismatch fails the shard as corrupt, and it is rebuilt. The segments written since the start are checked by their merges. The window is the time from the damage to that check |
| The journal cannot be written | the indexes of the table are not queryable; the base table is not affected ([section 9.3](05-BUILDS-LIFECYCLE.md)) |

- **A failed shard** is a mark in memory and in the journal; its writer is closed asynchronously (closing waits for
  the commit lock a stuck sync may hold). Entries for it are dropped, which marks a gap. The other shards keep
  indexing **and serving**: the node reports the failed shard's token range as not indexed
  ([section 10.6](06-READ-PATH.md)).
- **Repair without a rebuild.** A failure without corruption (a stall, a full disk, a tragic event on the writer)
  reopens the shard at its last commit with a gap for every open epoch (section 6.5), and asks for a flush. Reopening
  starts when the old writer is closed, which releases its lock: a stuck sync delays it, and the delay is not an
  attempt. The sstables flushed since that commit, and the one of the current memtable, are then built for the shard:
  minutes.
- **Rebuild.** Otherwise (corruption, a lost disk; the vectors of the slice then go into the stores of the directory
  that receives the shard) the shard is rebuilt alone: a new empty shard for the slice, live writes routed to it, a
  scan of the slice's token range ([section 9.1](05-BUILDS-LIFECYCLE.md)). Sstables are scanned by range, so the scan
  reads one shard's share of the data. Several build threads scan **token sub-ranges**, never the same range by key
  hash, which would read it once per thread; the idle indexer threads apply the entries. With 8 idle
  threads 64 GiB of shard take 11 to 23 minutes for documents of 20 paths, about half an hour for 200 paths, and never
  less than 11 minutes at 400 MiB/s; the largest shard, 2.5 targets, takes 2.5 times as long
  ([sections 9.1](05-BUILDS-LIFECYCLE.md), [18.1](08-SCALABILITY.md)).
- A shard that fails again for the same reason backs off (`shard_rebuild_backoff`); after `shard_rebuild_max_attempts`
  it stays **failed, needs operator**. The empty shard that replaces a failed one takes its count ([section
  9.3](05-BUILDS-LIFECYCLE.md)).
- **After a restart** a failed shard whose attempts are exhausted stays failed, whether its files are corrupt or not; of
  the others, one with corrupt files is replaced by an empty one and one without is opened at its last commit ([section
  9.3](05-BUILDS-LIFECYCLE.md)). "Paused" (below) is not recorded: free space is tested again.
- A per-table metric counts `_recheck`, `_trunc`, `_reindex` and `_late` documents and rejected documents.

**Low disk space** in a data directory. `min_free_space` is a margin: 5% of the disk but at most 100 GiB, and never less
than one `max_segment_size` per merge thread. The base table's own guardrails
(`data_disk_usage_percentage_warn_threshold`, `data_disk_usage_percentage_fail_threshold`) are independent and refuse
client writes when the operator sets them; the index never refuses a write for lack of space.

1. Below twice the margin: builds, splits, relocations and compactions of vector graphs pause. Merges go on: they give
   space back.
2. Below the margin: the shards of the directory are **paused**. Merges that do not fit stop, entries are dropped with
   a gap, the ranges are reported not indexed, an alert is raised. The base table accepts writes.
3. When free space is back above twice the margin the shards are opened again, as after a failure without corruption.

For a disk that is already full, see the procedure of section 8.2.

### 6.7 Cost and resources

On the write thread: a pressure test on the coordinator; a reservation, at most one copy of the value, an enqueue on
each replica. The indexer threads must keep up, or coordinators refuse client writes and gaps open, so the cost that
matters is **sustained throughput**.

**Goal**, for the reference document (1 KB, 20 paths): the sustained write throughput of an indexed table is at least
**one fifth** of the same table without the index, with refreshes and merges on. It is a gate of phase 1. For wide
documents the ratio is measured and published, not promised: a 4 KB document of 200 values is the second reference.

- **The baseline** is the highest rate the table without the index holds for an hour with compaction keeping up, not
  the rate of a burst.
- **What the default allows.** With `indexer_threads` at half of the cores, the estimates below give 0.07 to 0.42 of a
  base table limited only by the CPU of its writes, 0.17 at the middle values, before merges and `build_share`. The CPU
  of compaction lowers the baseline and raises the ratio. Indexer threads take a core only when there is work.
- The gate records the ratio at the default and at the best value of `indexer_threads`; the measurement confirms the
  default or changes it.

Estimates per document, to be measured:

| Work | Cost |
| :--- | :--- |
| Parse 1 KB | 3–10 µs |
| Per indexed value | 0.3–1 µs |
| Lookup | a map probe; one bloom probe per segment (up to about 75), about 0.1 µs each; about one term seek and one doc-value read for an existing key |
| Delete of the replaced document | at the next refresh, one ceiling seek per segment, without the bloom filter: about 0.4–0.5 µs per segment for each update of a present key (section 6.3) |
| Whole write entry, 1 KB and 20 paths | 60–150 µs of indexer time, against 20–50 µs for the base write: 2 to 8 times the CPU of the base write in total |
| Whole write entry, 4 KB and 200 values | 0.3–0.5 ms: 7 to 26 times in total |
| Refresh entry | the same, plus a base read through every overlapping sstable: 0.1–0.5 ms from the page cache, several disk reads otherwise |
| Merges, in the background | bytes written by merges per byte flushed, estimated, to be measured: 2.0–3.8 for inserts, 2.5–4.2 with half updates, 3.0–5.3 for uniform updates at a constant size, 3.1–5.0 with a third deletes, 5.7–9.3 with half updates and half deletes, purge included; the higher figures with flushes of 2 MiB |

- **A value that is not indexed** ([section 5.1](03-CQL.md)) costs its parsing only. Documents of 1.3 KB with 100 numbers
  and strings, 90 of them excluded, took 35 µs instead of 212 µs each to parse, build and write in a shard, and 207
  bytes of index instead of 1,554 (measured, one thread, no Cassandra write).
- **A value path** ([section 5.1](03-CQL.md)) costs the member terms of its object. To parse, build and write the
  reference documents in a shard, with and without one of their objects as a value path (measured: CPU time of one
  thread, medians of 41 pairs of runs, one segment of 40,000 or 10,000 documents, no merges and no Cassandra write, on a
  machine that ran other work, so the times are high and vary by a third; the bytes are exact):

  | Document, value path | Without | With |
  | :--- | :--- | :--- |
  | 1 KB, 20 paths; `customer`, 5 members | 132 µs, 1,168 bytes | 138 µs, 1,222 bytes |
  | 4 KB, 200 paths; `a`, 20 members | 476 µs, 4,333 bytes | 551 µs, 4,503 bytes |

  So 9 to 11 bytes per member, and about 4 µs in the wide document. The 6 µs of the small one are within the noise.
- 20,000 documents per second per node of the second reference need 6 to 10 indexer threads.
- **Ceiling per shard**: one thread applies about 7,000 to 16,000 reference documents per second, or 2,000 to 3,000
  wide ones; two threads twice that. A token range that receives more is refused by its coordinators, whatever the
  node has left.
- Changed vectors are bounded separately, by graph construction ([section 14.2](07-SEARCH.md)).

**A scaled first run on a shared machine**, not the one-hour run of 100 million documents, which is still owed (row
2.22 of the [plan](IMPLEMENTATION-PLAN.md)). One node, 4 GB of heap, the shipped `cassandra.yaml` with
`storage_compatibility_mode: NONE` and `allow_create`, on 10 of the 16 hardware threads of a Ryzen 7 7735HS (5 cores),
the client of 64 threads on the other 6; one NVMe disk; JDK 21. New keys only, one sort path, 10 minutes after one
minute of load on a cold JVM. Other processes used up to 5 hardware threads during some runs. Means of two runs, one
for SAI, which has one indexed text column of 65,536 values:

| Saturated writes | 1 KB, no index | 1 KB, SAI | 1 KB, JSON index | 4 KB, no index | 4 KB, SAI | 4 KB, JSON index |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Writes per second | 73,300 | 64,400 | 20,800 | 33,200 | 28,600 | 5,500 |
| Ratio to the table without the index | | 0.88 | **0.28** | | 0.86 | **0.17** |
| Latency p50 / p99 of the accepted writes, ms | 0.65 / 3.9 | 0.65 / 4.6 | 0.99 / 6.8 | 0.60 / 4.5 | 0.62 / 5.1 | 1.9 / 16.5 |
| CPU of the node per write, µs | 98 | 145 | 453 | 137 | 165 | 1,590 |
| Attempts refused as overloaded | 0 | 0 | 7% | 0 | 0 | 29% |
| Entries dropped, by run | | | **75,724; 65,046** | | | **44,892; 0** |
| Refreshes p50 / p99 / longest, s | | | 0.56 / 1.8 / 3.3 | | | 0.41 / 1.4 / 2.4 |
| Commit of a shard at a flush p50 / longest, s | | | 1.2 / 3.4 | | | 1.0 / 4.1 |
| Age of the oldest write not visible, median / longest, s | | | 8.7 / 14.7 | | | 7.2 / 12.8 |
| Bytes per document at the end: sstables; index | 710 | 690 | 640; 800 | 3,150 | 2,910 | 2,940; 4,050 |
| Bytes written by merges per byte of document | | | 0.75 | | | 0.86 |

| Fixed rate, half of the saturated one | 1 KB, no index | 1 KB, JSON index | 4 KB, no index | 4 KB, JSON index |
| :--- | :--- | :--- | :--- | :--- |
| Writes per second | 10,391 | 10,391 | 2,750 | 2,750 |
| Latency p50 / p99, ms | 0.16 / 0.24 | 0.21 / 2.4 | 0.19 / 0.30 | 0.29 / 4.3 |
| Longest, of each run, ms | 233; 39 | 497; 590 | 543; 241 | 817; 512 |
| CPU of the node per write, µs | 80 | 393 | 153 | 1,300 |
| Refused; dropped | 0 | 0; 0 | 0 | 0; 0 |
| Age of the oldest write not visible, median / longest, s | | 1.1 / 2.2 | | 1.1 / 2.3 |
| Index bytes per document; merge bytes per byte of document | | 690; 1.7 | | 4,380; 2.0 |

| `indexer_threads`, saturated, 1 KB | 2 | 5 (default) | 10 |
| :--- | :--- | :--- | :--- |
| Writes per second | 18,900 | 20,800 | 20,100 |
| The same, first and last 100 seconds | 20,300; 17,700 | 22,500; 19,200 | 24,900; 10,600 |
| CPU of the node per write, µs | 338 | 453 | 459 |
| Largest merge backlog, GB | 0.6 | 3.6 | 6.6 |

- **The goal of one fifth is met for 1 KB in this run, and no throughput is lower by an order of magnitude**: 3.5 times
  lower for 1 KB, 6 times for 4 KB. The CPU per write of the 4 KB document is: 8.5 times at the fixed rate, 11.6 times
  at saturation. So is, in proportion, the p99 at the fixed rate, 10 and 14 times, which stays under 5 ms.
- **10 minutes are not a steady state.** The backlog of the merges grew to several gigabytes in all 10-minute saturated
  runs with 5 or 10 threads. In those with 10, and in one of 4 KB, the pressure reached 100% and the rate of the last
  100 seconds fell to 10,600 and 4,000. In a longer run the merges decide the rate. The compactions of the tables
  without the index were behind too: the 4 KB one ended at 24,300 writes per second.
- **Where the time goes**, from a profile of two minutes of each document, in samples of Java code: 52% and 58% in the
  indexer threads, 21% and 24% in the 2 merge threads, which are always busy. Of the indexer threads, 24 and 20 points
  are Lucene writing out a segment when its buffer is full, inside the batch of an indexer thread, and 16 and 24 are
  adding the documents to the buffer; parsing and describing the 4 KB document is 9.
- **More indexer threads do not help, the merges do not follow**: two threads give 90% of the rate of the default with
  three quarters of its CPU. This run confirms no default: the one of `merge_threads` counts as much.
- **Entries were dropped in 9 of the 10 saturated runs of the index**, the shorter ones of the profile included, and the
  index then refused its queries. Two batches slow in a row, such as those in which Lucene writes out a segment, doubled
  the estimated time of an entry then: a shard held at `admission_high_mark` (60%) passed 100% with no new write, and
  dropped a write that its coordinator had admitted. Such a write is queued since, whatever the estimate (section 6.3).
  Three saturated runs of 10 minutes were repeated: the two of 1 KB dropped nothing, although the pressure reached 118%
  in one, and the index counted every write accepted.
- **A slow commit no longer makes the index fail.** The first repeated run of 4 KB dropped 18,882 entries. A commit
  syncs the files of the shard on the disk that the compactions use too; flushes waited 7 to 8 s, the longest 25 s,
  which is all they may, and each dropped then what the shards held. Since then a flush that stops waiting leaves the
  entries queued (section 6.5). Three runs from a cold JVM, each with an exact count:

  | 4 KB, saturated | Writes per second | Accepted | Highest pressure | Flush waits, median / p90 / longest | Flushes that gave up | Dropped |
  | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
  | 10 minutes | 4,996 | 3,277,066 | 95% | 6.6 / 7.8 / 10.3 s | 0 | 0 |
  | 10 minutes | 4,729 | 3,125,764 | 114% | 7.4 / 8.8 / 14.5 s | 0 | 0 |
  | 2 minutes, every commit held for 35 s once | 4,491 | 645,718 | 70% | 7.6 / 25.0 / 25.0 s | 1 | 0 |

  Only the held run has a flush that gave up; with the rule of before, the same hold dropped 18,677 entries and the
  index failed.

**Merge throughput is what bounds sustained ingest.** Index bytes written per second ≈ ingest bytes × the bytes that
merges write per byte flushed, estimated at 2 to 4 for inserts, 3 to 5.5 for uniform updates and up to 9 with half
updates and half deletes, the higher figures with small flushes (to be measured, with the CPU of merges). At 20,000
documents per second and 2.2 KB of index each that is 90 to 170 MB/s for inserts, 130 to 230 MB/s for uniform updates
and up to 400 MB/s for the mix. The merge rate limit is the index's own, not the compaction throughput; its default is
derived per data directory from the storage type, with a guaranteed share for live merges and the rest for builds,
splits and rebuilds ([section 20](09-OPERATIONS.md)). With one NVMe directory the defaults (400 MiB/s,
`merge_live_share` 60%) give live merges about 250 MB/s during a build: by these estimates enough for inserts, at the
limit for updates, and short for a mix of updates and deletes; more directories, a higher limit, or a higher
`deletes_percent_allowed` (5 to 50), which trades disk for merge work, raise it.

When live merges fall behind, segments accumulate. Above the effective backlog limit of a shard (section 6.3; at most
`max_merge_backlog_segments`, default 100) no merge that is not live starts in its data directory, except those of
shards above the limit, which reduce their backlog too, so its live merges get the whole rate once the running ones
have ended, and builds into the shard wait; above 1.5 times that, the backlog
counts as full pressure and closes admission; above 3 times, the shard takes no entry until it is under 1.5 times
again. The backlog counts the small segments beyond what the merge policy allows for their bytes (section 6.3), so a
fully merged shard has none. Outside the backlog a shard holds its large segments and the small ones that the merge
policy allows for their bytes: up to about 51 in a shard of 64 GiB with flushes of 2 MiB and 35 to 44 with flushes of
16 MiB, of which 9 to 15 large; 25 to 33 in a small shard of 1 to 8 GiB. At 2.5 times its target a shard holds 54 to
76 segments with 5 GiB segments, up to 42 of them small, more with flushes below 2 MiB; with 1 GiB segments, up to
about 235. These figures are estimates, to be measured in phase 1.

**The effective limit of some nodes**, with every serving shard at 3 times its limit (estimates: 25 maps per segment,
0.5 to 1 MB of reader state per segment with 200 paths and 0.1 MB with 20; outside the backlog, 51 segments in a shard
of 64 GiB and 25 in a small shard, as above with flushes of 2 MiB; where flushes of 16 MiB, 35 per shard of 64 GiB,
change the result, it is given too):

| Node | Effective limit | The node then holds |
| :--- | :--- | :--- |
| 31 GB heap, 30 shards of 200 paths, 1,048,575 maps | 27 to 71, from the heap | 3.9 GB of reader state; with the budgets, the memtables and Cassandra's requests about 22 of the 31 GB. 99,000 to 198,000 maps |
| The same node during a generation build, 1 MB per segment: 30 shards serve, 30 do not yet | would be 17 at the start and 7 once the new shards have their large segments: **does not fit**, so the build is refused when it is asked for (21 and 15 with flushes of 16 MiB); 40 to 50 with 0.5 MB | 3.9 GB of reader state |
| 31 GB heap, 124 shards of 20 paths, 1,048,575 maps | 73, from the maps | 837,000 maps, 3.3 GB of reader state |
| 31 GB heap, 32 tables of 8 small shards, 20 paths, 1,048,575 maps | 35 (32 with 33 small segments per shard), from the maps | 832,000 maps, 3.3 GB |
| 4 GB heap, 16 small shards of 20 paths, 65,530 maps (the default of Linux) | 35, from the maps | 52,000 maps, 0.2 GB |
| 31 GB heap, 30 shards of 200 paths, 65,530 maps | 10: **does not fit**, room for 25 shards (with flushes of 16 MiB it fits, at 11) | 60,750 maps, above the budget of 52,400 |
| 31 GB heap, 32 tables of 8 small shards, 200 paths | 10: **does not fit**, room for 72 to 144 shards: the 10th to the 19th table is refused | a node that already has the 256: 7 to 14 GB of reader state |

- The reader state per segment is an estimate, 0.5 to 1 MB with 200 paths, and decides the rows limited by the heap; it
  is one of the measurements of phase 1.
- What is already queued when a shard becomes full adds about 2 segments to it. The reserve for the sstables covers
  their maps.
- **The floor of 10** is a margin over the lag of the merges of the lowest tiers: a shard whose merges keep up has a
  backlog of 0 to 2 between lookups, and a lower limit would close admission on that lag. It does not depend on the
  small segments that a fully merged shard holds, which grow as its flushes get smaller: the budgets count those apart.
- **A generation build that does not fit is refused** when it is asked for, as in the second row with 1 MB of reader
  state per segment, with the error of section 6.3. The operator gives the node a larger heap, uses fewer dedicated
  paths, or makes room by moving indexed tables or token ranges to other nodes, and then asks for the build again.
- **A node that does not fit at the floor is not protected.** Its shards are opened and the metric and the startup
  warning report it, but when all of them fall behind it can pass its budgets, as in the last two rows, until `mmap`
  fails or the heap is exhausted. The operator raises `vm.max_map_count` to 1,048,575, gives it a larger heap, or keeps
  fewer indexed tables on it.

To measure from phase 1, on every memtable type: the goal above for both reference documents; CPU and allocation per
write for 10, 100 and 1000 values; saturation throughput over an hour with refresh and merges on, and the **recovery
after it**: the time until no gap is left once the load falls to 80% of the sustained rate, with admission open during a
gap (section 6.5); the same with one replica slowed for ten minutes, which must create no hint; queue delay; refresh
time; commit time per shard at flush; segments per shard; merge bytes per ingested byte; lookup cost with a cold page
cache; bytes of index per document; heap of searchers and, with vectors, of visited sets.

**Heap.** The data is read through memory mapping. What the index keeps on heap, for a dense node (31 GB heap, 600
million documents, 30 shards):

| On heap | Size | Example |
| :--- | :--- | :--- |
| Budgets: indexer queues, Lucene indexing buffers, version maps, search and aggregation space, vector budgets when a vector index exists | settings; [section 20](09-OPERATIONS.md) has the one table with their sum, without and with vectors | |
| Memtables (not the index's) | a quarter of the heap by default | 7.8 GB |
| Live-document bitsets | 2 bits per document per open reader generation, cloned when a segment receives a deletion after a refresh (a 5 GiB segment: about 0.6 MB per clone, at most one per segment per refresh). **Grows with the index**: the accepted exception. With vectors, also the live set of the vector stores, one bit per stored vector, or up to two when vectors share graph nodes: 20 to 40 MB for 125 million. The merge policy also keeps the positions of the tombstones of every segment with deletes, up to 1 bit per document: 125 MB per billion documents on the node. Metric: `LiveDocsBytes`, which counts all three | 0.2–0.9 GB |
| Parsed trees and descriptions of the indexer threads | at most `parse_space` (section 6.3), 2.9% of the heap, or one document that is larger: 459 MB with the limits at their maximum, 572 MB with references of 8 bytes | at most 1.0 GB |
| Parsed trees of validation on the coordinator | the same for its own space, without descriptions; the largest tree is 146 MB, 166 MB with references of 8 bytes | at most 1.0 GB |
| Reader state | per segment and field: 0.5–1 MB per segment with 200 dedicated paths, about a tenth of that with 20; about 50 MB per shard with 200; doubled during a generation build. The example is for 200 | 1.5–3 GB |
| Vector stores, searchers and visited sets included | [section 14.2](07-SEARCH.md) | |
| Per query | candidates of one page; node-wide budgets for search merges, aggregations and vector filters | inside the budgets |

A startup check adds these up with the memtables and compares the sum with the heap, as [section 20](09-OPERATIONS.md)
says. **Existing shards are always opened.** Beyond `max_shards_per_node` (derived from the heap: 1 per 256 MB; it
counts the shards above an eighth of the target size) no shard is created by a split, no generation build starts, and
an alert is raised. The index's searchers have no query cache (`setQueryCache(null)` on each: Lucene is shared with
SAI, so its process-wide default is not touched); filters are mostly per query (token intervals, expiration).

Threads: indexer threads; a commit executor; one merge executor for all tables; one build executor (not the shared
index-build executor, which SAI and repair streams need); a search executor; with vectors, the graph build threads and
a vector search executor. Off-heap: shards are memory-mapped and compete with sstables for the page cache
([section 18.3](08-SCALABILITY.md)). The bloom filter of `_pk` of each segment that a flush, a merge, a build or a split
writes is built in native memory, 2 bytes per document, and freed when the segment is written or given up; it is
read in place from the mapped file, and an input that is not mapped (not the case in production) has its filters
copied to the heap. The documents of a merge are bounded by `max_segment_size` at 100 bytes each, the key and version
of a document ([section 18.1](08-SCALABILITY.md)): the merge policy counts every document at least that much, so a
merge of tombstones, which are smaller, holds no more documents (section 8.1). That is at most about 54 million in
5 GiB, a filter of about 107 MB. One merge thread runs only merges of at most 256 MiB, a filter of about 5 MB, so the
merges take at most (`merge_threads` − 1) × 107 MB + 5 MB: 0.1 GB with the 2 threads of 8 cores, 1.6 GB with 16.
Lucene's own limit, 2^31 documents, would be 4 GB: only a merge that ignores `max_segment_size` comes near it.

## 7. TTL and tombstones

- **Expiration** is evaluated against the `nowInSec` of the read command, as the base table does: a document is live
  when `_ldt > nowInSec`. Segments whose lowest `_ldt` is in the future skip the check. Only the cell's expiration
  counts. A legacy cell with an invalid deletion time is indexed as not expiring, with `_recheck`.
- An expired document or a tombstone still wins against older writes until it is purgeable.
- **Purgeable** in the index: `_ldt <= now`, **and** `_pb < now - retention`, **and** `_epoch` is 0 or has ended
  (section 6.5).
  - `_pb` is the later of two times: when the deletion was written (`_ldt` of a tombstone, `_ldt - ttl` of an expiring
    cell) and the cell's timestamp in seconds. The second keeps a deletion written with a timestamp in the future
    until that time has passed: purged earlier, it would let the index accept a write that the base table hides,
    without a mark.
  - The first condition matters because for an expiring cell `_pb` is its write time.
  - The epoch matters because a tombstone of an open epoch can still be lost by the base table in a crash, and the
    index must then not have purged the version it replaced. Epochs always end (section 6.5), so this delays a purge
    and never forbids it.
- **Retention** is `min(index_gc_grace, the table's current gc_grace_seconds)`, read live. `index_gc_grace` defaults
  to 3 hours, the hint window. The base table keeps tombstones for `gc_grace_seconds` (10 days) because it has nothing
  else to stop old data from resurrecting; the index has the base row. Keeping 10 days of expired documents would make
  a table with a 1-day TTL hold ten times its live data in the index.
- **What a shorter retention needs.** After the index purged a tombstone, older data that arrives later (repair, an
  old hint, an import) is admitted as live although the base table still has the tombstone. For row queries that is a
  stale entry, rejected on the base row. But it also leaves the index with a version the base table will later purge,
  and a write with a timestamp between the two would then be accepted by the base table and rejected by the index: a
  live row hidden for good. So a document is marked `_late` when it is admitted
  - over a purgeable version whose timestamp is not lower than its own: no clock is involved;
  - over any purgeable version, or over no version at all, with a timestamp older than `now - retention` (not in a
    shard being built from nothing);
  - over a document that is itself `_late`, with a timestamp older than `now - retention`: the deletion the first one
    slipped past may hide the second one too. This holds for a tombstone as for a value.

  A write that loses to a `_late` document does not trust the index: it triggers a **refresh entry**, and the base row
  decides (rule 7 of section 6.2). Index-only counts and aggregations include stale `_late` entries until the key is
  written again or the shard is rebuilt.
- **The opposite case**, a deletion the index holds longer than the base table (a small `gc_grace_seconds`, a long
  build during which nothing is purged), is the other half of rule 7.
- **Timestamps are assumed to be microseconds of a wall clock.** With another convention nothing is wrong, but it
  costs: small numbers (milliseconds, counters) mark every document written over a missing version as `_late`, so each
  losing write reads the base row; numbers far in the future (nanoseconds) keep tombstones for ever.

**A clock that jumps.** The purge pass uses the node's clock. A jump of a day ahead would turn every document that
expires that day into a tombstone without terms, over the whole table in one interval; when the clock is corrected the
rows are live again and the index cannot find them. The pass therefore compares the wall clock with `nanoTime` since the
previous pass. When the clock advanced by more than `purge_max_clock_jump` (default 10 minutes) beyond the elapsed time,
the purge is **suspended** with an alert, until the difference is gone or the operator runs `nodetool json_index
resume_purge <table>`. At startup nothing can tell a jump from a long stop: the purge is suspended when the clock is
behind the newest time in the journal, and otherwise trusted. After a start with a clock ahead of time, rebuild the
shards concerned.

What happens in the base table without telling the index:

| Event | Index |
| :--- | :--- |
| Tombstone purge, expired cell turned into a tombstone, `garbagecollect`, fully expired sstable dropped | correct |
| `only_purge_repaired_tombstones`, purge delayed by overlap | stale entries possible; row queries correct |
| `gc_grace_seconds` lowered | the live value is used everywhere: correct |
| `gc_grace_seconds` raised after the base purged, forced compaction ignoring `gc_grace`, `unsafe_aggressive_sstable_expiration`, scrub dropping data | the base can hold data the index hides or lacks; rebuild the shards concerned (`nodetool json_index rebuild` accepts a token range) |

## 8. Index compaction

### 8.1 Merges and purge

- **Replaced versions** are hard deletes, reclaimed by a tiered merge policy with explicit settings.
- **Tombstone documents** are Lucene soft deletes kept by a retention policy while not purgeable and dropped by the
  first merge afterwards.
- **Expired documents** are hidden by the `_ldt` filter.
- A periodic **purge pass** per shard, incremental: each step works on a window of `_ldt` or `_pb` since the previous
  pass, so it does not re-match what it already handled; a full pass every `purge_full_interval` (default 1 day)
  covers the rest, documents whose epoch was open at the previous pass included:
  - **expired documents** in the window become tombstone documents (system fields only, `_vord` −1), so their terms and
    doc values stop costing disk and merge work. Each replacement is an entry in the shard's queue for the key, so it
    cannot race a live write; the tombstone keeps the document's `_ver`, `_pb`, `_epoch` and `_late`;
  - **purgeable documents** in the window are deleted by query on the purge condition of section 7. A document matches
    by its own fields, so the pass cannot hit a newer version; a tombstone names no vector, and of an expired document
    deleted here the pass reads the vector ids first and gives them to the refresh that follows ([section
    14.2](07-SEARCH.md)).

  The merge policy then gives the space back: at every merge lookup it merges alone a segment whose removed tombstones
  take more than `purge_merge_threshold_percent` of its bytes, each counted at the average bytes of a document of the
  segment and at most 100. There is one such merge per shard at a time, of the segment with the largest share, so the
  tombstones that a window removes from segments of every tier are not all rewritten at once; the other deletes are
  left to the tiers.
- **No purge runs in a shard that is being built from nothing** for anything newer than the build's start, and rule 1
  of section 6.2 is off there: the scan could otherwise index an old row over a deletion that was purged meanwhile.
  The purge starts when the build has ended. A purgeable deletion found by the scan still removes a stored document it
  wins over. An incremental build does not suspend the purge: rule 1 and rule 7 cover it.
- The merge policy is the index's own. It replaces Lucene's soft-delete retention policy: its merges keep the
  tombstones that are not removed. It counts a removed tombstone as a delete to merge, so a segment where only
  tombstones were removed is merged, and one with nothing left is dropped (after a split or a cleanup they would
  otherwise never trigger a merge). It reads the positions of the tombstones of a segment once, since they never move,
  keeps the counts per segment, delete count and set of hard deletes, and adds the purge trigger.
- **The size of a segment**, for the tiers and for the space that a merge reserves, is Lucene's proration of its bytes
  by its documents, with the removed tombstones left out of the proportion, since a tombstone is much smaller than a
  document; every document counts at least 100 bytes. It is an estimate, not a bound: documents larger than the average
  of their segment, or files that do not grow with the documents, make a merge write more. The guard of the merges
  therefore compares what a merge has written with what it reserved.
- Merges keep the token sort; they take Lucene's sorted merge path, whose CPU cost is part of the measurements.
- **Rate and threads.** `merge_threads` and `merge_throughput` are the index's own ([section 20](09-OPERATIONS.md)),
  with one limiter per data directory. The merges that mostly give back the space of the other parts after a split, and
  forced merges, do not have the live share. The tables take turns, one merge each. Within a table the live merges of
  a shard above the effective backlog limit go first, then a merge passed over 8 times for another of its table, the
  oldest first, then the smallest; while merges of both of the first two kinds wait, they take every other turn. So
  every merge of a table starts after at most 8 others of its table, then at most two for itself and for each merge
  passed over that often before it. One thread runs only merges of at most 256 MiB. A merge pauses for its rate only
  once it is 5 ms ahead, since a shorter sleep can last a whole millisecond, so it can be up to 10 ms of its rate
  ahead; a merge that waits sees a change of the rate within 50 ms, and what it owes is then counted at the new rate.
  Index merges and sstable compaction reserve disk space from the same accounting of the data directory, so the two
  cannot both count the same free space.

### 8.2 Operations

- Builds, merges, splits and purge appear in `compactionstats` under a new operation type. **They are not stopped by
  sstable operations** and do not mark sstables as compacting. By default an operation that names no sstable is
  interrupted by every major compaction, cleanup or strategy change of the table (`AbstractTableOperation.shouldStop`
  returns true), so the index's operations override it to return false. They stop on user request (`nodetool stop`
  with the new type, or by id), through the index's own hooks on truncate and drop, and at drain, when the compaction
  manager stops every listed operation. They count as running compactions in the compaction metrics (`PendingTasks`,
  `PendingTasksByTableName`), so a monitoring that alerts on pending compactions sees them. Stopping a build
  pauses it on this node; it never fails the index; `nodetool json_index resume`, an `enable` or a restart of the
  node restarts it. A build that fails on its own is retried with back-off ([section 9.2](05-BUILDS-LIFECYCLE.md)).
- `nodetool json_index`. Unless said otherwise a command acts on the node it is sent to. `<table>` is always
  `<keyspace>.<table>`; without an optional `[<table>]` the command acts on every table of the node with a JSON index:

| Command | Effect |
| :--- | :--- |
| `status [<table>]` | per table and shard: state, size, queue delay, pressure, gaps, suspended purge, paused builds; what is pending, by report level, with the oldest age. **Built so far**: for each index what `json_index_status` has for this node, the token ranges that are not indexed or incomplete, 100 of each at most, and the causes with the time of the oldest |
| `disable [<table>] [--drop-data]`, `enable [<table>]` | the **kill switch**, below; not built yet. `json_index.disabled_on_startup`, not built yet either, does the same for the whole node |
| `disable_reads [<table>]`, `enable_reads [<table>]` | keeps indexing, stops serving: refuses new searches on this node, then ends the running ones. The node reports its index as `building` to the others ([section 10.6](06-READ-PATH.md)), so the coordinators ask other replicas, and go on counting this one by its pressure when they admit writes ([section 6.3](04-WRITE-PATH.md)); `json_index_status` and `status` show `reads disabled` there and since when, or that it was before the index opened; an index that has failed as well stays `failed`, with both reasons. Recorded in the journal, so a restart keeps it; when the journal cannot record it at once, the command says so. Given while the index opens, it is recorded once the shards are open. A truncate and a rebuild keep it too; an index that is created again serves. `enable_reads` fails, and changes nothing, when the journal cannot record it |
| `rebuild <table> [<start token> <end token>]` | rebuilds the shards of the range, one after the other, each beside the one it replaces: the index keeps serving ([section 9.1](05-BUILDS-LIFECYCLE.md)) |
| `pause [<table>]`, `resume [<table>]` | the builds, splits and relocations of this node. A pause is recorded in the journal of each table it covers and survives a restart; `status` shows it |
| `builds [<table>]` | generation builds across the cluster ([section 9.4](05-BUILDS-LIFECYCLE.md)) |
| `builds pause <table>`, `builds resume <table>`, `builds cancel <table>` | act on the build record, so on the whole cluster. `cancel` makes every node delete its unfinished generation; what already serves stays. `resume` restarts a paused record, and a cancelled one from its first group |
| `builds start --force <table>` | this node starts its build now, whatever its group |
| `resume_purge <table>` | accepts the clock and restarts a suspended purge (section 7) |
| `relocate` | moves shards between data directories ([section 3.1](01-ARCHITECTURE.md)) |
| `set [<table>] <setting> <value>` | the form with a table is not built yet. Changes a runtime setting on this node, `skip_validation` included; with three arguments the first is the table, and the value is the override of a setting marked *override* ([section 20](09-OPERATIONS.md)). `--reset` in place of the value removes the override; without a table it puts back the value the node started with (yaml or default), which the node keeps beside the one in force. An override whose name the release does not know is kept and ignored, with a warning |
| `get [<setting>]`, `get <table>` | prints every setting, or one, with its value and where it comes from (default, yaml, runtime, override); the form with a table is not built yet |
| `forcemerge <table>` | expunges deletions shard by shard (`forceMergeDeletes`); needs room for one shard |
| `wait_for_vectors [--timeout <duration>] [<table>]` | returns when the vector stores of this node have no work left, as the metric `VectorWorkPending` says: scans, bulk logs, freezes, merges, liveness passes, vectors to be added again, the insert queue. For a benchmark, or before a node is compared with another. It prints what it waits for, a merge that is due but cannot run (disk space, vectors that are held) with the reason. After the timeout, 1 hour by default, it ends with an error. A vector in the recent graph is not work left |
| `verify <table>` | checks the checksums of every segment, those of the vector stores included, and repeats the liveness pass of [section 14.2](07-SEARCH.md) |

- `upgrade_format` comes with the release that brings a second format ([section 19.4](09-OPERATIONS.md)).
- `nodetool rebuild_index` does the same as `nodetool json_index rebuild` without a range. The index answers false to
  `shouldBuildBlocking()`, otherwise the index manager would build it on every stream and import; the manager
  therefore hands the request to the index ([section 13](10-PROJECT.md)) instead of doing nothing.
- **`system."IndexInfo"`**, the table of the built indexes of a node, never lists a JSON index, built or not: read
  `json_index_status` instead. The `BuiltIndexes` attribute of the table's MBean lists a JSON index while it serves.
- **Virtual tables**, in `system_views`, each about the node that answers. The partition key is (`keyspace_name`,
  `table_name`) unless the key says otherwise; the clustering columns follow it:

| Table | Key | Columns |
| :--- | :--- | :--- |
| `json_index_status` | …, `index_name` | the readiness view of [section 5.1](03-CQL.md): `state`, `reason` (that of a definition conflict or of a table that breaks a rule included), `queryable`, `progress`, and `kind`, `path`, `options`, `pending_ranges`, `placeholders`, `nodes` (the state on each node). Later: `generation`, `format`, `estimated_end`, `usable_at_local_quorum` (the datacenters where it is) |
| `json_index_tables` | … | switches: `disabled`, `reads_disabled`, `paused`, `purge_suspended`, `overrides` (a map); journal: `journal_state`, `journal_copies`, `format_written`, `orphaned_directories`; content: `unindexed_percent`, `covered_sstables`, `pending_sstables`, `open_epochs`, `oldest_gap`, `gaps_need_restart`, `checked_builds`; documents: `recheck`, `truncated`, `placeholders`, `late`, `rejected` |
| `json_index_generations` | …, `generation` | `state`, `format`, `path_indexes`, `shards`, `progress` |
| `json_index_shards` | …, `generation`, `shard` | `start_token`, `end_token`, `directory`, `state` (building, serving, opening, failed, paused), `failure_reason`, `attempts`, `documents`, `pending_documents`, `segments`, `size`, `queue_delay_ms`, `pressure`, `refresh_lag_ms`, `has_gap`, `build_progress` |
| `json_index_pending` | …, `target`, `entry` | `source` (an sstable, or null), `ranges`, `mode`, `cause`, `report`, `since` |
| `json_index_vector_stores` (with vector search) | …, `index_name`, `directory` | `segments`, `vectors`, `graph_nodes`, `dead_percent` (of the vectors), `dead_nodes_percent`, `queue`, `bulk_log_vectors`, `disk_bytes` (the files of running merges included), `freeze_bytes` and `merge_bytes` (written since the node started), `merges_running`, `work_pending` (as `VectorWorkPending`, 0 when all is done) |
| `json_index_queries` | `query_id` alone | the index queries running on the node: `keyspace_name`, `table_name`, `kind`, `expression` (cut), `age_ms`, `phase`, `documents_visited`, `pattern_terms` (read so far for the patterns, [sections 5.6, 5.7](03-CQL.md)) |

- The index size is part of `tablestats`.

**The kill switch** is per node, immediate, and never touches the base table's data. What each hook does:

| Hook | Disabled |
| :--- | :--- |
| `Index.validate` on the coordinator: document checks | **still on**. It decides which documents the cluster accepts, for all the replicas. It has a switch of its own (below) |
| `Index.admitWrite`: refusal under pressure | the node's own shards report none; refusal on the pressure **reported by other replicas** stays on, or the writes this node coordinates would overload them |
| `prepareWrite`, `indexerFor`, completion | nothing: no reservation, no entry, no lock |
| Flush task | returns at once |
| Lifecycle hook of flush, compaction and streams | **on**, with a bounded wait: it keeps the record of sstables up to date, so that `enable` knows what to build. Every flush records a gap for every range. After its first failure it only writes to memory |
| Shards | queues dropped, writers rolled back to the last commit without waiting for a stuck disk, readers closed when the last query ends |
| Queries | the indexes report not queryable |
| Builds, merges, purge, background tasks | stopped |
| Truncate | recorded: every shard is replaced by an empty one, and its directory dropped ([section 12](05-BUILDS-LIFECYCLE.md)) |
| Cleanup | the pending set is cut to the kept ranges. Documents outside them stay until the next cleanup after `enable` |

- The state is a journal record. **When the record cannot be written** (a broken journal or a dead disk is one of the
  reasons to use the switch) the index is disabled in memory, and the command says that the state will not survive a
  restart and points to `disabled_on_startup`. With `disabled_on_startup` the journal is opened, if it can be, and keeps
  recording. `enable` logs a warning when `disabled_on_startup` is still true: the next restart would disable the node
  again, so set it back to false. **A disable, of the index or of its reads, a pause and its `resume` change the memory
  in any case**, with the same message when they cannot be recorded; they are not undone, and are in the next checkpoint
  of the journal. A pause is the first step on a full disk.
- **`enable`**: (1) opens the shards and runs startup steps 3 to 5 (section 6.5) when the node was started disabled; (2)
  opens every shard as section 6.5 says for a closed one: the gap covers every open epoch before the first entry is
  taken, because writes made while disabled may still be in a memtable; (3) records the state and flushes the table; (4)
  builds the pending sstables. The ranges are not indexed until then. When the pending sstables hold more than
  `enable_rebuild_percent` (default 50%) of the table's data, or when the journal did not record everything, the shards
  are rebuilt from nothing instead.
- **`--drop-data`** also deletes the shards and vector stores of the table on this node, to give the disk space back
  without dropping the index from the cluster; `enable` then rebuilds. It asks for confirmation.
  It is also allowed when the journal has a format this release cannot read ([section 19.3](09-OPERATIONS.md)). A crash
  in the middle must not leave an enabled index without data, which the next start would build:
  1. a new journal, in the highest format of the running release and with *disabled* recorded, is written and synced in
     `json_index/<nonce>.new/`. If it cannot be written the command fails and nothing has changed;
  2. `json_index/<nonce>/` is deleted in every data directory;
  3. `<nonce>.new` is renamed to `<nonce>`.

  A start that finds a readable journal in `<nonce>.new` completes steps 2 and 3 before anything else. Without a
  readable one step 1 had not ended: `<nonce>.new` is deleted.
- **Skipping write validation** is a separate switch, for a fault or a cost in validation itself. It does not need
  `disable`: `skip_validation` (default false) is a runtime setting of the node, changed with `nodetool json_index set
  skip_validation true`, or in the yaml for a node that validation stops from working at startup. After a restart the
  yaml value is back. `Index.admitWrite` and `Index.validate` then return at once for every table with a JSON index:
  - it acts on the writes **this node coordinates**: set it on every coordinator, and back to false on every one;
  - the cluster accepts documents that are not valid or are over a limit, for good: turning validation on again does not
    find them. A row whose JSON is not valid matches no filter; one over a limit is indexed in part and checked on the
    base row by the queries concerned ([section 4.5](02-DOCUMENT-MODEL.md));
  - writes are not refused under pressure either: overload ends in gaps.
- **Disk-full procedure**: (1) `nodetool json_index pause`; (2) clear the snapshots that include the index; (3) if the
  disk is still full, `nodetool json_index disable --drop-data` for the largest table; (4) free or add disk; (5)
  `enable` and `resume`.
- A node whose journal has a format it cannot read ([section 19](09-OPERATIONS.md)) cannot record anything until
  `disable --drop-data` or until a release that reads it is back: in the second case the sstables it does not know are
  pending, which can be close to a full build.

### 8.3 Cleanup

The per-key cleanup callbacks are ignored. A new hook, `Index.Group.onCleanup(ranges)`, is called when `nodetool
cleanup` of the table has finished **successfully** (`AllSSTableOpStatus.SUCCESSFUL`), also when every sstable was
skipped, with the ranges the cleanup used. A cleanup that was aborted, stopped or partly failed does not call it. Then:
a barrier in the queues; the ranges to keep are the **union** of the ranges the cleanup used and those the node owns or
is receiving now, computed after the barrier, so that neither a range that starts arriving nor one that was given away
after the cleanup started is deleted; every document outside them is deleted by query, the map entries removed, the
pending set is cut to the kept ranges, and the shard is refreshed before the barrier is released. That refresh gets the
deleted ranges, each with the highest vector id allocated when it was deleted, and clears the bits of their vectors
([section 14.2](07-SEARCH.md)).

Until cleanup runs, documents of ranges the node no longer owns stay in the shards; the size metrics report them
separately, and they count toward neither splitting nor merging shards.

### 8.4 Cost for the base table

Sstable compaction is not slowed by index callbacks. This fork disables cursor compaction for any table with an index;
a change keeps it enabled when no index group handles `COMPACTION`, none produces flush observers or sstable
components, and no index asks for rows of fully expired sstables.
