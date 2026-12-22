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

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 9, 12; section numbers are shared by all the documents.

## 9. Build, rebuild, streaming

### 9.1 Builds

A build fills empty shards: all the shards of a new generation (`CREATE INDEX`, a change of Lucene fields), or the
shards of a token range inside the serving generation (a failed shard, `nodetool json_index rebuild`).
Incremental builds (section 9.2) and reconciles (section 9.3) work in place on serving shards.

1. Create the empty shards. From now on live writes for their slices go to them (and to the serving generation,
   when a whole generation is being built).
2. Flush. Everything written before step 1 is now in sstables.
3. Scan each shard's token range in **token windows** of `build_window_bytes` (default 2 GiB of data), merged and
   unfiltered: each key once, already reconciled. Deletions that are not purgeable become tombstone documents.
   Each window takes the sstables that are live at that moment and releases them at its end, so a long build does
   not keep compacted sstables on disk.
4. Scan entries go through the indexer queues with the ordinary lookup and [section 6.2](04-WRITE-PATH.md). For a key that no live
   write touched, the lookup is a map probe and bloom probes: no seek. There is no set of "keys written during
   the build" to keep: a key scanned before or after a live write, scanned twice, or arriving in a streamed
   sstable ends with the winning version.
5. After each window the shard commits and the journal records the window. **A restart resumes at the last
   recorded window and scans it again**: nothing is deleted first, because the shard also holds live and replayed
   writes that exist only in a memtable, and a second scan of a window is idempotent.
6. When every shard is done: refresh, switch in the journal, mark the indexes built.

- Builds run on the index's own executor, `build_threads` shards at a time, with their share of indexer time and
  of the merge rate. A building shard is flushed by memory, not by the refresh timer.
- A generation build needs room for a second copy of the Lucene side; a shard rebuild for one shard. A preflight
  check of free disk runs before a build starts and a build that runs out of space pauses, with an alert.
- Sstables covered by the serving generation are covered per shard: for a failed or building shard, "covered"
  holds only once its build has passed them. An incremental build that runs during a generation build feeds both
  generations, windows already scanned included.
- **Time.** Documents of the node divided by the slowest of: scan rate, indexing rate, merge rate. For 600
  million documents of 4 KB (2.5 TB of data, 1.3 TB of index) on an otherwise idle node: about 9 hours of indexer
  CPU on 8 threads and 6 to 10 hours of merges at the NVMe default; under live load the build has its guaranteed
  shares only, and takes a day or more.
- Every maintenance operation applies to both generations while two exist.

### 9.2 Streaming, repair, import

Sstables added without a memtable are **pending**: known to the journal with their token bounds, not indexed yet.
Their incremental build scans them unfiltered and sends the entries through the queues under [section 6.2](04-WRITE-PATH.md); when
the shards commit, they become covered.

| Source | When the build runs |
| :--- | :--- |
| Bootstrap, replace | the node does not join until its pending sstables are indexed (the pre-join task waits). The decision is taken **from the journal** (pending bootstrap sstables), not from the bootstrap state, which this fork marks completed before the pre-join tasks: a node that crashes during the indexing still waits when it restarts |
| Repair, `nodetool rebuild`, a neighbour's movement, import | the stream completes at once; the build runs in the background on the index's executor. Until it ends this replica can miss the rows of those sstables (guarantee 2), and it tells coordinators so ([section 10.4](06-READ-PATH.md)) |

- The record "these stream sstables are pending" is written by the lifecycle hook **before the stream's
  transaction commits**: sstables are durable before the table is notified, so a crash in between would
  otherwise leave sstables the journal never saw.
- **Compaction of pending sstables.** A compaction output carries the **set of pending source ids** of its
  inputs, not a flag: compacting a small pending sstable with a large covered one does not make the large one
  pending. A running build holds references to its sources, so they stay readable after they are compacted away;
  when it commits, their ids are removed from every descendant. Only after a crash is a descendant scanned
  itself, from the token watermark recorded for the pending source. A tombstone that compaction purges from a
  pending sstable is still seen by the build, which reads its own reference.
- A failed or stopped incremental build is retried. It never fails the index and never blocks a stream or a
  repair session.
- These builds, and every build the index starts itself, are not full rebuilds for `SecondaryIndexManager`: they
  do not mark the index failed and do not collide with each other (they bypass its build accounting, [section 13](10-PROJECT.md)).
- **Bootstrap time** is bound by indexing: documents received divided by the indexing rate, about the time of a
  full build of the node. A bulk mode that would skip lookups was not adopted: with the bloom filter the lookup
  of a key the node never had costs no seek.

### 9.3 Journal and covered sstables

A **journal** per table holds what must survive a crash and is not in a Lucene commit: the boot counter,
generations, shards with their slices, directories and path states, confirmed epochs, build windows, split,
truncate and disable markers, dirty ranges, failed shards, the format written ([section 19](09-OPERATIONS.md)), vector store
manifests' versions, and the **sstables the index knows** with their token bounds.

- **Form.** An append-only log with a checksum per record, synced per record, compacted into a checkpoint now and
  then; the log is kept back to the older of two checkpoints. It is written to the first data directory and
  copied to a second one in the same order; at startup the copy with the highest valid sequence wins.
- **Reading.** A torn last record is the normal trace of a crash and is truncated. A checksum error elsewhere, or
  no readable copy, is a lost journal: every sstable is then unknown (below), and the boot counter restarts above
  the highest epoch in the shards' commit data.
- **Order with Lucene.** The Lucene commit comes first, the journal record that depends on it second, and every
  record is safe to repeat.
- **Writing never fails a base operation.** The lifecycle hook runs in the commit of a transaction, just before
  its log commits (not in its prepare step, which anticompaction runs twice). If the record cannot be written the
  hook does not throw: the record is kept in memory and retried, and [section 6.5](04-WRITE-PATH.md) applies. A record for a
  transaction that then aborts (inputs present, outputs absent) is ignored at startup.

An sstable is identified by its id, the length of its data file and its digest: metadata rewritten in place
(repair status, level) does not change it. States, **per shard** the sstable overlaps: **pending** (known, not
indexed yet) and **covered**.

- An sstable flushed from a memtable is recorded with its epoch before the flush transaction commits; it is
  covered for the shards that committed the epoch, pending for the others ([section 6.5](04-WRITE-PATH.md)).
- A streamed or imported sstable is pending when it is added and covered when its build commits.
- A rewrite (compaction, anticompaction, cleanup, scrub, upgrade, relocation, split): the journal records "these
  outputs replace these inputs" before the transaction commits. The outputs inherit the pending source ids of
  the inputs (section 9.2).

At startup the live sstables are compared with the journal:

| Found | Action |
| :--- | :--- |
| Outputs present and inputs absent, for a recorded replacement | nothing: the notification was lost in a crash |
| A pending sstable | its build resumes |
| An sstable the journal never saw (restored, copied in, written by an offline tool, or every sstable after a lost journal) | it is **pending**, and its token range is reported as **not indexed** until its build ends: it may hold rows the index never saw, on every replica at once after a cluster restore |
| A covered sstable missing with no replacement recorded | **reconcile** its recorded token range: the index may hold documents the base no longer has |

`nodetool refresh` and import add sstables to a live table: they are pending like streams, without the "not
indexed" report.

**Reconcile** of a token range makes the index agree with the base table for that range. It enqueues a **refresh
entry** for every key of the base table in the range and for every document of the index in the range; each is
resolved by the indexer from the base row at that moment ([section 6.3](04-WRITE-PATH.md)), so a concurrent live write cannot be
overwritten or deleted. It runs in the background with the index queryable when it can only remove or correct
entries (a covered sstable that disappeared, a dirty range under `max_dirty_keys`). When the ranges cover most of
a shard, the shard is rebuilt instead.

### 9.4 Path indexes and generations

A Lucene document cannot gain an indexed field in place, so adding or dropping a path index with an analyzer or
`sortable` builds a new generation; **the current one keeps serving every query that does not use the new
index**. A vector index is built and dropped without a new generation ([section 14.2](07-SEARCH.md)). A codec change is not a
generation either ([section 19](09-OPERATIONS.md)).

**A rack at a time.** Every node of one rack per datacenter builds at the same time, then the next rack.

- With as many racks as the replication factor, a rack holds one replica of every range: at most one replica per
  range is building, and when the first rack has switched, search-verb queries that use the new index can already
  run on it ([section 10.4](06-READ-PATH.md)). Unsorted queries that use it need enough switched replicas for their level.
- Time: racks × the build time of a node, a few days for any cluster size, instead of nodes × that time.
- Disk: the building rack holds two copies of the Lucene side.

**Coordination** is a **build record** per table in a distributed system table
(`system_distributed.json_index_builds`), not the gossiped index status, which has five fixed codes and no room
for "waiting", "building generation 2" or a lease:

| Field | Use |
| :--- | :--- |
| build id, target definition (the set of path indexes and options) | what is being built |
| rack order | by rack name; an operator command advances or reorders |
| per node: state (waiting, building, switched, failed), progress, lease with expiry | a node renews its lease while it builds; an expired lease frees its place, and the node resumes from its journal when it returns |

- A node starts when its rack is current and the preflight check of free disk passed **on every node of the
  rack**.
- A node that is down when its rack builds does not block the next rack after `generation_build_rack_timeout`;
  it builds when it returns. A node that joins or replaces during a build indexes directly at the target
  definition. Repairs and topology changes are allowed throughout.
- **A second schema change** during a build: nodes that have not started switch their target to the new
  definition; nodes that are building or have switched finish, then build again. Path indexes created close
  together are thus coalesced.
- If a node's build fails, only the new path indexes are failed on it; the old generation keeps serving.
- `nodetool json_index builds` shows the record; `pause`, `resume`, `start --force` act on it.

## 12. Lifecycle

| Event | Behaviour |
| :--- | :--- |
| Drop table, drop the document index | close and delete the generations and vector stores, status `DROPPED` |
| Add or drop a path index | section 9.4 |
| Truncate | see below |
| Restart | [section 6](04-WRITE-PATH.md).5, then section 9.3 |
| Snapshot | see below |
| Decommission, range movement | streaming on the receiver, cleanup on the others, shards merged or split as they shrink or grow |
| Failure | [section 6.6](04-WRITE-PATH.md) |
| Disable, enable | [section 8.2](04-WRITE-PATH.md) |

**Truncate.** The base table switches out its memtable, drops the sstables older than the truncation and calls the
index's truncate task. Writes that arrived after the switch survive in the base table, so they must survive in
the index, including those that had lost to a document the truncate removes:

1. on the truncation notification, record a marker in the journal with **the ids of the sstables live at that
   moment**; pause builds;
2. in the truncate task, which runs after the sstables are dropped: a barrier in the table's queues; every
   published entry is dropped (step 4 rescans everything); hidden ones are kept, they are published afterwards;
3. delete every document of every shard (`IndexWriter.deleteAll`), empty the vector stores, clear the version
   maps, refresh, **commit every shard**, record "truncate applied" in the journal, release the barrier. **The
   task never throws**: the base table saves its truncation record after it, and an index error must not prevent
   that;
4. outside the task: flush, then scan the sstables of the table, which now hold only what survived, and index
   them through the queues with epoch 0. While the scan covers more than `max_dirty_keys` rows the table's ranges
   are reported not indexed;
5. clear the marker.

At startup a marker means the truncate did not finish. If any sstable listed in the marker is still live, the
truncate never happened for the base table: the marker is cleared. (The age of an sstable cannot be used: a
reader opened at startup has no earlier age than the start.) Otherwise the steps not recorded as applied run. If
the snapshot or the drop of sstables fails after the notification on a running node, the marker is cleared by the
same test after `truncate_marker_timeout`.

**Snapshots** (phase 2). A new hook on `Index`, called with the sstables the snapshot actually links:

- it is skipped for ephemeral snapshots (sequential repair takes them, with a predicate);
- each shard's last commit is **pinned** (`SnapshotDeletionPolicy`) while its files are hard-linked, since a later
  commit would delete them; when the snapshot did not flush (`skipMemtable`, or a clean memtable), the commit
  linked is simply the last one;
- the vector stores are linked at the manifest version that commit names;
- the snapshot's journal is **written from the set of sstables linked**, not copied from the live one, so it
  agrees with them whatever ran in between;
- a snapshot taken during a split or a generation build takes the serving shards as the journal describes them
  at that moment.

Restoring the sstables and the index files of one snapshot together, on the same token ranges and directory
layout, needs no rebuild. Any other restore (sstables alone, another token layout, `nodetool refresh`, import)
makes the sstables pending. Incremental backups do not include the index.

**Storage.** `<data directory>/<table>/json_index/<generation>/<shard>/` for Lucene shards and
`<data directory>/<table>/json_index/vectors/<index id>-<counter>/<store>/` for vector stores, in the data
directory that holds them, plus the journal in the first directory with a copy in a second one.

- Sstable listing and startup cleanup ignore the directory (a change if they do not already).
- Files are memory-mapped. Lucene 9.8 uses its newer mapping implementation on JDK 19 to 21 only; on the other
  supported JDKs it maps in chunks of 1 GiB. Without compound files a segment has about 25 files (Lucene
  groups fields by format, so the per-field formats add one set for `_pk` and one for the version doc values, not
  files per path): about 40,000 mapped files for 30 shards of 50 segments. `vm.max_map_count` must allow it; the
  number is reported and checked at startup.
- Index reservations for merges, builds and splits go through the free-space accounting of the data directory
  that sstable compaction uses.
