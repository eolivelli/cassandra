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

Part of the JSON index design (draft 9): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 9, 12; section numbers are shared by all the documents.

## 9. Build, rebuild, streaming

Everything the index does not hold yet is described by one structure, the **pending set** (section 9.3): entries of
token ranges, each with or without a source sstable. Every build in this section takes entries from it and removes
the ranges it has finished.

### 9.1 Builds

**Two ways to read the base table.** Both send entries through the indexer queues with the ordinary lookup and the
version rules of [section 6.2](04-WRITE-PATH.md), so a key scanned before or after a live write, or scanned twice,
ends with the winning version. A key whose document already has the scanned version is skipped: it costs a lookup and
no indexing.

- **Source scan**: reads one sstable, unfiltered, under a reference. Used for small additions (repair streams,
  flushed sstables of a gap).
- **Range build**: reads **all** the sstables of the table over a token range, merged and unfiltered: each key once,
  already reconciled. It works in **token windows** of `build_window_bytes` (default 2 GiB of data). Each window takes
  the sstables that are live at that moment (`SSTableSet.CANONICAL`, never the partial outputs of a running
  compaction) and releases them at its end, so a long build does not keep compacted sstables on disk. Deletions that
  are not purgeable become tombstone documents; a purgeable one still removes a stored document it wins over
  ([section 6.2](04-WRITE-PATH.md), rule 7 for the exception).

A range build runs in one of two modes, recorded in the pending entry:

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
   shards they will replace. The slices enter the pending set as plain range entries.
2. Issue a barrier on `Keyspace.writeOrder` and wait for it, then flush. A write that took its index transaction
   before the index was registered may not have reached the memtable yet, and `forceFlush` returns at once when the
   memtable looks clean. After the flush everything written before step 1 is in sstables.
3. Range build, window by window. After each window the shards commit and the journal records the ranges done. **A
   restart resumes after the last recorded window**: nothing is deleted first, because the shards also hold live
   and replayed writes that exist only in a memtable, and a second scan is idempotent.
4. When no range entry is left for a shard: refresh, and switch in the journal. For a generation, all its shards
   switch in one record, and the indexes are marked built.

- Sstables that arrive while a generation is being built are pending for both generations. A window that ends
  removes its range from the pending entry of every sstable added before the window took its sstables.
- **Rebuilding a shard.** A shard that can be read (`nodetool json_index rebuild`) keeps
  serving while its replacement is built beside it, one shard after the other to bound the extra disk. Only a shard
  that is corrupt, lost or on a dead disk is replaced at once by an empty one that serves, whose slice is then
  reported not indexed; the report shrinks with each window built.
- Builds run on the index's own executor, `build_threads` threads, with their share of indexer time and of the
  merge rate. A building shard is flushed by memory, not by the refresh timer.
- `build_threads` read the base table, in token sub-ranges. The entries are applied by the indexer threads: a shard
  being built takes **all the idle ones**, a serving shard one or two ([section 6.3](04-WRITE-PATH.md)). An empty
  shard that serves counts as being built until its slice is done.
- No purge runs in a shard being built from nothing for anything newer than the start of its build
  ([section 8.1](04-WRITE-PATH.md)).
- A generation build needs room for a second copy of the Lucene side; the rebuild of a shard for one shard. A
  preflight check of free disk runs before a build starts and a build that runs out of space pauses, with an alert.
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

Assumptions for the figures here and in [section 18.1](08-SCALABILITY.md): 8 indexer threads, all lent to the build,
0.1 ms per document of 20 paths and 0.43 ms per document of 200 ([section 6.7](04-WRITE-PATH.md)), one NVMe data
directory with `merge_throughput` at 400 MiB/s. **Without live load a build uses all the indexer threads and the whole
merge rate**, also for a single shard: the shares only guarantee a minimum to each side.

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
| `BOOTSTRAP` (a replace included), `DECOMMISSION`, `RELOCATION`, `RESTORE_REPLICA_COUNT`, `REBUILD` | **not indexed**: the node acquired the range, and a base read on it would find rows its index has never seen |
| `REPAIR` | **incomplete**: the rows are few, and were missing from this replica's base table too until now |
| `BULK_LOAD` (`sstableloader`), `OTHER`, `nodetool import` and `refresh`, sstables the journal never saw | **by size**: not indexed when the keys added exceed `large_import_percent` (default 1) of the keys the table holds in the ranges they touch, incomplete below. These sources can bring the same rows to every replica at once |

- **Which ranges.** An entry holds the owned ranges in which the sstable has at least one key: for each range,
  `SSTableReader.firstKeyBeyond` tells whether a key exists and where the first one is, one index seek. The first and
  last token of the file would not do: a streamed sstable is cut at disk boundaries only, so with vnodes a few
  repaired rows would mark most of a directory. The "by size" test uses the same ranges, for all the sstables of one
  addition together.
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
- A failed or stopped build is retried with back-off. It never fails the index and never blocks a stream or a repair
  session.

**Bootstrap and replace.** The node **joins when streaming ends**. Holding it back for its index would leave the base
table one replica short for hours more, block every other bootstrap, make a same-address replace outlive the hint
window (it receives no writes meanwhile), and lose writes if the node crashed: Cassandra marks the bootstrap
completed before the pre-join tasks, and a node that restarts in that state no longer announces its pending ranges.

- The received ranges are reported not indexed. With more than `max_unindexed_percent` of its span in that state the
  node's JSON indexes are not queryable ([section 10.6](06-READ-PATH.md)), and index queries are served by the other
  replicas: at RF 3 a `QUORUM` query needs both of them for those ranges.
- The build starts in the pre-join task, which runs when the streaming of all tables has ended (after `nodetool
  bootstrap resume` too), without waiting for it: split the shards for the size received
  ([section 3.1](01-ARCHITECTURE.md)), then one checked range build, whose check costs little because the shards are
  nearly empty. After a restart it resumes from the journal.
- **`bootstrap_index_wait`** (default 0: no wait) makes the pre-join task wait for the build, at most that long. It
  applies to the bootstrap that this run of the process has just streamed, a replace with a new address included.
  It never applies after a restart nor to a same-address replace.
- The time to a complete index is that of a full build of the node (section 9.1). A bulk mode that would skip lookups
  was not adopted: with the bloom filter the lookup of a key the node never had costs about 0.02 seeks
  ([section 4.6](02-DOCUMENT-MODEL.md)).
- **Rule for operators**: one ownership change at a time for a range, and none before the pending set of the
  previous one is empty. Two changes in a row can leave a range with one indexed replica.

### 9.3 Journal and pending set

One **journal** per table holds what must survive a crash and is not in a Lucene commit. Each fact has one place: the
dedicated paths of a shard are in its Lucene commits, and a vector store has its own manifest, which neither the
journal nor a Lucene commit names ([section 14.2](07-SEARCH.md)).

**State.** The journal is the log of the changes to this state, which the node also holds in memory:

| Part | Content |
| :--- | :--- |
| Sequence | the number of the last record. It only grows, also across a rebuilt journal |
| Boot counter | [section 6.5](04-WRITE-PATH.md); one more at every start, above every counter found in the shards' commits and the vector store manifests. It stays below 2^24, because vector ids contain it |
| Format | the format the node writes ([section 19](09-OPERATIONS.md)) |
| Generations | id, state (building, serving), definition: name, nonce and options of each path index it contains, analyzer versions, format |
| Shards | id, generation, token slice, data directory, split factor, created Lucene version, state (building, serving, failed), the shards it will replace, reason and number of failures |
| Epochs | a low-water mark, every epoch up to it having ended, and the epochs above it that have ended ([section 6.5](04-WRITE-PATH.md)) |
| Known sstables | the identity and the first and last token of every sstable whose content the index holds or has pending |
| Pending set | below |
| Truncate marker | section 12 |
| Switches | disabled, reads disabled, per-table overrides ([sections 8.2](04-WRITE-PATH.md), [20](09-OPERATIONS.md)) |

**Pending set.** An entry says "the target lacks the rows of these token ranges":

| Field | Values |
| :--- | :--- |
| target | a generation, or a shard that is being built beside the one it will replace |
| token ranges | they shrink as they are built; an entry without ranges is removed |
| source | an sstable id, or none for a range entry (everything the base table holds there) |
| mode of a range entry | plain, checked |
| report | not indexed, incomplete, none. "None" is used for shards built beside a serving one |

It belongs to the **generation, not to its serving shards**, so splits, merges and relocations change nothing in it,
and the answers "not indexed" and "incomplete" are read from it directly. An sstable that is known and has no entry is
**covered**. When a source without a reference disappears, its entry becomes a checked range entry; range entries of
the same target, mode and report are merged. A shard that is being built is not split or merged. The vectors of a
vector index that are not searchable yet are reported in the same two levels, for that index only, from the manifest
of its store. The set is thus bounded by the live sstables.

**Gaps.** A shard that did not keep some writes ([section 6.5](04-WRITE-PATH.md) lists when) has a gap: the epochs
E1..E2 and its token slice.

- The gap is held in memory while its epochs are not flushed; the commit log covers them, and a restart replays them
  into the index. The `flush` record of each epoch of the gap carries its ranges, which makes the flushed sstables
  pending **for those ranges, in the same record that ends the epoch**. A later commit of the shard does not cover
  them.
- An epoch of the gap whose memtable was already being flushed gets the same treatment, its flush record being
  written after the gap. Epochs flushed before that and committed by the shard are not in the gap.
- When the cause has ended the index asks for a flush of the table, so that the build does not wait for the memtable
  to fill. The ranges are reported not indexed from the start of the gap to the end of the builds.

**Records.** The class says what happens when a record cannot be made durable.

- **Switch**: the caller waits until it is durable. If it is not, the operation is undone and nothing has changed.
- **Note**: written before the base operation it describes, which it never fails. If it is not durable within
  `flush_wait_timeout` the caller goes on, and the journal is **unavailable** (below).
- **Lazy**: appended without a sync of its own; it becomes durable with the next record. Losing it repeats work.

| Record | Fields | Class | Written |
| :--- | :--- | :--- | :--- |
| `checkpoint` | the whole state, open transactions included | switch | first record of every file |
| `generation` | generation, new state or removal | switch | creation, switch, drop |
| `shards` | shards removed, shards added, generation switched, pending entries added | switch | creation, split, merge, relocation, end of a rebuild |
| `shard-failed` | shard, reason, attempts | note | [section 6.6](04-WRITE-PATH.md) |
| `flush` | transaction id, epoch, identities of the sstables, gap ranges | note | before the flush transaction commits |
| `add` | transaction id (none for an import), source kind; per sstable: identity, ranges, report | note | before a stream transaction commits; before imported sstables become live |
| `replace` | transaction id, ids of the inputs, identities of the outputs (possibly none) | note | before the transaction of a compaction or another rewrite commits |
| `drop` | ids, pending entries added | note | before sstables are dropped without a rewrite. Outside a truncate and a drop of the table (an unreadable directory) their token ranges get a checked range entry, incomplete |
| `abort` | transaction id | lazy | the transaction failed after its record |
| `built` | target, ranges, source id or none | note | after the commit of the shards that hold the ranges |
| `pending` | entries added | note | reconcile, an operator's rebuild |
| `confirmed` | epoch | lazy | the flush transaction has committed and its sstables are live |
| `retired` | an epoch, or every boot up to one ([section 6.5](04-WRITE-PATH.md)) | lazy, except for boots | clean or truncated memtable; earlier boots, once their placeholders are committed |
| `truncate` | step (started, applied, cleared), `truncatedAt`, ids, pending entries added | note | section 12 |
| `settings` | a switch, an override, the format written | switch; a disable takes effect in memory even so ([section 8.2](04-WRITE-PATH.md)) | operator commands |

**File.** A journal is a sequence of files `json_index/<nonce>/journal/<n>.log`, `n` increasing, in **two copies** on
different data directories; with a single data directory, in two files there (`<n>.a.log`, `<n>.b.log`).

- *Header*, readable by any release and protected by its own CRC32C: magic, header version, format version, table id,
  creation nonce and definition fingerprint (below), file number.
- *Record*: length (4 bytes), type (1), sequence (8), highest sequence known durable when it was written (8), payload,
  CRC32C of all of it (4), padded to a multiple of 8 bytes. The payload uses Cassandra's `vint` serialization and
  the serializers of tokens and sstable ids.
- *Rotation*: when a file passes `journal_file_size` (default 16 MiB) and twice its own checkpoint, the next one is
  written: checkpoint, sync, rename from a temporary name, sync of the directory. The previous file is kept, older
  ones are deleted.

**Writing.** One journal thread per node appends and syncs; records that arrive together share one sync. A record is
durable when every copy in use has synced it. Callers (the flush thread, compaction threads) never touch the disk of
the journal: the wait of a note is bounded, so a stuck disk cannot stop the flushes of the node.

- **A file is never written again after a failed write or sync.** A partial record would hide the ones after it, and
  after a failed `fsync` the kernel may have dropped the pages. The journal thread writes a new file, starting with a
  checkpoint of the state in memory, and goes on there.
- **One good copy is enough.** When a directory fails, the node continues with the other copy, raises an alert, and
  creates a new second copy on another directory if there is one.
- **Unavailable**: no copy can be written. The table's JSON indexes are not queryable, an alert is raised, the state
  goes on in memory, and a new file is tried with back-off; when it succeeds its checkpoint holds everything. To
  leave room for it on a full disk, each copy keeps a spare file of `journal_file_size` that is deleted first.
- **Order with Lucene.** `built`, `retired` and the switch of new shards come after the Lucene commits they describe.
  A crash in between repeats idempotent work.

**Call sites.** The lifecycle transactions do not all have what the journal needs, so there are four, all no-ops for
tables without a JSON index, and none of them throws:

| Site | Record | Data |
| :--- | :--- | :--- |
| `ColumnFamilyStore.Flush.flushMemtable`, after `openResult` of the writers and before they commit | `flush` | the memtable (its epoch) and the readers. The flush transaction is an offline one over a dummy tracker and never lists its sstables |
| `CassandraStreamReceiver.finished`, before `finishTransaction`, when the stream does not go through the write path | `add` | the readers and `session.streamOperation()`, which the transaction does not know |
| `LifecycleTransaction.doCommit`, before `log.commit`, for a real tracker | `replace` | inputs = originals made obsolete, outputs = new readers that are not originals, compared by sstable id. When both are empty nothing is written: early opening and index summary redistribution replace a reader by another of the same sstable |
| `Tracker.dropSSTables` before its log transaction finishes; `Tracker.addSSTables`, before the sstables enter the view | `drop`; `add` | the sstables. Received streams also come through `addSSTables`: ids already known are skipped, what is left is an import |

The third site is in the commit and not in the prepare step because a prepared transaction can still abort. When
`log.commit` or a later step throws and the transaction aborts, the abort path calls the index: the inputs keep the
state they had, and `abort` is written. Until the commit has returned, the record is an *open transaction* in memory
and in checkpoints.

**Sstable identity**: the id, the length of the data file, and a check value: the content of the digest component when
there is one (there are three kinds, all optional), else the CRC32C of first key, last key, minimum and maximum
timestamp and row count from the statistics. Metadata rewritten in place (repair status, level) changes none of it.

**Identity of the index.** `CreateIndexStatement` writes a random 128-bit **creation nonce** into the options of every
JSON index, vector indexes included; it does so after the check for an equal existing index, and a value given by the
client (the output of `DESCRIBE`) is replaced. The id of an index is derived from its name, so it cannot tell an index
from one dropped and created again.

- The nonce of the document index is in the path of all its files and in the journal header, with a **fingerprint**:
  a hash of its frozen options.
- When the table is opened, directories of `json_index/` with another nonce are deleted, and with no JSON index in the
  schema the whole directory is. This covers a node that was down during a drop, and a crash inside a drop.
- A journal whose nonce or fingerprint does not match the schema is discarded with its data, and the index is built.
- A path index that is in the schema but, by nonce, not in the serving generation is handled as a new one (section
  9.4); a vector store with an unknown nonce is deleted.

**Commit user data.** Every Lucene commit carries: nonce, format version, generation id with the names and nonces of
its path indexes, shard id, token slice, split factor, the dedicated paths of the shard with their "both" marks
([section 4.5](02-DOCUMENT-MODEL.md)), the boot counter, and the **last journal sequence durable when the commit
began**. A path enters the set before its first document goes to Lucene, and Lucene evaluates the set after it has
flushed the documents of the commit, so it always covers them, with no separate record. Nothing about vector ids or
stores is in it.

**Startup.** In this order, before commit log replay:

1. Delete what the identity rules above say.
2. **Choose a journal.** Look in every data directory of the table, whatever their order in `cassandra.yaml`. A header
   with a format the release cannot read disables the index ([section 19](09-OPERATIONS.md)). For each copy, read the
   newest file: checkpoint, then records in sequence. If its checkpoint is damaged, start from the previous file and
   continue with the records of the newest. Take the copy with the highest last sequence.
   - *A torn tail* is normal: at the first invalid record, if no later valid record says that its sequence was
     durable, the file ends there. The unsynced records of a batch may have reached the disk in any order.
   - If a later record proves it was durable, the copy is **damaged**.
3. Read the user data of the last commit of every shard directory, those the journal does not name included.
4. The journal is **lost** (below) when every copy is damaged or absent, or when a commit of step 3 carries a
   sequence above the last one of the journal. The second case is a stale copy: the directory that held the good one
   is gone.
5. Write a new file on both copies: a checkpoint of the state read, with the new boot counter, above every counter
   found. The files read are never appended to; the results of the next steps are ordinary records. The counter found
   includes those in the vector store manifests. If this file cannot be written the index is disabled for the table
   until the next start ([section 6.5](04-WRITE-PATH.md)): a boot counter must not be used twice.
6. Resolve the open transactions by the sstables that are live (`CANONICAL`):
   - outputs live, or named by a later record: committed. Chains are followed (A→B then B→C with only C live), and a
     `replace` with no output is committed when its inputs are gone;
   - inputs live and no output: aborted, the record is ignored;
   - a `flush` without a `confirmed` record, with no live output and no later record that names one: its epoch stays
     open. An `add` in the same case is dropped.
7. Open the shards the journal names. One that is missing or unreadable, or whose id, generation or slice differ from
   the journal, is failed and replaced by an empty one. The vector stores open their own manifests
   ([section 14.2](07-SEARCH.md)).
8. Turn the documents of open epochs of earlier boots into placeholders and commit; those boots are then retired
   ([section 6.5](04-WRITE-PATH.md)).
9. Compare the live sstables with the known ones:

| Found | Action |
| :--- | :--- |
| A pending source that is live | its build resumes on the ranges left |
| A pending source that is gone | a checked range entry for the ranges left, with the same report |
| A live sstable the journal does not know (restored, copied in, written by an offline tool) | an entry with its ranges, reported by size (section 9.2) |
| A known sstable that is gone, with no `replace`, `drop` or truncate marker that names it | a checked range entry for its token range, incomplete |

10. If a truncate marker exists, finish it or clear it (section 12).
11. Move the shard directories that the journal does not name to `json_index/<nonce>/orphaned/`, with an
    alert. They are deleted after `orphan_retention` (default 1 day), or earlier when the disk needs the room.

Commit log replay follows. The builds start once the node has joined, or in the pre-join task after a bootstrap.

**A lost journal** is rebuilt from the shards. Every step is conservative: nothing is trusted to be complete.

1. Read the commit of every shard directory with the current nonce, in all data directories. The serving generation is
   the one whose shards cover most of the node's ranges; of two shards that overlap (a split was interrupted) the one
   with the higher sequence is kept. A shard whose path indexes are unknown to the schema is kept: its extra fields
   are not used.
2. Slices without a shard get an empty one, with a plain range entry.
3. Every other range of the node gets a **checked range entry reported not indexed**. The checked build corrects
   whatever the lost records described: missing rows, documents of lost writes, documents the base table dropped.
   The epochs of all earlier boots are therefore retired without placeholders, and the live sstables become known.
4. The new journal starts above the highest sequence and boot counter found. Overrides and switches are back to their
   defaults, with a warning in the log.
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

When the table has a vector index, the shards of the new generation are cut inside the token slices that the data
directories of the serving one hold, because a shard and its vectors share a directory.

**In groups.** Building on every node at once would slow all the replicas of a range together. The nodes of a
datacenter are divided into **groups** that build one after the other; datacenters proceed independently.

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
| `json_index_builds`: partition key table id, clustering key datacenter | `definition` (fingerprint: the nonces of the path indexes), `groups` (list of sets of host ids), `step`, `last_step`, `step_started_at`, `state` (running, paused, done, cancelled) |
| `json_index_build_nodes`: partition key (table id, datacenter), clustering key host id | `definition`, `state` (waiting, building, switched, failed), `reason`, `progress`, `lease` (a cell with a TTL of 10 minutes, renewed every minute) |

- **Creation.** Every node sees the schema change; each one tries `INSERT ... IF NOT EXISTS` for its datacenter, with
  the groups it computed. The first one wins and the others use its groups. The record is only changed by conditional
  updates, at `SERIAL` with `QUORUM`; node rows are written by their node only, with plain `QUORUM` writes.
- **Steps.** The current group is `step` modulo the number of groups. A node of the current group whose serving
  generation does not match `definition` checks its free disk and builds. Too little room is a failure of that node,
  not of the group.
- **Advance.** Every node polls the record once a minute. Any node may advance `step`, with a condition on its current
  value, when each node of the group has switched or failed for this definition, or has no live lease and
  `generation_build_group_timeout` (default 1 hour) has passed since `step_started_at`. After `last_step` the state is
  `done`.
- **Failures.** When more than `generation_build_max_failures_percent` (default 10) of the nodes of a group have failed,
  the state becomes `paused` with an alert, and the next group does not start until an operator resumes. On a failed
  node only the new path indexes are failed; the old generation keeps serving.
- **Down, slow or cut off nodes.** A node that was down builds when it returns, whatever the step. A node that cannot
  read the record or renew its lease keeps building: its work is local. If the record cannot be read at all, no new
  build starts.
- **A second schema change** during a build updates `definition` and sets `last_step` to `step` plus the number of
  groups. Nodes that have not started build the new definition directly; nodes that are building finish, and build
  again when their group comes round. Path indexes created close together are thus coalesced.
- A node that joins or replaces another builds at the current definition as part of its bootstrap, outside the
  groups. Repairs and topology changes are allowed throughout.
- `nodetool json_index builds` shows the record; `builds pause`, `builds resume` and `builds start --force` (this node,
  now) act on it. `builds cancel` sets the state to `cancelled`: every node deletes its unfinished generation, a node
  that had switched keeps the new one, and the path index is not queryable until it is dropped or a build is started
  again.

## 12. Lifecycle

| Event | Behaviour |
| :--- | :--- |
| Drop table, drop the document index | status `DROPPED`; cancel builds; close the shards and stores; delete `json_index/`. An error from a writer or a merge of a dropped generation is ignored. If the node dies first, the next opening of the table deletes the directory (section 9.3) |
| Add or drop a path index | section 9.4 |
| Truncate | see below |
| Restart | [section 6.5](04-WRITE-PATH.md), then section 9.3 |
| Snapshot | see below |
| Bootstrap, replace | section 9.2 |
| Decommission, range movement | streaming on the receiver (section 9.2), cleanup on the others, shards merged or split as they shrink or grow |
| Failure | [section 6.6](04-WRITE-PATH.md) |
| Disable, enable | [section 8.2](04-WRITE-PATH.md): a gap for every shard, from the epoch at the disable to the one that is current after the write-order barrier of the enable |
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
   flush that finished meanwhile is not in the list. Builds stop at their next window. A marker left by an earlier
   truncate is superseded and its remaining work cancelled;
2. in the truncate task, which runs after the sstables are dropped: a barrier in the table's queues. Every queued
   entry is dropped. A write still running enqueues its entry after its memtable update, behind the barrier;
3. open a **gap** for every shard, up to the current epoch: it stands for the entries dropped in step 2 and for the
   writes that had lost to a document that is about to go. Sstables that survived become pending;
4. delete every document of every shard (`IndexWriter.deleteAll`), empty the vector stores (a barrier on their insert
   queues, running freezes and compactions cancelled, an empty manifest), clear the version maps, refresh, **commit
   every shard**, write `truncate applied`, delete the files of the vector stores, now that no commit has a document
   that names their vectors, release the barrier. **The task never throws**: the base table saves its truncation
   record after it, and an index error must not prevent that;
5. outside the task: flush, build the pending entries as any other, write `truncate cleared`.

`truncate applied` also removes the dropped ids from the known sstables and from the pending set, retires the epochs
dropped with their memtables, and puts a building generation back to its first window: a build never indexes a
truncated row from a reference it still holds, since its sources were cancelled in step 1.

The survivors are the writes of a short time: they are reported *incomplete* when they hold less than one
`build_window_bytes`, *not indexed* otherwise. The gap of step 3 follows the same rule.

At startup, a marker that is not applied means one of two things. The base table drops the listed sstables in one log
transaction, so:

- **all of them are gone**: the truncate happened, and steps 3 to 5 run (without a gap: the replay of the commit log
  indexes the surviving writes);
- **any of them is live**: it never happened for the base table, and the marker is cleared. One exception: ids whose
  data directory is missing are not counted.

On a running node, if the snapshot or the drop of sstables fails after the notification, the task never comes: the
same test runs after `truncate_marker_timeout`, and the stopped builds resume.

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
   journal**, one file with one checkpoint, from the state of step 1 and the set of linked sstables, with a sequence
   not below any named by the pinned commits; release the pins.

- The index is thus never ahead of the sstables, except for documents of the memtables that were not flushed. Their
  epochs are open in the snapshot's journal, as they were in step 1, and become placeholders when it is opened.
- A linked sstable that the state of step 1 does not know, and that no rewrite recorded since explains, arrived in
  between: it is pending. A generation being built is left out.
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
  groups fields by format, so the per-field formats add one set for `_pk` and one for the version doc values, not
  files per path): about 40,000 mapped files for 30 shards of 50 segments, twice that during a generation build.
- **Mapped files are a hard limit** (`vm.max_map_count`, 65,530 by default on Linux; Cassandra asks for 1,048,575 but
  only warns). The index estimates its maps from its segments and refuses to create a shard, to split or to start a
  build when the process would pass `max_mapped_files_percent` (default 80) of the limit, with an alert. A mapping
  that fails for this limit is reported with its own reason, not as a disk error.
- Index reservations for merges, builds and splits go through the free-space accounting of the data directory
  that sstable compaction uses.
