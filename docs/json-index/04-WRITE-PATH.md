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

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 6, 7, 8; section numbers are shared by all the documents.

## 6. Write path

`Group.handles`: `UPDATE` only. `COMPACTION` and `CLEANUP` are not handled, no flush observer or sstable component
is produced, and `notifyIndexerAboutRowsInFullyExpiredSSTables` returns false.

### 6.1 Inputs

The version of a document comes only from:

- the JSON cell given by `insertRow` / `updateRow`: a value, an expiring value or a cell tombstone. An event
  without the JSON cell is ignored;
- `partitionDelete`, which is what a CQL `DELETE` produces on these tables. Row deletions and range tombstones
  are not reachable from CQL here; they are handled the same way;
- a **base read by the indexer**, for a refresh entry (section 6.3).

Memtables do not deliver everything: a deletion or a cell that loses to what the memtable holds can be dropped.
In those cases the document already holds the winner. The row liveness is ignored: it does not shadow cells.

### 6.2 Versions and last write wins

Writes arrive out of order (hints, repair, replay, build). The index decides with **Cassandra's own rules**, from
what the indexer receives and what the document stores in `_ver`. Applied in this order:

1. A stored tombstone or expired document that is **purgeable** (section 7) loses to any write. A document
   admitted this way with a timestamp older than the index retention is marked `_late` (section 7).
2. Higher timestamp wins. A deletion wins over a value with the same timestamp; of two deletions with the same
   timestamp, the higher deletion time is kept. **An incoming deletion that wins is always applied**, also when it
   is already purgeable.
3. Same timestamp, two values: tombstone, then expiring, then live; then the higher local deletion time; then the
   lower TTL.
4. Same timestamp, expiration and value hash: the same write again; skipped.
5. Still tied (same timestamp, different values): the index cannot compare the values. It indexes the new one and
   sets `_recheck`; the next write that **wins** under rules 1 to 3 clears it.
6. A write that reaches a **placeholder** (`_reindex`, section 6.5) is indexed, and the document keeps `_reindex`
   and `_recheck`: the placeholder has no version to compare with. Only a refresh entry clears them.
7. A write that **loses to a `_late` document** triggers a refresh entry for the key.

Rules 2 to 4 do not depend on the order of arrival. Rules 1 and 5 do: they only produce candidates the matcher
re-checks, but aggregations can differ between replicas because of them.

### 6.3 Indexer queues

```mermaid
sequenceDiagram
  participant W as write thread
  participant Q as queue of the shard
  participant I as indexer thread
  participant L as shard (Lucene)
  W->>Q: prepareWrite: reserve space, or downgrade to a refresh entry, or fail
  W->>Q: Indexer: add a hidden entry (key, cell or deletion, epoch)
  W->>Q: completion: publish the entry
  I->>Q: take
  I->>L: look up the stored version (map, bloom, reader)
  I->>L: apply section 6.2 with one atomic update
```

**Two kinds of entries.**

- A **write entry** carries the key and the cell or deletion.
- A **refresh entry** carries the key only, about 100 bytes. When the indexer thread dequeues it, in the key's
  own order, it reads the **unfiltered base row, memtables and tombstones included**, and replaces the stored
  document with what it read, unconditionally. This is correct because every entry already applied for the key
  was published after its memtable update, so the read sees those writes; a write the read does not see has its
  own entry behind in the queue. A base tombstone becomes a tombstone document; no base data at all deletes the
  document.

  Refresh entries are the single repair mechanism: admission overflow (below), placeholders (section 6.5),
  reconcile ([section 9.3](05-BUILDS-LIFECYCLE.md)), late documents (section 7), keys a coordinator found stale ([section 10.4](06-READ-PATH.md)), a memtable
  update that failed after it was applied.

**Admission.** Each shard's queue is bounded **in time**: entries × measured service time may not exceed a third
of `flush_wait_timeout`, inside the node-wide byte budget `queue_space`. One slow shard cannot use the table's
share, and a full queue drains before a flush gives up on it. `prepareWrite` receives the `WriteOptions`, which
tell replay, hints, read repair, Paxos commits and streams apart from client writes; batchlog replay to a remote
replica and remote Paxos v2 commits arrive as ordinary mutations and are treated as client writes.

| Write | Shard queue full |
| :--- | :--- |
| Client write received from another coordinator | fails with an overload error before anything is persisted. The coordinator already hints a replica that answered with a failure (verified in `AbstractWriteResponseHandler.onFailure`), within the hint window and the per-host hint size |
| Client write on the coordinator's own replica | **never fails for the index**: the coordinator does not hint itself, so a rejection would lose the write locally while the client sees success. The write is applied and a refresh entry is enqueued |
| Commit log replay | waits: nothing else uses the mutation stage then |
| Hints, batchlog replay, read repair, Paxos commit, streaming through the write path | never waits and never fails: the write is applied and a **refresh entry** is enqueued from a separate allowance (`refresh_queue_space`) |
| Any, when the refresh allowance is full too | the write is applied and the shard's token range is marked **dirty** in memory and in the journal: it is reconciled ([section 9.3](05-BUILDS-LIFECYCLE.md)), and reported as not indexed past `max_dirty_keys` |

- **No write ever waits on a mutation-stage thread.** Hints, read repair, Paxos commits and client writes share
  that stage: a wait would stall every table of the node, and base reads waiting on read repair with them.
- A mutation that touches several JSON tables reserves all of them or none.
- The overload exception is added to the rate-limited log statements: no stack trace per write. A metric counts
  writes rejected, writes downgraded to refresh entries and dirty ranges.
- Live writes, refresh entries and builds have separate budgets: builds wait when theirs is full and cannot make
  client writes fail.

**Completion.** The `Indexer` adds its entry **hidden**. A new callback on the `Indexer` (not on `PreparedWrite`:
an indexer can exist without a prepared handle when the index becomes writable during the write) is called inside
`ColumnFamilyStore.apply`, right after the memtable put, within the write order group:

- success: the entry is published;
- failure: the entry is replaced by a **refresh entry**. An exception can follow a memtable update that did
  succeed (memory accounting, flush signalling), so cancelling could lose a write the memtable holds.

Because completion runs inside the write order group, no entry of a memtable can be published after the flush of
that memtable has passed its write barrier. A node that dies between enqueue and completion loses the queue; the
commit log decides. The write thread parses nothing and never calls Lucene.

**Indexer threads** (`indexer_threads`) form a pool. A shard's queue is drained by **one thread at a time** (two
for a large shard, by key hash), in batches: entries of a key are applied in order without a key lock, a shard
has one or two Lucene indexing buffers, and a thread blocked on one shard does not hold up the others.

- A queue has three priorities: entries of a memtable being flushed, then live writes and refresh entries, then
  build, stream and rescan entries. Two entries of one key can therefore be applied out of their arrival order.
  That is safe: write entries are compared by version (rules 2 to 4), refresh entries read the base row when they
  are applied, and a purge replacement checks that the stored version is still the one it saw; rules 1 and 5
  only produce candidates.
- **Builds have a guaranteed share** of indexer time (`build_share`, default 20%), raised to 50% for a shard whose
  absence makes ranges not indexed, so a rebuild finishes under sustained live load.
- Range operations (cleanup, split, truncate, purge) put a **barrier** in the queues of the shards they touch. A
  barrier covers every priority, waits for the hidden entries published before it, and counts entries taken by a
  thread but not yet applied. The flush wait counts the same.
- **Every replacement of a document goes through the shard's queue**: writes, refreshes, and the purge pass's
  replacement of expired documents (section 8.1).
- A shard whose thread makes **no progress** for `shard_stall_timeout` is failed (section 6.6).

**Lookup** of the stored version of a key, in this order (the reverse order could miss a key when a refresh
publishes between the two steps):

1. the in-memory map of the keys written since the last refresh of the shard (two maps swapped at refresh);
2. per segment of the shard's reader: the `_pk` bloom filter, then a term seek only where the bloom answers
   "maybe". The reader shows tombstone documents (hard live documents, not the soft-delete view).

**Update.** Deleting the old document and adding the new one must be **one atomic operation**: a commit or a
refresh between two separate calls could expose, or after a crash persist, a key with no document. The indexer
uses Lucene's `updateDocuments` with a delete term on `_pk` (a delete query on the term and the full key for
hashed keys), which Lucene guarantees atomic for readers and commits. The delete is resolved by Lucene through the
same bloom-filtered postings. A deletion writes a **tombstone document**: system fields only, soft-deleted from
the start.

**Merges never run on indexer or flush threads.** Each shard's writer has a merge scheduler that only submits to
the node-wide merge executor and never stalls its caller; back-pressure comes from the shard's own backlog of
segments, through admission. The scheduler checks for aborts, so `deleteAll` and a split do not wait for a 5 GiB
merge. The executor runs the smallest merges first, with a slot reserved for them, under one rate limiter
(section 8.1).

### 6.4 Visibility

Near-real-time, as in OpenSearch. A shared scheduler refreshes each serving shard every `refresh_interval_ms`
(default 1000) when it has at least `refresh_min_bytes` pending, and in any case every `refresh_max_interval_ms`
(default 5000): a shard that receives a trickle does not produce a tiny segment per second. A shard that is being
built is refreshed by memory only. A search never refreshes. A write becomes visible to index queries after its
time in the queue, plus the refresh, on each replica independently. Metrics expose the queue delay and the
refresh lag.

- A delete or update not visible yet: the stale hit is rejected by the matcher on the base row.
- A new row, or a row that starts matching: missed until visible, even at `QUORUM` after a `QUORUM` write.

Two ways around the lag:

- a query restricted to a partition key in CQL, or by a top-level `_id` equality, never uses Lucene;
- `"refresh": "wait_for"`. The coordinator sends, with each replica request, **the time elapsed since the query
  started**; the replica computes `T = its own clock − elapsed`, so no clock is compared across nodes, and network
  delay only makes `T` later, which is safe. Each shard publishes a watermark, "every entry enqueued before T is
  visible", which also advances on an idle shard. A request that arrives before the watermark passes `T` is parked
  **without a thread** and re-submitted to the read stage when it does; later rounds of the same query pass at
  once. Limits: at most `refresh_wait_max_requests` parked requests, beyond which the request fails with its own
  reason; a parked request whose deadline expires times out as a read does.

  What it gives: for an **unsorted** filter at a level whose replicas overlap those of the write, a query sees
  the writes acknowledged before it started. For a search-verb query it waits on the one replica searched, which
  may not have received the write. It has no effect on point reads, which need none.

### 6.5 Durability

Each memtable gets an **epoch**: (boot counter, sequence), so a restarted node never reuses a number. The boot
counter is in the journal and also in every shard's commit data, so a lost journal restarts above the highest
one. Queue entries and the documents they produce carry it in `_epoch`. A document produced by a scan of sstables
only carries 0.

A document produced by a **refresh entry** may describe a write of the current memtable or of one still being
flushed: it carries the epoch current when it was enqueued and a "read-produced" mark, and counts as confirmed
only when **every epoch up to that one** is confirmed.

**Flush.** `getBlockingFlushTask(Memtable)` runs on a flush thread the whole node shares, so the index does as
little as possible there:

1. it waits until the queues hold no entry of that memtable, at most `flush_wait_timeout` (default 30 s);
2. it asks the index's **commit executor** to commit every shard that received one, in parallel per data
   directory, and waits for the remainder of the same timeout. Lucene's commit runs and syncs on its caller, so
   it must not be the flush thread: one stuck disk would stop the flushes of every table;
3. **on expiry it returns**. The shards that are behind are not failed: the journal records the flushed sstables
   as **pending for those shards** ([section 9.3](05-BUILDS-LIFECYCLE.md)), before the commit log segments can be discarded. They become
   covered when those shards commit past the epoch; after a crash their incremental build repairs the shards.
   Other tables can still wait up to the timeout behind a slow index: that is the residual cost of sharing the
   flush thread;
4. **it never throws.**

- A commit syncs the files it has not synced yet: the shard's directory remembers what it already synced, where
  Lucene would call `fsync` on every file of every segment again.
- **An epoch is confirmed only when its sstables are live and every shard committed it.** The flush transaction
  records "epoch E produced sstables S" in the journal **before it commits** (the lifecycle hook of section 13,
  extended to flush and stream transactions, which do not go through the table's tracker). The confirmation is
  one atomic journal record: the epoch, the sstables covered, the shards behind. A memtable dropped without a
  flush (truncate) is not confirmed. The journal keeps the **set** of confirmed epochs: a failed flush leaves a
  hole.
- **If a journal record cannot be written**, nothing is confirmed, the table's JSON indexes become not queryable,
  an alert is raised, and the base operation (flush, compaction, stream) proceeds. The journal keeps reserved
  space for such records.

**Startup.** The index registers synchronously when the table is opened, before commit log replay. A failure
there marks the index failed and returns; it never stops the node.

1. Open the journal and the shards at their last commit.
2. Find the documents of unconfirmed epochs (a points query on `_epoch` for the complement of the confirmed set)
   and replace each, in one Lucene commit, by a **placeholder**: `_pk`, `_token`, `_recheck`, `_reindex`, and the
   document's vector ids. Such a document may describe a write the base table lost (crash during a flush,
   periodic commit log sync, `durable_writes = false`). The placeholder makes the key a candidate of every filter
   query, and it is durable. The cost is linear in the placeholders: about the writes of one or two memtables.
3. Commit log replay goes through the indexer as ordinary writes, in a new epoch.

After the node has joined, a background task enqueues a **refresh entry** for every placeholder, with the
guaranteed share of builds. Until it is done:

- placeholders do not count toward `max_rejected_candidates` (they have their own bound, below);
- a shard holding more than `max_placeholders` of them (default 100,000) reports its range as **not indexed**
  ([section 10.6](06-READ-PATH.md)): the node is not chosen for it while it would fail or crawl;
- vector and BM25 search cannot return a placeholder's row at its right rank ([section 3.2](01-ARCHITECTURE.md)).

Crash points:

| Crash | Outcome |
| :--- | :--- |
| Before the commit log append; after it and before the entry is published | nothing indexed; replay decides |
| During the flush wait or between two shard commits | documents of an unconfirmed epoch: placeholders |
| After the shard commits, before the flush transaction commits | the same |
| Between the flush transaction's commit and the notification | the journal has "epoch E produced S": confirmed at startup if every shard committed E, else S is pending for the shards behind |
| During replay, during the background refresh, a second crash | placeholders are durable; refresh entries are idempotent |
| Unsynced commit log tail, `durable_writes = false` | covered by the placeholders; the atomic update and the purge rule of section 7 close the cases where a document would be missing under a confirmed epoch |

### 6.6 Failures

| Failure | Behaviour |
| :--- | :--- |
| Invalid JSON, a document over a limit | rejected by `Index.validate` on the coordinator. A document that reaches the indexer anyway is indexed as [section 4.5](02-DOCUMENT-MODEL.md) says (invalid JSON: system fields only, no `_doc`) |
| Lucene rejects one document without closing the writer | a placeholder with `_recheck` is indexed for the key |
| The indexers or a commit are **slow** | nothing fails: admission slows writes down, a flush leaves its sstable pending (section 6.5) |
| Tragic `IndexWriter` event, a failed commit or merge, corruption found by a search, a thread without progress for `shard_stall_timeout`, the document limit of a shard | the **shard** is failed |
| Disk full | client writes for the shard are refused before the disk is full (free space under a margin); if it happens anyway the shard is failed and rebuilt only when free space covers the shard plus a margin, with back-off |
| I/O error on the index files | the shard is failed; a real disk error also goes to the disk failure policy. A checksum or format error in an index file does not |
| The journal cannot be written | section 6.5 |

- **A failed shard** is a mark in memory and in the journal; its writer is closed asynchronously (closing waits
  for the commit lock a stuck sync may hold). Entries for it are dropped: the base table has them. The other
  shards keep indexing **and serving**: the node reports the failed shard's token range as not indexed (section
  10.6).
- **Repair without a rebuild.** A failure without corruption (a stall, a full disk, a tragic event on the writer)
  reopens the shard at its last commit and treats the sstables flushed since as pending for it: minutes.
- **Rebuild.** Otherwise the shard is rebuilt alone: a new empty shard for the slice, live writes routed to it, a
  scan of the slice's token range ([section 9.1](05-BUILDS-LIFECYCLE.md)). Sstables are scanned by range, so the scan reads one shard's
  share of the data. Indexing a full shard takes one to four hours on one thread; a rebuild uses all the build
  threads on the shard (the scan is cut in sub-ranges by key hash).
- A shard that fails again for the same reason backs off; after `shard_rebuild_max_attempts` it stays **failed,
  needs operator**.
- A per-table metric counts `_recheck`, `_trunc`, `_reindex` and `_late` documents.

### 6.7 Cost and resources

On the write thread: a space reservation, an enqueue, a completion. The budget "well under one order of
magnitude" then applies to **sustained throughput**: indexer threads must keep up, or admission fails client
writes.

Estimates per document, to be measured:

| Work | Cost |
| :--- | :--- |
| Parse 1 KB | 3–10 µs |
| Per indexed value | 0.3–1 µs |
| Lookup | a map probe; one bloom probe per segment (30–60); about one term seek and one doc-value read for an existing key |
| Merges, in the background | each byte rewritten 3–4 times across the tiers, plus the rewrites that reclaim replaced versions: about 5 more at 20% tolerated deletions for a uniform update workload |

That is roughly 60–150 µs of indexer time for a 20-path document, against 20–50 µs for the replica write itself,
and proportionally more for wide documents. With 4 KB documents of 200 values the estimate is 0.3–0.5 ms: 20,000
documents per second per node then need 6 to 10 indexer threads.

**Merge throughput is what bounds sustained ingest.** Index bytes written per second ≈ ingest bytes × (tier
rewrites + rewrites for deletions): 20,000 documents per second at 2.2 KB of index each is 44 MB/s of new
segments and 180–350 MB/s of merge writes. The merge rate limit is the index's own, not the compaction
throughput; its default is derived per data directory from the storage type, with a guaranteed share for live
merges and the rest for builds, splits and rebuilds ([section 20](09-OPERATIONS.md)). `deletes_percent_allowed` (5 to 50) trades disk
for merge work on update-heavy tables.

To measure from phase 1, on both memtable types: CPU and allocation per write for 10, 100 and 1000 values;
saturation throughput over an hour with refresh and merges on; queue delay; refresh time; commit time at flush;
segments per shard; merge bytes per ingested byte; lookup cost with a cold page cache; bytes of index per
document.

**Heap.** The data is read through memory mapping. What the index keeps on heap, for a dense node (31 GB heap,
600 million documents, 30 shards):

| On heap | Size | Example |
| :--- | :--- | :--- |
| Budgets: indexer queues, Lucene indexing buffers, version maps, vector budgets when a vector index exists | settings ([section 20](09-OPERATIONS.md)): about a fifth of the heap without vectors, a third with | 6–10 GB |
| Memtables (not the index's) | a quarter of the heap by default | 7.8 GB |
| Live-document bitsets | 2 bits per document per open reader generation, cloned when a segment receives a deletion after a refresh (a 5 GiB segment: about 0.6 MB per clone, at most one per segment per refresh). **Grows with the index**: the accepted exception. Metric: `live_docs_bytes` | 0.2–0.8 GB |
| Reader state | per segment and field: 0.5–1 MB per segment with 200 dedicated paths, about 50 MB per shard; doubled during a generation build | 1.5–3 GB |
| Vector stores | [section 14.2](07-SEARCH.md) | |
| Per query | candidates of one page; node-wide budgets for search merges, aggregations and vector filters | 1 GB |

A startup check compares these with the heap and refuses to open more shards than `max_shards_per_node` (derived
from the heap: 1 per 256 MB) allows; beyond it shards are not split further and an alert is raised. Lucene's
JVM-wide query cache is disabled; filters are mostly per query (token intervals, expiration).

Threads: indexer threads; a commit executor; one merge executor for all tables; one build executor (not the
shared index-build executor, which SAI and repair streams need); a search executor. Off-heap: shards are
memory-mapped and compete with sstables for the page cache ([section 18.3](08-SCALABILITY.md)).

## 7. TTL and tombstones

- **Expiration** is evaluated against the `nowInSec` of the read command, as the base table does: a document is
  live when `_ldt > nowInSec`. Segments whose lowest `_ldt` is in the future skip the check. Only the cell's
  expiration counts. A legacy cell with an invalid deletion time is indexed as not expiring, with `_recheck`.
- An expired document or a tombstone still wins against older writes until it is purgeable.
- **Purgeable** in the index: `_ldt <= now`, **and** `_pb < now - retention`, **and** the document's epoch is
  confirmed. The first condition matters because for an expiring cell `_pb` is its write time. The third matters
  because a tombstone of an unconfirmed epoch can still be lost by the base table in a crash, and the index must
  then not have purged the version it replaced.
- **Retention** is `min(index_gc_grace, the table's current gc_grace_seconds)`, read live. `index_gc_grace`
  defaults to 3 hours, the hint window. The base table keeps tombstones for `gc_grace_seconds` (10 days) because
  it has nothing else to stop old data from resurrecting; the index has the base row. Keeping 10 days of expired
  documents would make a table with a 1-day TTL hold eleven times its live data in the index.
- **What a shorter retention needs.** After the index purged a tombstone, older data that arrives later (repair,
  an old hint, an import) is admitted as live although the base table still has the tombstone. For row queries
  that is a stale entry, rejected on the base row. But it also leaves the index with a version the base table
  will later purge, and a write with a timestamp between the two would then be accepted by the base table and
  rejected by the index: a live row hidden for good. So:
  - a document admitted with a timestamp older than `now - retention`, over a missing or purgeable version, is
    marked `_late`;
  - a write that loses to a `_late` document does not trust the index: it triggers a **refresh entry**, and the
    base row decides (rule 7 of section 6.2);
  - index-only counts and aggregations include stale `_late` entries until the key is written again or the shard
    is rebuilt.

What happens in the base table without telling the index:

| Event | Index |
| :--- | :--- |
| Tombstone purge, expired cell turned into a tombstone, `garbagecollect`, fully expired sstable dropped | correct |
| `only_purge_repaired_tombstones`, purge delayed by overlap | stale entries possible; row queries correct |
| `gc_grace_seconds` raised after the base purged, forced compaction ignoring `gc_grace`, `unsafe_aggressive_sstable_expiration`, scrub dropping data | the base can hold data the index hides or lacks; rebuild the shards concerned (`nodetool json_index rebuild` accepts a token range) |

## 8. Index compaction

### 8.1 Merges and purge

- **Replaced versions** are hard deletes, reclaimed by a tiered merge policy with explicit settings.
- **Tombstone documents** are Lucene soft deletes kept by a retention policy while not purgeable and dropped by
  the first merge afterwards.
- **Expired documents** are hidden by the `_ldt` filter.
- A periodic **purge pass** per shard, incremental: each step works on a window of `_ldt` or `_pb` since the
  previous pass, so it does not re-match what it already handled; an occasional full pass covers the rest:
  - **expired documents** in the window become tombstone documents (system fields only), so their terms and doc
    values stop costing disk and merge work. Each replacement is an entry in the shard's queue for the key, so
    it cannot race a live write; the tombstone keeps the document's `_epoch`;
  - **purgeable documents** in the window are deleted by query on the purge condition of section 7. A document
    matches by its own fields, so the pass cannot hit a newer version; the vector ids of what it deletes are
    marked dead first ([section 14.2](07-SEARCH.md));
  - it asks for a merge of the segments whose purgeable soft deletes exceed a threshold.
  No purge runs in a shard that is being built for anything newer than the build's start, and rule 1 of section
  6.2 is off there: the scan could otherwise index an old row over a deletion that was purged meanwhile.
- The merge policy is the index's own: it wraps Lucene's soft-delete retention policy, caches the retained counts
  per segment and deletes generation (Lucene's recomputes them with a query at every call), excludes hard-deleted
  tombstones from them (after a split or a cleanup they would otherwise never trigger a merge), and adds the
  purge trigger.
- Merges keep the token sort; they take Lucene's sorted merge path, whose CPU cost is part of the measurements.
- **Rate and threads.** `merge_threads` and `merge_throughput` are the index's own ([section 20](09-OPERATIONS.md)). Index merges and
  sstable compaction reserve disk space from the same accounting of the data directory, so the two cannot both
  count the same free space.

### 8.2 Operations

- Builds, merges, splits and purge appear in `compactionstats` under a new operation type. They are not stopped
  by sstable operations and do not mark sstables as compacting. They stop on user request (`nodetool stop`),
  truncate, drop and shutdown. Stopping a build pauses it; it never fails the index; `nodetool json_index resume`
  restarts it.
- `nodetool json_index`:

| Command | Effect |
| :--- | :--- |
| `status` | per table and shard: state, size, queue delay, pending sstables, dirty ranges |
| `disable [table]`, `enable [table]` | the **kill switch**, per node, persisted in the journal, immediate. Disabled: queues dropped, no admission, nothing waits at flush, the indexes report not queryable. Enabling makes every sstable written meanwhile pending, or rebuilds when too much changed. `json_index.disabled_on_startup` does the same for the whole node |
| `disable_reads`, `enable_reads` | keeps indexing, stops serving |
| `rebuild <table> [token range]` | rebuilds the shards of the range inside the serving generation, without marking the index non-queryable. The existing `nodetool rebuild_index` (no range, marks the index building) rebuilds every shard |
| `builds`, `pause`, `resume`, `start --force` | generation builds across the cluster ([section 9.4](05-BUILDS-LIFECYCLE.md)) |
| `upgrade_format` | [section 19](09-OPERATIONS.md) |
| `relocate` | moves shards between data directories ([section 3.1](01-ARCHITECTURE.md)) |
| `set <table> <setting> <value>` | per-table override of a node-wide setting ([section 20](09-OPERATIONS.md)) |
| `forcemerge <table>` | expunges deletions shard by shard (`forceMergeDeletes`); needs room for one shard |
| `verify <table>` | checks the checksums of every segment |

- **Virtual tables**: per index and node, the readiness view of [section 5.1](03-CQL.md); per generation, its format, fields
  and build state; per shard, its directory, state, documents and pending documents, segments, size, queue delay,
  refresh lag, build progress; per vector store, its segments, vectors, dead fraction and queue; per table,
  covered and pending sstables, dirty ranges, reconcile progress, pre-join indexing progress, counts of
  `_recheck`, `_trunc`, `_reindex` and `_late` documents.
- The index size is part of `tablestats`.

### 8.3 Cleanup

The per-key cleanup callbacks are ignored. A new hook, `Index.Group.onCleanup`, is called when `nodetool cleanup`
of the table **has finished** a set of ranges: a barrier in the queues, then the ranges the node owns or is
receiving are computed (after the barrier, so a range that starts arriving meanwhile is not deleted), then every
document outside them is deleted by query, the map entries removed, and the shard refreshed before the barrier is
released. A cleanup that was interrupted deleted nothing in the index.

Until cleanup runs, documents of ranges the node no longer owns stay in the shards; the size metrics report them
separately, and they count toward neither splitting nor merging shards.

### 8.4 Cost for the base table

Sstable compaction is not slowed by index callbacks. This fork disables cursor compaction for any table with an
index; a change keeps it enabled when no index group handles `COMPACTION`, none produces flush observers or
sstable components, and no index asks for rows of fully expired sstables.
