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

# JSON index design: architecture, shards and guarantees

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 2, 3; section numbers are shared by all the documents.

## 2. Table restrictions

`CREATE INDEX` is rejected unless all of these hold:

- no clustering columns, no static columns, no counters, not compact storage (checked on the internal metadata);
- the target is a regular `text` column, not masked;
- the partitioner is `Murmur3Partitioner` (the token is stored as a `long`);
- the memtable type flushes and replays the commit log (`PersistentMemoryMemtable` is rejected);
- the table has no encryption at rest: the index files would hold keys, terms and vectors in clear. Index
  encryption is not designed yet;
- the table has no materialized view (a view changes how streams and writes reach the table; not designed);
- no custom `IndexBuildDecider` is configured (CNDB);
- every node of the cluster runs a release that has the index, and `storage_compatibility_mode` is not before 5.
  An unknown minimum version is a rejection. This test runs at `CREATE INDEX` only;
- for the first JSON index of a cluster: the operator has set `json_index.enabled` ([section 19](09-OPERATIONS.md)). **Creating the
  first JSON index is a point of no return for the release that introduces it**: an older release cannot load a
  schema that names the index class. The runbook step before a rollback is "drop the JSON indexes".

While a JSON index exists, `ALTER TABLE` to an unsupported memtable type, to an encrypting compressor, or adding a
mask to the column is rejected, and so is `CREATE MATERIALIZED VIEW` on the table. These checks run in the index's
option validation, which runs on every `ALTER TABLE`; the document index always has options (its defaults are
written at creation), so the validation is never skipped. `cdc = true` is allowed: streamed data then arrives
through the write path ([section 6.3](04-WRITE-PATH.md)).

The partition key may have any type and any number of columns. LWT conditions on the JSON column work as on any
`text` column; they do not use the index.

Consequences the design relies on: one row per partition, so **one Lucene document per partition key**; the
indexed value is one cell, so the document has **one version** ([section 6.2](04-WRITE-PATH.md)).

## 3. Architecture

```mermaid
flowchart LR
  subgraph node
    W[write path<br/>Indexer] -->|enqueue| Q1[indexer queues<br/>FIFO per key]
    B[build / stream scan] -->|enqueue| Q1
    Q1 --> IT[indexer threads<br/>one at a time per shard]
    IT --> SH[(shards: one Lucene index<br/>per token slice, sorted by token)]
    IT -.refresh entry: read the base row.-> T
    M[merges + purge] --> SH
    S[Searcher] --> SH
    S --> T[(base table<br/>authoritative row)]
  end
  C[coordinator] -->|range read or search verb| S
  C -->|fetch by key, replica filtering protection| T
```

- `JsonIndex implements Index`: one instance per CQL index. `JsonIndexGroup implements Index.Group`: one per table.
  It owns the table's index and builds the `Indexer` and the `QueryPlan`. Flush, truncate and invalidate tasks are
  called once per index: only the document index acts, and only it prepares writes.
- **One logical index per table**, shared by all its JSON indexes. A **generation** is one complete copy of its
  Lucene side; normally there is one, two while the set of Lucene fields changes ([section 9.4](05-BUILDS-LIFECYCLE.md)).
- **Indexing is asynchronous**: the write thread enqueues, indexer threads parse and update Lucene ([section 6.3](04-WRITE-PATH.md)).
- `JsonMatcher`: an in-memory evaluator of a query on one JSON value. It runs wherever a row is read: on replicas
  for every candidate of a filter query, and on coordinators.
- **The engine.** Everything that touches Lucene types (documents, queries, collectors, merge policy and
  scheduler, analyzers, per-field formats) sits behind a Lucene-free interface, `ShardEngine`: apply a batch,
  commit, refresh, search an expression, count, aggregate, merge, split. The index's Lucene is its own artifact
  ([section 19](09-OPERATIONS.md)).
- **The journal** ([section 9.3](05-BUILDS-LIFECYCLE.md)) is the only durable state outside the Lucene commits and the vector stores.

### 3.1 Shards

A generation is split into **shards**: one Lucene index per slice of the token ring. Write cost, query cost per
page, heap and recovery time follow the size of one shard, not of the node. Vector stores are cut separately
([section 14.2](07-SEARCH.md)).

- **Target size**: `shard_target_size` (default 64 GiB) or `shard_target_documents` (default 200 million),
  whichever is reached first, with segments of at most 5 GiB: 30 to 60 segments per shard. A node with 2 TB of
  index has 20 to 30 shards. Smaller shards multiply fixed costs: a refresh, a commit, a queue and reader state
  per shard, and one seek per segment and clause per query. Lucene's limit of 2,147,483,519 documents per index
  is far away.
- **Shards live on the data directories.** `DiskBoundaries` splits the node's token ranges across its data
  directories. The boundaries are used **to place new shards only**. They change on every ring change and when a
  directory is marked unwritable; existing shards do not move for that. A shard is relocated only by an operator
  command or when the imbalance between directories passes `shard_relocation_imbalance`, with this protocol: pin
  a commit, copy its files, copy the segments written meanwhile, take a short barrier for the last difference,
  switch in the journal. A failed disk fails only the shards it holds.
- **Creation.** An empty table starts with `max(1, indexer_threads / data directories)` shards per directory, so
  that indexing is parallel from the first write. A generation built for an existing table, and a bootstrapping
  node, start with `size estimate / target` shards, cut from the ranges the node owns or is receiving
  (`SortedLocalRanges` knows the pending ranges during bootstrap).
- **Split in place.** A shard is split at its median token when the documents of the ranges the node owns pass
  its split threshold: the target times a factor drawn per shard between 1.5 and 2.5, so that shards of the same
  age, on all replicas, do not split in the same hour. 25% of Lucene's document limit, counted with
  `IndexWriter.getPendingNumDocs`, is a second trigger. The median is the median of each segment's middle `_token`
  doc value, weighted by live documents.
  1. A barrier in the shard's queue, covering every priority and waiting for the hidden entries published before
     it ([section 6.3](04-WRITE-PATH.md)). The shard refreshes, which empties its version maps, and commits. Running merges are
     aborted (commit, then `rollback()`: `close()` would wait for them).
  2. Startup-safe preparation: two target directories are emptied, then every file of the commit except
     `write.lock` is hard-linked into both.
  3. Each half opens its writer, deletes the other half's token interval by query (one range delete, the shard is
     sorted by token; a delete by query also reaches tombstone documents) and **commits**.
  4. The journal switches to the two halves, which inherit the dedicated paths and the `wait_for` watermark. The
     barrier is released: queued entries are **routed by token when they are dequeued**, so none targets a shard
     that no longer exists. Queries in flight keep the old reader until they finish; every search restricts by
     the slice of its shard.
  5. Merges reclaim the space. A linked file is freed only when both halves have rewritten it; the tiered policy
     picks a half-deleted segment by its prorated size and stops within `deletes_percent_allowed`.

  A crash at any step leaves directories the journal does not name: startup deletes them. No JSON is parsed and no
  sstable is read. Extra disk during a round approaches the size of the shards being split: the space is reserved
  first, linked files are counted once, and a node starts the next split only when the previous one has reclaimed
  its space.
- **Merge.** Two adjacent shards on the same directory that shrank (range movement, cleanup, deletes) are merged:
  both writers are closed behind a barrier and their commits are added to a new shard with
  `IndexWriter.addIndexes(Directory...)`, which copies the files. Their dedicated-path sets may differ: section
  4.5 defines the "both" state that keeps queries correct.
- Splits, merges and relocations on a node are serialized and rate limited. They appear in `compactionstats`.
- **A shard is the unit of failure** ([section 6.6](04-WRITE-PATH.md)), and the node keeps serving the other shards' token ranges
  ([section 10.6](06-READ-PATH.md)).
- If a shard still reaches Lucene's limit, the shard is failed explicitly. A write is never dropped silently.

### 3.2 Contract and guarantees

The contract between Lucene and the matcher has a direction:

- if the matcher accepts a stored row, the Lucene query must select its document. This is the correctness
  property; a property test checks it on random documents and queries, analyzers and the number boundaries of
  [section 4.4](02-DOCUMENT-MODEL.md) included;
- the Lucene query may select documents the matcher rejects. That only costs a read.

**Guarantee 1, every query that returns rows: a returned row always satisfies the filter.** The base table is
authoritative: the index produces candidate keys, each row is read from the base table, and the matcher is
applied to the row as stored.

**Guarantee 2: which rows are found.** It depends on the path ([section 10](06-READ-PATH.md)):

| Query | Rows are found through |
| :--- | :--- |
| Partition key or top-level `_id` equality | the base table: nothing can be missed |
| Unsorted filter (range read) | the index of **every replica of the consistency level**, merged |
| Sort, BM25, vector, `json_index_count`, aggregations (search verb) | the index of **one replica per range**, at every consistency level. The rows returned are read at the requested level; the set of candidates has the consistency of one replica |

A matching row can be missed by one replica's index only in these cases:

| Case | Window |
| :--- | :--- |
| Refresh lag ([section 6.4](04-WRITE-PATH.md)) | the queue delay plus one refresh interval |
| The replica did not receive the write (it was down, the hint expired) | until hint delivery, read repair or repair, as for a base read at `ONE` |
| Sstables received without a memtable (repair, `nodetool rebuild`, a neighbour's movement, import) | until their incremental build ends ([section 9.2](05-BUILDS-LIFECYCLE.md)): minutes to hours |
| A datacenter being populated by `nodetool rebuild` | as for base reads ([section 10.6](06-READ-PATH.md)) |
| Rows that survive a truncate | until the rescan ends ([section 12](05-BUILDS-LIFECYCLE.md)); large rescans report the ranges as not indexed |
| A row the operator actions of [section 7](04-WRITE-PATH.md) resurrected in the base table | until the shard is rebuilt |
| A client-chosen `nowInSec` in the past (protocol v5) | rows the purge pass already reduced to tombstones |
| `degraded_index_reads` enabled ([section 10.5](06-READ-PATH.md)) | lowers the effective level of the ranges it applies to |
| Vector and BM25 search after a crash | documents turned into placeholders, until they are re-indexed ([section 6.5](04-WRITE-PATH.md)) |
| A changed vector | between the write and the refresh that shows the new document ([section 14.2](07-SEARCH.md)) |

Consequences by path:

- **Unsorted filters** miss a row only if every replica read misses it. After a `QUORUM` write, a `QUORUM` filter
  query finds the row once the refresh lag has passed on one of the replicas that hold it, with one exception:
  rows that reached two replicas only through repair streams are missing from both until their builds end.
- **Search-verb queries** miss a row whenever the one replica searched for its range misses it. This is weaker
  than OpenSearch, where every in-sync copy holds every acknowledged write. The coordinator reduces it (section
  10.4): a replica that answers that part of a range is not completely indexed has that part searched on another
  replica. `"consistency": "all_replicas"` in the expression is a later option that searches as many replicas as
  the level asks and merges entries by key, at that many times the cost.
- Ranges whose index is known to be incomplete on a node (a failed shard, a rebuild, an unindexed sstable from a
  restore, too many placeholders) are **reported as not indexed** and served by other replicas; they are not a
  silent miss ([section 10.6](06-READ-PATH.md)).

Other anomalies, none of them a wrong row:

- filter queries do no read repair when range reads are grouped by replica, which is the default ([section 10.3](06-READ-PATH.md));
- pages are not a snapshot. For sorted queries a row whose sort value changes during a traversal, or whose indexed
  value is stale on the replica searched, can be **missed by the whole traversal or returned twice** (section
  10.4).

Counts and aggregations computed from the index alone are approximate ([section 11](06-READ-PATH.md)).
