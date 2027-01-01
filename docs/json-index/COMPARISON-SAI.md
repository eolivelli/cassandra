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

# JsonIndex and SAI

A comparison of the JSON index of this design with SAI, the storage-attached index of this fork. The two are
independent: the JSON index does not replace SAI, and a table can have both, on different columns.

The main difference is where the index lives. SAI has one index per sstable and per indexed column. The JSON index
has one index per table on each node, cut by token range, with a life of its own
([section 3.3](01-ARCHITECTURE.md)).

## Why not attached to sstables

A compaction rewrites rows into new sstables without changing what the table holds. SAI builds the index of every
sstable that a compaction writes, so it indexes the same rows again each time they move, and once more for every
major compaction, scrub, upgrade, relocation, and every cleanup or anticompaction that has to rewrite an sstable. For
a column with a small value this is affordable. For a JSON document with tens or hundreds of paths, and above all for
a vector, whose graph must be built again, it would be the largest cost of the index, and it is paid for as long as
the data lives, even if no document ever changes.

The JSON index indexes a document when the document changes; its merges then copy what was indexed. It carries the
timestamp, the TTL and the deletion of each JSON cell, resolves versions and purges tombstones itself, and merges its
own segments on its own schedule. Sstable compaction gives it no information it needs, and costs it one journal
record per commit, no index work.

## Side by side

| | SAI | JSON index |
| :--- | :--- | :--- |
| Unit | one index per sstable and column, plus one per memtable | one index per table and node, in shards by token range ([3.1](01-ARCHITECTURE.md)) |
| What is indexed | a column: scalar, frozen value (a frozen UDT or tuple as a whole), collection elements, keys, values or entries, vector | every path of one JSON `text` column, with no schema; further indexes bind analyzers to paths ([5](03-CQL.md)) |
| Tables | any layout: clustering and static columns included; Murmur3 partitioner | one row per partition: no clustering, static or counter columns; Murmur3, no encryption at rest, no materialized view ([2](01-ARCHITECTURE.md)) |
| Cost of an sstable compaction | the index of the output is built again, and the compaction runs by iterators, not cursors | no index work; one journal record per commit ([8.4](04-WRITE-PATH.md), [9.3](05-BUILDS-LIFECYCLE.md)) |
| Compaction of the index | none of its own: it follows the sstables | merges of Lucene segments, with their own policy, limits and purge ([8](04-WRITE-PATH.md)) |
| Versions of a row | one entry per sstable that holds a version; the read path reconciles them | one document per key: the newest version ([6.2](04-WRITE-PATH.md)) |
| Deletions and TTL | resolved when the rows are read from the sstables | stored in the index, with tombstones kept and purged by the index ([7](04-WRITE-PATH.md)) |
| Visibility of a write | at once, through the memtable index | after its time in the queue and a refresh, one to five seconds with the defaults; a statement can wait for it ([6.4](04-WRITE-PATH.md)) |
| Durability | that of the sstable: replay rebuilds the memtable index, and an sstable whose index files are incomplete is indexed again at startup | its own commits and a journal; the commit log and the base table repair what a crash lost ([6.5](04-WRITE-PATH.md)) |
| Streaming, repair, import | the index files travel with an sstable streamed whole (zero-copy) and with an import; for a partial stream they are built on the receiver as it writes the sstable | indexed after arrival, in the background; the ranges are reported not indexed or incomplete until then ([9.2](05-BUILDS-LIFECYCLE.md)) |
| A query on one node | the sstable indexes whose token and term ranges may match, then the union and the read of the rows | the shards of the token range, each sorted by token ([10](06-READ-PATH.md)) |
| Sort | by one indexed column, top-K | by several declared paths, top-K with `skip` and an `after` cursor, without reading the skipped rows ([10.4](06-READ-PATH.md)); later phase |
| Full text | analyzers on a column; BM25 on recent formats | analyzers per path, BM25; phrases, fuzzy matches and patterns on words ([14.1](07-SEARCH.md), later phase) |
| Rows of a BM25 sort | only the rows that contain **all** the words of the query: `ORDER BY ... BM25 OF` is also a filter | the rows that contain **any** word of the query, as Lucene does; those with more words, and rarer ones, come first. A `$match` on the same path in the filter requires all of them ([14.1](07-SEARCH.md)) |
| Vectors | a jvector graph per sstable segment, built again by every compaction; the PQ codebook of an existing sstable index is reused and refined | one jvector store per vector index and data directory, in graph segments bounded by vector count, untouched by merges and sstable compaction. No full copy of the vectors in the index: one byte per dimension, and the exact similarity from the row; up to 4 vector paths per table by default ([14.2](07-SEARCH.md), later phase) |
| Several vectors per row | one index per vector column, each with its own dimension and options; a statement orders by one of them | one index per path, each with its own dimension, similarity and options; a query uses one of them ([14.2](07-SEARCH.md), later phase) |
| Hybrid search | none in one statement: `ORDER BY` accepts one ordering by an index, `ANN OF` or `BM25 OF`, so the client runs two statements and merges them | one statement with a text and a vector: both lists from one moment of the index, fused by rank, with ranks and scores for a reranker ([14.3](07-SEARCH.md), later phase) |
| Counts and aggregations | by reading the rows | from the index, approximate ([11](06-READ-PATH.md), later phases) |
| Snapshots, backups | with the sstable | in a snapshot only on request (`nodetool snapshot --with-json-index`), never in incremental backups; a restore without them needs a build ([12](05-BUILDS-LIFECYCLE.md)) |
| Format | versions per sstable, mixed on one node | one format per table on a node, recorded with each shard; it changes only by a command (`upgrade_format`) of a later release ([19](09-OPERATIONS.md)) |
| Changes of shared Cassandra code | none new: the index API, flush observers and sstable components were made for it, and some core code names it | the hooks of [section 13](10-PROJECT.md) |

Sort paths, full text, vectors, counts and aggregations of the JSON index are later phases
([section 16](10-PROJECT.md)).

## What SAI does better

- **No second lifecycle.** An sstable and its index are one unit: nothing to reconcile after a crash, a stream or a
  restore. The JSON index needs its journal, its builds and its hooks for that.
- **No index build after a bootstrap.** An sstable streamed whole brings its index files, vector graphs included, and
  a partial stream is indexed while it is written: when streaming ends, the data is indexed. A JSON index node joins
  with its received ranges not indexed, and other replicas serve them until its build ends
  ([sections 9.2](05-BUILDS-LIFECYCLE.md), [18.2](08-SCALABILITY.md)).
- **A write is visible at once**, and **indexing is part of the write**: no queue can fill, no entry is dropped, no
  gap needs a build ([section 6.5](04-WRITE-PATH.md)).
- **No cost on the commit path.** The JSON index adds a journal sync to every flush and compaction commit of its
  table ([section 13](10-PROJECT.md)).
- **Pruning by sstable.** A query skips the sstable indexes whose token or term range cannot match.
- **Format upgrades come with compaction**: an sstable rewritten is written in the current version, without a
  command.
- **Snapshots and backups always hold the index.**
- **Any table layout.** The JSON index needs one row per partition: that is what lets it keep one version per key and
  a whole document in one index document.
- **Shipped and in production**: full text, BM25, vectors and `ORDER BY` are available today; the JSON index is
  delivered when all its phases are ready, and some of these are not built yet ([section 16](10-PROJECT.md)).

## What the JSON index does better

- **No index work for compaction**, at any data size and with any compaction strategy.
- **One place to look.** A query asks the shards of a token range, not every sstable that may hold a match, and finds
  one version per key.
- **A document is one unit.** All the paths of a document are in one index document, so conditions on several paths
  are combined inside the index, sorted results are paged without reading rows that are skipped, and counts and
  aggregations come from the index.
- **An index compaction made for queries**: segments of up to 5 GiB sorted by token, obsolete entries removed, on a
  schedule and with limits of its own.
- **Vectors** are not built again when rows are rewritten.
