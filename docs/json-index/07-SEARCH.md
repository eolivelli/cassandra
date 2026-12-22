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

# JSON index design: lexical and vector search

Part of the JSON index design (draft 9): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds section 14; section numbers are shared by all the documents.

## 14. Lexical and vector search (later phase)

### 14.1 Lexical

- `$lexical` is one reserved top-level field with one analyzer: a path index on `$lexical`. Any other path can have an
  analyzer too ([section 5.5](03-CQL.md)). `$match` requires every position of the analyzed query; the BM25 sort
  scores documents containing any of its tokens. A query text of more than 512 tokens is an error in both
  ([section 5.3](03-CQL.md)).
- BM25 is Lucene's default similarity. A BM25 sort runs as [section 10.4](06-READ-PATH.md): the entries carry the
  **score** computed by the replica, the coordinator orders by it and fetches the rows. The score cannot be recomputed
  from the row, so:
  - the coordinator's matcher checks that the fetched row **still contains at least one query token**; otherwise the
    row is dropped;
  - there is no stable cursor: `after` and `skip` are rejected. The bound of an answer is the position (score, token,
    key) of its last entry, and a continuation is a new search from the start with a larger K, as
    [section 10.4](06-READ-PATH.md) defines;
  - a **placeholder** has no analyzed text and is not returned by a BM25 sort; a client warning says how many of them
    were in the ranges searched.
- **Texts over `max_analyzed_tokens`** ([section 4.5](02-DOCUMENT-MODEL.md)) are scored on the tokens that were
  indexed, the first ones, and returned like any other document. A query token that occurs only after the cut does not
  find the document in a BM25 sort, although `$match` does. When a returned document was cut, a client warning says
  so.
- **Ties.** Equal scores are ordered by token, then key bytes, ascending, on the replica and on the coordinator, so a
  query on unchanged data returns the same order from the same replicas. On the replica this is a Lucene sort on
  `(score, _token)`, which keeps the skipping of documents that cannot enter the top K; the documents that share the
  last token are collected as a group and ordered by key.
- **BM25 statistics are those of one node.** Before it scores, the replica sums the document frequency of each query
  term, the number of documents and the field length over **all its shards of the serving generation**, and scores
  every shard with the sums (`IndexSearcher.termStatistics` and `collectionStatistics` are overridden). Shards of one
  node are therefore comparable, whatever their size. There is no step that collects statistics across nodes
  (OpenSearch's `dfs_query_then_fetch`). So:
  - the same document can score differently on two nodes, and the replica chosen for a range can change between two
    runs of a query. Nodes hold random slices of the ring of similar size, so their statistics converge; the effect
    matters on small tables and rare terms;
  - replaced versions, expired documents, and documents of ranges the node lost and has not cleaned up count until a
    merge, the purge pass or cleanup removes them;
  - the score belongs to the indexed version, even when the fetched row is newer.
- **`json_index_score(doc)`** returns the score of the row, a `float`: that of its entry, which the coordinator sorted
  by. It can be selected only in a query with a BM25 sort ([section 5.2](03-CQL.md)).
- **Hybrid search** (the Data API's `findAndRerank`) stays in the client or API layer: two sorted `expr` queries and a
  merge.

### 14.2 Vector

```sql
CREATE CUSTOM INDEX doc_vector_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$vector', 'dimension': '1536', 'similarity_function': 'cosine' };

CREATE CUSTOM INDEX doc_image_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'image.embedding', 'dimension': '512', 'similarity_function': 'dot_product' };

SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"lang": "it"}, "sort": {"$vector": [0.12, ...]}}') LIMIT 10;
```

**Target of the first version: about 1 billion vectors on tens of nodes.** What 5 billion needs is at the end of the
cost model.

#### Definition and values

- **Several vector indexes per table.** A path index with `dimension` is a vector index, on `$vector` or any other
  path without `*` or all-digit segment. Each has its own dimension, similarity and vector stores. Each one costs
  heap, memory and build threads, so a guardrail, `vector_max_indexes_per_table` (default 4), bounds them. A query has
  one vector sort. One vector per document and index; an array of vectors (chunk embeddings) is a later phase.
- **Options**, all frozen at creation. `similarity_function`, `source_model`, `maximum_node_connections` and
  `construction_beam_width` as SAI's vector index; `pq_code_bytes` (below); and `traversal_codes`, `memory` (default)
  or `disk`: where a search finds the compressed codes (below).
- **Values.** An array of exactly `dimension` numbers, or `{"$binary": "<base64 of big-endian float32>"}`, the byte
  order of the Data API and its clients, in documents and in queries. `$binary` is the recommended form (a
  1,536-dimension vector is about 8 KB instead of 20 to 30 KB as text). `null` and a missing path mean "no vector".
- **Validation.** From the moment a vector index exists, `Index.validate` rejects any other value at its path: another
  type, another length, non-finite numbers, values that overflow a `float`, and the zero vector with `cosine`. This is
  an effect of `CREATE INDEX` on the writes of the application. A row that bypassed validation with such a value gets
  no vector; a metric counts them and a build does not fail on them. Vector paths are exempt from the array length and
  indexed-values limits.
- **`dot_product`** is meant for unit-length vectors. Other vectors are accepted, with a client warning at
  `CREATE INDEX`: their scores are unbounded and their recall is lower. Each segment records whether all its vectors
  are unit length (within 1e-3); if so the codes are compared by cosine, as SAI does, because compression does not
  keep the length.
- **A vector path before its index exists.** `{"$binary": ..}` is accepted at any path at any time and indexed as
  `_exists` only ([section 4.3](02-DOCUMENT-MODEL.md)): it is the form to use at paths that may get a vector index
  later. A plain array there is an ordinary array, limited to `max_array_length` elements.
- **Dimension.** jvector has no maximum. The practical ceilings are the query expression (65,535 bytes: about 3,000
  dimensions as text, about 12,000 as `$binary`) and cost, which is linear in the dimension. A guardrail,
  `vector_max_dimension` (default 8,192), states it.
- **The path of a vector index is not flattened** by the document index: only its `_exists` term, and the `_trunc`
  term "cut at p" ([section 4.5](02-DOCUMENT-MODEL.md)). While the index exists, filters other than `$exists` on the
  path are rejected. After it is dropped they are accepted again: the documents written meanwhile are candidates
  through `_trunc` and the matcher decides, at the cost of a base read each until they are rewritten.
- `after`, `skip` and a similarity threshold are not supported with a vector sort. A `LIMIT` above `vector_max_limit`
  (1,000) is rejected.
- `$vectorize` is the client's business.
- **Racks.** `CREATE INDEX` with `dimension` returns a client warning when, in a datacenter, the number of racks
  differs from the replication factor. The capacity figures below hold for racks equal to RF only.

#### Vector stores

**Vectors are not Lucene fields.** Lucene document ids change at every update and merge, every update rewrites the
whole document, and Lucene 9.8 has no product quantization. Vectors live in **vector stores** beside the Lucene
shards, with their own life.

- **One store per vector index and data directory**, whatever its size: only the graph **segments** are bounded. A
  store is never split. The split or merge of Lucene shards does not touch it.
- **A shard and its vectors share a data directory.** The store of a directory holds the vectors of all the shards of
  the serving generation in that directory. It is what makes a lost disk lose both together.
- **Outside generations.** A new generation of the Lucene side reuses the stores, and its documents carry the same
  vector ids. When the table has a vector index, the shards of the new generation are cut inside the directory slices
  of the serving one, so the rule above still holds after the switch.
- **Identity.** A store is `vectors/<creation nonce of the vector index>/<incarnation>/` in the index directory of
  [section 12](05-BUILDS-LIFECYCLE.md). An index dropped and created again has another nonce
  ([section 9.3](05-BUILDS-LIFECYCLE.md)) and never reads the old store. The incarnation counts the times the store
  was lost or corrupt and started again from empty. Startup opens the highest incarnation with a valid manifest and
  deletes the lower ones; the manifest repeats nonce and incarnation. The journal records nothing about stores.

What one store per directory means when disks change:

| Event | Effect |
| :--- | :--- |
| A node with d data directories | d stores, each with its own recent graph, small segments and share of the budgets. Small segments per node grow with d, and freezes are d times smaller: one directory over striped disks is the better layout for a vector-heavy node |
| Disk added | nothing moves: only new shards are placed there, and their vectors go to a new store. To rebalance, relocate shards |
| Shard relocated | its live vectors are appended to the target store, under the same ids, by the bulk path below, before the switch in the journal; the old copies then stop being live in the source store. The graph work is that of building those vectors once |
| Disk lost | the shards and the store of that directory are lost. The shards are rebuilt on the remaining directories ([section 6.6](04-WRITE-PATH.md)) and their vectors go into the stores of those directories, by the bulk path. Meanwhile the ranges are not indexed |

```mermaid
flowchart LR
  D[Lucene document<br/>_vord:n = vector id<br/>_vvh:n = vector hash] -. vector id .-> ST
  subgraph vector store
    M[manifest: segments, logs,<br/>codebooks, backfill files]
    ST[live set: one bit per id,<br/>derived from the documents]
    Q[log + insert queue] --> R[recent graph<br/>on heap]
    R -->|frozen| S1[(graph segment)]
    BL[bulk log] -->|built directly| S2[(graph segment)]
    S1 --> C[graph compaction]
    S2 --> C
  end
```

**Vector ids are logical.** In a Lucene document the id is the field `_vord:<n>` and the hash of the vector
`_vvh:<n>`, with n the creation nonce of the vector index ([section 4.7](02-DOCUMENT-MODEL.md)); this section writes
them without the nonce. An id is a 64-bit number, unique per vector index and node, never reused and never renumbered:
a merge, a split or a compaction moves vectors without changing ids, and the id in a Lucene document stays valid. An
id is the table's **boot counter** ([section 6.5](04-WRITE-PATH.md)) in the high 24 bits and a sequence number per
vector index, starting at zero at every start, in the other 40. The boot counter is durable before a shard is opened
and is never used twice, so nothing else is recorded about ids. Every manifest repeats the counter of the process that
wrote it: when the journal is lost, the new counter starts above those too.

**Files of a store:**

| File | Content |
| :--- | :--- |
| Manifest | the set of segments with their checksums, node counts and dimension, the open logs, the codebooks, the backfill files with their recorded lengths, the format version of the store, nonce and incarnation, the boot counter, a version number. Self-sufficient: written to a new file, synced, renamed, directory synced. The two newest are kept |
| Vector log | one file per recent graph: every vector added to it (id, key, token, vector), a checksum per record |
| Bulk log | the same records, written by builds, relocations and rebuilds; one file holds at most the vectors of a full segment |
| Graph segment | an immutable jvector graph file (below) and the files by ordinal |
| By ordinal, per segment, immutable | vector id; token; key; and, with `traversal_codes: memory`, the **PQ code** |
| Codebook | the product quantization, one file per codebook version, shared by the segments |
| Backfill file | for documents that existed before the index: key → (vector id, hash) sorted by token, one file per shard slice scanned, with a fixed-width (token, offset) index searched by interpolation |

- **Ordinals follow id order** inside a segment: the ordinal of a vector is the rank of its id. The id array is
  sorted, so id → ordinal is a search in the same array, and codes are scanned in ascending position. There is no
  second array.
- **The stores have a format version of their own**, recorded in each manifest and apart from the format `1.0` of the
  Lucene side and the journal ([section 19.2](09-OPERATIONS.md)). It is frozen at the release that ships vector search.
  Format `1.0` only reserves the fields `_vord:<n>` and `_vvh:<n>` of the documents.
- Files are always written under a **new name**. jvector's writer does not truncate an existing file and its reader
  finds the header from the end of the file, so a reused name could open an old graph. When a segment is opened its
  length, node count and dimension are checked against the manifest; its checksum is checked when it is written, by
  `nodetool json_index verify`, and when a read of it fails.

**Live set.** One bit per vector id for each store, in memory, in blocks of 65,536 ids; a missing block means "none
live". The bit is set when the vector is appended and cleared when the document that named it no longer does. A search
accepts a node only if its id is live. **The live set is never written to disk**: what is live is defined by the
Lucene documents, and it is computed from them (durability, below).

#### Segment layout and traversal codes

A search walks the graph comparing the query with compressed **PQ codes**, and re-scores the best candidates with
better vectors. The index option `traversal_codes` decides where the codes are. Heap is the same in both modes; the
difference is page cache against disk. A store never has both.

| | `memory` (default) | `disk` |
| :--- | :--- | :--- |
| For | the general case | cold data, or low query rates, on machines without the memory |
| Codes | one file by ordinal, memory-mapped and **locked in memory** | the codes of a node's neighbours next to its edges (jvector's **FusedPQ**); no file by ordinal |
| Record of a node | NVQ vector, neighbours | NVQ vector, codes of the neighbours, neighbours |
| Reads per node visited, 1,536 dimensions | one 4 KB page | one read of 14 KB (4 to 5 pages) |
| Full vectors | jvector's separated feature | the same |
| Must stay in memory per vector | 8 bytes of id + the code: 392 bytes | 8 bytes of id |
| Few matches of a filter | codes scanned in memory | full vectors read from disk |
| Codebooks | one per codebook version | in every graph file, loaded on heap per open segment: about 2 MB at 1,536 dimensions |

- **NVQ** (one byte per dimension) is inline when it is smaller than the raw vector, else the full vector is. With
  FusedPQ an inline vector is mandatory: jvector cannot search fused codes with separated vectors only.
- **Format and alignment.** Segments are written in jvector's format 7 with page alignment requested. jvector applies
  it when it pays: at 1,536 dimensions two records of `memory` mode share a page and no read crosses one, while the
  14,020-byte record of `disk` mode stays unaligned. The mode `memory` with format 7, NVQ inline, separated full
  vectors, alignment, no hierarchy, and codes scored from a mapped file was run with jvector 4.1.0-rc.2 on a small
  synthetic set: it is searchable as described.
- **The codes are scored by the index's own function.** jvector's `PQVectors` keeps codes in heap arrays, so it is
  used only while a graph is built. A search passes jvector an `ApproximateScoreFunction` that copies the codes of the
  neighbours of a node from the mapping into a small per-search buffer and scores them with
  `VectorUtil.assembleAndSum` (cosine: `pqDecodedCosineSimilarity`), with batch scoring enabled.
- **Locking.** The code and id files are mapped, read ahead when the segment is opened, and locked with `mlock`, up to
  `vector_codes_space` for the node (default half of the memory that is not heap; 0 disables locking). When the limit,
  or the operating system's `RLIMIT_MEMLOCK`, is reached, further files are mapped without a lock: searches still
  work, may read codes from disk, and an alert is raised. The remedy is more nodes or `traversal_codes: disk`.
- **Record reads.** Graph records are read with **one positional read of the whole record** into a buffer of the
  search, through the index's own jvector `ReaderSupplier`, not through a mapping: a mapping advised for random access
  faults page after page. Full vectors are read the same way.

Bytes per vector, degree 32, sixteenth-size codes, keys of about 30 bytes:

| Dimension | Full vector | NVQ | Record, `memory` | Code | Total, `memory` | Record, `disk` | Total, `disk` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 768 | 3.1 KB | 0.8 KB | 1.0 KB: 4 per page | 192 bytes | 4.3 KB | 8.2 KB: 2 pages | 11 KB |
| 1,536 | 6.1 KB | 1.6 KB | 2.0 KB: 2 per page | 384 bytes | 8.6 KB | 14.0 KB: 4.4 pages on average | 20 KB |
| 3,072 | 12.3 KB | 3.1 KB | 4.1 KB: 1 per page | 768 bytes | 17 KB | 28.7 KB: 7 pages | 41 KB |

**Codebook.** One per vector index and node, with 256 clusters. It is trained when the node holds
`vector_pq_training_vectors` vectors (default 64,000) and retrained when the index has grown tenfold; segments with
different codebooks coexist, each records its own (every store has a copy of the files it uses), and compaction
re-encodes to the newest from the full vectors. Segments frozen before the first training have no codes: they are
traversed with exact scores from their NVQ vectors, are small, and are the first candidates of compaction once a
codebook exists.

- **Code size** is the index option `pq_code_bytes`, by default the source model's value as in SAI, else a sixteenth
  of the raw vector (384 bytes at 1,536 dimensions, 768 at 3,072). It is not capped low: a small code loses recall
  that a rerank does not give back, because compaction also builds the graph from the codes. Halving it halves the
  resident memory.

**Hierarchy: off.** The setting is part of a segment and all the sources of a jvector compaction must agree on it.
With it on, every open graph keeps its upper layers on heap: about 8 bytes per vector, and about 20 with fused
384-byte codes, 1 to 2.5 GB at 125 million vectors. jvector's compactor would rewrite segments built without it by its
slow path; adopting the compactor later therefore starts with a rewrite of the segments.

#### Writes

The vector step of a key runs **once**, on the indexer thread of the serving generation, after the version rules
accepted the write and before the Lucene update. The resulting vector id travels with the entry to a generation being
built.

| Case | Lucene document | Vector store |
| :--- | :--- | :--- |
| Same hash as the stored document, **and its id is live** | rewritten with the same vector id | nothing |
| New or changed vector; or same hash but the id is not live | new vector id | append to the log and to the insert queue; the old id stops being live |
| Vector removed, row deleted | no vector id | the old id stops being live |
| Document turned into a placeholder ([section 6.5](04-WRITE-PATH.md)) | keeps `_vord` and `_vvh` | nothing: the id stays live, and a refresh that finds the same vector costs nothing. A placeholder of a key that had no document carries "no vector" |
| Expired document turned into a tombstone ([section 8.1](04-WRITE-PATH.md)) | no vector id | the old id stops being live |
| Document purged ([section 8.1](04-WRITE-PATH.md)), or without usable content: rejected, or cut at the root | deleted; or "no vector" | the old id stops being live |
| Cleanup of a range | deleted by query | every id whose token is in the range stops being live |
| Truncate | everything deleted | step 4 of the truncate in [section 12](05-BUILDS-LIFECYCLE.md): a barrier empties the insert queues, freezes and compactions are cancelled, an empty manifest is written, and the files are deleted only after **every** shard has committed. A crash in between repeats the step from the truncate marker |

- **The old id** comes from the map of recently written keys, which holds the vector id and hash of each vector index
  beside the version ([section 6.3](04-WRITE-PATH.md)); else from the document's doc values; else, for a document that
  predates the index, from the backfill file (two or three probes). A document known to have no vector carries an
  explicit "no vector" value, so only documents that predate the index pay the probe.
- **Order.** Append to the log, then insert queue, then the Lucene update. The old id leaves the live set when the
  **refresh** that shows the new document completes, so between write and refresh both versions are found, and the
  newer id wins. A search that runs across that refresh can miss the row once ([section 3.2](01-ARCHITECTURE.md)).
- **A generation being built takes its ids from the serving one**: the entry's, or, for a scanned row, the id in the
  serving document or the backfill file. An entry with the same version but another vector id than the building
  document's rewrites that document. Only the serving generation changes the live set.
- **Expiration is not stored in the vector store**, so an update that only changes the TTL costs nothing there and
  cannot leave a stale expiration behind. An expired row is dropped by the coordinator's fetch; the purge pass bounds
  how many such candidates a search meets to one `purge_interval` of expirations.
- The vector hash `_vvh` is computed on the `float` bits.

**Insertion** is not done by the indexer thread. The insert queue holds **positions in the log**, not vectors.
`vector_build_threads` read the vector from the log and insert it into the recent graph (1–2 ms of CPU each at 1,536
dimensions). Vectors still in the queue are scored by brute force by every search, so they are visible at once and the
watermark of `"refresh": "wait_for"` is unaffected. The queue is bounded by the cost of that brute force:
`vector_insert_queue`, 5,000 vectors per store (30 MB read per search at 1,536 dimensions, a few milliseconds).

**Back-pressure without a blocked thread.** When the insert queue of a store is full:

- its shards leave the indexer's run list until the queue is half empty. The indexer threads go on with other shards
  and tables;
- the waiting time is part of the shard's measured service time, so its own queue shrinks and **admission** refuses
  client writes on the coordinator ([section 6.3](04-WRITE-PATH.md)). Writes that cannot be refused and find the shard
  queue full leave a **gap** ([section 6.5](04-WRITE-PATH.md)), and a flush that gives up on the shard does the same:
  the sstables of those epochs are pending for the shard and its incremental build does the vector step for them
  later. The range is not indexed meanwhile;
- a shard waiting for its store is not "without progress": the stall detector looks at the store instead. A store that
  inserts nothing for `shard_stall_timeout` while its queue is not empty is failed (below), and its shards go on.

**Sustained rate.** A changed vector costs one insertion and about three graph rebuilds in compaction: 4 to 8 ms of
CPU at 1,536 dimensions, so **about 1,000 to 2,000 changed vectors per second per node** at the default of 8 threads
on 16 cores. Updates that do not change the vector are not counted.

**Bulk path.** Builds do not use the insert queue: index creation, shard rebuilds, incremental builds of pending
sstables, rebuilds of a store, relocations. Their vectors are appended to a bulk log at the speed of the scan. As soon
as a codebook exists, `vector_build_threads` turn bulk logs into segments **directly at full size**, with the graph
construction of compaction: one construction per vector instead of four. The bulk log is deleted when its segment is
in a durable manifest. A vector is either in a bulk log or in a segment, except while its segment is written: the peak
of disk is the final size of the store plus one bulk log per segment being built.

- What a build leaves at its end below one freeze is inserted into the recent graph, at build priority. A small repair
  stream therefore creates no segment.
- Vectors in a bulk log are not searched. Until its last bulk log is converted, a range keeps, **for this vector index
  only**, the report its build gave it: not indexed (a change of ownership, `nodetool rebuild` included, a gap, a
  large import, the rebuild of a shard) or incomplete (repair, a small import): the levels of
  [section 9.3](05-BUILDS-LIFECYCLE.md). The manifest records the slices and this report with each bulk log, so a
  restart keeps them, and does so before the `built` record of the range is written: the pending set of the journal
  then no longer has the range, and the manifest does. The document index answers queries that do not use the vector
  index as soon as its own part is built.
- Live insertion has priority over freezes, freezes over compaction, and builds have the guaranteed `build_share`.

**Freeze.** When the recent graphs of the node together pass half of `vector_recent_space`, the largest one is frozen:
a new log and a new recent graph take its place, its queued vectors are inserted, the graph is written as a segment,
the manifest is written, the segment replaces the graph for new searches, the log file is deleted, the heap is freed.
If the other half fills before that, insertion pauses and the queues fill. There is no minimum size: a 31 GB heap has
room for about 157,000 vectors of 1,536 dimensions, so a freeze holds about 78,000 with one store and a quarter of
that with four.

#### Durability

The Lucene documents are the authority on what is live; the store is the authority on what a vector id contains.
Neither commit names the other. **One ordering holds for every shard, of every generation, however they commit:**

1. **Vectors before documents.** A shard commits only after the log records its documents name are synced: it syncs
   the current logs of the stores of its directory, then Lucene commits. The shards that commit in a flush share one
   sync per log.
2. **Documents before removal.** When a document stops naming an id, the shard keeps the id in a list until a commit
   of the shard includes that change (Lucene returns the sequence number of an update and of a commit). A compaction
   leaves out only ids that were not live, and in no such list, when it started.
3. **The manifest stands alone.** It is written when the set of files changes (freeze, bulk segment, compaction, end
   of a backfill window), never at a shard commit. A log is listed before the first record is appended to it. A file
   is deleted when a durable manifest no longer lists it and no search or snapshot holds it. Startup opens the newest
   valid manifest and deletes the files it does not list.

**Liveness pass.** For a slice of the ring: of the ids present in the store, those named by a document of the serving
generation are live, the others are not. An id is live only in the store of the data directory of the shard that names
it, so a relocation interrupted by a crash leaves no second copy. It reads the id arrays and one doc value per
document, joins the documents that have none with the backfill files, and takes seconds for 100 million vectors. It
runs at startup, on the readers of the commits that startup leaves ([section 9.3](05-BUILDS-LIFECYCLE.md)), for every
readable shard; on one shard's slice, with a barrier in the shard's queue, when the shard is reopened at its last
commit or was rebuilt; when the index is enabled again; at a generation switch; and with `nodetool json_index verify`.
Ids of the slice of an unreadable shard stay live until that shard is rebuilt. While it runs at startup the vector
indexes are not queryable; commit log replay goes on: its ids carry the new boot counter and the pass does not look at
them. Until the pass has reached an older id, a write treats it as live when the store has it: a committed document
names it.

**A document that names an id the store does not have** is the other result of the pass. Its vector is **added again
under the same id**: the base row is read, and if the hash of its vector equals `_vvh` the vector is appended with
that id; otherwise a refresh entry is enqueued. Up to 1,000 such documents per shard this is done key by key and the
range is reported incomplete for this vector index; above, by a scan of the slice, not indexed meanwhile.

At startup the logs are replayed: a torn tail is cut (no committed document names it), and ids that are in a listed
segment or not live are skipped. Replayed vectors are scored by brute force while the recent graph is rebuilt in the
background, up to `vector_insert_queue` of them; until fewer remain the ranges are reported incomplete.

| Crash | What startup finds |
| :--- | :--- |
| After a vector is appended, before its document is committed | an id no document names: not live. Replay or the pending sstable indexes the row again, with a new id |
| Shard A has committed, shard B has not, both use the store | A's documents name synced vectors (rule 1). B's name their old ids, which are live again and were not removed (rule 2) |
| A key is deleted and written again with the same vector, and only **other** shards commit before the crash | the shard still names the first id. It is present (rule 2) and live (derived from the document): the row is found, with or without its flush, and also when the commit log tail was lost |
| The replacement of an id is committed, the refresh that clears its bit has not run | no document names the old id: not live |
| Segment written, manifest not | the file is not listed: deleted. Its log is still listed: replayed |
| Manifest written, log or replaced segments not deleted | not listed: deleted |
| During a compaction, or after it was published | the old or the new set, both complete for every id a committed document names |
| A generation being built is behind the serving one, or ahead of it | the serving documents decide; the building shard takes their ids when its pending sstables are indexed |
| Right after a generation switch, a file lost or damaged, any case not foreseen | ids named and absent: added again as above |

**Failures.** The unit is the segment: a segment that cannot be read is dropped from the manifest and the liveness
pass finds the vectors to add again. A store that is missing, cannot be opened, or whose log cannot be synced is
**failed**: its ranges are not indexed for this vector index only, a new incarnation is created empty and takes the
live writes, and the rebuild is the same operation on every document of its slices: those that name an id are added
again under it, and the ones that predate the index follow the creation scan. The document index, the shard commits
and the other vector indexes are not affected.

**A failed shard** that is rebuilt from an empty Lucene index has lost the ids of its keys: its vectors are added
under new ids by the bulk path, and the liveness pass of its slice removes the old ones.

**Snapshots** ([section 12](05-BUILDS-LIFECYCLE.md)): hold the store's current set of files and block the publication
of a manifest; pin the shard commits; sync the logs; link the files of the set, logs included; release. Every id named
by a pinned commit is then in the linked files. Records appended to a linked log afterwards are named by no document
of the snapshot.

#### Creating, dropping, joining

**Creating a vector index needs no rebuild of the Lucene index, and no update of it.**

1. The index becomes writable: live writes add their vectors and carry a vector id, or "no vector", in their document.
2. Flush, then scan the table by shard slice, in token windows ([section 9.1](05-BUILDS-LIFECYCLE.md)). The scanned
   keys go through the **shard's queue** at build priority, so they are ordered with the live writes of the key. For a
   document that carries neither an id nor "no vector", and is not in the backfill file, the vector is appended to the
   bulk log and `key → (id, hash)` to the backfill file of the slice, in token order.
3. After each window the bulk log and the backfill file are synced and the manifest records the file's length. A
   restart cuts the file to that length and scans the window again; the ids of the lost entries are named by nothing,
   so they are not live.
4. When every slice is scanned the manifest marks the backfill complete. The index is queryable on the node when the
   bulk logs are converted.

**Folding the backfill files.** Once the backfill is complete, merges of Lucene segments add `_vord` and `_vvh` from
the backfill file to the documents that lack them (a reader given to the merge by `OneMerge.wrapForMerge`), and mark
the merged segment "folded" for the index in its attributes. A merge that started before the backfill was complete
does not fold and does not mark. Segments without the mark are rewritten one at a time at the lowest merge priority,
because segments at the maximum size may otherwise never merge. The backfill files are deleted when every segment of
the serving shards is marked or was created after the index, and committed.

**Dropping** deletes the stores of the index. Fields it left in Lucene documents are ignored and disappear at merges.

**A joining or replaced node** joins when streaming ends ([section 9.2](05-BUILDS-LIFECYCLE.md)). The ranges it
received are not indexed until built, and for a vector index until their vectors are in graph segments, which comes
later than the document index. Coordinators keep vector queries for those ranges on the other replicas.

Time of the vector part of a build, 1,536 dimensions, on a 16-core node with the default 8 build threads:

| Vectors | Bulk path, one construction per vector |
| :--- | :--- |
| 62.5 million (1 billion on 48 nodes) | 2 to 4 hours |
| 125 million (1 billion on 24 nodes) | 4 to 9 hours |

`vector_build_threads` can be raised at runtime while a node has little else to do.

#### Search on a replica

The search verb ([section 10.4](06-READ-PATH.md)) answers with entries: exact similarity, token, key and vector id. It
reads no row, except for keys superseded since the last refresh, which get the similarity of their current vector as
[section 10.4](06-READ-PATH.md) says. Its segment tasks run on the vector search executor (`vector_search_threads`),
and the last one to finish sends the answer. A placeholder is found through the vector id it keeps; when its vector
has changed it can be missed until its refresh, and it never passes a filter.

**Sizes.** K is the number of entries the coordinator asks this replica for: its **share** of
[section 10.4](06-READ-PATH.md). With `W` = `LIMIT` + margin, the share is at least 32 entries and at most `W`: 20 for
`LIMIT 10`; 32 for `LIMIT 100` and 207 for `LIMIT 1000` on a rack of 8 nodes. Partition keys are hashed, so the result
is spread evenly over the nodes whatever the order in which the data was loaded.

| Quantity | Definition |
| :--- | :--- |
| `overquery(k)` | `max(1, 0.509 + 9.491 × k^-0.402)`, SAI's curve, × the source model's factor (1.5 when the code is smaller than a sixteenth of the vector) × `vector_rerank_factor` (default 1) |
| `rerank_k` | `ceil(K × overquery(K))`: 68 for K = 20, 92 for 32, 336 for 207, 1,186 for 1,100 |
| Share of segment s | `k_s = min(K, max(10, ceil(2 × K × n_s / n)))`, n_s its vectors, n those of the node |
| Beam of segment s | `b_s = min(rerank_k, max(vector_segment_beam_min, ceil(k_s × overquery(k_s))))`, with `vector_segment_beam_min` = 64 |

The share is a cost saving, not an assumption: when data arrives ordered by topic or tenant, the whole result can be
in one segment, and step 3 finds that out. `"rerank_factor"` in the expression, from 0.5 to 10, multiplies
`vector_rerank_factor` for one query and scales the minimum beam with it.

1. **Take a consistent view**: the stores' sets of segments, recent graphs and queues, then the Lucene readers of the
   shards when there is a filter, then the sets again; repeat if they changed in between.
2. **Traverse** each segment with beam b_s, one task per segment on one thread, and each recent graph. A node visited
   costs one record read; its neighbours are scored with the codes; accepted nodes are scored with their NVQ vector,
   which is in the record already read. A node is accepted when its id is live. When the request does not cover the
   whole store its token must be in the ranges as well. The insert queue is scored exactly. Each segment returns its
   b_s best candidates.
3. **Merge** the candidates of all segments by NVQ score and keep the best `rerank_k`; of several ids for a key the
   highest wins. **Search again** every segment whose returned candidates **all** made the best `rerank_k` and whose
   beam was below `rerank_k`: its best may not have been exhausted. It is a new search with beam
   `min(4 × b_s, rerank_k)`, because a jvector search belongs to one thread and cannot be resumed after it is closed.
   Repeat until no segment qualifies: at most three times, since no segment ever needs more than `rerank_k`.
4. **Exact rerank.** The full vectors of the best `rerank_k` are read, in groups of 16 in parallel, and scored with
   jvector's similarity function on `float` values. The best K are returned, ties by token, then key bytes. Exact
   similarities are comparable across segments and nodes.

**On the coordinator:** entries are merged by similarity, ties by token, then key bytes. The rows of the best ones are
fetched by key in windows, the matcher is applied, and the **similarity is recomputed from the vector of the stored
row** with the same jvector function on `float` values. A stale graph entry cannot return a wrong row or a wrong
score. The margin covers stale and expired rows only, not the quality of the search.

- **`json_index_similarity(doc)`** returns this recomputed similarity, a `float` on the scale of the CQL function for
  the same measure (`similarity_cosine` and the others). It can be selected only in a query with a vector sort
  ([section 5.2](03-CQL.md)).
- A key the coordinator drops is reported to its replica **with the vector id**: the replica enqueues the refresh of
  the key and, if the refreshed document does not name the id, clears its bit.
- **Bound and continuation** follow the frontier of [section 10.4](06-READ-PATH.md). The bound of an answer is the
  position of its last entry, or "exhausted" when the replica found fewer than K. A continuation is a new search from
  the start with 4 times the K, up to `vector_max_limit` plus its margin; the coordinator ignores the keys it has
  already seen. When the largest request is not enough, the verified rows are returned with a client warning. The
  bound is exact for what the replica found: a row the graph search missed is not detected.
- **Memory of the fetch.** The JSON of a rejected row is released with its window. Accepted rows are the response:
  1,000 rows of 60 KB are a legal result and nearly fill the default `search_merge_space` (64 MiB). For a vector sort
  they are therefore counted in the node-wide `search_space` only; the entries and the rows not verified yet stay
  under `search_merge_space`.

**Limits of a traversal.** The searcher gets a wrapper around jvector's `View` that counts the nodes expanded and
checks the deadline. Past `vector_max_visits` expansions, or past the deadline, it reports no more neighbours: the
search then ends by itself and returns its best candidates so far, scored. The limit of a segment search is 4 times
its expected expansions (b_s, or b_s divided by the fraction of nodes accepted), at most `vector_max_visits`. Counting
scored nodes instead would stop ordinary searches: measured, 8 to 10 of them per expansion.

**Admission.** A vector request is not limited by the number of search-verb requests but by its cost: segment tasks
queued on the executor × their recent mean time / threads. When that exceeds half of what is left of the attempt's
time, the replica answers `INDEX_OVERLOADED` at once and the coordinator uses another replica.

**Part of a node's ranges.** Nodes outside the requested ranges are walked but not accepted, so a search over a
fraction f of the vectors of a store expands about 1/f times the nodes. For a request below
`vector_filter_after_percent` of the store the ranges are therefore treated as a **filter**: Lucene's token intervals
give the ids, and the strategies below apply. When a node fails, moving the whole query to another rack costs less
than giving its ranges to helpers.

#### Filters

Three strategies. The first decision is made on Lucene's estimate of the matches, before anything is enumerated:

| Fraction of the store that matches | Strategy |
| :--- | :--- |
| at least `vector_filter_after_percent` (25%) | **Search, then filter.** The unfiltered search, with beams and `rerank_k` divided by the estimated fraction. The candidates are then checked with one Lucene query per shard: the filter **and** their `_pk` terms. A candidate passes only if a matching document names **its** vector id. When fewer than K pass, the bitmap strategy runs |
| less | **enumerate** the matches: each gives its `_vord`; documents without one are joined with the backfill files, both in token order. The ids are kept sorted, or as a bitmap when they are more than 1 in 64. Then, per segment, the cheaper of the two rows below |
| per segment: `m² ≤ vector_scan_cost_ratio × b_s × n_s` | **Scan the matches.** `memory`: score the code of every match, then the best b_s go to step 3. `disk`: read and score the full vector of every match |
| per segment: otherwise | **Graph with a bitmap** of accepted ids. Expansions are b_s / (m / n_s) |

- The scan costs `m` scores and the graph `b_s × n_s / m` node reads; `vector_scan_cost_ratio` is the cost of a node
  read divided by that of a score: 80 for `memory`, 1 for `disk`, where a match costs a read. For a segment of 2
  million vectors and a beam of 64 the boundary is at 5% of the segment for `memory` and 0.6% for `disk`.
- **With enumerated ids the live test is skipped**: they come from one snapshot of the documents, which is
  authoritative. Otherwise a row updated during the query would be neither the old id nor the new one.
- When the visit limit stops a bitmap search that found fewer than b_s candidates, the segment is scanned instead.
- Ids and bitmaps are under `vector_filter_space`, **node-wide**, with a bounded wait; a bitmap is one bit per id of
  the live blocks. When space cannot be obtained in time the replica answers `INDEX_OVERLOADED`.
- Nothing is cached between queries in the first version: a repeated filter is enumerated again.

CPU of a filtered query **per node**, for 125 million vectors of 1,536 dimensions in 90 segments, `memory` mode,
`LIMIT 10`. Estimates from 15 ns per match enumerated, 0.6 µs per match scanned (scoring a 384-byte code in memory was
measured at 0.5 µs) and 15 µs per expansion; that expansions equal beam / fraction was measured:

| Matches | Strategy | CPU | Node reads |
| :--- | :--- | :--- | :--- |
| none (no filter) | graph | 0.1 s | 7,200 |
| 0.01%: 12,500 | scan | 10 ms | 0 |
| 1%: 1.25 million | scan | 0.8 s | 0 |
| 5%: 6.3 million | either | 2 to 4 s | 0 to 115,000 |
| 10%: 12.5 million | bitmap | 1.1 s | 60,000 |
| 50%: 63 million | search, then filter | 0.2 s | 12,000 |

**Filters that keep 1 to 10% of a dense node are the expensive case**: seconds of CPU per node, spread over the search
threads. A tenant or category that is always filtered on is better served by its own table when it is large.

#### Graph compaction

- **Rebuild**, as SAI does at sstable compaction: the output graph is built from the codes of the live nodes, with
  graph and codes on heap, then written with NVQ and full vectors read sequentially from the sources, which are all in
  id order. The size of a segment follows from the heap:

  `max segment vectors = vector_compaction_space × 3/4 / (387 + pq_code_bytes)`, degree 32

  387 bytes of heap per node is measured. A quarter of the budget is reserved for small compactions, so that a large
  one does not block them. With 1/16 of a 31 GB heap: 2.7 million vectors with 192-byte codes, **2.0 million with
  384**, 1.35 million with 768. `vector_max_segment_vectors` can lower it.
- **Policy.** Tiers of 4: 78,000, 312,000, 1.2 million vectors. The last step takes as many segments as fill the
  maximum. A segment is also compacted when its dead fraction passes `vector_compaction_dead_percent`, and dropped
  without a compaction when nothing in it is live. The model assumes full segments to be 75% full of live vectors.
- A compaction reads the live set **once**, at its start. Ids that stop being live meanwhile are in the output and not
  in the live set, which is by id: nothing has to be applied again. A freeze does the same.
- **I/O** counts in `merge_throughput` of the data directory: compaction with the live merges, bulk segments with the
  builds. At the default threads it is below 100 MB/s, read and written: CPU is the limit.
- **Threads.** Graphs are built with the `GraphIndexBuilder` constructor that takes the hierarchy and refine settings
  and two explicit executors, deprecated in 4.1.0-rc.2, because the hierarchy setting has no other per-graph form; the
  codebook with the `ProductQuantization.compute` overload that takes two executors. No jvector call uses its shared
  pools.
- **jvector's compactor is not used in the first version.** It merges on-disk graphs without holding them on heap, and
  would allow segments of tens of millions. In 4.1.0-rc.2 it is marked experimental, and:
  - its working memory cannot be set from outside (`withCellWalkBudgets` is package-private): on a 31 GB heap the
    defaults are 6.9 GB, and never less than 3.5 GB;
  - without the graph's upper layers it takes a slow path, and with them every open segment keeps them on heap;
  - it refuses page-aligned sources, does not carry NVQ to its output, wants the same features in all sources, assigns
    the output ordinals itself, and uses the output file as scratch space for the raw vectors.

#### Cost model

A query is searched on one copy of the data: one rack when racks equal RF. On each contacted node it visits every
graph segment. All figures are estimates, for **1 billion vectors** of 1,536 dimensions at RF 3, racks equal to RF,
one vector index, one data directory, 16 cores, a 31 GB heap, 384-byte codes, `LIMIT 10`, 80 expansions per segment,
100 µs per cold read, 15 µs of CPU per expansion.

| | 24 nodes | 48 nodes |
| :--- | :--- | :--- |
| Vectors per node | 125 million | 62.5 million |
| Graph segments per node: 2 million vectors, 75% full, plus about 6 small ones | 90 | 48 |
| Locked in memory per node: codes 384 bytes, ids 8 bytes per vector | 49 GB: needs 192 GB of RAM with a 31 GB heap and the default `vector_codes_space` | 25 GB: fits 128 GB of RAM |
| Other per-vector data, page cache on demand: tokens, keys | 6 GB | 3 GB |
| Live vectors on disk, 8.6 KB each | 1.1 TB | 0.55 TB |
| Disk to plan, × 1.4: dead vectors up to 20%, logs, outputs of compactions beside their inputs | 1.5 TB | 0.75 TB |
| Nodes searched per query | 8 (one rack) | 16 |
| Node reads per query per node, 4 KB each | 7,200 | 3,800 |
| Full vectors read for the rerank per node | 68 | 68 |
| Latency of the search on an idle node, nothing cached, 64 search threads | 2 rounds: 20–30 ms | 1 round: 10–15 ms |
| CPU per query per node | 0.11 s | 0.06 s |
| Queries per second per rack, half of the cores given to searches | about 70 | about 140 |
| Queries per second, cluster of three racks | about 200 | about 400 |
| Disk reads per second at that rate, nothing cached | 0.5 million | 0.5 million |

- **CPU and cold reads limit together.** The graph records are 0.26 TB per node on 24 nodes; the part of them in the
  page cache lowers the reads. The search executor is sized for waiting (`vector_search_threads`, 4 × cores).
- **`traversal_codes: disk`, the same cluster:** 1 GB locked per node on 24 nodes instead of 49, about 180 MB of
  codebooks on heap, 2.5 TB of live vectors on disk instead of 1.1. The same number of node reads, each of 14 KB in 4
  to 5 pages: 30–40 ms on an idle node, and at 1 million pages per second per node about 30 queries per second per
  rack.
- **`LIMIT 1000`**: the same traversal, since the minimum beam covers it, 336 full vectors read per node, and 1,100
  rows fetched by the coordinator: tens of megabytes and 0.1–0.3 s of JSON parsing.
- **Racks different from RF.** The greedy cover of [section 10.4](06-READ-PATH.md) contacts 56 to 71% of the nodes,
  and most search about half of what they hold, at twice the reads per result: the cluster does 3 to 4 times the work.
  No figure of this section applies.
- **A node down** takes its rack out of the choice: the other racks serve everything.
- **Several data directories** multiply the small segments, and several vector indexes multiply everything.

**5 billion vectors** need three things: on 48 nodes, 312 million vectors, 123 GB of locked memory and 3.8 TB of disk
per node (half on 96 nodes); and graph segments 8 to 16 times larger. With segments of 2 million there would be more
than 200 per node: 17,000 node reads and 0.26 s of CPU per query and node, about 30 queries per second per rack.
Segments of 16 million or more bring that back to the level of the table, and need a graph compaction that does not
hold the graph on heap: jvector's compactor with configurable budgets, NVQ in its output, and either a fast path
without upper layers or upper layers off heap; or a rebuild with an off-heap graph.

#### Heap

Everything the vector stores keep on heap, with a 31 GB heap and vectors of 1,536 dimensions:

| On heap | Bounded by | Size |
| :--- | :--- | :--- |
| Recent graphs, including the one being frozen until its segment replaces it: raw vectors and graph nodes, id and key of each vector, 6.6 KB per vector | `vector_recent_space`, 1/32 of the heap, all stores of all vector indexes | 1 GB: 157,000 vectors |
| Insert queues: a log position per vector, 32 bytes | `vector_insert_queue` per store; counted in `vector_recent_space` | 160 KB per store |
| Bulk path | nothing per queued vector: the log is a file | |
| Graph construction for compaction and bulk segments: graph, codes and id order of the output | `vector_compaction_space`, 1/16 of the heap; a task that does not fit waits | 2 GB |
| Training of a codebook: the sample as full vectors, counted twice | `vector_compaction_space`; the sample is reduced when it would take more than half of it | 0.8 GB for 64,000 vectors, during the training |
| Live set | 1 bit per id of the blocks in use, twice that during a liveness pass | 16–25 MB for 125 million vectors |
| Waiting marks: ids replaced since the last commit or refresh of their shard, 16 bytes | the changed vectors between two commits | 2 MB for 100,000 |
| Codebooks | one per version (`memory`), one per open segment (`disk`), 2 MB each | a few MB; 180 MB for 90 segments |
| Filters: ids and bitmaps | `vector_filter_space`, 1/64 of the heap, node-wide | 0.5 GB: about 20 bitmaps of 125 million vectors |
| Per search: score tables per codebook, buffers, candidates | the queries admitted | about 0.5 MB per query |
| Searchers: one per search thread, similarity function and graph kind, moved between graphs with `setView` | jvector keeps the capacity of its largest search; a pooled searcher whose `ramBytesUsed()` passes 1 MiB is dropped after the search | at most 1 MiB per thread |

The codes, ids, tokens and keys of the segments are never on heap. jvector's variant of the on-heap graph that reads
vectors from a file instead of holding them (experimental) would cut the recent graph to about 0.5 KB per vector; it
is an option to measure.

#### What is measured, and the targets

Measured on one node before the store format is frozen, then on a cluster before a figure of this section is
published. A target that is missed is a decision to take, not a detail:

| Measure | Target |
| :--- | :--- |
| Recall@10 and recall@100 at the default settings, 768, 1,536 and 3,072 dimensions, cosine and dot product, with and without `source_model`, after four compactions from codes | at least 0.95 |
| The same with data loaded in the order of its topics, so that results concentrate in one segment | at least 0.95 |
| Recall@10 under filters of 0.1, 1, 5, 20 and 50%, independent of the query and opposed to it | at least 0.90 |
| The same with 1% of the rows sharing one identical vector | at least 0.90 |
| Pages and bytes read, CPU and time per query, on data 10 times larger than memory, 1, 16 and 64 threads, both modes | within 1.5 times the cost model; 99th percentile under 100 ms at `LIMIT 10` on 125 million vectors |
| A day of inserts, compaction and searches together | the sustained rate above, with a stable number of segments |
| Heap of every row of the table above, searchers included | inside its budget |

**Identical vectors** (empty or boilerplate text) are common, and each row gets its own node. They fill beams with
ties and hurt filtered recall. If the test above misses its target, compaction will write one node per distinct hash
with the list of its ids. The test is part of the first prototype.

**Reuse.** SAI's vector code that does not depend on sstables or row ids can be shared: vector value storage,
compression and source-model policies, memory estimation, validation.
