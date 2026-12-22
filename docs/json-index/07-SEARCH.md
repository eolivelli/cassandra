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

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds section 14; section numbers are shared by all the documents.

## 14. Lexical and vector search (later phase)

### 14.1 Lexical

- `$lexical` is one reserved top-level field with one analyzer: a path index on `$lexical`. Any other path can
  have an analyzer too ([section 5.5](03-CQL.md)). `$match` requires every position of the analyzed query; the BM25 sort
  scores documents containing any of its tokens.
- BM25 is Lucene's default similarity. A BM25 sort runs as [section 10.4](06-READ-PATH.md): the entries carry the **score** computed
  by the replica, the coordinator orders by it and fetches the rows. The score cannot be recomputed from the row,
  so:
  - the coordinator's matcher checks that the fetched row **still contains at least one query token**; otherwise
    the row is dropped;
  - there is no stable cursor: `after` and `skip` are rejected, and the "search again" round of [section 10.4](06-READ-PATH.md) is a
    new search with a larger K that excludes the keys already seen, at most once;
  - placeholders and documents with an analysis cut have no usable score: they are not returned by a BM25 sort,
    and a client warning says how many candidates of that kind matched.
- **BM25 statistics are local.** Document frequencies and field lengths are those of one shard of one replica;
  there is no step that collects statistics across shards or nodes (OpenSearch's `dfs_query_then_fetch`). So:
  - the same document can score differently depending on the shard and the replica that scored it, and the
    replica chosen for a range can change between two runs of a query;
  - replaced versions and expired documents count until a merge or the purge pass removes them;
  - the score belongs to the indexed version, even when the fetched row is newer;
  - a shard with few documents scores a rare term much lower than a large one, so its documents rank low.

  Shards hold random slices of the ring of similar size, so their statistics converge; the effect matters on
  small tables, young shards and rare terms.
- **Hybrid search** (the Data API's `findAndRerank`) stays in the client or API layer: two sorted `expr` queries
  and a merge.

### 14.2 Vector

```sql
CREATE CUSTOM INDEX doc_vector_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$vector', 'dimension': '1536', 'similarity_function': 'cosine' };

CREATE CUSTOM INDEX doc_image_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'image.embedding', 'dimension': '512', 'similarity_function': 'dot_product' };

SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"lang": "it"}, "sort": {"$vector": [0.12, ...]}}') LIMIT 10;
```

- **Several vector indexes per table.** A path index with `dimension` is a vector index, on `$vector` or any
  other path without `*` or all-digit segment. Each has its own dimension, similarity and vector stores. A query
  has one vector sort. One vector per document and index; an array of vectors (chunk embeddings) is a later phase.
- Options as SAI's vector index: `similarity_function`, `source_model`, `maximum_node_connections`,
  `construction_beam_width`, plus `pq_code_bytes`.
- **Values.** An array of exactly `dimension` numbers, or `{"$binary": "<base64 of little-endian float32>"}` as
  the Data API accepts, in documents and in queries; `$binary` is the recommended form (a 1,536-dimension vector
  is about 8 KB instead of 20 to 30 KB as text). `Index.validate` rejects other values, non-finite numbers,
  values that overflow a `float`, and the zero vector with `cosine`. A row that bypassed validation with such a
  value gets no vector id; a metric counts them and a build does not fail on them. Vector paths are exempt from
  the array length and indexed-values limits. The vector hash is computed on the `float` bits.
- **Dimension.** jvector has no maximum. The practical ceilings are the query expression (65,535 bytes: about
  3,000 dimensions as text, about 12,000 as `$binary`) and cost, which is linear in the dimension. A guardrail,
  `vector_max_dimension` (default 8,192), states it.
- **The path of a vector index is not flattened** by the document index: only its `_exists` term. Filters other
  than `$exists` on that path are rejected, and stay rejected after the vector index is dropped until the
  documents written meanwhile have been rewritten by a generation build: they carry no typed fields for it.
- `after`, `skip` and a similarity threshold are not supported with a vector sort. `LIMIT` is capped by
  `vector_max_limit` (1,000).
- `$vectorize` is the client's business.

**Vectors are not Lucene fields.** Lucene document ids change at every update and merge, every update rewrites
the whole document, and Lucene 9.8 has no product quantization. Vectors live in **vector stores** beside the
Lucene shards, with their own life:

- **Cut by vector count, not like Lucene shards.** A vector index has one store per data directory, split by
  token when it passes `vector_store_target_vectors` (default 64 million). A search visits every graph of the
  stores it covers, and one large graph costs about as many reads as a small one, so stores are as few and as
  large as the build budget allows. A split or a merge of Lucene shards does not touch a vector store.
- **Outside generations.** A new generation of the Lucene side reuses the stores; its documents carry the same
  vector ids.

```mermaid
flowchart LR
  D[Lucene document<br/>_vord = vector id<br/>_vvh = vector hash] -. vector id .-> M
  subgraph vector store
    M[manifest: segments, dead set,<br/>highest id, backfill, version]
    Q[log + insert queue] --> R[recent graph<br/>on heap]
    R -->|frozen| S1[(graph segment)]
    S1 --> C[graph compaction]
    S2[(graph segment)] --> C
  end
```

**Vector ids are logical.** An id is a 64-bit number allocated per vector index and node, in blocks handed to the
stores, never reused and never renumbered: a split, a merge or a compaction moves vectors without changing ids,
and the id in a Lucene document stays valid. There is no table from id to physical position.

**Files of a store**, all memory-mapped except the recent graph:

| Part | Content |
| :--- | :--- |
| Manifest | the store's own commit point: the set of segments, the dead set's version, the highest id allocated, the backfill state, a version number. Written atomically (new file, rename) |
| Vector log | every addition since the last freeze: id, key, token, vector |
| Recent graph | mutable jvector graph on heap with raw vectors; concurrent adds and searches |
| Graph segment | an immutable jvector graph file: the node's vector in **NVQ** form inline when that is smaller than the raw vector (otherwise the full vector inline: fused codes with only separated vectors cannot be searched), the neighbours' quantized codes next to the edges (**FusedPQ**), and the full vectors as jvector's separated feature |
| Per segment, by ordinal, immutable | vector id; key; token; the **PQ code** of the node. The id array and the codes are meant to stay in memory (8 bytes plus the code per vector) |
| Per segment | a sorted array id → ordinal |
| Dead set | a bitmap by vector id, in blocks; a block whose ids are all dead and compacted away is dropped. Marking a vector dead is setting one bit, with no lookup, and a compaction cannot invalidate it |
| Backfill file | for a store built on existing documents: key → (vector id, hash) sorted by token, with a fixed-width (token, offset) index searched by interpolation |

NVQ and FusedPQ exist in the jvector this fork ships (file format 6 and later; the format version written is
pinned, [section 19](09-OPERATIONS.md)) and SAI can write them, but both are off by default in SAI: their recall at 1,536 and 3,072
dimensions is an exit criterion of the phase. Page-aligned records (format 7) would halve the page faults per
node read but jvector's compactor refuses them: the choice is made with the compaction path, below.

**Codebook.** FusedPQ needs a 256-cluster product quantization. One codebook per vector index per node, trained
when the node holds `vector_pq_training_vectors` vectors (default 64,000) and retrained when the stores have grown
tenfold; segments with different codebooks coexist, each records its own. Segments frozen before the first
training have no codes and are searched exactly; they are small.

- **Code size** is the index option `pq_code_bytes`, by default the source model's value as in SAI, else a
  sixteenth of the raw vector (384 bytes at 1,536 dimensions, 768 at 3,072). It is not capped low: a small code
  loses recall that a rerank does not give back, because compaction also builds the graph from the codes.
- **Heap.** jvector loads a codebook for each open segment, with no cache: about 2 MB per segment at 1,536
  dimensions. The design counts it per segment (60 segments: 120 MB) and proposes an interning loader upstream.

Disk per vector, with degree 32:

| Dimension | Full vector | NVQ | Fused codes | Code by ordinal | Total |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 768 | 3.1 KB | 0.8 KB | 6.1 KB (192 bytes) | 0.2 KB | 10 KB |
| 1,536 | 6.1 KB | 1.6 KB | 12.3 KB (384 bytes) | 0.4 KB | 20 KB |
| 3,072 | 12.3 KB | 3.1 KB | 24.6 KB (768 bytes) | 0.8 KB | 41 KB |

**Writes.** The vector step of a key runs **once**, on the indexer thread of the serving generation, before the
Lucene update; the resulting vector id travels with the entry to a generation being built, and a generation
build's scan takes the id of a key from the serving generation's document or from the backfill file.

| Case | Lucene document | Vector store |
| :--- | :--- | :--- |
| Update that leaves the vector unchanged (same hash) | rewritten with the same vector id | nothing |
| New or changed vector | new vector id | append to the log and to the insert queue; mark the old id dead |
| Vector removed, row deleted | no vector id | mark the old id dead |
| Expired document turned into a tombstone, purge, cleanup by range | [section 8.1](04-WRITE-PATH.md) | the pass collects the vector ids of what it changes and marks them dead |
| Truncate | everything deleted | the manifest commits an empty set first, then the files are deleted |

- The old id comes from the document's doc value or, for a document not rewritten since the store was built, from
  the backfill file (two or three probes by interpolation). A document known to have no vector carries an
  explicit "no vector" value, so only documents that predate the index pay the probe.
- **Expiration is not stored in the vector store**, so an update that only changes the TTL costs nothing there
  and cannot leave a stale expiration behind. An expired row is dropped by the coordinator's fetch; the purge
  pass marks the vectors of expired documents dead, which bounds how many such candidates a search meets to one
  `purge_interval` of expirations.
- **Insertion is not done by the indexer thread.** The indexer appends to the log and to a bounded insert queue;
  `vector_build_threads` insert into the recent graph (1–2 ms of CPU each at 1,536 dimensions). Vectors still in
  the queue are scored by brute force by every search, so they are visible at once. The queue is bounded in
  entries; when it is full the indexer waits, which is admission back-pressure for the shard, and the watermark of
  `"refresh": "wait_for"` is unaffected because queued vectors are searchable.
- **Dead marks follow the refresh.** A changed vector's old id is marked dead when the refresh that shows the new
  document completes, not when the write is applied, so the row does not vanish from filtered vector queries in
  between.
- Many rows with the same vector (empty or boilerplate text) each get a node; SAI shares one. Dense clusters of
  identical vectors hurt filtered recall: sharing a node per distinct hash is part of the recall tests, not of
  the first design.

**Freeze.** The recent graph of a store is frozen into a segment when it reaches its share of
`vector_recent_space`, at least `vector_min_freeze_vectors` (default 50,000) unless memory forces it. With stores
per data directory the share is large: a few hundred thousand vectors per freeze on a 31 GB heap.

**Search on a replica** answers the search verb with entries (score, token, key); no row is read:

1. In each segment and in the recent graph: traversal with the fused codes, then a re-score of the best
   candidates from their NVQ vectors. Each segment is asked for a share of K proportional to its size, with a
   floor. The accepted-nodes set rejects dead ids (one array read and one bit per scored node) and, only when the
   node was asked for part of its ranges, tokens outside them. It also counts the nodes visited and checks the
   deadline.
2. The candidates of all segments are merged by NVQ score; duplicates of a key are removed, keeping the highest
   id.
3. **Exact rerank on the replica.** The separated full vectors of the best `rerank_k` candidates are read (one
   random read each: about 64 at K = 10, 300 at K = 100, against thousands for the traversal) and the entries
   carry **exact** similarities, comparable across segments and nodes.
4. The coordinator merges the entries, fetches the rows of the best K plus the margin by key in windows, applies
   the matcher, removes duplicate keys, and **recomputes the similarity from the vector of the stored row**. A
   stale graph entry cannot return a wrong row or a wrong score. The margin covers stale and expired rows only.

A search and its resumes stay inside one segment task on one thread; jvector cannot resume a closed search. A
search stopped by the visit limit keeps what it has: the accept wrapper records the ordinals it accepted, and
those are scored exactly. If the coordinator still lacks rows after the fetch it searches once more with a larger
K, excluding the keys already seen.

**Filters.** The filter's matches are turned into vector ids, store by store: each matching Lucene document
gives its `_vord`; a document without one (it predates the vector index and was not rewritten) is resolved by a
**merge-join of the segment's matches with the backfill file**, both in token order. Ordinary merges fold the
backfill ids into the merged segment's doc values, and the backfill file is deleted when no Lucene segment
predates the index. Then, per graph segment, by estimated cost:

| Matches in the segment | Strategy | Cost for a 6-million-vector segment |
| :--- | :--- | :--- |
| up to about 5% | **code scan**: id → ordinal, score the PQ code of every match from the resident code file, read the full vectors of the best `rerank_k` | 0.001%: microseconds; 1%: 60,000 codes, about 5 ms of CPU and 300 reads |
| more | **graph with a bitmap** of accepted ids | 10%: about 3,000 node reads; 50%: about 600, close to an unfiltered search |

- The bitmap is one bit per vector id of the store, under `vector_filter_space` **node-wide** with a bounded
  wait; when it cannot be obtained in time the request fails with its own reason.
- When the estimate is wrong (a filter that excludes exactly the neighbourhood of the query), the visit limit
  `vector_max_visits` stops the graph search and the segment falls back to the code scan.
- A candidate is accepted only if the matching document's vector id **equals** the candidate's: a stale graph
  entry does not pass on the strength of the key's current document.

**Graph compaction.**

- **Rebuild, the first implementation**: as SAI does at sstable compaction. The output graph is built from the
  codes and vectors of the live nodes, with the graph on heap during the build (about 600 bytes per vector with
  192-byte codes, more with larger ones), then written with any layout. Segment size is bounded by
  `vector_compaction_space`: about 6 million vectors of 1,536 dimensions for 1/8 of a 31 GB heap. Part of the
  budget is reserved for small tiers so that one large compaction does not block the others.
- **jvector's compactor, once measured**: it merges on-disk graphs without holding them on heap, and would allow
  segments of tens of millions. As shipped: it is marked experimental; it needs the full vectors in the source
  (present as the separated feature); all sources must have the same features and hierarchy setting; it retrains
  a codebook per output from up to 128,000 vectors on heap, on shared thread pools; it does not carry NVQ to its
  output, so a second pass re-adds it; it refuses page-aligned sources; and without the graph's upper layers it
  takes a slow path, while with them it reserves at least 3.5 GiB of heap unless budgets are set and keeps about
  13 bytes per vector resident. Adopting it needs upstream changes or those workarounds, and measurements.
- Compaction reads the dead set at its start and **re-applies the marks made since** before it publishes the new
  segment; the same holds for a freeze.
- Policy: tiers of 4; a segment is also compacted when its dead fraction passes
  `vector_compaction_dead_percent`. A vector is rewritten 4 to 5 times before it reaches a full-size segment,
  each time a full graph construction.
- jvector thread pools: graphs are built through the constructors that take explicit executors and an explicit
  hierarchy setting (off); they are deprecated in 4.1.0-rc.2 but are the only way to avoid the process-wide
  defaults. Segment files are read through Cassandra's file handles, as SAI does.

**Durability.** The manifest is the store's commit point; Lucene commits name the manifest version they need,
and a manifest is kept until no Lucene commit of any generation or snapshot names it.

1. Freeze or compaction: write and sync the new segment and its per-ordinal files; write a new manifest (new
   segment set, dead set, highest id).
2. At each commit of a shard: sync the vector log and the backfill file, save the dead set, write the manifest;
   then Lucene commits, naming that manifest version.
3. Only after a Lucene commit names a manifest are the log truncated up to the frozen ids and the replaced
   segments deleted.

At startup the store opens the newest manifest named by a Lucene commit: segments it does not list are deleted;
the log is replayed, **skipping ids already in a listed segment, dead ids and ids above the highest allocated**;
ids above the highest allocated are dead; the backfill file is cut to the recorded length. Replayed vectors are
scored by brute force while the recent graph is rebuilt in the background, so startup does not wait for graph
construction. Placeholders ([section 6.5](04-WRITE-PATH.md)) keep their vector ids alive until the key is refreshed: by the argument
of step 4 above, a stale graph entry is harmless. A store that is missing or corrupt is failed and rebuilt alone
by the scan below; the rest of the index keeps serving.

**Creating a vector index needs no rebuild of the Lucene index, and no update of it.**

1. The index becomes writable: live writes add their vectors and carry the vector id in their document.
2. Flush, then scan the table in token windows ([section 9.1](05-BUILDS-LIFECYCLE.md)). For each row whose stored document has no vector
   id for this index, and that the backfill file does not hold yet, the vector is added to the store and
   `key → (id, hash)` is appended to the backfill file, in token order.
3. After each window the backfill file is synced and its length recorded in the manifest. A restart cuts the file
   to that length, marks the ids of the cut entries dead, and scans the window again.
4. When every store is done the index is queryable on that node.

Dropping a vector index deletes its stores. A store is identified by the index id and a creation counter: an
index dropped and created again under the same name never reads the old ids.

**Builds, streaming, bootstrap.** Vectors of scanned and streamed rows go through the same log and insert queue.
Graph construction and the rewrites of compaction cost 6–9 ms of CPU per vector in total: about 1,800 to 2,700
vectors per second on 16 threads. 100 million vectors take 10 to 15 hours, a node with 312 million one and a half
to two days. A bootstrapping node may join with its vector indexes still building (not queryable) while
everything else is queryable; this is the exception to "joins with a complete index" in [section 9.2](05-BUILDS-LIFECYCLE.md).

**Cost model.** A query is searched on one copy of the data. On each contacted node it traverses every graph
segment: a few hundred node reads per segment at K = 10, about 1,650 for the rerank alone at K = 1,000; each node
record is 14 KB at 1,536 dimensions (fused codes and NVQ) and spans 4 pages, read from NVMe when it is not
cached. That is what FusedPQ and inline NVQ are for, as in DiskANN.

Vector search at billions of vectors is sized with **tens of machines**. Estimates for 5 billion vectors of
1,536 dimensions at RF 3 with racks equal to RF, K = 10, segments of 6 million vectors (rebuild compaction),
nothing cached:

| | 48 nodes | 96 nodes |
| :--- | :--- | :--- |
| Vectors per node | 312 million | 156 million |
| Vector stores per node, 20 KB per vector | 6.2 TB, of which 4.4 TB is read by searches | 3.1 TB |
| Resident per node: ids and codes by ordinal | 2.5 GB + 120 GB at 384-byte codes (60 GB at 192) | half |
| Nodes searched per query | 16 (one rack) | 32 |
| Graph segments per node | about 60: 50 full and the smaller tiers | about 30 |
| Node reads per query per node | about 18,000 | about 9,000 |
| Latency of the search on a node, 16 search threads | 4 rounds of segments: 150–200 ms | 2 rounds: 80–100 ms |
| Queries per second, per rack | 5–6 with 16 threads; about 20 when threads are sized for I/O and the disks sustain 1 million reads per second | 10–12; about 40 |
| Queries per second, cluster | 15–18; about 60 | 30–36; about 120 |

- The search executor for vectors is separate and sized for I/O (`vector_search_threads`, default 4 × cores), not
  for CPU: a traversal mostly waits for reads.
- Throughput grows with the nodes; more memory raises it further, as the hot part of the graph files stays in
  the page cache.
- **Larger segments** (jvector's compactor) are the main lever: ten 32-million-vector segments per node instead
  of sixty cost a sixth of the reads and rounds.
- **Filtered queries** cost the code scan or the bitmap strategy above: for selective filters less than an
  unfiltered search, provided the codes by ordinal are resident; that memory is part of the sizing.
- The coordinator fetches K rows of 10 to 60 KB each (less with `$binary`): for K = 1,000 that is tens of
  megabytes and 0.1–0.3 s of JSON parsing, bounded in bytes by `search_merge_space`.
- Beyond that, a query could be routed to a subset of segments (segments cut by coarse cluster instead of by
  time); jvector has the clustering code but no such index.
- The phase measures recall, reads per query and latency on such a cluster before any figure is promised.

**Heap of the vector stores:**

| On heap | Bounded by |
| :--- | :--- |
| Recent graphs: raw vectors and graph nodes, about 6.5 KB per vector at 1,536 dimensions; twice a store's share while it is being frozen; the id-to-key map of the recent vectors | `vector_recent_space`, across all vector indexes |
| Codebooks: one per open segment, about 2 MB at 1,536 dimensions | segments (above) |
| Searchers | a pool per search thread and similarity function, one searcher serving every graph through `setView`; visited sets sized by the largest segment |
| Per query | the filter bitmaps under `vector_filter_space`, node-wide |
| Graph compaction | `vector_compaction_space` |

jvector's variant of the on-heap graph that reads vectors from a file instead of holding them (experimental)
would cut the recent graph to about 0.5 KB per vector; it is an option to measure.

**Reuse.** SAI's vector code that does not depend on sstables or row ids can be shared: vector value storage,
compression and source-model policies, memory estimation, validation.
