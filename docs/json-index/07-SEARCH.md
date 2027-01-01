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

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds section 14; section numbers are shared by all the documents.

## 14. Lexical and vector search (later phase)

### 14.1 Lexical

- `$lexical` is one reserved top-level field with one analyzer: a path index on `$lexical`. Any other path can have an
  analyzer too ([section 5.5](03-CQL.md)). `$match` requires every position of the analyzed query, `$phrase` also
  their places, and `$word` tests one word ([section 5.7](03-CQL.md)): all three filter and give no score. The BM25 sort
  returns the documents that contain **any** of its tokens, as a Lucene query does, and no other; it does not require
  all of them, as `ORDER BY ... BM25 OF` of SAI does ([COMPARISON-SAI.md](COMPARISON-SAI.md)). To require all the
  words, add a `$match` on the same path to the filter. The text of the sort has at most `search_max_sort_words`
  tokens, 64 by default and 512 at most ([section 20](09-OPERATIONS.md)), that of a `$match` 512
  ([section 5.5](03-CQL.md)); more are an error. The setting of the coordinator counts. A replica accepts 512 whatever
  its own value is, as with the limits on a filter: it could refuse only with a reason code, without the name of the
  setting, and a change of the setting node by node would fail queries that their coordinators accept. A word that the
  query has twice counts twice in the score. Alternatives of one word, tokens that the query analyzer puts at the same
  place, count as the best of them, as over the paths of `$search`.
- BM25 is Lucene's default similarity. A BM25 sort runs as [section 10.4](06-READ-PATH.md): the entries carry the
  **score** computed by the replica, the coordinator orders by it and fetches the rows. The score cannot be recomputed
  from the row, so:
  - the coordinator's matcher checks that the fetched row **still contains at least one query token**; otherwise the
    row is dropped. With `$search` it checks `matchCriteria` over all the paths ("Ranking over several paths", below);
  - there is no stable cursor: `after` and `skip` are rejected. The bound of an answer is the position (score, token,
    key) of its last entry, and, until row 11.10c of the plan is built, a continuation is a new search from the start
    with a larger K, as [section 10.4](06-READ-PATH.md) defines. Until then, or when the replica had no place to keep
    its views, two limits hold. When a replica has given `search_max_limit` entries and too few of their rows still
    match, the answer has the rows found and a client warning. And all the entries from the best one on, those of rows
    that no longer match included, must fit in half of the memory that the statement has left, for all the replicas of a
    round together. Otherwise the query is refused with the error of `search_merge_space`, also where a sort by path
    answers, since that one goes on after the entries that did not fit. With 4,000-byte keys and 64 MiB this is about
    8,000 entries. Many of the best rows deleted or changed since the last refresh can thus refuse even a low LIMIT,
    until the refresh;
  - a row **written since the last refresh** has the score of its indexed version. The replica reads the rows of such
    entries, `max_recheck_rows` of them at most, and leaves out those that do not match any more; the coordinator tests
    all of them;
  - a **placeholder** has no analyzed text and is not returned by a BM25 sort; a client warning says how many of them
    were in the ranges searched, together with the documents that were not parsed ([section 10.4](06-READ-PATH.md)), of
    those that the filter can match. When the ranges of a request hold more than `max_recheck_rows` of them, their
    slices are reported not indexed and another replica is searched ([section 10.4](06-READ-PATH.md)).
- **Texts over `max_analyzed_tokens`** ([section 4.5](02-DOCUMENT-MODEL.md)) are scored on the tokens that were
  indexed, the first ones, and returned like any other document. A query token that occurs only after the cut does not
  find the document in a BM25 sort, although `$match` does. When a returned document was cut, a client warning says
  so.
- **Ties.** Equal scores are ordered by token, then key bytes, ascending, on the replica and on the coordinator, so a
  query on unchanged data returns the same order from the same replicas. On the replica the documents of a segment are
  in the order of their tokens, so once there are K entries a document needs a higher score than the last one, or the
  same score when it is before it or shares its token. Lucene is told of this score and skips the blocks of documents
  that cannot reach it; all the shards of a request share the K entries.
- **Cost.** Measured on one shard, one thread, with documents of 20 to 100 words of technical English text and passages
  of the same text as queries. The best 25 of 1,000,000 documents:

  | Different words of the query | 1 | 8 | 27 | 44 | 80 | 139 | 229 |
  | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
  | skipping, ms | 0.8 | 6 | 44 | 81 | 188 | 423 | 863 |
  | every document scored, ms | 1.6 | 51 | 170 | 258 | 406 | 586 | 791 |

  Above 128 different words, which only a higher `search_max_sort_words` allows, the search scores every document that
  has one: to look for those to skip costs more by then. Words that are all equally frequent are the worst case, since
  hardly a block of documents can be skipped: 512 of them take 0.9 s on 200,000 documents of 60 words in one segment,
  and more with many segments. The time grows with the documents that have a word, so the statement timeout is what
  bounds a long query on a large shard.
- **Memory.** A search holds about 12 KiB for each token of the query, 768 KiB with the default of
  `search_max_sort_words` and 6 MiB at most, beside its entries. They count against `filter_read_space`
  ([section 20](09-OPERATIONS.md)): with less room the filter of the query gives up its own part first, but the words
  are never refused, so a long text alone can pass that setting.
- **BM25 statistics are those of one node.** Before it scores, the replica sums the document frequency of each query
  term, the number of documents and the field length over **all its shards of the serving generation**, and scores
  every shard with the sums (`IndexSearcher.termStatistics` and `collectionStatistics` are overridden). It opens every
  shard for it, also those without a token of the request, so a document has the same score whatever the request asks
  for; the cost is one lookup per token, shard and segment. Shards of one node are therefore comparable, whatever their
  size. A shard without a token of the request that cannot be read is left out of the sums and logged, in place of
  failing the request: the scores then lack its part of the statistics, and differ more from those of the other replicas,
  until the shard is back. There is no step that collects statistics across nodes (OpenSearch's `dfs_query_then_fetch`). So:
  - the same document can score differently on two nodes, and the replica chosen for a range can change between two
    runs of a query. Nodes hold random slices of the ring of similar size, so their statistics converge; the effect
    matters on small tables and rare terms;
  - replaced versions, expired documents, and documents of ranges the node lost and has not cleaned up count until a
    merge, the purge pass or cleanup removes them;
  - the score belongs to the indexed version, even when the fetched row is newer.
- **`json_index_score(doc)`** returns the score of the row, a `float`: that of its entry, which the coordinator sorted
  by. It can be selected only in a query with a BM25 or hybrid sort ([section 5.2](03-CQL.md)).
- **Hybrid search**, one sort by a text and a vector, is [section 14.3](#143-hybrid). It reads the place of a row in the
  list of this sort and not its score: BM25 scores have no upper bound and weights on paths stretch them, so they are
  not to be added to similarities.

**Ranking over several paths with weights** is **designed, not built** (phase 6, after BM25 on one path). The sort
`$search` and its rules are in [sections 5.2 and 5.5](03-CQL.md). Everything above holds for it, with these additions:

- **The score**: for each word, the **best** of its weighted BM25 scores over the paths; then the **sum** over words.

  ```
  score(document) = Σ over words ( max over paths ( weight(path) × BM25(word, path) ) )
  ```

  - A word that is in the title and in the body counts once, where it is worth most. Repeating one word
    in every path does not add up, as a second word of the query does. This is the rule of Solr's `dismax` without a tie
    breaker.
  - Each path has its own document frequencies and lengths, so a word in a title of three words is not lost among the
    600 words of a body, as it is when an index on several paths ranks them as one text. Separate paths bring this also
    with equal weights.
- **Execution.** In Lucene, a `BooleanQuery` over the words; for each word a `DisjunctionMaxQuery` with a tie breaker of
  0 over the paths; for each path a term query in a `BoostQuery`. The documents that cannot enter the top K are still
  skipped, less well than with one path.
- **Statistics are those of the node, for each path**: one lookup per token, path and segment before the first document
  is scored. This is why the tokens are limited over all the paths together.
- **Across shards and replicas** nothing changes. Shards of one node are comparable. Two replicas can order close scores
  differently, and one replica per range is searched. Taking the best and adding keep relative differences: when no
  score of a word in a path differs by more than 5% between two nodes, neither does the total. The rare words of a short
  path have the least stable statistics, and a weight makes them count more, so small tables show the effect most. It is
  no reason to collect statistics across nodes.
- **Verification** analyzes the text of every path of the query in each fetched row.
- **Cost, from a small first measurement**: 500,000 synthetic documents in one segment, three paths, queries of three
  words without a filter, the best 10, CPU time of one thread on a machine with other work. Relative to one field with
  the text of the three paths:

  | Query | Frequent words | Rarer words |
  | :--- | :--- | :--- |
  | `"any"` | 2.7 times | 1.8 times |
  | at least 2 words | 4.2 times | 1.2 times |
  | `"all"` | 1.0 times | 0.4 times |

  A filter, a full shard and real text are not measured. On the write side, 100,000 documents of about 860 characters in
  the same three paths took 364 bytes each with one index per path, 336 as one text, and 742 with the two fields of an
  index on several paths (`x` and `xp`, [section 4.6](02-DOCUMENT-MODEL.md)).
- **Limits**, constants: 16 paths, weights from 0.01 to 100, 512 tokens over all the paths. There is **no new setting**:
  `search_max_limit`, `search_max_statements` and `search_threads` apply as to any BM25 sort
  ([section 20](09-OPERATIONS.md)).

### 14.2 Vector

**Decided:** vectors are stored in the index's own vector stores, described here, and not in a typed CQL column with
an SAI vector index. The reasons are the ones of the whole design: a deleted or replaced document is a native tombstone
of the same index (no graph is built again by an sstable compaction), and one index holds the filter, the text and the
vectors of a document, which a hybrid search needs.

```sql
CREATE CUSTOM INDEX doc_vector_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$vector', 'dimension': '1536', 'similarity_function': 'cosine' };

CREATE CUSTOM INDEX doc_image_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'image.embedding', 'dimension': '512', 'similarity_function': 'dot_product' };

SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"lang": "it"}, "sort": {"$vector": [0.12, ...]}}') LIMIT 10;
```

**What "native tombstone" gives.** A delete or a replacement does no graph work when it happens. Sstable compactions
rebuild nothing, however often they rewrite a row. Knowing which vectors are live costs one bit in memory for each
stored vector, and there is no second record of deletions to keep in step with the documents. **What it does not give:**
the space of a dead vector does not come back at once. A graph segment never changes, so it is built again once 20% of
its graph nodes, or half of its vectors, are dead, and dropped without a build when all of it is. "Deletes", below, has
the cost.

**Target of the first version: about 1 billion vectors on tens of nodes.** What 5 billion needs is at the end of the
cost model.

#### Definition and values

- **Several vectors per document, one per path.** A path index with `dimension` is a vector index, on `$vector` or any
  other path without `*` or all-digit segment, and a table can have several. Each has its own dimension, similarity,
  other options and vector stores: the two indexes above hold a text embedding of 1,536 dimensions compared by cosine
  and an image embedding of 512 compared by dot product, of the same documents. A third could keep its codes on disk
  (`traversal_codes`). `$vector` has no special place here: the Data API exposes that path only, which limits its
  collections and not the index. Each index costs heap, memory and build threads, so a guardrail,
  `vector_max_indexes_per_table` (default 4), bounds them.
- **A query uses one vector index.** A vector sort names one path, and so does the vector side of a hybrid sort
  ([section 14.3](#143-hybrid)). There is no ranking over several vector indexes.

  ```json
  {"sort": {"$vector": {"$binary": "PczMzT3MzM0..."}}}
  {"sort": {"image.embedding": {"$binary": "PgAAAD5MzM0..."}}}
  ```

- **An array of vectors at one path** (the embeddings of the chunks of a text) is a later phase. Today an index holds
  one vector per document: `_vord:<n>` and `_vvh:<n>` have one value each. That phase would add:
  - several vector ids and hashes per document, in order of the elements, so that a chunk that did not change keeps its
    vector, and the same in the entries of the backfill files;
  - a search that keeps the best vector of a document, where one key can now come from several live ids, and counts K in
    documents;
  - a limit on the vectors of one document, and a function for the position of the best one.

  The rest stays: an id names one vector and never a document, the live set has one bit per vector and not per document,
  and the answer of a replica has the vector id beside the key. **No format is frozen until the whole feature is ready
  for production**, so until then these two fields can still change in place. Later, the array would need fields with
  names of their own.
- **Options**, all frozen at creation. `similarity_function`, `source_model`, `maximum_node_connections` and
  `construction_beam_width` as SAI's vector index; `code_type` and `code_bytes`, the kind and the size of the compressed
  codes (below); and `traversal_codes`, `memory` (default) or `disk`: where a search finds these codes (below).
- **Values.** An array of exactly `dimension` numbers, or `{"$binary": "<base64 of big-endian float32>"}`, the byte
  order of the Data API and its clients, in documents and in queries. **`$binary` is the recommended form, for
  production and for benchmarks.** An array of numbers stays supported, for demonstrations and quick tests. Both give
  the same vector when the numbers are written with enough digits. `null` and a missing path mean "no vector". [Section
  4.3](02-DOCUMENT-MODEL.md) has the exact encoding and the sizes of the rows of both forms. The form also decides what
  the exact similarity of a row costs ("On the coordinator", below).
- **Validation.** From the moment a vector index exists, `Index.validate` rejects any other value at its path: another
  type, another length, and what `VectorValidation.validateIndexable`, the check of SAI, refuses: non-finite
  components, components above 1E17 in absolute value (their products overflow a `float`), and, with `cosine`, a
  vector that is effectively zero, every component within 1E-6 of zero, which `similarity_cosine` refuses too. This
  is an effect of `CREATE INDEX` on the writes of the application. A row that bypassed validation with such a value
  gets "no vector"; a metric counts them and a build does not fail on them. Vector paths are exempt from the array
  length and indexed-values limits.
- **The query vector** follows the same rules. The coordinator checks them before it sends anything, and answers with
  an `InvalidRequestException`.
- **`dot_product`** is meant for unit-length vectors. Other vectors are accepted, with a client warning at `CREATE
  INDEX`: their scores are unbounded and their recall is lower. Each segment records whether all its vectors are unit
  length (within 1e-3). This is tested on the full vectors, when they are encoded, and a log
  record with a stored vector keeps the mark; the output of a compaction has it when all its inputs have it; if so the
  codes are compared by cosine, because compression does not keep the length. This holds in both modes of
  `traversal_codes`. With `disk` the score function is taken from the `FusedPQ` feature of the graph
  (`FusedPQ.approximateScoreFunctionFor`), which accepts another similarity than the graph's; the method of the same
  name of the graph's view does not. The stored vectors and the rows are always scored with the index's own similarity.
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
  [section 12](05-BUILDS-LIFECYCLE.md). An index dropped and created again has another nonce ([section
  9.3](05-BUILDS-LIFECYCLE.md)) and never reads the old store. The incarnation counts the times the store was lost or
  corrupt and started again from empty. Startup takes the highest incarnation that has a manifest, intact or not:
  without any its creation was interrupted. When that manifest has no intact copy the store is failed; no lower one is
  opened. Lower ones are deleted only once a manifest of the highest is durable in both copies, and, when they were
  failed, once the highest is complete. The manifest repeats nonce and incarnation. The journal records nothing about
  stores.

What one store per directory means when disks change:

| Event | Effect |
| :--- | :--- |
| A node with d data directories | d stores, each with its own recent graph, small segments and share of the budgets. Small segments per node grow with d, and freezes are d times smaller: one directory over striped disks is the better layout for a vector-heavy node |
| Disk added | nothing moves: only new shards are placed there, and their vectors go to a new store. To rebalance, relocate shards |
| Shard relocated | its live vectors and its part of the backfill file are copied to the target store, under the same ids ("Relocating a shard", below). The graph work is that of building those vectors once |
| Disk lost | the shards and the store of that directory are lost. The shards are rebuilt on the remaining directories ([section 6.6](04-WRITE-PATH.md)) and their vectors go into the stores of those directories, by the bulk path. Meanwhile the ranges are not indexed |

```mermaid
flowchart LR
  D[Lucene document<br/>_vord:n = vector id<br/>_vvh:n = vector hash] -. vector id .-> ST
  subgraph vector store
    M[manifest: segments, logs,<br/>codebooks, backfill files]
    ST[live set: one bit per<br/>stored vector, derived<br/>from the documents]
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
vector index in the other 40. The boot counter is durable before a shard is opened and is never used twice, so nothing
else is recorded about ids. Every manifest repeats the counter of the process that wrote it, and a new counter always
starts above those too. The sequence belongs to the process and the creation nonce of the vector index, not to a store:
it starts at zero when the process starts, and `disable` and `enable`, `--drop-data`, a truncate or a new incarnation
never reset it.

**Files of a store:**

| File | Content |
| :--- | :--- |
| Manifest | the set of segments with the checksum of each file, the numbers of vectors and of graph nodes, the dimension, the layout of the graph records (the offset of the first, the length of one, how many a group holds, the bytes of a group), the open logs, the codebooks, each with the kind of its codes, the version of the encoding of that kind, the code size, the number of its training and the vectors of the index at that time, the backfill files with their recorded lengths, the format version of the store, nonce and incarnation, the boot counter, a version number. Self-sufficient. Each version is two files with the same content ("How the files of a store change", below) |
| Vector log | one file per recent graph: every vector added to it (id, key, token, and the full vector, or the stored one of a vector that comes from a segment or a bulk log), a checksum per record. It is the only place of a store with full vectors, and ends with the freeze |
| Bulk log | the same records with the **stored vector** in place of the full one, written by builds, relocations and rebuilds; one file holds at most the vectors of a full segment |
| Graph segment | an immutable jvector graph file (below) and the files by ordinal |
| By ordinal, per segment, immutable | vector id and a checksum of the stored vector, 12 bytes together, **in two copies**; token; key; and, with `traversal_codes: memory`, the **compressed code**, of the kind of the segment's codebook |
| Shared nodes, per segment, immutable, only when it has some | the lists of the vectors that share a graph node ("One graph node for vectors that are the same", below) |
| Codebook, with `traversal_codes: memory`; with `disk` each graph file has its own | what the training of a kind of code gives, now only a product quantization (`pq`); one per codebook version, in two copies, shared by the segments |
| Backfill file | for documents that existed before the index: key → (vector id, vector hash, value hash of the row) sorted by token, one file per shard slice scanned, with a fixed-width (token, offset) index searched by interpolation |

- **A store keeps no full copy of the vectors.** The full vector of a document is in its row, and nowhere else once the
  recent graph is frozen. A segment has the **stored vector** of each ordinal, in the record of the graph: one byte per
  dimension and 32 bytes more, by jvector's NVQ, or the full vector where that is not larger (up to 10 dimensions).
  What makes this safe:
  - **It is encoded once**, from the full vector: when it is inserted into the recent graph, or when a build appends it
    to a bulk log. Compactions, bulk segments and relocations **copy its bytes**. So the loss of the encoding does not
    add up, however often a segment is built again. The encoding of a vector depends on that vector alone: NVQ is used
    with a mean of zero, one part for each vector, and **with its search for the best curve** (`learn`), which has no
    random step, so equal vectors have equal stored vectors in all segments. Another JDK or processor can round a last
    bit in another way: two equal vectors are then almost equal ones, which costs a read and no wrong answer.
  - **Why the search of the curve is on.** The recall figures of this section were measured with it. It costs 100 µs
    for a vector of 1,536 dimensions on JDK 22 against 3 µs without, little beside the 3 ms of an insertion, so it is
    done once, when the vector is inserted, and the recent graph keeps the result: no query encodes a candidate of the
    graph. Without the search a vector with one large component, as some models give, loses several times as much
    (below).
  - **Everything else is made from it**: the codes of every segment, a frozen one too, the codebooks, the groups of
    vectors that share a node, the graph of a compaction. A file of codes made again on the same JVM is the same file.
    The index has its own function that turns the stored bytes into `float` values, because jvector has none that is
    public.
  - **Only the coordinator knows the exact similarity**, from the row. What a replica gives is the similarity with the
    stored vector, called **stored similarity** here.
  - **It is never encoded again.** A vector that goes from a segment or a bulk log to a recent log ("Publishing a
    segment", the rest of a build, step 2 of a relocation, all below) goes there as a stored vector: a record of a
    recent log holds the full vector or the stored one, and is marked. The freeze copies the stored bytes. In the recent
    graph such a vector is compared as `float` values made from them, and its copies are found by the hash of its stored
    bytes, not by `_vvh`.
- **Codebooks are typed**, so another kind of code needs no change of the format. A store with a codebook of a kind, or
  of a version of its encoding, that the release does not know is not opened: the error names the store, the kind and
  the version.
- **Ordinals follow id order** inside a segment: the ordinal of a vector is the rank of its id. The id array is sorted,
  so id → ordinal is a search in the same array, and codes are scanned in ascending position. There is no second array.
  **Finding an id in a store** is one such search in every segment whose lowest and highest id enclose it: usually one
  or two, because freezes, bulk logs and compactions put consecutive ids together ("Graph compaction"); then a map of
  the recent logs. After a rebuild of the store from the rows every segment can enclose it: 28 µs for 90 segments, and
  52 µs when it is in the last one searched (prototype 7.12). At 9,000 old ids per second this is 25 to 45% of a core,
  far more than the publication of the bits, until compactions have put the ids together again. An id is in a store
  **once**: nothing is appended under an id that the store has, but for one whose stored vector is damaged, which counts
  as absent ("Failures", below).
- **The stores have a format version of their own**, recorded in each manifest and apart from the format `1.0` of the
  Lucene side and the journal ([section 19.2](09-OPERATIONS.md)). Both are frozen together, when the whole
  feature is ready for production. Format `1.0` only reserves the fields `_vord:<n>` and `_vvh:<n>` of the documents.
- Files are always written under a **new name**. jvector's writer does not truncate an existing file and its reader
  finds the header from the end of the file, so a reused name could open an old graph. New codes for a segment are
  written to a file with a later number of its own; the graph file and the number of the segment stay.
- **The layout of the graph records is in the manifest**, because jvector does not give it. It is derived when the
  segment is written, and checked on the nodes of the first page, the first of the next page and the last one. Each
  record begins with the number of its node, which is compared at every read.

**How the files of a store change.**

- **A version of the manifest is two files.** Both are written and synced under temporary names, both are renamed, then
  the directory is synced once. At startup the highest version decides: one intact copy of it is enough, and the other
  is written again from it. When both are damaged the store is failed and **nothing is deleted**. An older version never
  takes its place: it would bring back vectors without the files that replaced them.
- **A segment is listed only when it is complete.** It is written, synced, **read back whole** against its checksums,
  and its code and id files and those of shared nodes are locked or read ahead, before the manifest lists it and a
  search sees it.
- **A file is deleted** once a version without it is durable in both copies and nobody has it open. File numbers are
  never used again. A writer that fails deletes only files that it created and that no manifest ever had; startup
  deletes the others that are not listed. Startup syncs the directory before it deletes, and deletes nothing while the
  second copy of the manifest could not be repaired.
- **The removal of a log names the length that was taken from it**, and is refused when the log is longer, so no vector
  added meanwhile is lost.
- **When the write of a manifest fails** before the renames, nothing has changed. After them it is not known which
  version a restart finds: the files of both stay, and the logs that only one of them has take no vector, until the next
  change succeeds, be it an empty one. No snapshot is taken meanwhile.
- **Two background executors.** One locks or reads ahead the files of a store that was opened, which can take minutes.
  The other unlocks, unmaps and deletes what the last view has released, so that no search waits for it, and it never
  waits for the first.

**Live set.** One bit per **stored vector**, in memory, addressed by the position of the vector and not by its id: one
bitmap per segment, by ordinal, freed with the segment; one per recent graph, by position in its log. The size therefore
follows the vectors stored, whatever number of ids was ever allocated: 20 MB for 125 million live vectors with 20% dead
ones. A search returns a vector only if its bit is set, and walks with the **node bits** derived from these ("One graph
node for vectors that are the same", below). **The live set is never written to disk**: what is live is defined by the
Lucene documents, and it is computed from them (durability, below).

**The rule of the live bits.** A document **names** one vector id or none: that of its `_vord:<n>`, or, without that
field, that of its valid entry in the backfill file ("Writes", below). With -1, or with neither, it names none.

> In every view, the bit of a stored vector is set exactly when a document that the readers of this view show names its
> id.

The rest of this section applies this rule. A vector goes through these states:

| State | From, until | Bit | A write of the same vector for the key | A freeze, a compaction, the drop of a segment |
| :--- | :--- | :--- | :--- | :--- |
| **Waits** | its append, until the first view that shows a document that names it, or until a refresh that began after its document was applied is published in a view, when that document was replaced before, or was not applied: then it is held | clear, or none yet | keeps the id, which counts as live | keep it |
| **Live** | that view, until the first one where no document names it | set | keeps the id | keep it |
| **Held** | no document names it any more, or none ever did in a view, but the last commit of its shard can still have one that does (durability rule 2) | clear | takes a new id | keep it |
| **Dead** | after that commit | clear | takes a new id | leave it out |

Only three events change bits, and each publishes one new view:

| Event | What changes |
| :--- | :--- |
| Refresh of a shard | the bits of the keys written since its last refresh, and those of the token ranges deleted since |
| Publication of a segment made from a bulk log | its vectors get their bits: set, but for the ids set aside (below) and the vectors copied by a relocation that has not switched yet |
| End of a liveness pass | the bits of its slice are those that the documents of its readers give |

Nothing else changes a bit. A freeze and a compaction publish the bits that their inputs have at that moment. A split
and a merge of shards show the same documents: the shards refresh, with all the steps below, before they commit, so no
bit is left to change. The deletes by which a split cuts its halves are not deleted ranges: the documents and vectors of
the other half stay live there, so these deletes change no bit and hold nothing. A truncate and a drop end the store
with its bits.

- **Every id written for a key between two refreshes waits**, and not only the last one: the refresh can show any of
  these documents. The view that it publishes ends the wait of all but those of documents applied since it started.
- **A new vector is found at the refresh** that shows its document, about one second after its write, as the document is
  by every other query ([section 6.4](04-WRITE-PATH.md)).
- **A document without `_vord`** is judged as any other, by the id that it names through the backfill file. It is never
  taken for a document without a vector.
- **A vector added for a document that does not change** (added again after a loss, or what a build leaves below one
  freeze) goes through the queue of the shard too. If the document still names the id, its key enters the map of the
  recently written keys with it, so the next refresh sets the bit. That refresh runs its steps also when Lucene has
  nothing new. The range is reported complete only after it.
- **A shard enters a view with the bits of its documents.** When it was reopened, rebuilt or relocated, or its
  generation switched, the liveness pass of its slice ends first, and its result is published in the swap that brings
  the reader. At startup the shards do not wait: the vector indexes answer no query until the pass has ended. The
  refresh of a shard that is in no view changes no bit, which is why this pass is needed. **The ids written for a shard
  that is in no view keep waiting until the liveness pass that brings it into one is published**; the same for every
  shard after a start, until the startup pass has ended.
- **Where a view departs from the rule**, a report or a check of the row covers it:
  - a document can name a vector that is still in a bulk log, or that the store does not have: the range is then
    reported not indexed or incomplete for this vector index;
  - a segment made from a bulk log can set the bit of a vector before its document is shown, or after the set of ids set
    aside was dropped. Such a bit costs a candidate, which the test of step 4 of the search or the row rejects.

**Versions.** The live set of a store is a series of immutable versions. A change makes a new one, which is published in
the view (below) together with the Lucene readers. A search uses one version from its start to its end.

- A version shares what did not change. The bitmap of a segment is cut into pages of 512 bytes, for 4,096 vectors each.
  A new version copies the pages with a change, and the table of the pages of their segments, 4 KB for 3.9 million
  vectors. An old version is freed with the last search that uses it.
- Measured by prototype 7.12 on 90 segments, on a laptop: 1,000 changed vectors in one refresh per second make 0.7 MB
  per second of new memory, and 0.5 ms for each publication. 100 refreshes per second that each touch every segment, the
  worst case, make 20 MB per second, and 36 µs for each publication. The positions of the old ids are found before that,
  and cost more (above).

**Publishing a segment.** Changes of bits and the publication of a set of files exclude each other. A freeze or a
compaction copies the bits of its inputs when it starts. When it publishes, it compares the inputs with that copy and
repeats on the output what changed meanwhile, so every output vector has the bit that its input has at that moment. The
segment and its bits enter the view in one swap. A search that still holds the inputs can return a row replaced since:
the coordinator drops it.

- A vector **left out** of the output whose bit was set since the copy, or that the range of a relocation holds since
  (below), is appended to the recent log under its id, from the stored vector of the input, and that log is synced,
  before the manifest that no longer lists the inputs is written. When there are more than `vector_insert_queue` of
  them, they go to a bulk log, which the manifest lists, and their slices are reported incomplete for this vector index
  until it is converted, as in step 2 of a relocation. The output is never discarded for this: it can be half an hour of
  work.
- The liveness pass of a slice, from the first id it looks up to the last bit it changes, is one change of bits: no set
  of files is published in between. Otherwise it could find an id in an input that is replaced before its bit is set.
  Searches see its result as one version.

**Ids set aside.** The vectors of a bulk log have no bit until their segment is published, and those of a store have
none that count while the startup pass runs. An id whose bit would be cleared then is put in a set, and cleared when its
bit exists. An id whose bit would be cleared **while any liveness pass runs over its token** is set aside too, and is
cleared after the result of the pass is applied, in the same version: the pass can have read the document that named it.
The set is empty when no bulk log is left and no pass runs. It holds at most 1 million ids per store (16 MB): beyond
that it is dropped, and the liveness pass runs on the slices concerned when the logs are converted or the pass ends.

- A token range deleted meanwhile (a cleanup) is set aside as a range, with **the highest id allocated when it was
  deleted**, and takes no place in the set. It covers only the ids up to that one: when the node gets the range back,
  its new vectors get their bits.
- An old id is set aside only when it differs from the new one: a change of the TTL alone keeps the id. Setting an id
  takes it out of the set.
- The range of a bulk log is reported as built only after a refresh that follows the publication of its segment, so its
  vectors are searched with their documents.
- A pass on a running node removes from the set the ids that it finds named, and adds the unnamed ids of the slice that
  are in bulk logs.
- The test "the store has its vector" of the write table (below) consults the set for an id of a bulk log: one that was
  set aside does not count.

#### The view of a data directory

A lexical search, a vector search and both sides of a hybrid sort read each data directory at one moment: its **view**.
A view never changes, and is counted by references. It holds:

- the Lucene reader of every serving shard of the directory;
- for each vector index, the graph segments, the recent graph, the positions in the insert queue, and one version of the
  live set.

A shard and its vectors share a data directory, so one view covers both sides of every document in it. Two directories
have no document in common, so their views need no common moment. The part with the readers needs no vectors: it is
built before the vector stores, and BM25 uses it, for the statistics of the node too.

**What makes a new view**, in one swap: the refresh of a shard; a set of files published by a freeze, a bulk segment or
a compaction; a liveness pass; a change of the shards that serve (a split, a merge, a relocation, a rebuild, a truncate,
a new generation). The swaps of a directory exclude each other through one lock, held while the changed pages are copied
and never during a refresh or a merge.

**The refresh of a shard.** A key enters the map after its document is applied, so that the refresh that takes it out
shows the document. A batch therefore also makes its keys and their ids known, apart from the map, **before its first
append to a log**: otherwise the new reader could show a document of which the refresh knows nothing, and a freeze could
leave out a vector that is in the log and whose document is not applied yet.

1. Swap the maps of the recently written keys ([section 6.3](04-WRITE-PATH.md)), and take the token ranges deleted since
   the last refresh, each with the highest id allocated when it was deleted. The maps hold, for each key, the new vector
   id and the **old** one: the id that its document names in the last view. A second write of the key before a refresh
   keeps the old id of the first. This is the list of the bits to change, bounded by `version_map_space`.
2. Refresh the Lucene index. When this fails, the maps and the ranges stay for the next refresh.
3. Other keys can be in the new reader or not: those of the batch in progress, and **every key of the current map**.
   These are the keys put since step 1, and after a failed refresh those of a whole interval. For each of them find the
   id that the document of the new reader names. This id gets the bit, and the old one loses it, also when the document
   is that of a write between two others. At 10,000 writes per second and a refresh of 16 ms they are about 160 lookups
   (calculated), of 8 µs each in a shard of 300,000 documents (prototype 7.12).
4. Find the places of these ids, and those of the vectors in the token ranges of step 1, up to the highest id of each,
   by the token files of the segments and of the recent log. This is done **outside the lock**. When a set of files was
   published meanwhile they are found again outside the lock, and under it only after three tries. Then take the lock.
   Clear the bits of the ranges, then each old id that differs from the new one, set the new ones, derive the node bits,
   and publish the reader with the new version of each live set. From here on the old id of each key in the current map
   is the one that its document names in the new view, whatever was put while the refresh ran.
5. Drop the older of the two maps, then report the writes as visible to the statements that wait for them (`"refresh":
   "wait_for"`). A key is thus in a map until a view shows its document.

**A search** takes the views of all the directories of its request when its first task runs, for every search, with a
filter or without. It accepts them when **each serving shard of its request is in exactly one**, and otherwise takes
them again: a shard that is relocated leaves one view and enters another, and in between it can be in none or in both.
After a second of that it fails on this replica, with a log line that names the shard, and another one is asked.

When a shard of the request stopped serving before the views were taken, the search is prepared again, once, over the
shards that serve now, and only then fails on this replica. The same for a shard that gives only its statistics: its
parts have them now, and without them the scores of the answer would differ. This comes with the first change of the
shards of an open index (the first of the rows 5.3, 5.8, 6.5, 6.7 and 8.4 of the plan). Until then the search fails at
once, and the statistics of such a shard are left out with a warning.

The search holds its views until its answer is made. It never takes a reader from the engine of a shard, which between
steps 2 and 4 shows more than the view. Range reads, counts and sorts by a path do not need a view and go on with the
readers of the shards.

**The view id.** The answer of a replica names the views it used with one id, made of the boot counter and a sequence,
which is unique for one nonce: the replica compares the nonce too. A later request can ask for the same views, for all
its sides, and is refused when they are gone.

- **When a view is kept.** Only for an answer that can be continued: it was not "exhausted". The note "search stopped"
  does not matter for this: with K entries the answer can be continued, and with fewer it is "exhausted". A **vector**
  answer is not kept either when it was the largest request, since a continuation cannot ask for more. A BM25 answer is:
  its continuation goes on after the last entry. For a hybrid sort one side that can be continued is enough. The replica
  keeps its views under the search id until the coordinator releases them: **when the statement ends**, in success too,
  it sends `JSON_INDEX_CANCEL_REQ` to every replica whose answer named a view. If that message is lost they go at the
  deadline of the statement, which the request tells. A search that was cancelled keeps none, and after a restart there
  are none.
- **How many.** A place is for one set of views: answers that name the same one share it. The node has places for two
  seconds of requests: twice the sets of views used in the busiest of the last ten seconds, at least 64 and at most 256,
  all constants. There can be about as many sets as new views: at 100 refreshes per second, the worst case above, 200
  places. A statement ends well within two seconds, but when it waits for a slow replica. 256 versions of that worst
  case, one after the other, hold 52 MB (prototype 7.12).
- **When there is no place** the search is answered all the same, without a view id, and the views of other statements
  stay. If the coordinator needs more from that replica, it sends a new search from the start with 4 times the K,
  without a view, and passes over the keys that it has, as before views were kept. For a hybrid sort the new search is
  for both sides. A BM25 sort can then still be refused, or have fewer rows than asked, as when no view was ever kept
  ([section 14.1](07-SEARCH.md)): the error or the warning names the limit, and the metric of the refused places tells
  the cause.
- **Memory.** A view holds the recent graph that it was made with. A frozen graph therefore counts in
  `vector_recent_space` until its last view is released, and a freeze that waits for space first releases all the views
  kept for continuations.
- **An old view shows replaced documents.** The keys written since its refresh are in no map any more, so the replica
  does not see that they are superseded, and sends their old entries. The coordinator reads the rows and drops them:
  such an entry costs a read, and no answer is wrong.
- **Drop, `disable`, truncate, shutdown, a shard or a disk that fails**: the views kept for continuations are dropped at
  once. A search that runs fails because the index is not available, or ends and releases its views. A drop deletes the
  files of the shards at once, also those that a view still reads: their space comes back when the last view that has
  them is released.

#### One graph node for vectors that are the same

Empty and boilerplate texts give many documents the same vector. With a graph node for each, the copies fill the lists
of neighbours of one another. 100 copies at the beginning of a segment of 100,000 vectors brought the recall@10 of
**every** query, not only of those near the copies, from 0.98 to 0.38, and a walk near 10,000 copies expands them all.
With one node for the copies the recall is that of a segment without copies (prototype 7.12, 768 dimensions).

**What is shared is the graph node, and nothing else.** Every stored vector keeps its own id, its ordinal (the rank of
the id), its place in the files of tokens, keys and codes, its stored vector, and its own live bit. Writes, ids, logs,
the documents and durability do not know about shared nodes. jvector accepts ordinals without a node: the graph file
then has a record for them without neighbours, which jvector leaves empty. The index writes the stored vector into it
itself: every ordinal has its stored vector at the same place of its record, with a node or without, and a record
without a node says so in its first field. **No disk space and no locked memory is saved** by sharing: what is saved is
the construction of a node for each copy, its heap while a graph is built, and its visits.

**The file of shared nodes** of a segment has one list for each node that several vectors share: the ordinal of the node
and the ordinals of all its vectors. A second part, in order of ordinals, gives the node of each vector that has none of
its own. This is about 12 bytes for each of these (calculated). The file is mapped, and locked with the codes and the
ids. A segment without shared nodes has no such file.

- **The file says two things: which vectors share a node, and which of these have the same bytes.** It does not say why
  the others share it. The reader scores those with their own stored vectors. The rule that makes the groups, below, can
  change without a change of the format.
- **Runs.** In a list, vectors with the same bytes stand together, in order of token, then key bytes, and a mark
  separates one such **run** from the next. The order of the runs of a list has no meaning. A run has one similarity, so
  it costs one read of a record, and its first K entries are the ones that the order of ties asks for.
- **The node has the ordinal of one of its vectors**, which can be a dead one: its record stays until
  the segment is built again, and the output then chooses among the vectors that it keeps.

**Which vectors share a node:**

| Graph | Rule |
| :--- | :--- |
| Recent graph, and the segment frozen from it | **the same bytes**: the hash `_vvh` is looked up in a map of the recent graph, then the bytes are compared. This graph is built with the vectors themselves, which tell almost equal ones apart |
| Output of a compaction, bulk segment | the same stored bytes, and besides **the same code, when the vectors really are almost equal**: a similarity of at least 0.995 on the scale (1 + cosine) / 2, a cosine of 0.99, with the vector of the node. These graphs are built with the codes, where such vectors are copies |

- **Almost equal vectors are protected by the random order of insertion, not by the groups.** A model could give one
  text two vectors that are not quite equal. They have one code only when the codebook was trained with them, and it is
  usually older. 1,000 to 10,000 of them, at the beginning of a segment of 100,000, with a codebook trained before
  (prototype 7.12), and with a node for each code:

  | Order of insertion | Recall of ordinary queries | Of queries near the group, when it is rejected |
  | :--- | :--- | :--- |
  | as they arrived | down to 0.85 | down to 0.74 |
  | **random** | 0.974 to 0.979 | 0.963 to 0.999, 0.90 in the worst sample |

  So compactions and bulk segments insert their nodes in random order ("Graph compaction", below). A frozen segment
  keeps the order of arrival: its graph is built with the vectors themselves, where such groups cost little.
- **What the groups by code are for**: a group that has one code gets one node, so a walk visits it once and not once
  for each vector. True copies need no more than the first rule.
- **Why the similarity is tested.** Below 64 dimensions, or with very small codes, vectors that are really different can
  share a code, down to a cosine of 0.06. From 64 dimensions on, with codes of the default size, no such pair was found
  among 100,000 real vectors of two models.
- **Why 0.995 on the scale, a cosine of 0.99.** A stricter limit splits what has one code: at 0.999 on the scale, a
  cosine of 0.998, a group of 1,000 at a cosine of 0.9987 to its centre becomes 216 to 242 nodes, and at a cosine of
  0.999 about 990. Inserted in the order of arrival, ordinary queries then have a recall of 0.68 to 0.77, and 0.66. At a
  cosine of 0.99 it is 1 to 3 nodes. The price: where more vectors of a node are live than a search reads, those
  returned can be 0.01 to 0.02 of cosine behind the nearest (estimated).
- **The case is rare in real data.** Of 20,000 real vectors of one model none has another at a cosine of 0.99 or more.
  Of 20,000 of a second model 44 have, 18 of them true copies. Row 11.13a of the [plan](IMPLEMENTATION-PLAN.md) confirms
  the limit or changes it, with 2 million vectors and almost equal ones that come from a model. That changes no format.
- The 0.995 is a constant, on the scale of `similarity_cosine`, which is (1 + cosine) / 2: a cosine of 0.99. Where the
  similarity depends on the length (`euclidean`, and `dot_product` on vectors that are not unit length), the squared
  distance must be at most 0.02 of the squared length of the vector of the node: on unit-length vectors the two tests
  are the same. It is measured on the stored vectors. These lower the cosine of an almost equal pair by 0.00003 to
  0.00006 (made vectors of 384 and 1,536 dimensions, also with one large component), nothing beside the 0.01 of the
  limit.
- **First the bytes.** Vectors are grouped in the order of their id, so one input gives one result. One with the same
  bytes as another already grouped **always** joins its node, however many nodes its code has. Equal vectors have equal
  codes, so only a vector whose code was seen before is read and hashed for this, and then compared byte by byte. The
  bytes are those of the stored vectors: two full vectors with the same ones differ by less than the encoding can show.
  Only when no such vector exists is it compared, by similarity, with at most 8 nodes of its code, a constant. When none
  is near enough it gets a node of its own.
- Hashes and codes find candidates. The bytes decide, never a hash alone.
- **The fallback is the first rule everywhere**, if grouping by code does not hold with 2 million real vectors in a
  segment, and 8 million in one run ("What is measured, and the targets", below). Almost equal vectors then have a node
  each in compactions too, in random order as before, and the format stays as it is.

**In the recent graph** a vector whose bytes are already there joins the list of that node and is not inserted. This
costs about 1 µs, against about 3 ms for an insertion at 1,536 dimensions (prototype 7.12).

- Here a list is **in order of arrival**: it grows while searches read it. A search takes the first K by token and key
  while it reads the list, and the freeze sorts it.
- When two threads insert the same vector at once the map decides which one makes the node. The other copies wait in the
  insert queue, where every search scores them, until that node is in the graph. When its insertion fails it is taken
  out of the map, and the next copy makes the node. The vector that failed stays in the queue and is tried again.
- A recent graph also freezes when its log has **500,000 vectors**, a constant, or a quarter of those that a segment may
  have when that is less: copies take little heap, and the log holds them all, 3 GB at 1,536 dimensions. The number is
  chosen, not measured. It belongs to a tier that is compacted, so the segment does not keep its order of arrival and
  its groups by bytes only.

**Live nodes.**

> In every view, a graph node is live exactly when one of its vectors has its live bit set.

The live bit of a vector follows the rule above, and nothing about sharing enters it. The bits of the nodes are
**derived** from those of the vectors, and published in the **same version** of the view. They are a second bitmap, by
ordinal, clear where an ordinal has no node. Pages that equal those of the vectors are the same pages, and a segment
without shared nodes has no second bitmap. There are **no counts**: a count would be a second record of what is live,
and could differ from the first.

A bit is derived whenever a node is added or its list changes, and not only when the bit of a vector changes. A new view
derives again, once for each node and after all the bits of the vectors have their new value, the nodes of:

- the vectors whose bit changed;
- the vectors that **left the insert queue** since the last view, also when no bit changed: each got a node of its own,
  or joined the list of one. This is the ordinary path of a new vector: its bit is set while it waits in the queue, and
  its node comes later.

A view takes the positions of the queue before it looks at the graph, so each vector is in one or in both, and counted
once. "Since the last view" begins when that view took its positions, not when it was published: what left the queue in
between belongs to the next view. A view does not change while the recent graph goes on: a position after the last one
of the view has a clear bit for it, in the graph and in every list.

A node with a bit newly set is live without a look at its list. For the others the list is read up to the first live
vector: 1.2 ns each, 124 µs for a list of 100,000 of which only the last is live (prototype 7.12). The lock of the
directory is held meanwhile, so the position of the last live vector found is kept for each list: as long as that one
lives nothing is read. It is a hint and not a count: when it is wrong the list is read.

| Event | Lists | Node bits |
| :--- | :--- | :--- |
| Refresh of a shard | unchanged | derived for the nodes of the changed bits. Vectors of several shards can share a node: the refresh changes the bits of its shard, and the node follows from all |
| A key written several times between two refreshes | each vector waits in the queue, joined a list or has a node | only the id of the last view and the one that the new reader names change bits. Those in between never had one, and change no node |
| An id that is both old and new (only the TTL changed) | unchanged | unchanged: its bit does not change |
| An insertion from the queue, between two views | a list gets the vector, or the graph a new node | derived by the next view, whatever makes it, although no bit of a vector changes. Until then every search scores the vector from the queue positions of its view |
| A vector appended again to the recent log, because a compaction left it out or the store had lost it | as for any vector in the queue | its bit is set at once or by the next refresh; its node is derived when it leaves the queue |
| Replay of the log at startup | as for any vector in the queue | the pass sets the bits; the nodes are derived as the vectors leave the queue |
| Failed refresh | unchanged | unchanged. The next one derives them from the bits that it sets, and for what left the queue meanwhile |
| Publication of a bulk segment | made with the segment | derived for all its shared nodes, after the ids set aside were cleared |
| End of a liveness pass, at startup too | unchanged | derived for the nodes of the bits that it changed, after the ids set aside were cleared |
| Freeze | written from those of the recent graph, in order of token and key, without the vectors left out. A node stays while one vector of it is kept | derived on the output, after the changes made meanwhile were repeated on its vectors. They are never copied from the inputs |
| Compaction | **made again** from all the vectors kept: the lists of the inputs are not used, and the same vector in two inputs gets one node | as for a freeze |
| Split or merge of shards | unchanged: the store is not touched | unchanged |
| Cleanup of a range | unchanged | derived at the refresh, for the nodes of the vectors in the range. A node with a live vector outside it stays live |
| Relocation of a shard | made in the target, whose bulk path groups the copies. The source keeps its own | derived in each store when its view changes |

A vector that waits or is held keeps its place in its list, and a node that has only such vectors is kept and is not
live.

#### Segment layout and traversal codes

A search walks the graph comparing the query with **compressed codes**, now always product quantization (PQ), and scores
the best candidates again with their stored vectors. The rows of the best ones then give the exact similarity. The index
option `traversal_codes` decides where the codes are. Heap is the same in both modes; the difference is page cache
against disk. A store never has both.

| | `memory` (default) | `disk` |
| :--- | :--- | :--- |
| For | the general case | cold data, or low query rates, on machines without the memory |
| Codes | one file by ordinal, memory-mapped and **locked in memory** | the codes of a node's neighbours next to its edges (jvector's **FusedPQ**); no file by ordinal |
| Record of a node | stored vector, neighbours | stored vector, codes of the neighbours, neighbours |
| Reads per node visited, 1,536 dimensions | one 4 KB page | one read of 14 KB (4 to 5 pages) |
| Full vectors | only in the rows | the same |
| Must stay in memory per vector | 8 bytes of id + the code: 392 bytes | 8 bytes of id |
| Few matches of a filter | codes scanned in memory | stored vectors read from disk, one page each |
| A walk stopped among many deleted rows | the codes of the segment are scanned, within a budget | no scan: the client gets the warning "search stopped" until the segment is rebuilt |
| Codebooks | one per codebook version | in every graph file, loaded on heap per open segment: about 2 MB at 1,536 dimensions |

- **The stored vector is inline**, in the record of the node, by jvector's NVQ feature, or by its feature of inline full
  vectors where NVQ is not smaller. FusedPQ needs an inline vector too. jvector's feature of separated full vectors is
  not used.
- **Format and alignment.** Segments are written in jvector's format 7 with page alignment requested. jvector applies it
  when it pays: at 1,536 dimensions two records of `memory` mode share a page and no read crosses one, while the
  14,020-byte record of `disk` mode stays unaligned. The mode `memory` with format 7, NVQ inline, alignment, no
  hierarchy, and codes scored from a mapped file was run with jvector 4.1.0-rc.2 on a small synthetic set: it is
  searchable as described.
- **The codes are scored by the index's own function.** jvector's `PQVectors` keeps codes in heap arrays, so it is used
  only while a graph is built. A search passes jvector an `ApproximateScoreFunction` that copies the codes of the
  neighbours of a node from the mapping into a small per-search buffer and scores them with `VectorUtil.assembleAndSum`
  (cosine: `pqDecodedCosineSimilarity`, with a table of the squared lengths of the centroids, computed from the codebook
  because jvector keeps its own private), with batch scoring enabled.
- **Locking.** The code and id files, and those of shared nodes, are mapped, read ahead when the segment is opened, and
  locked with `mlock`, up to `vector_codes_space` for the node (default half of the memory that is not heap; 0 disables
  locking). When the limit is reached, or the operating system does not lock a file, whatever the reason (every result
  of `tryMlock` other than `LOCKED`, C45 in [section 13](10-PROJECT.md)), the file is mapped without a lock and counted in
  `VectorCodesUnlockedBytes`: searches still work, may read codes from disk, and an alert is raised. Whenever locked
  files are released, the unlocked ones are locked, largest first; after `UNSUPPORTED` or `NOT_PERMITTED` the node does
  not try again until it restarts. A compaction needs the codes of its inputs and of its output at once: files that are
  inputs or the output of a running compaction do not raise the alert. The remedy is more nodes or
  `traversal_codes: disk`.
- **How files are locked.** While a range is locked or unlocked, no other thread of the process can map or unmap a file,
  for instance to open an sstable: 250 to 450 ms for 2 GiB already in the page cache, 14 to 17 ms for 16 MiB. So files
  are locked and unlocked in pieces of 16 MiB, on a background thread, never on a read thread nor under a lock. The
  space for the whole file is reserved in `vector_codes_space` before the first piece. When a piece fails, the earlier
  ones are unlocked: a file is locked whole or not at all, and one that is not locked is read ahead. Locks are not
  counted by Linux: each mapping has one owner, which alone locks and unlocks it. The thread holds a reference to the
  file, which stays mapped until the call returns, and a file is unlocked before it is unmapped, never after: another
  file may have its address by then.
- **Record reads.** Graph records are read with **one positional read of the whole record** into a buffer of the search,
  through the index's own jvector `ReaderSupplier`, not through a mapping: a mapping advised for random access faults
  page after page. jvector seeks to the neighbours and to the NVQ vector of a node separately; it is the reader that
  turns the first seek into the read of the record. jvector scores the accepted nodes with their NVQ vectors only after
  the whole traversal, so **a segment task keeps the records of the accepted nodes it has expanded** until then, in
  direct memory, at most 1.25 × its beam, the oldest dropped first; a dropped one is read again.  For a beam of 64 that
  is 320 KB, 1.1 MB in `disk` mode. When the deadline has stopped the walk, up to one beam of nodes have been scored and
  not expanded, and have no record in memory: they keep the score of their code, so that **a stop adds no read**. The
  function that scores again belongs to the index, which makes this possible.

Bytes per vector, degree 32, sixteenth-size codes, keys of about 30 bytes:

| Dimension | Full vector, only in the row | Stored vector | Record, `memory` | Code | Total, `memory` | Record, `disk` | Total, `disk` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 384 | 1.5 KB | 0.4 KB | 0.6 KB: 7 per page | 96 bytes | 0.73 KB | 4.1 KB: 1 page | 4.1 KB |
| 768 | 3.1 KB | 0.8 KB | 1.0 KB: 4 per page | 192 bytes | 1.3 KB | 8.2 KB: 2 pages | 8.3 KB |
| 1,536 | 6.1 KB | 1.6 KB | 2.0 KB: 2 per page | 384 bytes | 2.5 KB | 14.0 KB: 4.4 pages on average | 14.1 KB |
| 3,072 | 12.3 KB | 3.1 KB | 4.1 KB: 1 per page | 768 bytes | 4.9 KB | 28.7 KB: 7 pages | 28.8 KB |

The totals have about 60 bytes for token, key, and the two copies of id and checksum. At 384 dimensions a file without
full vectors was made and measured, 0.69 KB for each vector without the room lost at the end of pages, against 2.26 KB
with them; the other rows are calculated.

**What is worse without the full vectors**, and what answers it:

| Worse | How much, and the answer |
| :--- | :--- |
| The choice of a replica is approximate | with the stored vectors alone the recall@10 is 0.983 at a beam of 64 and 0.992 at 128, against 0.987 and 0.996 with the full ones (1 million vectors, 384 dimensions, one model, the encoding designed here). Reading the 12 best rows for 10 gives all of it back in that measurement. Hence the extra rows of the coordinator |
| More rows are read and parsed | 20% more, at least 2, for each vector search (`vector_extra_rows_percent`). At `LIMIT 1000` 200 rows more |
| The cost of the exact similarity moves to the coordinator | it was there already for the rows returned. With a vector written as numbers it is a parse of every number |
| A store has no second copy of a vector | a segment that is damaged is built again from its stored vectors, or its vectors are read again from the rows ("Failures", below). With segments of 3.9 million vectors that is many rows |
| A graph is always built from stored vectors, again and again | the vectors lose nothing more, since their bytes are copied. The recall after many rebuilds **is not measured**. Row 11.13a of the [plan](IMPLEMENTATION-PLAN.md) measures it against a graph made from the full vectors, and it is a condition for the freeze of the formats |

If that recall is not good enough, the fallback is to add the vectors of a segment again from the rows when it is built
again, at the cost of a read of each row, or to put the full vectors back into the files, which must happen before the
freeze of the format.

**Codebook.** One per vector index and node; for PQ, with 256 clusters. It is trained when the node holds
`vector_code_training_vectors` vectors (default 64,000) and retrained when the index has grown tenfold; segments with
different codebooks coexist, each records its own (every store has a copy of the files it uses), and compaction makes
the codes for the newest from the stored vectors. The training takes stored vectors too, turned into `float` values, or
the vectors of the recent graph. Segments frozen before the first training have no codes: they are traversed with the
scores of their stored vectors, are small, and are the first candidates of compaction once a codebook exists.

- **Kind of code** is the index option `code_type`: `pq`, the default and the only value; `CREATE INDEX` refuses any
  other. jvector's ASH is not used now: it is experimental in the version shipped, its training took tens of seconds
  against seconds for PQ, its model is larger (28 MB of heap against 2 at 1,536 dimensions), and jvector's compactor
  refuses graphs with fused ASH codes.
- **Code size** is the index option `code_bytes`, the bytes of the code of one vector, by default the source model's
  value as in SAI, else a sixteenth of the raw vector (384 bytes at 1,536 dimensions, 768 at 3,072). It is not capped
  low: a small code loses recall that the second scores do not give back, because compaction also builds the graph from
  the codes. The loss does not add up: after four compactions from codes the recall was that of one build (prototype
  7.12, 100,000 vectors of 768 dimensions). Those codes were made from full vectors. Halving it halves the resident
  memory.

**Hierarchy: off**, and no entry node is chosen: a walk begins at the first vector inserted. Upper levels, or another
entry, do not cure a graph that copies have spoiled, whose missing edges are the problem (prototype 7.12). The setting
is part of a segment and all the sources of a jvector compaction must agree on it. With it on, every open graph keeps
its upper layers on heap: about 8 bytes per vector, and about 20 with fused 384-byte codes, 1 to 2.5 GB at 125 million
vectors. With segments of 3.9 million vectors and more there is no measurement of what it would save in visits; row
11.13a makes one. jvector's compactor would rewrite segments built without it by its slow path; adopting the compactor
later therefore starts with a rewrite of the segments.

#### Writes

The vector step of a key runs **once**, on the indexer thread of the serving generation, after the version rules
accepted the write and before the Lucene update. The resulting vector id travels with the entry to a generation being
built.

| Case | Lucene document | Vector store |
| :--- | :--- | :--- |
| Same hash as the stored document, **and the store has the vector of its id** | rewritten with the same vector id | nothing |
| New or changed vector; or same hash but the store does not have the vector | new vector id | append to the log and to the insert queue; the old id stops being live |
| Vector removed | "no vector" | the old id stops being live |
| Document turned into a placeholder ([section 6.5](04-WRITE-PATH.md)) | keeps `_vord` and `_vvh` | nothing: the id stays live, and a refresh that finds the same vector costs nothing. When the document predates the index, they are taken from the backfill file; without a valid entry there, the placeholder carries "no vector" when the backfill is complete, and no field while it runs, because the scan may not have reached the key. A placeholder of a key that had no document carries "no vector" |
| Row deleted, expired document turned into a tombstone ([section 8.1](04-WRITE-PATH.md)): the document is a tombstone | "no vector" | the old id stops being live |
| Document without usable content: not valid JSON, rejected, or not parsed because it is over `max_document_bytes` or `max_parsed_values`. One that is "cut at the root" because of its many cuts was parsed: its vector is taken as usual | "no vector" | the old id stops being live |
| Document purged ([section 8.1](04-WRITE-PATH.md)) | deleted by query | nothing for a tombstone, which names no id. An expired document that is deleted before it became a tombstone gives its id to the next refresh, as a written key does |
| Cleanup of a range | deleted by query, and the entries of the maps removed | the range is given to the refresh that follows behind the same barrier: every id with a token in it stops being live, those that waited included. The tokens are first cut to the slice of the shard, since the store has vectors of other shards too |
| Truncate | everything deleted | step 4 of the truncate in [section 12](05-BUILDS-LIFECYCLE.md): a barrier empties the insert queues, freezes and compactions are cancelled, an empty manifest is written, and the files are deleted only after **every** shard has committed. A crash in between repeats the step from the truncate marker |

- **Every document written while a vector index exists carries `_vord:<n>`**: an id, or -1 for "no vector". This
  includes tombstones, documents that are not valid, rejected documents and placeholders, with the one exception of the
  table above. A missing field therefore has one meaning, "the scan decides": the document was written before the index,
  or is a placeholder of such a document. Only then is the backfill file
  asked. As a second guard, an entry of the backfill file counts only when its value hash equals the one in the
  document's `_ver`: a document that was replaced can never take the vector of the row it had before. An entry that
  passes this test is **valid**, and the document names its id ("The rule of the live bits", above).
- **The old id** comes from the map of recently written keys, which holds the vector ids and the hash of each vector
  index beside the version ([section 6.3](04-WRITE-PATH.md)); else it is the id that the stored document names, from its
  doc values or, when it predates the index, from the backfill file (two or three probes). For the bits it is the id
  that is live in the last view; the list of durability rule 2 gets every id that a document stops naming, those between
  two refreshes too.
- **Order.** The keys of the batch and their ids made known to refreshes and freezes, then the append to the log, then
  the insert queue, then the Lucene update, then the map. "Stops being live" in the table means: at the refresh that
  shows the change, in the version that sets the new bit. Before it a search finds the old vector, and the replica reads
  the row again, since its key was written meanwhile; after it, the new one. No search finds both or neither because of
  a refresh.
- **The question is whether the store has the vector, not whether its bit is set.** The bit of an id that waits, that is
  in a bulk log, or that the startup pass has not reached is clear, and the document names it all the same. So the same
  vector written twice within a second is stored once.
- **After a cleanup** the version lookup takes the keys of its tokens as absent until a refresh shows the deletion. A
  row that comes back before that gets a new id: its old one is below the highest id of the range, and loses its bit.
- **A generation being built takes its ids from the serving one**: the entry's, or, for a scanned row, the id in the
  serving document or the backfill file. An entry with the same version but another vector id than the building
  document's rewrites that document. Only the serving generation changes the live set.
- **Expiration is not stored in the vector store**, so an update that only changes the TTL costs nothing there and
  cannot leave a stale expiration behind. A search leaves out the vectors of expired documents by the `_ldt` of their
  documents (step 4 of the search, below), as the lexical side does; the purge pass bounds how many such candidates it
  meets to one `purge_interval` of expirations.
- The vector hash `_vvh` is computed on the `float` bits.

**Insertion** is not done by the indexer thread. The insert queue holds **positions in the log**, not vectors.
`vector_build_threads` read the vector from the log and insert it into the recent graph (2.7 ms of CPU each at 1,536
dimensions, prototype 7.12), or add it to the list of a node with the same bytes. Vectors still in the queue are scored
by brute force by every search, so the refresh that shows a document shows its vector too, in the graph or not, and
`"refresh": "wait_for"` works as for any query. The queue is bounded by the cost of that brute force:
`vector_insert_queue`, 5,000 vectors per store (30 MB read per search at 1,536 dimensions, a few milliseconds).

**Back-pressure without a blocked thread.** When the insert queue of a store is full:

- its shards leave the indexer's run list until the queue is half empty. The indexer threads go on with other shards
  and tables;
- the waiting time is part of the shard's measured service time, so its own queue shrinks and **admission** refuses
  client writes on the coordinator ([section 6.3](04-WRITE-PATH.md)). An entry that still finds the shard queue full
  leaves a **gap** ([section 6.5](04-WRITE-PATH.md)), and a flush that gives up on the shard does the same:
  the sstables of those epochs are pending for the shard and its incremental build does the vector step for them
  later. The range is not indexed meanwhile;
- a shard waiting for its store is not "without progress": the stall detector looks at the store instead. A store that
  inserts nothing for `shard_stall_timeout` while its queue is not empty is failed (below), and its shards go on.

**Sustained rate**, at 1,536 dimensions with the default of 8 threads on 16 cores. A graph construction takes 3 ms of
CPU per vector, measured by prototype 7.12 on a laptop; the rest is calculated from it, and is measured on a server
before it is published:

| Vector | Constructions | CPU | Per second and node |
| :--- | :--- | :--- | :--- |
| New: the key had no vector | 1 insertion and about 3 rebuilds while it climbs the tiers | 12 ms | **700** |
| Changed, updates spread evenly | the same, and about 4 more: a segment is rebuilt when 20% of it is dead, so 0.8 constructions remove 0.2 dead vectors | 24 ms | **330** |
| Deleted or expired, spread evenly | those 4 only, later, when the segment is rebuilt | 12 ms | **660** |

Updates that do not change the vector are not counted, and a vector that joins an existing node costs no construction.
`vector_compaction_dead_percent` (20) is the trade: at 35% about 2 more constructions instead of 4, at 50% about 1,
against more segments to search and more locked codes and disk, up to twice at 50%. The default favours queries; the
setting can be changed at runtime.

**Deletes.** What the native tombstone costs, step by step:

- **When it happens**: one bit, copied with its page at the refresh, and the look at the list of a shared node. No graph
  is read or written.
- **Until the segment is rebuilt**: the dead vector keeps its place on disk, 2.5 KB at 1,536 dimensions, and in locked
  memory, 392 bytes with `traversal_codes: memory`, and searches walk through it without returning it. A dead vector
  whose node is live costs a search nothing.
- **At the rebuild**: about 4 constructions for each dead node, 12 ms of CPU at 1,536 dimensions and 6 at 768 (prototype
  7.12). A replacement costs this and the insertion of the new vector. 125 million vectors with a TTL of 30 days expire
  at 48 per second: 0.6 of a core (calculated). A segment whose vectors have all expired is dropped without a rebuild.
- **A vector that shares a live node** needs no graph work when it dies. Its space comes back when the segment is built
  again, for its dead nodes or for its dead vectors ("Graph compaction", below).
- **Accepted: a dead vector of the recent graph** keeps its 6.6 KB of heap until the freeze. `vector_recent_space`
  bounds it, but a few keys whose vector changes all the time then cause many freezes of small segments.
- **Accepted: after a restart** the vector indexes of a node answer no query until the liveness pass has computed the
  bits again ("Durability", below). Other replicas serve vector and hybrid sorts meanwhile; filters, sorts by path and
  BM25 do not wait.

**Bulk path.** Builds do not use the insert queue: index creation, shard rebuilds, incremental builds of pending
sstables, rebuilds of a store, relocations. Their vectors are encoded and appended to a bulk log, as stored vectors, at
the speed of the scan. A relocation copies stored vectors as they are. As soon as a codebook exists,
`vector_build_threads` turn bulk logs into segments **directly at full size**, with the graph construction of
compaction: one construction per vector instead of four. The bulk log is deleted when its segment is in a durable
manifest. A store has one open bulk log at a time, so the ids of a bulk segment are nearly consecutive. A vector is
either in a bulk log or in a segment, except while its segment is written: the peak of disk is the final size of the
store plus one bulk log per segment being built: 6.5 GB for 3.9 million vectors of 1,536 dimensions.

- What a build leaves at its end below one freeze is inserted into the recent graph, at build priority, from its stored
  vectors. A small repair stream therefore creates no segment. Where the document does not change, as at the creation of
  an index, the key enters the map of the recently written keys, and the bit is set at the next refresh ("The rule of
  the live bits", above).
- **Open point of the vector phase.** When a build ends with fewer vectors on the node than
  `vector_code_training_vectors` there is no codebook, and how bulk logs larger than one freeze are then
  converted is not defined yet.
- Vectors in a bulk log are not searched. Until its last bulk log is converted, a range keeps, **for this vector index
  only**, the report its build gave it: not indexed (a change of ownership, `nodetool rebuild` included, a gap, a
  large import or repair, the rebuild of a shard) or incomplete (a small import or repair): the levels of
  [section 9.3](05-BUILDS-LIFECYCLE.md). The manifest records the slices and this report with each bulk log, so a
  restart keeps them, and does so before the `built` record of the range is written: the pending set of the journal
  then no longer has the range, and the manifest does. The document index answers queries that do not use the vector
  index as soon as its own part is built.
- **Order of the work, when one thread is left**: insertions into a graph that is being frozen, whose heap comes back
  after it; then the steps of freezes, which leave one of several threads to insertions; then insertions into the graph
  that takes writes; then compaction. Builds have the guaranteed `build_share`.

**Freeze.** When the recent graphs of the node together pass half of `vector_recent_space`, the largest one is frozen:
its log is synced, a new log and a new recent graph take its place, its queued vectors are inserted, the graph is
written as a segment, the manifest is written, the segment replaces the graph for new searches, the log file is deleted,
and the heap is freed when the last view with the graph is released. Until then the graph counts in the space. If the
other half fills before that, insertion pauses and the queues fill. **Vectors left out are not taken from the graph that
searches use**, which old views still walk: the freeze saves it, reads it back as a second graph, and removes them
there. That is about 0.5 KB of heap for each vector while it ends, 40 to 125 MB, by the dimension: 78,000 vectors at
1,536, about 250,000 at 384 (calculated), beside `vector_recent_space`. When nothing is left out there is no copy. There
is no minimum size: a 31 GB heap has room for about 157,000 vectors of 1,536 dimensions, so a freeze holds about 78,000
with one store and a quarter of that with four.

#### Durability

The Lucene documents are the authority on what is live; the store is the authority on what a vector id contains.
Neither commit names the other. **One ordering holds for every shard, of every generation, however they commit:**

1. **Vectors before documents.** A commit of a shard becomes durable only after the log records that its documents name.
   Lucene first fixes the documents of the commit (`prepareCommit`), then every listed log of the stores of its
   directory that has unsynced records is synced, bulk logs included, then the commit is made durable (`commit`). A sync
   before the first step would miss the vector of a document applied between the two. A log that is replaced by a new
   one is synced before the new one takes records. The shards that commit in a flush share one sync per log.
2. **Documents before removal.** When a document stops naming an id, the shard holds the id in a list until a commit of
   the shard includes that change (Lucene returns the sequence number of an update and of a commit). A freeze or a
   compaction **may leave out** a vector only if, when it started, the vector was dead: not live, waiting for no
   refresh, in no list and in no held range. The list of a shard that fails or is closed is kept until the shard is
   reopened and its liveness pass has ended, or until it is replaced.
   - **The lists are bounded**: all those of a node take at most 1/64 of `vector_recent_space`, 16 MB or 1 million ids
     with a 31 GB heap. When they are full, the longest is replaced by a **held range**, the tokens of its shard, and
     the shard is asked for a commit at once, without a flush. No write waits, and a list that a failed shard left
     cannot fill the space for good.
   - **The end of the range.** From the start of that commit the ids that stop being named are listed again, since the
     commit can still name them. The range ends when the commit has ended. A list that is full again meanwhile starts a
     second range, which a second commit ends.
   - After a split, a merge or a relocation the new shards inherit the lists and the ranges of the old ones.
   - At 1,000 changed vectors per second the lists fill in 17 minutes without a flush. With 100 shards one of them then
     commits every 10 seconds at first, when all the lists are equal, and about every 20 seconds later, when the longest
     is about twice the mean. Calculated, not measured yet.
   - **A cleanup lists no ids.** The ranges that it deletes are held in the same way, and it asks its shards for a
     commit. **A relocation** holds the slice in the target store (below).
   - The price is space that comes back later. Vectors that are held do not count in the dead fractions that start a
     compaction, or it would start again and again for nothing.
3. **The manifest stands alone.** It is written when the set of files changes (freeze, bulk segment, compaction, end of
   a backfill window), never at a shard commit. A log is listed before the first record is appended to it.

**Liveness pass.** For a slice of the ring: of the vectors present in the store, those named by a document of the
serving generation are live, the others are not. An id is live only in the store of the data directory of the shard that
names it, so a relocation interrupted by a crash leaves no second copy. It finds the id that each document names: it
reads one doc value per document, joins the documents that have none with the backfill files, sorts the ids in runs of 2
million (`vector_filter_space`) and finds each run in the id arrays, into a second bitmap: 5 to 20 seconds of CPU for
125 million vectors, in parallel by shard. Its result is one change of bits, published in one view.

| When | How |
| :--- | :--- |
| Startup, every readable shard | on the readers of the commits that startup leaves ([section 9.3](05-BUILDS-LIFECYCLE.md)) |
| A shard was reopened at its last commit, or rebuilt; the relocation of a shard; a generation switch; the index is enabled again | on the reader of the shard, before the shard enters a view, with no write of the shard running. The source of a relocation: after the switch |
| A segment was dropped (failures, below); the set of ids set aside overflowed; `nodetool json_index verify` | on the slice of one shard after the other, behind a barrier in its queue and a refresh, so nothing in the slice waits |

Ids of the slice of an unreadable shard stay live until that shard is rebuilt. While the pass runs at startup the vector
indexes are not queryable; commit log replay goes on: its ids carry the new boot counter, the pass does not look at
them, and the refreshes set their bits. An older id that replay replaces meanwhile is set aside and cleared when the
pass ends, although the commit that the pass reads still names it. Until the pass has reached an older id, a write
keeps it when the store has it: a committed document names it. No compaction starts before the startup pass has
ended, no segment is dropped as dead, and a freeze meanwhile leaves out nothing.

**A document that names an id the store does not have** is the other result of the pass. Its vector is **added again
under the same id**, through the shard's queue at build priority: the base row is read, and if the hash of its vector
equals `_vvh` the vector is appended with that id, and its key enters the map of the recently written keys, so the next
refresh sets the bit; otherwise a refresh entry is enqueued. The share of such documents
in the slice decides how:

| Absent, of the documents of the slice with a vector | Report, for this vector index | Reads of the base table |
| :--- | :--- | :--- |
| up to `large_repair_percent` (default 10%), the limit of [section 9.2](05-BUILDS-LIFECYCLE.md) | incomplete | the missing keys, one point read each, in token order, by `build_threads` |
| more | not indexed | a scan of the slice |

More vectors than one freeze holds take the bulk path. One lost segment of 2.9 million live vectors on a node with 125
million is 2.4% of every slice: 2.9 million point reads, not a read of the table, and the node keeps answering where no
complete replica is left. On a node with fewer than about 30 million vectors a lost full segment is over the limit: its
slices are not indexed for this vector index until a scan has ended. This is a price of large segments.

At startup the logs are replayed. Behind a damaged record the next intact one is searched, so a damaged place costs only
its own records, which are counted and logged; the liveness pass finds their vectors absent. Only what follows the last
intact record is cut: what a crash left there was never synced, so no committed document names it. Complete records
there that are damaged are counted too, since a disk can have done it. After a cut the log is synced before it takes
records. Ids that are in a listed segment or not live are skipped. Replayed vectors are scored by brute force while the
recent graph is rebuilt in the background, up to `vector_insert_queue` of them; until fewer remain the ranges are
reported incomplete. They count in the insert queue: a store that has more of them than its limit takes no write until
half of the limit is left. A log of 78,000 vectors holds the writes of the directory for about 30 seconds with 8
threads, and 4 minutes with one (calculated).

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
| During the relocation of a shard, before the switch in the journal | the target store holds copies that no document of its own shards names: not live, and nothing holds their range any more, so compaction drops them. Its backfill entries for the slice are deleted with the next manifest. The source is complete |
| The same, after the switch | the target was synced before the switch and is complete. The copies in the source are not live |
| Right after a generation switch, a file lost or damaged, any case not foreseen | ids named and absent: added again as above |

**Failures.** Every stored vector has its checksum in a file of its own, and is checked whenever
it is copied, so a damaged one never spreads to another segment.

**When damage is seen:**

- **When a store is opened**: lengths, headers, the node count, dimension and layout of the graph, and the checksums of
  the ids, of the shared nodes and of the header of the graph.
- **When a file is used**: a record that is not that of its node fails the read, and a damaged stored vector is found by
  its checksum when it is copied. When a segment or new codes are made from another one, the **checksums of the token
  and key files that were read** are compared before the output is listed, and the order and the bytes of each run are
  checked.
- **Only by `nodetool json_index verify` or the next compaction**: tokens and keys. **Only by `verify`**: codes and
  neighbours. A full read of every segment at each start would be about 10 GB for each full one of 1,536 dimensions.
  Until it is found, such damage can make a search miss rows, and no search reports it. A wrong row is not returned: the
  coordinator reads each one and computes its similarity again.

| Damaged | What is done | Searched meanwhile |
| :--- | :--- | :--- |
| Codes | written again from the stored vectors, as a new file with the same content; the graph is kept. Minutes | no, the ranges are incomplete for this vector index |
| Codebook, or one copy of the ids and checksums | taken from the other copy | yes |
| Some of the stored vectors | **only these are lost.** Their ordinals are written in the manifest, and no search, copy or lookup of an id uses them again: their bits are clear, and a walk takes their nodes as without neighbours. The liveness pass finds them absent and adds them again from the rows, under their ids. The segment is built again by the ordinary limits | yes; the ranges are incomplete until the vectors are found again |
| Tokens or keys | written again from the documents that name the ids. A vector that no document names gets none, and counts as absent if a document names it later | no, as for the codes |
| The file of shared nodes; the neighbours, when the stored vectors are good; the first node of the walks; more than 10,000 stored vectors of a segment, a constant | the segment is built again from its good stored vectors, the others as above | no, as for the codes |
| Both copies of the ids or checksums, or the whole graph file | dropped from the manifest. The liveness pass, which starts at once, finds the vectors to add again from the rows | the segment is gone; the absent vectors decide the report, as above |

**A file that cannot be read is not a damaged one.** It stays in the manifest, its ranges are incomplete for this vector
index, and the store tries it again; a log is then replayed from its start. Of what is found at the opening, only the
directory and the manifest fail the whole store. After a number of tries, which row 11.6 of the
[plan](IMPLEMENTATION-PLAN.md) sets, it counts as lost.

**A log that cannot be written.** After a failed append the log takes no more, and what it has can still be synced;
after a failed sync neither. In both cases a freeze replaces the log, from records read back with their checksums. Only
when that fails too is the store failed.

The records are read at the places that the manifest gives, and not through the header of the graph file. A store that
is missing, cannot be opened, or has a log that cannot be replaced, is **failed**: its ranges are not indexed for this
vector index only, a new incarnation is created empty and takes the live writes, and the rebuild is the same operation
on every document of its slices: those that name an id are added again under it, and the ones that predate the index
follow the creation scan. The files of the failed store are deleted only after its new incarnation is complete. The
document index, the shard commits and the other vector indexes are not affected.

**A failed shard** that is rebuilt from an empty Lucene index has lost the ids of its keys: its vectors are added
under new ids by the bulk path, and the liveness pass of its slice removes the old ones.

**Relocating a shard** ([section 3.1](01-ARCHITECTURE.md)) while it takes writes, which go on using the source store:

1. Hold the token range of the slice in the target store (durability rule 2) until the relocation ends: the copies have
   no bit yet, and nothing may leave them out. Then copy the live vectors of the slice, in id order, and the slice's
   entries of the backfill file to the target store. The vectors take the bulk path there. An id that the target already
   has, from an earlier relocation, is not copied. Copy the vectors added meanwhile in the same way, and again while
   each round is smaller than the one before and larger than `vector_insert_queue`. A round ends when its bulk logs are
   converted, so that few vectors are left for step 2.
2. Take the barrier of the relocation, refresh and commit the shard. Append to the target the vectors its documents
   name and the target lacks: to the recent log up to `vector_insert_queue`, else to a bulk log, with the slice
   reported not indexed for this vector index until it is converted. Copy the last backfill entries.
3. Run the liveness pass of the slice on the target, with the documents of the shard. It sets the bits of the vectors
   that step 2 appended too; those in a bulk log get them when it is converted. Sync the logs and the backfill file of
   the target and write its manifest, then switch in the journal.
4. Publish the view of the target that has the shard, with the bits of that pass, and the view of the source that no
   longer has it. Then run the pass on the source, whose copies are dead, end the held range and release the barrier.
   Until the source has its new view, a search that began before the switch finds the shard and its vectors there.

**Snapshots** ([section 12](05-BUILDS-LIFECYCLE.md)): hold the store's current set of files and block the publication of
a manifest; pin the shard commits; sync the logs; link the files of the set, and take each log up to its synced length;
release. Every id named by a pinned commit is then in the linked files. Records appended to a linked log afterwards are
named by no document of the snapshot.

#### Creating, dropping, joining

**Creating a vector index needs no rebuild of the Lucene index, and no update of it.**

1. The index becomes writable: live writes add their vectors and carry a vector id, or "no vector", in their document.
2. Flush, then scan the table by shard slice, in token windows ([section 9.1](05-BUILDS-LIFECYCLE.md)). The scanned
   keys go through the **shard's queue** at build priority, so they are ordered with the live writes of the key. For a
   document that has no `_vord:<n>` and no valid entry in the backfill file, the vector is appended to the bulk log and
   `key → (id, vector hash, value hash)` to the backfill file of the slice, in token order. A key without a vector gets
   no entry.
3. After each window the bulk log and the backfill file are synced and the manifest records the file's length. A
   restart cuts the file to that length and scans the window again; the ids of the lost entries are named by nothing,
   so they are not live.
4. When every slice is scanned the manifest marks the backfill complete. The index is queryable on the node when the
   bulk logs are converted.

**Folding the backfill files.** Once the backfill is complete, merges of Lucene segments add `_vord` and `_vvh` from the
backfill file to the documents that lack them, or "no vector" when the file has no valid entry for the row (a reader
given to the merge by `OneMerge.wrapForMerge`). A merge that started before the backfill was complete does not fold.

The backfill files are deleted when, in every segment of the serving shards, **every document has `_vord:<n>`**, and
those segments are committed, by a commit that began after the backfill was complete. The test counts the documents of
the doc value, once per segment. When a segment was created says nothing: a merge that started before the end of the
backfill leaves documents without the field. Segments that fail the test are rewritten one at a time at the lowest merge
priority, because segments at the maximum size may otherwise never merge.

**Dropping** deletes the stores of the index. Fields it left in Lucene documents are ignored and disappear at merges.

**A joining or replaced node** joins when streaming ends ([section 9.2](05-BUILDS-LIFECYCLE.md)). The ranges it
received are not indexed until built, and for a vector index until their vectors are in graph segments, which comes
later than the document index. Coordinators keep vector queries for those ranges on the other replicas.

Time of the vector part of a build, 1,536 dimensions, on a 16-core node with the default 8 build threads:

| Vectors | Bulk path, one construction per vector |
| :--- | :--- |
| 62.5 million (1 billion on 48 nodes) | about 6.5 hours |
| 125 million (1 billion on 24 nodes) | about 13 hours |

Calculated from the 3 ms of CPU of a construction on the laptop of prototype 7.12.

`vector_build_threads` can be raised at runtime while a node has little else to do.

#### Search on a replica

The search verb ([section 10.4](06-READ-PATH.md)) answers with entries: stored similarity, token, key and vector id. It
reads no row, except for keys superseded since the last refresh, whose current vector is encoded and scored like the
others, as [section 10.4](06-READ-PATH.md) says. Its segment tasks run on the vector search executor
(`vector_search_threads`), and the last one to finish sends the answer. A placeholder is found through the vector id it
keeps; when its vector has changed it can be missed until its refresh, and it never passes a filter.

**The contract of the search**, which a plain vector sort, a continuation and a hybrid sort share, holds from its first
version:

- It returns the best K entries, for **any K up to what was scored with stored vectors**, each with its stored
  similarity and its vector id. Equal vectors have equal stored similarities, on every node and in every segment, but
  where another JDK or processor encoded them. An entry is a document, never a graph node: documents that share a node
  are entries of their own. K comes with the request and is never taken from the `LIMIT`.
- The request and the answer have a **list of sides** and the view id ([section 10.4](06-READ-PATH.md)): a plain sort
  has one side, a hybrid sort two. Entries, bound and notes belong to a side.
- **A score can be negative**, with `dot_product`. The position of an entry holds it in a form whose bytes sort as the
  numbers do, below zero too.
- What leaves the view is a vector id and a key, never an ordinal or a Lucene document number.

**Sizes.** K is the number of entries the coordinator asks this replica for: its **share** of [section
10.4](06-READ-PATH.md). With `W` = `LIMIT` + extra rows + margin, the share is at least 32 entries and at most `W`: 22
for `LIMIT 10`; 32 for `LIMIT 100` and 244 for `LIMIT 1000` on a rack of 8 nodes. The extra rows are those that the
coordinator reads to put the rows in their exact order, below. Partition keys are hashed, so the result is spread evenly
over the nodes whatever the order in which the data was loaded.

| Quantity | Definition |
| :--- | :--- |
| `overquery(k)` | `max(1, 0.509 + 9.491 × k^-0.402)`, SAI's curve, × the source model's factor (1.5 when the code is smaller than a sixteenth of the vector) × `vector_rerank_factor` (default 1) |
| `rerank_k` | `ceil(K × overquery(K))`: 72 for K = 22, 92 for 32, 379 for 244, 1,353 for 1,300. The entries among which the best K are chosen |
| `c`, further reads | `rerank_k`, or `vector_shared_node_reads` ([section 20](09-OPERATIONS.md)) when it is set, but at least K: records read for the further vectors of shared nodes, after one for each candidate |
| Share of segment s | `k_s = min(K, max(10, ceil(2 × K × n_s / n)))`, n_s its live graph nodes, n those of all the segments of the node. The number is counted from the node bits when they are derived, and is part of the version |
| Beam of segment s | `b_s = min(rerank_k, max(vector_segment_beam_min, ceil(k_s × overquery(k_s))))`, with `vector_segment_beam_min` = 64 |

The share is a cost saving, not an assumption: when data arrives ordered by topic or tenant, the whole result can be
in one segment, and step 3 finds that out. `"rerank_factor"` in the expression, from 0.5 to 10, multiplies
`vector_rerank_factor` for one query and scales the minimum beam with it.

1. **Take the views** of the data directories ("The view of a data directory", above), with a filter or without. All the
   steps below use their readers, segments and live bits.
2. **Traverse** each segment with beam b_s, one task per segment on one thread, and each recent graph. A node visited
   costs one record read; its neighbours are scored with the codes. After the traversal the accepted nodes are scored
   with their stored vectors, from the records kept. A node is accepted when its node bit is set in the view. When the
   request does not cover the whole store, one of its live vectors must have its token in the ranges as well: for a
   shared node each run, which is in order of token, is searched when the walk reaches the node, and the answer is kept
   for the search. The tokens are not locked in memory, so after 16 runs without one, a constant, the node is accepted,
   and step 4 tests its entries. The live vectors of the insert queue are all scored. The candidates of a recent graph
   get their stored similarity from the stored vector kept there; the best `rerank_k` of the queue, which have none yet,
   are encoded for it: about 7 ms of CPU for the 72 of `LIMIT 10` on JDK 22, 135 ms for the 1,353 of the largest request
   (calculated). The stored vector of a queue entry is kept once it was made, and the insertion uses it. One that enters
   the graph meanwhile is counted once. Each segment returns its b_s best candidates, which are graph nodes: a beam full
   of copies of one vector cannot happen. jvector gets `Float.NEGATIVE_INFINITY` as threshold and as rerank floor:
   scores of `dot_product` can be negative, and 0 would drop results.
3. **Merge** the candidates of all segments in order of their stored similarity. **All of them are kept**, 3,136 for 49
   segments with a beam of 64, since step 4 may need more than `rerank_k`. From here on a candidate gives the
   **entries** of its live vectors, in the order of its list. A key has one live id in a view. Only a bit wrongly set
   for a while ("The rule of the live bits", above) can give a second one, which its document does not name.
4. **Leave out the expired documents**, by the condition of the lexical side: the `_ldt` of the document in the reader
   of the view, against the time of the statement. The candidates are tested in their order, in groups, with one query
   on their `_pk` terms per shard, **until `rerank_k` of them pass**. A shared node passes when one of its live vectors
   does: they are tested a few at a time, and **at most `rerank_k` + K entries of one node**. Past that the node is left
   out, and the answer has the note "search stopped". The document must also name the id of the vector. Only shards that
   hold expiring documents, or a bit that can be wrong, are asked, and a filter that was enumerated has the condition
   already. It is one lookup per candidate: 0.2 ms for the 92 of K = 32, and 12 to 13 ms for 5,760, in one shard
   (prototype 7.12).
   - **Search again** every segment that may not have been exhausted: it returned a full beam, and all its candidates
     come before the last one that passed, or fewer than `rerank_k` passed in all. It is a new search with beam `min(4 ×
     b_s, rerank_k + e)`, `e` being the candidates of the segment that did not pass, because a jvector search belongs to
     one thread and cannot be resumed after it is closed. A segment whose beam was that large already does not qualify.
     **A segment that was scanned is not walked again, nor scanned again for this K or for 4 times this K**: a scan
     keeps its best nodes for the largest beam that these can ask for, `rerank_k` of 4 × K, 16 bytes each, and step 4
     takes more of them. Only a search with a still larger K scans again, within what is left of the budget ("Limits of
     a traversal", below). Repeat steps 3 and 4 until none does, at most three times.
   - When K or more entries are left after that, but fewer than `rerank_k` candidates, the replica answers from those,
     and counts the search in a metric, since its recall may be lower.
   - When fewer than **K** entries are left, the replica searches with 4 times the K, up to the largest request of a
     continuation (below). If that is not enough either, it answers with what it has and the note "search stopped".
5. **The entries.** Every stored similarity that leaves a replica, or puts entries in order, comes from **one function
   of the index, `StoredSimilarity`**, on the stored bytes: for candidates of a walk and of a scan, further runs, the
   recent graph and the queue. jvector's own scorer can differ in the last bit, and equal vectors would then not tie.
   The best `rerank_k` candidates have their stored similarity from step 2, without a read. A node that lost its record
   meanwhile is read again, but for a walk that the deadline has stopped. Stored similarities are comparable across
   segments and nodes, whatever the codebooks. A candidate that has only the score of its code is not returned.
   - **The further vectors of shared nodes.** A read is here that of one graph record, a page, for the stored vector in
     it: full vectors are only in the rows. A run is one read, whatever its length, and reads go in groups of 16 in
     parallel. First **one live and accepted vector of each candidate**: that of the node itself has its record from the
     walk and needs no read, and a read is needed only where it is dead or not accepted. Then **up to c more, of the
     other live and accepted vectors of these nodes, all those of the best node before the next one**. The best node is
     the one whose first vector is the most similar.
   - **Never in turn, one of each node.** With one large group and 64 candidates that gives one vector of the group, and
     nine others that have nothing to do with the query, 0.45 of cosine behind (prototype 7.12). Best node first, with c
     = `rerank_k`, gives ten of the group, at most 0.008 behind the nearest.
   - Where every node has one vector nothing of this costs a read. At worst a search reads 2 × `rerank_k` records beyond
     those of its walk: 144 for `LIMIT 10`.
   - **The best K entries** are returned, ties by token, then key bytes. They are taken run by run, from the best one
     on, and **runs with the same similarity are merged in the order of token, then key**: a boilerplate text has a run
     in most segments and one in the recent graph. Each entry is tested as in step 4 when it was not yet. At most K
     entries of a run are looked at, beside those that do not pass: one node with thousands of equal vectors gives its
     first K, which are the right ones.
   - **Beyond that limit, which ids of one node are returned, and their order, is approximate: their vectors are almost
     equal.** An entry whose vector was not read is not returned. The coordinator then puts the rows that it gets in
     their exact order, which corrects the order and not the choice. This does not happen with vectors that are equal
     byte for byte, nor in the recent graph, where a list has one run. A metric counts the searches that reached c.
   - **The limit counts reads on the replica, not entries sent.** What goes to the coordinator is limited by K alone,
     and one node can give all K.
   - The deadline holds for these reads too: past it the replica answers with the entries that have a score, and the
     note.

**On the coordinator:** entries are merged by stored similarity, ties by token, then key bytes. The rows of the best
ones are fetched by key in windows, the matcher is applied, and the **exact similarity is computed from the full vector
in the row** with the same jvector function on `float` values. A stale graph entry cannot return a wrong row or a wrong
score.

- **More rows than the `LIMIT` are read**, because the order of the entries is that of the stored vectors:
  `vector_extra_rows_percent` more, 20 by default, at least 2. For `LIMIT 10` these are 12 rows, of which the 10 nearest
  are returned in their exact order. 12 rows for 10 gave back all that the stored vectors lose, in the one measurement
  there is (1 million vectors, 384 dimensions, one model); for any other `LIMIT` the number is chosen, and row 11.13a of
  the [plan](IMPLEMENTATION-PLAN.md) measures it. `rerank_factor` multiplies the extra rows as it does the beams, but
  never above 50% of the `LIMIT`. The largest request has the extra rows of the setting, whatever the factor.
- **It stops** when it has `LIMIT` + extra rows that match, and no entry still to read, nor the frontier, has a stored
  similarity above the exact one of the `LIMIT`-th best row; or when it has read `LIMIT` + 2 × extra rows that match, or
  all that the largest request gave; or when nothing is left. **In each case a row not read can be nearer**, by less
  than the error of the encoding. The order of the rows returned is exact; which rows they are is not.
- **The margin** covers stale and expired rows only.
- **What a row costs.** The row is read and its document parsed for the matcher anyway. A `$binary` vector is then
  decoded as one block; an array is a parse of each of its numbers, 1,536 or more for each row. Measured are only the
  sizes ([section 4.3](02-DOCUMENT-MODEL.md)); row 11.13 measures the CPU of both.
- **`json_index_similarity(doc)`** returns this exact similarity, never the stored one, a `float` on the scale of the
  CQL function for the same measure (`similarity_cosine` and the others). It can be selected only in a query with a
  vector or hybrid sort ([section 5.2](03-CQL.md)).
- A key the coordinator drops is reported to its replica **with the vector id**: the replica enqueues the refresh of
  the key and, if the refreshed document does not name the id, clears its bit.
- **Bound and continuation** follow the frontier of [section 10.4](06-READ-PATH.md). The bound of an answer is the
  position of its last entry, or "exhausted" when the replica found fewer than K. When a walk was stopped and its
  segment could not be scanned ("Limits of a traversal", below), or when it found fewer than K because of too many
  expired documents (step 4), the answer also carries the note "search stopped", **also when it has K entries**, and the
  coordinator returns a client warning: nearer rows may exist that the search did not reach. **The note does not end a
  replica that gave K entries**: it can be continued, and its view is kept; the note only adds the warning. One that
  gave the note and **fewer than K** entries is not asked again, since a larger K would meet the same limit, and its
  bound is "exhausted", so it does not hold back the rows of the others. A statement with fewer rows than its `LIMIT`
  because of a stop therefore always has the warning. A continuation is a new search from the start with 4 times the K,
  up to `vector_max_limit` plus its extra rows and its margin, 1,300 by default and 1,600 at most; the coordinator
  ignores the keys it has already seen. The entries of one shared node can thus be split between two requests: in a run
  the larger request gives the same first entries and then the next ones; among almost equal vectors it can read others
  than the first did, and no entry already received is lost or returned twice. There is no `after` and no page of a
  vector sort, so a node is never split between pages. When the largest request gives fewer rows than the `LIMIT`, these
  are returned with a client warning; with `LIMIT` rows there is none. The bound is right for what the replica found, in
  the order of the stored similarity: a row the graph search missed is not detected.
- **Memory of the fetch.** The JSON of a rejected row is released with its window. Accepted rows are the response:
  1,000 rows of 60 KB are a legal result and nearly fill the default `search_merge_space` (64 MiB). For a vector sort
  they are therefore counted in the node-wide `search_space` only; the entries and the rows not verified yet stay
  under `search_merge_space`.

**Limits of a traversal.** The searcher gets a wrapper around jvector's `View` that counts the nodes expanded and checks
the deadline. Past `vector_max_visits` expansions, or past the deadline, it reports no more neighbours: the search then
ends by itself. Counting scored nodes instead would stop ordinary searches: measured, 8 to 10 of them per expansion. The
count is the wrapper's own: after a stop that of jvector is wrong.

- **A stopped walk is never taken for a complete one**, whether its beam is full or not: nodes that are not accepted
  never enter the results, so a walk among dead or filtered vectors near the query visits them all first, and what it
  has found until then can be far away. A limit of a few times the expected expansions lost most of the neighbours in
  this case, copies or not: a recall of 0.34 to 0.81 against 0.88 to 1.00 (prototype 7.12).
- **The limit** of a segment: without a filter only `vector_max_visits`. With a bitmap of accepted nodes also the cost
  of a scan of the matches, `m / vector_scan_cost_ratio` expansions, when that is lower. A search without a filter
  expands about as many nodes as its beam, and does not meet it. One with a bitmap can meet it when the walk was
  expected to cost about as much as the scan; the scan then gives the better recall.
- **After a stop by the limit the segment is scanned**, and the walk is discarded: the code of every accepted node is
  scored, and the best b_s go to step 3. Without a filter these are all the live nodes: 1.3 s of CPU for 5.2 million
  with 192-byte codes, 2.4 s for 3.9 million with 384 (calculated). With a bitmap they are the matches, so the two
  together cost at most twice the scan. A scan is cut into parts of 1 million codes, a constant, which several threads
  take, so that a full segment does not hold the answer for the time of one thread. A recent graph is scanned on its
  vectors on heap, a segment without codes on its stored vectors.
- **These scans have a budget**, or a query near a large deleted topic would walk and scan every segment: 75 s of CPU
  for the codes of 125 million vectors (calculated).
  - **For each request**, `vector_stopped_scan_codes` ([section 20](09-OPERATIONS.md)), 16 million by default: the codes
    of 4 full segments at 1,536 dimensions, of 3 at 768 and of 2.6 at 384, about 10 s of CPU at 1,536 dimensions on all
    its threads together. A stored vector read from disk counts as 80 codes. The 80 is the default of
    `vector_scan_cost_ratio` with codes in memory, and does not follow that setting. A vector on heap, of the recent
    graph, counts as one code. The segments take from the budget in the order in which their walks stop. One that does
    not fit is not scanned.
  - **For the node**, such scans run on at most **a quarter of the cores**, at least one, whatever the number of
    queries, so that the others go on. The search threads are four times the cores because they wait for reads, and a
    scan of codes never waits. On 16 cores 4 threads scan, and the 10 s of CPU of one request take about 2.4 s. A scan
    that waits for its turn holds no search thread. One whose turn does not come within half of the time left to the
    attempt is not made.
  - A segment that is not scanned gives the best candidates of its walk, and the answer has the note. A scan chosen from
    the start for a filter ("Filters", below) is not counted here, but the one that follows a stopped walk with a bitmap
    is. On a dense node 16 million codes are 9 to 12% of all: with a filter that keeps more, and is opposed to the
    query, some segments are not scanned, and the client has the warning.
  - **Admission** counts these scans apart: a walk is a task, and the scan after it another, whose cost is its number of
    codes. The recent mean time of a task would not show them.
- **The walks of a request have a budget too**, or a query near a topic deleted in all the segments would expand
  `vector_max_visits` nodes in each: 980,000 for 49 segments, 15 s of CPU (calculated), where an ordinary one expands
  3,920, and several times as much for a smaller heap, more data directories or more vectors. One request expands at
  most `vector_request_visits` nodes, 400,000 by default, in all its segments together, **beside the first 1,000 of
  each**, which are always allowed: without them the walks that start last would find nothing. The second searches of
  step 4 take from the same budget. An ordinary search, with a filter or without, stays far below it.
  - Past it a walk is stopped as by `vector_max_visits`: its segment is scanned if it fits in the budget of the scans,
    and otherwise gives its best candidates, and the answer has the note. The two budgets are apart: a spent budget of
    visits leaves that of the scans as it is. Together they bound the worst request to about 17 s of CPU (calculated).
  - **A continuation is a new request, with both budgets new.** A statement can thus pay them up to four times, for a K
    of 32, 128, 512 and the largest, within its deadline.
- **Chosen, not measured**: the 16 million codes, the quarter of the cores, the price of 80 codes for a read, the
  400,000 visits and the 1,000 of each segment. Row 11.13 of the [plan](IMPLEMENTATION-PLAN.md) measures them.
- **With `traversal_codes: disk`** there are no codes to scan, and each node costs a read of its stored vector, one page
  of its record. The segment is scanned only when at most `vector_max_visits` nodes are accepted. A full segment without
  a filter therefore never is: queries near many deleted rows have the warning until the rebuild.
- **The note "search stopped"** tells the client what is left: a walk or a scan stopped by the deadline, which answers
  with its best candidates so far, and a walk stopped by the limit whose segment was not scanned, for lack of budget
  too. With K entries the replica can still be continued ("Bound and continuation", above).
- A walk that ends by itself is not always right either: in a graph spoiled by copies nothing tells it. That is why
  copies share a node, and the scan does not take the place of this.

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
| at least `vector_filter_after_percent` (25%) | **Search, then filter.** The unfiltered search, with beams and `rerank_k` divided by the estimated fraction. The entries of the candidates are then checked with one Lucene query per shard: the filter, the condition on `_ldt` of step 4 **and** their `_pk` terms. An entry passes only if a matching document names **its** vector id. The entries of a shared node are checked a few at a time, in the order of step 5, until K pass. When fewer than K pass, or `rerank_k` divided by the estimated fraction were checked without that, the bitmap strategy runs |
| less | **enumerate** the matches: each gives the id that it names: its `_vord`, or its entry in the backfill files, both in token order. The ids are turned into **ordinals per segment**, and these into the nodes that they share (below). Then, per segment, the cheaper of the two rows below |
| per segment: `m² ≤ vector_scan_cost_ratio × b_s × n_s` | **Scan the matches.** `memory`: score the code of every node that has a match, **once for each node**, then the best b_s nodes go to step 3. `disk`: read and score the stored vector of each of these nodes |
| per segment: otherwise | **Graph with a bitmap** of accepted nodes. Expansions are b_s / (m / n_s). Stopped at the cost of the scan, which then runs ("Limits of a traversal", above) |

- **m and n_s count graph nodes**, and so do the beams, in the three strategies: with vectors counted, 1,000 matches
  with one code would fill a beam with one vector and hide the next ones. The entries of a node are its live vectors
  that match. They are expanded in steps 4 and 5, as without a filter, from the list of matching ordinals.
- The scan costs `m` scores and the graph `b_s × n_s / m` node reads; `vector_scan_cost_ratio` is the cost of a node
  read divided by that of a score: 80 for `memory`, 1 for `disk`, where a match costs a read. For a segment of 3.9
  million vectors and a beam of 64 the boundary is at 3.6% of the segment for `memory` and 0.4% for `disk`.
- **Ids to ordinals.** The ids are collected in runs of 2 million (16 MB), each sorted and merged with the id arrays of
  the segments whose range encloses some of it. Per segment the result is a sorted list of ordinals, 4 bytes each, or a
  bitmap of one bit per stored vector when more than 1 in 32 match. Ids of the recent graph and the insert queue are
  found in the map of their log. The size follows the vectors stored: a filter over a whole node of 125 million live
  vectors takes at most 20 MB, and 16 MB more while it is built. A segment with shared nodes has a second list or
  bitmap, for the nodes: at most as much again. Finding the node of a match costs 10 ns with 1% of copies and 17 ns with
  10% (prototype 7.12).
- **The enumerated ids and the live bits come from the same view**, so they agree: a row updated during the query has
  one id, the same for every strategy, and a query finds the same documents whatever its filter costs, but for what a
  graph search misses. The live test is made with enumerated ids too.

- Runs, lists and bitmaps are under `vector_filter_space`, **node-wide**, with a bounded wait. When space cannot be
  obtained in time the replica answers `INDEX_OVERLOADED`.
- Nothing is cached between queries in the first version: a repeated filter is enumerated again.

CPU of a filtered query **per node**, for 125 million vectors of 1,536 dimensions in 49 segments, `memory` mode,
`LIMIT 10`. Estimates from 15 ns per match enumerated, 30 ns to sort its id and find its ordinal, 0.6 µs per match
scanned (scoring a 384-byte code in memory was measured at 0.5 µs) and 15 µs per expansion; that expansions equal
beam / fraction was measured:

| Matches | Strategy | CPU | Node reads |
| :--- | :--- | :--- | :--- |
| none (no filter) | graph | 0.06 s | 3,920 |
| 0.01%: 12,500 | scan | 10 ms | 0 |
| 1%: 1.25 million | scan | 0.8 s | 0 |
| 5%: 6.3 million | bitmap | 1.2 s | 63,000 |
| 10%: 12.5 million | bitmap | 1.0 s | 31,000 |
| 50%: 63 million | search, then filter | 0.1 s | 6,500 |

The 30 ns hold while the segments have nearly disjoint ranges of ids. When every range encloses every id, after a
rebuild of the store from the rows, each run is merged with every segment: 0.3 s in all at 1% and 2 s at 10%.

**Filters that keep 1 to 10% of a dense node are the expensive case**: about a second of CPU per node, spread over the
search threads. A tenant or category that is always filtered on is better served by its own table when it is large.

#### Graph compaction

- **Rebuild**, as SAI does at sstable compaction: the output graph is built from the codes of the live nodes, with graph
  and codes on heap, then written with the stored vectors copied from the sources, each checked, in the order of the
  ids, which is that of all the sources. **The codes of a construction are kept in pieces of at most 1 MB**, by
  jvector's `MutablePQVectors`, never by `encodeAll`, which would put 1.5 GB in one array at 384 bytes for each code:
  the heap rarely has that much room in one piece. The size of a segment follows from the heap:

  `max segment vectors = vector_compaction_space × 3/4 / (412 + code_bytes)`, degree 32

  387 bytes of heap per node is measured; 25 more, calculated, are for the maps that find the groups, from code to node
  and from hash to node: about 100 MB for 3.9 million vectors. A quarter of the budget is reserved for small
  compactions, so that a large one does not block them: 1.3 million vectors with 384-byte codes. With 1/8 of a 31 GB
  heap: 6.1 million vectors with 96-byte codes, 5.2 million with 192, **3.9 million with 384**, 2.6 million with 768.
  With a 4 GB heap 0.5 million with 384. `vector_max_segment_vectors` can lower it.
- **Why 1/8 of the heap.** Each segment costs a walk, so a node with fewer and larger ones answers more queries: 49 for
  125 million vectors of 1,536 dimensions, where 1/16 of the heap gave 90. 1/4 would give 27, but then the budgets, the
  memtables, the reader state at its limit and Cassandra's requests pass the whole heap ([section
  20](09-OPERATIONS.md)). An operator can set 1/4 on a node that has few documents beside its vectors, or smaller
  memtables: segments of 12.3, 10.3 and 7.8 million vectors at 384, 768 and 1,536 dimensions. What a large segment
  costs, at 1/8:
  - heap: the largest consumer of the index, for as long as a large compaction runs ("Heap", below);
  - time: a full segment is 3.3 core-hours, about 25 minutes on 8 threads (calculated), and a restart loses that work.
    The CPU for each vector does not grow, since the number of tiers stays the same;
  - disk: the output beside its inputs is 10 GB at 1,536 dimensions, and its codes are 1.5 GB more of locked memory;
  - recall: a walk with the same beam finds a little less in a larger graph, 0.004 to 0.007 less for twice the vectors,
    measured up to 2 million. At 4 to 12 million it is not measured; row 11.13a measures it, and the minimum beam
    answers it;
  - one large compaction runs at a time, and the small ones use the reserve beside it.
- **The output groups its vectors again** by the rule of "One graph node for vectors that are the same": 0.2 to 0.35 µs
  for each vector to find its code (prototype 7.12). The files of a segment have no hash, so each vector whose code was
  seen before costs one read of its record before the graph is built, and so does the first vector of that code. The
  graph has one node for each group; the formula counts a node for each vector. The maximum size of a segment counts
  vectors, shared or not.
- **The nodes are inserted in random order**, in compactions and bulk segments. The ordinals do not change, and it costs
  nothing. In the order of arrival, vectors near one another at the beginning of a segment, which are not copies, lower
  the recall of the queries near them: 0.81 to 0.86 when they are rejected, against 0.99 and more in random order
  (prototype 7.12). This order is also what protects almost equal vectors. A freeze writes the graph as it was built, in
  the order of arrival.
- **Not adopted: a different choice of neighbours.** With the factor alpha of 1.2 jvector keeps several copies in the 32
  places of a node. A wrapper around the scores of the build, which refuses a second neighbour that is almost equal to
  one already taken, gives about the same recall without shared nodes (measured apart from prototype 7.12). But the walk
  still visits every copy, and in a graph on which `cleanup()` has not run, as the recent graph is searched, nearly all
  the copies cannot be reached. Beside shared nodes it has little left to do. It stays as the complement of the
  fallback, grouping by bytes only, and needs no change of the format.
- **Policy.** Tiers of 4, from the size of a freeze: 78,000, 312,000 and 1.2 million vectors at 1,536 dimensions. The
  last tier is the largest one below half of the maximum, and its step takes as many segments as fill the maximum, here
  three. A vector is thus built about 3 times after its insertion, as with smaller segments. The segments compacted
  together are neighbours, among the segments **of the same tier**, in the order of their lowest id, which keeps the
  ranges of ids of the segments nearly disjoint; a full segment between them does not matter. A segment is also
  compacted when one of **two fractions** passes its limit: that of its dead **graph nodes**,
  `vector_compaction_dead_percent` (20), or that of its dead **vectors**, `vector_compaction_dead_ids_percent` (50).
  Without shared nodes the two fractions are equal and the first limit decides. The dead vectors of a live node cost a
  search nothing, so the first does not count them; the second gives their space back, which would otherwise never come
  back while one vector of the node lives. At 768 dimensions such a rebuild returns about 1.3 KB for each dead vector
  (calculated, without full vectors) for 1.5 ms of CPU, one construction at most, where a dead node costs about 6 ms
  (prototype 7.12); at 1,536 dimensions 2.5 KB for about 3 ms. With so little space to win the limit stays high, at 50.
  Vectors that are held count in neither. It is dropped without a compaction when a compaction could leave out all of it
  (durability rule 2). The model assumes full segments to be 75% full of live vectors.
- A compaction copies the live bits of its inputs **once**, at its start. What changes meanwhile is applied to the
  output before it is published ("Publishing a segment", above). A freeze does the same.
- **I/O** counts in `merge_throughput` of the data directory: compaction with the live merges, bulk segments with the
  builds. At the default threads it is below 100 MB/s, read and written: CPU is the limit.
- **Threads.** Graphs are built with the `GraphIndexBuilder` constructor that takes the hierarchy and refine settings
  and two explicit executors, deprecated in 4.1.0-rc.2, because the hierarchy setting has no other per-graph form; the
  codebook with the `ProductQuantization.compute` overload that takes two executors. None of these calls, which are
  those for PQ, uses the shared pools of jvector.  The training of ASH with 2 or more bits per dimension does, even when
  it is given a pool. With the hierarchy off jvector ignores the refine setting.
- **jvector's compactor is not used in the first version.** It merges on-disk graphs without holding them on heap, and
  would allow segments of tens of millions. In 4.1.0-rc.2 it is marked experimental, and:
  - its working memory cannot be set from outside (`withCellWalkBudgets` is package-private): on a 31 GB heap the
    defaults are 6.9 GB, and never less than 3.5 GB;
  - without the graph's upper layers it takes a slow path, and with them every open segment keeps them on heap;
  - it refuses page-aligned sources, does not carry NVQ to its output, wants the same features in all sources, assigns
    the output ordinals itself, and uses the output file as scratch space for the raw vectors;
  - it needs the full vectors in its sources, which a store does not have.

#### Cost model

A query is searched on one copy of the data: one rack when racks equal RF. On each contacted node it visits every
graph segment. All figures are estimates, for **1 billion vectors** of 1,536 dimensions at RF 3, racks equal to RF,
one vector index, one data directory, 16 cores, a 31 GB heap, 384-byte codes, `LIMIT 10`, 80 expansions per segment,
100 µs per cold read, 15 µs of CPU per expansion.

| | 24 nodes | 48 nodes |
| :--- | :--- | :--- |
| Vectors per node | 125 million | 62.5 million |
| Graph segments per node: 3.9 million vectors, 75% full, plus about 6 small ones | 49 | 27 |
| Locked in memory per node: codes 384 bytes, ids 8 bytes per vector, with 20% dead vectors | 60 GB, and the outputs of running compactions: needs 192 GB of RAM with a 31 GB heap and the default `vector_codes_space` | 31 GB: fits 128 GB of RAM |
| Other per-vector data, page cache on demand: tokens, keys | 6 GB | 3 GB |
| Live vectors on disk, 2.5 KB each | 0.31 TB | 0.16 TB |
| Disk to plan, × 1.4, and at least × 1.25 and two full segments, 20 GB: dead vectors up to 20%, logs, outputs of compactions beside their inputs | 0.44 TB | 0.22 TB |
| Nodes searched per query | 8 (one rack) | 16 |
| Node reads per query per node, 4 KB each | 3,920 | 2,160 |
| Rows read by the coordinator per query, each parsed for its exact similarity | 12 | 12 |
| Latency of the search on an idle node, nothing cached, 64 search threads | 1 round: 10–15 ms | 1 round: 10–15 ms |
| CPU per query per node | 0.06 s | 0.03 s |
| **Maximum** queries per second per rack: half of the cores in use, 64 search threads over 90% busy | about 130 | about 240 |
| Queries per second per rack at which the latency target holds: half of the maximum | about 65 | about 120 |
| Maximum queries per second, cluster of three racks | about 400 | about 700 |
| Disk reads per second per node at the maximum rate, nothing cached | 0.5 million | 0.5 million |

- **The search threads saturate first when nothing is cached.** A thread waits for its reads, so a query holds 0.45
  thread-seconds per node on 24 nodes (3,920 reads and 0.06 s of CPU) and 0.25 on 48: at most 140 and 260 queries per
  second with 64 threads (`vector_search_threads`, 4 × cores). Close to that rate queries queue and admission starts to
  refuse: it is a capacity figure, not one to plan for. The graph records are 0.26 TB per node on 24 nodes; the part of
  them in the page cache shortens the wait, and then CPU is the limit. More threads help while CPU is left.
- **`traversal_codes: disk`, the same cluster:** 1.3 GB locked per node on 24 nodes instead of 60, about 98 MB of
  codebooks on heap, 1.8 TB of live vectors on disk instead of 0.31. The same number of node reads, each of 14 KB in 4
  to 5 pages: 15–25 ms on an idle node, and at 1 million pages per second per node at most about 60 queries per second
  per rack.
- **`LIMIT 1000`**: the same traversal, since the minimum beam covers it, and 1,200 to 1,300 rows fetched by
  the coordinator: tens of megabytes and 0.1–0.3 s of JSON parsing.
- **These rates assume** 80 expansions in a segment of 3.9 million vectors too, which is measured up to 2 million only.
  The rows that the coordinator reads are not in the CPU of the table.
- **Racks different from RF.** The greedy cover of [section 10.4](06-READ-PATH.md) contacts 56 to 71% of the nodes,
  and most search about half of what they hold, at twice the reads per result: the cluster does 3 to 4 times the work.
  No figure of this section applies.
- **A node down** takes its rack out of the choice: the other racks serve everything.
- **Shared nodes** are not in these figures. A table with many copies has fewer nodes to build and to keep in the page
  cache, and the same disk and locked memory for each stored vector. Its segments can hold up to half dead vectors
  before they are built again. In the worst case plan **2.25 × the live vectors on disk**, not 1.4 ×: 2 for the dead
  ones and 1.12 for logs and outputs. Locked memory doubles as well, from 392 to 784 bytes for each live vector at 1,536
  dimensions, and `vector_codes_space` must have room for it, or its alert is raised.
- **Several data directories** multiply the small segments, and several vector indexes multiply everything.

**5 billion vectors** need, on 48 nodes, 312 million vectors, 153 GB of locked memory and 1.1 TB of disk per node (half
on 96 nodes). With segments of 3.9 million there are about 112 per node: 9,000 node reads and 0.13 s of CPU per query
and node, at most about 60 queries per second per rack. Segments of 20 million or more bring that back to the level of
the table, and need a graph compaction that does not hold the graph on heap ("Later, when a measurement asks for it",
below).

#### Runtime: JDK 22

**JDK 22 is the runtime that the vector indexes are designed and measured for.** All recall, rate and latency figures of
the gates come from it. With it jvector uses its native kernels where its library loads (Linux on x86-64 and ARM), else
the vector instructions of the JVM. The server options for JDK 22 already have the two flags that this needs, the module
`jdk.incubator.vector` and the access to native code. The sources stay at the level of Java 11: what needs a newer JDK
is in the classes that jvector ships for it.

| JDK | Vectors |
| :--- | :--- |
| 22 | as designed and measured |
| 21 | the same format and the same rules, with the vector instructions of the JVM and without the native kernels. Not the measured configuration |
| 17, 11 | the same format and the same rules, with the scalar code of jvector: the construction of a graph took 3.7 times the CPU in one comparison. The node logs a warning when it opens a vector index |

#### Memory: heap, native and mapped

With a 31 GB heap and vectors of 1,536 dimensions. "Mapped" is a file, whose pages the operating system can drop unless
they are locked. The codes, ids, tokens, keys and lists of shared nodes of the segments are already outside the heap.

**What can leave the heap**, by what the public classes of jvector 4.1.0-rc.2 allow. This was read in the code of the
version shipped; nothing of it has been run but where the table says so:

| Structure | Where now | Bytes per vector | Can it leave the heap? | Decision |
| :--- | :--- | :--- | :--- | :--- |
| Codes of segments | mapped, locked | 384 | it did: scored from a small copy (run in prototype 7.12) | done |
| Stored vectors, graph records | file, read into direct buffers | 2,048 | it did | done |
| Ids, tokens, keys, lists of shared nodes | mapped; ids and lists locked | 50 | it did | done |
| Vectors of the recent graph | heap | 6,144 | not built. On JDK 22 jvector has an experimental interface that scores a vector at an address. It needs native memory with an owner, a limit and its own errors, and has not been run here | later, by the table below |
| Stored vectors of the recent graph | new, direct buffers | 1,568 | yes: the index scores them itself | **now**, with row 11.3b of the [plan](IMPLEMENTATION-PLAN.md) |
| Codes of a graph under construction | heap, in pieces of at most 1 MB | 384 | only with a score function of the index for the construction, as jvector's takes its own heap object. Its speed is not known | later |
| Graph under construction, and that of the recent vectors | heap | 387 measured, 25 more for the maps of the groups | no: neighbours are Java objects behind a class that jvector does not publish. It needs a change in jvector | later |
| Live set, node bits | heap | 1 bit each | yes | no: too small |
| Id, key and place of each recent vector, its hash | heap | about 200 | yes, with a table of our own | no: bounded by the recent graph |
| Codebooks | heap | 2 MB each | no: jvector keeps its own | no: a few MB |
| Score tables and candidates of a search | heap | 0.5 MB per search | no | no |

JDK 22 by itself moves nothing: also there the vectors and codes that jvector creates are arrays on the heap. So each
move is a change of the index, with its own risk: memory that is read after it was freed stops the process, where an
array cannot.

**Rules for native memory, from the start:**

- **One owner and a count.** A buffer or a mapping belongs to a segment, a recent graph or a search. It is freed when
  the last view or search that holds it is released, as the files of the segments are, never by a timeout.
- **Never from a mapped file.** A vector is scored in place only from memory that cannot fail a read. When a page of a
  mapped file cannot be read, the operating system stops a process that reads it from native code; so a bad disk would
  stop the node, where it must fail one store.
- **No limit of its own.** What is outside the heap now follows other limits: the stored vectors of the recent graphs,
  one for each node, since its copies have the same bytes and use it, take at most a quarter of `vector_recent_space`
  more, 0.25 GB for 157,000 vectors, and the records that searches keep 20 to 72 MB with 64 search threads. So there is
  no setting. The metric `VectorNativeBytes` counts both; `VectorCodesUnlockedBytes` stays. The first large structure
  that leaves the heap brings a limit with it.

**Later, when a measurement asks for it.** Row 11.13 measures the heap in use and the pauses of the garbage collector
while a full segment is built and while the recent graph is full, on JDK 22:

| Measured | Then |
| :--- | :--- |
| The full recent graph makes pauses over 200 ms more frequent, or its heap makes the freezes too small | first a lower `vector_recent_space`, for the pauses. Then its vectors in native memory, by jvector's interface for vectors in place, on JDK 22 only: 0.5 KB of heap is left for each. Scores must be equal, and an insertion and a search not slower; a limit, and insertions that wait for it, come with this step |
| A compaction of a full segment makes pauses over 200 ms more frequent, or keeps the heap above 85% | first a lower `vector_compaction_space`. Then the codes of the construction outside the heap: with the same budget a segment could hold 7.6 million vectors |
| Segments of 20 million or more are needed, as for 5 billion vectors | the neighbours outside the heap too: a change in jvector, or its compactor with budgets that can be set, and a format that gives it what it needs |

#### Heap

Everything the vector stores keep on heap, with a 31 GB heap and vectors of 1,536 dimensions:

| On heap | Bounded by | Size |
| :--- | :--- | :--- |
| Recent graphs, including a frozen one until its segment has replaced it **and** the last view with it is released: raw vectors and graph nodes, id, key, live bit and the map from id to position of each vector, 6.6 KB per vector; the map from hash to node. A vector that shares a node takes its id, token, key, bit and places in the maps and the list: about 0.2 KB (calculated) | `vector_recent_space`, 1/32 of the heap, all stores of all vector indexes | 1 GB: 157,000 vectors |
| The copy of a graph at the end of a freeze that leaves vectors out | one freeze at a time for each store; not counted in `vector_recent_space` | 40 to 125 MB, by the dimension (calculated) |
| Insert queues: a log position per vector, 32 bytes | `vector_insert_queue` per store; counted in `vector_recent_space` | 160 KB per store |
| Bulk path | nothing per queued vector: the log is a file | |
| Graph construction for compaction and bulk segments: graph, codes and id order of the output | `vector_compaction_space`, 1/8 of the heap; a task that does not fit waits | 3.9 GB: 2.9 GB for one full segment, and the reserve for small ones. Used only while they run |
| Training of a codebook: the sample as `float` vectors, counted twice | `vector_compaction_space`; the sample is reduced when it would take more than half of it | 0.8 GB for 64,000 vectors, during the training |
| Live set | 1 bit per stored vector, that is live vectors / (1 − dead fraction), twice that during a liveness pass, a copy for the inputs of a running compaction, and the changed pages of older versions that a search or a kept view still uses. No budget: it is counted with the live-document bitsets of Lucene ([section 6.7](04-WRITE-PATH.md)), in their metric and in the startup check | 20 MB for 125 million live vectors with 20% dead, 40 MB during a pass |
| Node bits | the pages that differ from those of the live set, only in segments with shared nodes; counted with the live set | at most as much as the live set |
| Ids set aside | 1 million per store | at most 16 MB per store |
| Ids replaced since the last commit of their shard, 16 bytes each | 1/64 of `vector_recent_space`, for the node; beyond it the longest list becomes a held range (durability rule 2) | at most 16 MB: 1 million ids |
| Ids that wait for a refresh, and those that they replace | the maps of the recently written keys, in `version_map_space` ([section 6.3](04-WRITE-PATH.md)) | |
| Codebooks | one per version (`memory`), one per open segment (`disk`), 2 MB each with PQ | a few MB; 98 MB for 49 segments |
| Filters: runs of ids, lists of ordinals, bitmaps of 1 bit per stored vector; the runs of a liveness pass | `vector_filter_space`, 1/64 of the heap, node-wide | 0.5 GB: 25 bitmaps over a whole node of 125 million vectors, or 13 while they are built |
| Per search: score tables per codebook, buffers, candidates | the queries admitted | about 0.5 MB per query |
| Searchers: one per search thread, similarity function and graph kind, moved between graphs with `setView` | jvector keeps the capacity of its largest search; a pooled searcher whose `ramBytesUsed()` passes 1 MiB is dropped after the search | at most 1 MiB per thread |

The records that a search keeps for the second scores are in direct memory: with 64 search threads 20 MB, 72 MB with
`traversal_codes: disk`, more for beams above 64.

**The sum is high.** With these budgets and Cassandra's memtables 66% of a 31 GB heap is given away; with the state of
the readers at its limit and Cassandra's requests in flight 89%. [Section 20](09-OPERATIONS.md) has the table, the check
at startup, and what to lower first.

#### What is measured, and the targets

Measured on one node, then on a cluster before a figure of this section is published, and all before the formats are
frozen. A target that is missed is a decision to take, not a detail:

| Measure | Target |
| :--- | :--- |
| Recall@10 and recall@100 at the default settings, 768, 1,536 and 3,072 dimensions, cosine and dot product on unit-length vectors, both modes of `traversal_codes`, with and without `source_model`, after one and after four rebuilds from stored vectors, each with a new codebook, at 2 million vectors in a segment, at the size of a full one by default, 3.9 to 6.1 million, and at 8 million or more with `vector_compaction_space` at 1/4. **The reference is a graph of the same vectors whose codes, codebook and groups were made from the full vectors.** Both the answer of the replica and the rows of the coordinator | at least 0.95 for the rows, and after one and after four rebuilds at most 0.005 below the reference. More stops the freeze |
| The same, `dot_product` on vectors that are not unit length, negative similarities included | no target: the measured recall is published |
| The same with data loaded in the order of its topics, so that results concentrate in one segment | at least 0.95 |
| Recall@10 under filters of 0.1, 1, 5, 20 and 50%, independent of the query and opposed to it | at least 0.90; for a filter opposed to the query, on a node where the matches to scan fit `vector_stopped_scan_codes`, else the client has the warning |
| Recall@10 with 1% of the rows sharing one vector, and with 1% of almost equal ones (cosine 0.9987 and more), **loaded first**; queries near them and far from them; the group live, rejected, and rejected but for one row. With and without shared nodes by code | ordinary queries at least 0.95, those near the group at least 0.90. The one live row always found among copies; among almost equal vectors that keep nodes of their own no target yet: set by row 11.13a of the plan |
| Recall@10 with the 1,000 vectors nearest to the query rejected, none of them copies, at a beam of 128 (`"rerank_factor": 2`) | 0.90. Prototype 7.12 had 0.94 on 100,000 vectors. **At the default beam of 64 it had 0.88**, so this target needs `"rerank_factor": 2` in the query |
| The nearest rows inside a group of almost equal live vectors, in one node and in many | no target: published, with the similarity of the rows returned beside that of the nearest ones. Prototype 7.12 had 0.4 to 0.6 with a node for each: codes and walk cannot tell them apart |
| All the rows above with the recent graph as it is searched, before `cleanup()` of jvector has run | the same |
| Pages and bytes read, CPU and time per query, on data 10 times larger than memory, 1, 16 and 64 threads, both modes | within 1.5 times the cost model |
| Latency at `LIMIT 10` on 125 million vectors per node, without a filter, at **half of the maximum rate**: about 65 queries per second per rack on 24 nodes | 99th percentile under 100 ms |
| The maximum rate, and the latency of filtered queries at 0.1, 1, 5, 20 and 50% | no target: published as measured. A filter that keeps 5% costs about 1.2 s of CPU per node and may not meet the target above |
| A day of inserts, compaction and searches together; a day of changed vectors, spread evenly; a day of deletes; all with `vector_compaction_dead_percent` 20 | the three sustained rates above, measured on a server, with a stable number of segments |
| Versions of the live set, node bits and lookups of a refresh, with 1,000 changed vectors per second and 64 searches at a time, also with many lists touched by each refresh | no target: compared with the figures above, those of a simulation |
| Number of small segments after a build beside live writes, and while a full segment is built, about 25 minutes | about 6, as in the cost model |
| Heap in use and pauses of the garbage collector, with the recent graph full and during the compaction of a full segment, on JDK 22 | no pause over 500 ms, and no more often over 200 ms than without vectors. Beyond, "Later, when a measurement asks for it", above |
| Bytes written by freezes and merges for each byte of vector written; time of a merge for each size; CPU of the exact similarity for `$binary` and for numbers | no target: published |
| Heap of the live set and of a filter after many updates of few rows, mixed with inserts of rows that never change: ids allocated 100 times the live vectors | 1 bit per stored vector, whatever number of ids was allocated |
| Heap of every row of the table above, searchers included | inside its budget |

**These are targets to test, not promises.** The recall figures of prototype 7.12 come from one model and 100,000
vectors, in the page cache of a laptop. Before the formats are frozen they are measured again with **2 million real
vectors in a segment, the size of a full one by default, and 8 million in one run with `vector_compaction_space` at
1/4**, on more than one model, and with almost equal vectors that come from a model and not from a program. If grouping
by code does not hold there, its fallback is grouping by bytes only ("One graph node for vectors that are the same",
above).

**Reuse.** SAI's vector code that does not depend on sstables or row ids can be shared: vector value storage,
compression and source-model policies, memory estimation, validation.

**Tests** that this section requires, besides the crash table: a relocation with writes during the copy and an
unfinished fold; a segment lost at runtime, one with a bad code file, and one with a few damaged stored vectors, which
are added again from the rows; the bytes of a stored vector the same after a freeze, a bulk segment, four compactions
and a relocation; ids cleared while a freeze, a compaction, a bulk conversion or the startup pass runs; ids after
`disable` and `enable` in one process; a tombstone and an invalid document over a row that predates the index, before
and after a fold; negative similarities; a search stopped by its limit, whose segment is then scanned, and one stopped
by the deadline, with the note although it has K entries and with no read after the stop; the same with
`traversal_codes: disk`; and these:

- **A bit set during a compaction.** Key K, with vector id X, is committed, deleted, and written again with the same
  vector under a new id; a refresh clears X. The shard fails before it commits, a compaction of the segment of X starts,
  and the shard is reopened at the commit that names X. K is found after the compaction, whether it is published before
  or after the liveness pass. The same with a shard relocated back to a directory that still holds its dead copies.
- **One view.** After each of many random writes, deletes, refreshes, failed refreshes, freezes, compactions, cleanups
  and splits, the bits of a view are exactly those that the rule of the live bits gives for its documents, and **its
  live nodes are exactly those with a live vector**. Many of the vectors are equal or almost equal. The three filter
  strategies find the same documents while writes and refreshes run, with an exact search in place of the graph.
- **Each way to a bit.** A key written three times between two refreshes; a write between two others that the new reader
  shows; a failed refresh, then one that does not fail; a document that predates the index and is replaced, or expires;
  the vectors that a build leaves below one freeze, those added again after a loss, and those appended in step 2 of a
  relocation: each is found once its range is reported complete, and no replaced one is.
- **Nodes of new vectors.** A vector shown by a refresh while it is in the insert queue and inserted after it, with no
  later write, is found in every view from then on: with a node of its own, as a copy, after a compaction left it out,
  and after the replay of the log.
- **Stopped searches.** One segment stopped and not scanned, and a `LIMIT` above the share of a replica: the statement
  has all its rows, and the warning. A deleted topic in every segment: the scans stay in their budget, other queries go
  on, no segment is scanned twice for one K, the visits stay in their budget, and every segment has its first 1,000. The
  same statement continued, with new budgets.
- **Shared nodes.** A vector that joins the list of a dead node from the insert queue, without a change of any bit, and
  is found in the next view; two threads that insert the same vector at once; a node whose vectors belong to two shards,
  one of them cleaned up or relocated; a freeze and a compaction that leave out the vector whose ordinal the node had;
  the same vector in two inputs; two different vectors with one hash, and two with one code, which do not share a node;
  `LIMIT` 1,000 with 10,000 equal vectors: the first rows by token and key, also in a continuation, and with a filter
  and a token range that keep few of them; one vector in several segments and in the recent graph, with a `LIMIT` below
  the number of its rows; a node with more expired live vectors than are tested; the insertion that makes a node fails,
  with copies waiting; a node with more almost equal live vectors than one search reads; a segment with one live vector
  in a million of one node, which is built again.
- **Changes of shards and ranges.** A split and a merge right after writes that no refresh has shown: every new vector
  is found, no replaced one, and the other half of a split keeps its live vectors. A cleanup of a range while a bulk log
  is left, then the same range received again: its vectors are found, also after a compaction. A change of the TTL
  alone, of a vector in a bulk log. A vector that no view ever showed is left out after the commit.
- **The bound on the held ids.** Lists that fill the space, also with a failed shard and during a cleanup of 10% of a
  store; ids replaced while the commit that ends a range runs; a split of a shard with a held range; then a crash before
  and after each commit: every row is found, no segment that a commit needs was dropped, and the heap stays in its
  budget.
- **Exact order.** Rows whose exact order differs from the order of their stored vectors, across two replicas; `LIMIT`
  equal vectors and more; the similarity returned is that of the row, for a `$binary` and for numbers.
- **Kept views.** A frozen graph is counted while a continuation keeps it, and a freeze that waits for space gets it;
  after a drop, a `disable`, a truncate or a shutdown no view and no file is left. Many statements that need no
  continuation leave no view behind once they ended; one that finds no place is answered, and continued without a view.
- **Backfill files kept while they are needed.** A merge that starts before the end of the backfill and ends after
  it: no file is deleted before its segment is rewritten, and every row is found after a further liveness pass.
- A pass that finds named an id that is set aside; a freeze during the startup pass; a segment with a damaged header
  of its graph file.

#### What is already built for vectors

The documents, the commits and the engine have been made for vector search from the start:

- `_vord:<n>` and `_vvh:<n>` as single-valued `long` doc values ([sections 4.2, 4.6, 4.7](02-DOCUMENT-MODEL.md)). No
  code writes them yet; the golden files hold all the kinds of documents with the fields, a placeholder that keeps an id
  and a hash included;
- the user data of a shard commit has the list of the vector indexes that the shard maintains, empty until there are
  some, never copied from the commit it opened ([section 9.3](05-BUILDS-LIFECYCLE.md));
- the path of a path index with `dimension` is a **vector path** for `Index.validate` and for the walk: its value is one
  scalar, with only its `_exists` term and the `_trunc` term "cut at p", `$vector` excepted ([sections 4.3 and
  4.5](02-DOCUMENT-MODEL.md));
- `ShardEngine` ([section 3](01-ARCHITECTURE.md)) takes and returns that list with a commit, accepts named `long` doc
  values in a document, copies `_vord:*` and `_vvh:*` unchanged into a placeholder, and can read one doc value of every
  document of a commit in token order, tombstones included. The copy is taken from the document visible at the last
  refresh. For a key written since then the caller gives the values, from its version map
  ([section 6.3](04-WRITE-PATH.md)), unless that write was itself such a copy, which is then repeated. The engine keeps
  no map of its own.

### 14.3 Hybrid

**Designed, not built.** One statement that ranks rows by a text **and** by a vector. Its sort has a **lexical side**,
the BM25 sort of section 14.1 on one path, and a **vector side**, the vector sort of section 14.2 on one path. Each side
gives a list of rows, its **candidates**, and the rows are ordered by their places in the two lists.

```sql
SELECT id, doc, json_index_lexical_rank(doc), json_index_vector_rank(doc),
       json_index_score(doc), json_index_similarity(doc)
  FROM shop.products
 WHERE expr(products_idx, '{
   "filter": {"status": "active"},
   "sort": {"$hybrid": {"title": "light trail shoes", "image.embedding": {"$binary": "PczMzT3MzM0..."}}},
   "candidates": {"title": 50, "image.embedding": 20}
 }') LIMIT 70;
```

#### Syntax

```
hybrid     = "sort" ":" "{" "$hybrid" ":" "{" side "," side "}" "}"
side       = path ":" ( string | vector )            one of each kind, in any order
vector     = "[" number { "," number } "]" | "{" "$binary" ":" string "}"
candidates = "candidates" ":" ( integer | "{" path ":" integer "," path ":" integer "}" )
```

- **A side is written as the sort that it is.** A text on a path with an analyzer is the lexical side, a vector on the
  path of a vector index is the vector side: the members of `$hybrid` have the form of the single sorts of [section
  5.2](03-CQL.md). No path is special: `$lexical` and `$vector`, the paths of the Data API, are written as any other.
- **`candidates`**, a top-level key: how many rows each side gives, one number for both or an object with one number for
  each of the two paths. Default 50 for each, or the limit below when it is lower. From 1 to
  `search_max_hybrid_candidates`, 100 by default ([section 20](09-OPERATIONS.md)), and at most `search_max_limit`, and
  `vector_max_limit` for the vector side: the lowest of the three. More is an error that names the setting that is the
  lowest. They are read on the coordinator: a replica accepts up to 1,000, the most that `search_max_hybrid_candidates`
  can be.
- **`LIMIT`** cuts the fused list. With a `LIMIT` equal to the sum of the candidates, 100 by default, the client gets
  **the whole union** of the two lists, each row once, with its document. With the default of the setting the largest
  union has 200 rows.
- The `filter` holds for both sides, and is applied inside each search, before its candidates are counted. `refresh` and
  `strict` work as in the single sorts, and `rerank_factor` acts on the vector side.

| `sort` and `candidates` | Meaning |
| :--- | :--- |
| `{"sort": {"$hybrid": {"$lexical": "trail shoes", "$vector": [0.12, ...]}}}` | 50 candidates for each side |
| `{"sort": {"$hybrid": {"title": "trail shoes", "image.embedding": {"$binary": ".."}}}, "candidates": 30}` | 30 for each side |
| `{"sort": {"$hybrid": {"body": "trail", "$vector": [..]}}, "candidates": {"body": 100, "$vector": 20}}` | 100 texts, 20 vectors |

#### Order of the rows

- **The rank** of a row on a side is its place in the list of that side, from 1, among the rows that were read and
  match. A row that is not in a list has no rank there. **Only a row that the search of a side gave is in the list of
  that side.** A row that the other side brought does not enter it, whatever its similarity. **Rows, not vectors, are
  counted**: many rows with one vector, which share a graph node, each take a place, and can fill the vector list. Their
  similarities are equal, so their ranks follow token and key. Among more almost equal rows than a search reads, those
  of the list are an approximate choice.
- **The fused value** is the sum of `1 / (60 + rank)` over the sides where the row has a rank (reciprocal rank fusion).
  A row that is first in both lists has 2/61. The rows come in descending order of this value.
- **Ties**: the better vector rank first, a row without one last, then the better lexical rank. Two rows never share a
  rank on a side, so the order is total.
- **Why ranks and not scores.** A BM25 score has no upper bound and an exact similarity has a scale of its own, so a sum
  of the two moves with every row that joins the list. Ranks do not.
- **Why on the coordinator.** Each replica holds other rows, so a first place on one replica says nothing about one on
  another. The lists are merged over the replicas first, and ranked then.

On data at rest the same replicas give the same lists and the same ranks. Another choice of replicas can swap close BM25
scores (section 14.1), and a graph search is approximate.

#### Ranks and scores of a row

| Function | Type | Value in a hybrid sort |
| :--- | :--- | :--- |
| `json_index_lexical_rank(doc)`, `json_index_vector_rank(doc)` | `int` | the rank on that side, null when the row is not in its list. An error without `$hybrid` |
| `json_index_score(doc)` | `float` | the BM25 score, null when the row is not in the lexical list: it cannot be computed from the row |
| `json_index_similarity(doc)` | `float` | the similarity with the vector of the query, computed from the row: also for a row that only its text brought, null when the row has no vector |

The rank, not the similarity, tells whether a row is among the vector candidates. There is no function for the fused
value: it is the sum above over the two ranks.

**What must change in shared code** (C46, [section 13](10-PROJECT.md)). A row can carry one score today: there is one
synthetic column, `ColumnMetadata.SYNTHETIC_SCORE_ID`, whatever the function. Each of the four functions gets a
synthetic column with a name of its own, and `Index.scoresRows` tells which of them an expression has values for. The
coordinator adds these columns to the rows, as today, so no message between nodes changes.

#### Refusals and errors

A refused statement is an `InvalidRequestException` whose message starts with `The expression of the JSON index `, as in
[section 5.2](03-CQL.md). Refused are:

| Case | What the message says |
| :--- | :--- |
| `$hybrid` beside another key of the sort | it is the only key of a sort |
| a `$hybrid` whose value is not an object | `$hybrid` needs an object with one text and one vector |
| the two sides on one path | a key given twice, an error for every object of the expression ([section 5.2](03-CQL.md)). So `candidates` can name a side by its path |
| one side only, more than two, two texts or two vectors, a value that is neither, such as `1` | `$hybrid` needs one text and one vector |
| `$search` as a side, until it is built | `$search` is not supported |
| a text on a path without an analyzer; a vector on a path without a vector index | as in the single sort |
| a text with more than `search_max_sort_words` tokens; a vector of another length, or with a value that a stored vector cannot have | as in the single sort |
| `candidates` without `$hybrid`; not an integer, or out of its range; an object that does not name exactly the two paths | the position in the JSON, and the range with the setting |
| `after`, `skip`, `route` | not accepted with `$hybrid`, which has one page |
| `degraded`, `max_count`, `aggs` | not accepted with a sort |
| no `LIMIT` | `has a sort: it needs a LIMIT` |
| a `LIMIT` above the sum of the candidates | `has a sort: the LIMIT is more than the candidates of both sides (<n>)` |
| a paging state | `has a sort: ` and that it has one page |
| a restriction on the partition key, in CQL or by `_id` ([section 5.4](03-CQL.md)) | as for a BM25 sort: the score cannot be computed from a row |

Everything else that a sort does not combine with (`ORDER BY`, aggregates, restrictions on other columns, `DISTINCT`)
and its consistency levels are those of [sections 5.2](03-CQL.md) and [10.5](06-READ-PATH.md).

**When one side cannot answer, the statement fails**, with the reason of that side: its index is being built and no
replica has the range for both, it is overloaded, a request got no answer in time, or a search was stopped by the
deadline. An order made of one side would look right and be wrong.

**When a side answers in part**, its list ends short and the statement gives the warning of that side: a replica was
stopped by `vector_max_visits` or `vector_request_visits` without a scan after it, or by too many expired documents,
**and gave fewer entries than it was asked for**, or the largest request was not enough. A replica with the note "search
stopped" that gave them all is continued, as for a vector sort (section 14.2), and the statement has the warning. The
rows found keep their ranks.

**A side that answered and found nothing** is neither. A text of stop words only, or of words that no document has,
gives an empty lexical list without a warning, and every row then has a null lexical rank. The vector side is searched
all the same.

The client warnings are those of each side ([section 5.2](03-CQL.md)). Rows of the union that do not fit in memory
(below) make the query too expensive, `The query of the JSON index <name> is too expensive: `, with `search_merge_space`
and the advice to lower `candidates`.

#### On the replica

One request asks for both sides, so one replica serves both for a range, and both see the same documents.

1. **Admission of both sides before any work**: the estimated cost of the vector side (section 14.2), then a slot for
   the lexical side ([section 10.4](06-READ-PATH.md)). When either is refused the replica answers `INDEX_OVERLOADED`,
   and the coordinator uses another one.
2. **One set of views for both sides** ("The view of a data directory", section 14.2). A document that was written,
   replaced, deleted or has expired is seen by both sides or by neither.
3. **The two searches** run at the same time, each on its own threads: the best entries by BM25 as in section 14.1, the
   vector search as in section 14.2. The last task to end sends the answer. When the deadline stops the vector search,
   the answer is a failure and not the note "search stopped", since the statement fails. The filter is evaluated once
   for each side.
4. **Entries superseded since the last refresh** are read again once for both sides, under one `max_recheck_rows`.
5. **Ranges.** One that either of the two indexes does not have is reported as excluded for the statement, and goes to a
   replica that has both.

Step 2 has two exceptions:

- a **placeholder** ([section 6.5](04-WRITE-PATH.md)) has no text but keeps its vector, so without a filter it can be in
  the vector list only. With a filter it is in neither list. The warning of the lexical side counts it;
- in a range reported incomplete, when the statement accepts those, a document can name a vector that the store does not
  have (section 14.2): it can be in the lexical list only.

#### On the coordinator

- **Two merges over one request.** The rules of [section 10.4](06-READ-PATH.md) hold for each side, as for a single sort
  with a `LIMIT` of its candidates: the share of each replica, the margin, the frontier, the check of the rows. The loop
  that applies them must change: today it serves one list, and asks and reads by itself. It is driven for two lists, so
  that one request asks for what both need and one read serves both.
- **The view of the first answer.** The first request to a replica carries both sides. Later ones carry the side that
  needs more, and name that view. When it is gone, both sides start again on this replica, **once in a statement**, and
  the keys used already are passed over. The same holds when the first answer named no view, for lack of a place. If the
  new view goes too, the later requests to this replica name none. In both cases the entries of the two sides can come
  from views that differ by some refreshes: the check of the rows drops what is stale, and a document written in between
  can be in one list only.
- **One choice of replicas** for both sides, one replica of each range by default. A replica that is replaced is
  replaced for both. With `sort_searches_quorum` each side merges the entries of several replicas by key, as today, and
  the ranks are given afterwards.
- **A row is read once**, and the windows of the two sides are read together. Each side has a verdict of its own on it:
  a row that fails the filter leaves both lists, one that lost the last word of the text leaves the lexical list, one
  that lost its vector leaves the vector list. The lexical list keeps the score of the entry; the vector list has the
  exact similarity, computed from the row.
- **The ranks are given when both lists are complete**: each has its candidates, or no replica has more or may be asked
  for more. A row that is dropped moves all those after it, so nothing can be sent earlier. **Up to the sum of the
  candidates in rows is read, whatever the `LIMIT`**, the extra rows of the vector side, and those that no longer match:
  110 by default in most cases, at most 120.
- **The vector side reads its extra rows too** (section 14.2): 60 rows for 50 candidates. They are put in the order of
  their exact similarity, and only the first 50 enter the list and get a rank. By the stop rule a union has at most the
  candidates of both sides + 2 × the extra rows. The others are in the answer only when the text brought them.
- **Memory.** The entries of both sides and the rows of the union are held within one `search_merge_space`, 64 MiB by
  default: 240 rows, the most that two sides of 100 read at the default settings, fit up to 279 KB each on average, and
  the 300 of 50% extra rows up to 223 KB (calculated). A row in both lists counts once. Unlike the rows of a vector
  sort, all of them count, since a low `LIMIT` returns few of those that were read.
- **Time and admission.** One deadline, the range timeout, for both sides and the reads, and one place in
  `search_max_statements`.

**Cost.** Both searches run in full, as in two statements. One statement saves the second read of the rows that are in
both lists, a round trip of the client and a thread of the coordinator, and it is what makes the two sides see the same
documents. Which side is slower on a dense node is not measured: a BM25 search over 100 million documents may take
longer than the vector search.

#### Left to the client, and left out

The index gives the union, the ranks and the scores. It never calls a model, makes a vector from a text, chooses a
passage of a document, or cuts the union by itself. The statement can select a part of each document with
`json_project` ([section 5.2](03-CQL.md)). An external reranker, as in `findAndRerank` of the Data API
([section 15.1](03-CQL.md)), takes the union.

Left out:

- weights for the sides, and another constant than 60;
- several lexical paths. The key `$search` can take the place of the lexical side once it is built (section 14.1);
- ranking over several vector indexes: the vector side names one path;
- paging: there is one page, whatever its size.
