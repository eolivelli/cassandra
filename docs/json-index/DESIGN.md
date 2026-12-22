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

# JSON index: design overview (draft 8)

Status: **design under review, nothing implemented**. Draft 8, written against the
goal of **billions of documents in one table**. Every number in the design is an estimate until the measurements
of [section 6.7](04-WRITE-PATH.md) exist, except where it says "measured": those come from the reviewers' test
programs on Lucene 9.8.

This document introduces the design and connects its parts. The details are in ten documents; section numbers are
shared by all of them.

## Documents

| Document | Sections | Read it for |
| :--- | :--- | :--- |
| this overview | 1 | goals, the design in one page, how the parts depend on each other |
| [01-ARCHITECTURE.md](01-ARCHITECTURE.md) | 2 Table restrictions, 3 Architecture, 3.1 Shards, 3.2 Contract and guarantees | what the index is made of, and **what a query can miss** |
| [02-DOCUMENT-MODEL.md](02-DOCUMENT-MODEL.md) | 4 Lucene document model | how a JSON value becomes Lucene fields; numbers; limits |
| [03-CQL.md](03-CQL.md) | 5 CQL surface, 15 Data API coverage | `CREATE INDEX`, the `expr` query language, operators, `_id`, analyzers |
| [04-WRITE-PATH.md](04-WRITE-PATH.md) | 6 Write path, 7 TTL and tombstones, 8 Index compaction | queues, refresh entries, durability, failures, cost, purge, `nodetool json_index` |
| [05-BUILDS-LIFECYCLE.md](05-BUILDS-LIFECYCLE.md) | 9 Build, rebuild, streaming, 12 Lifecycle | builds, repair and bootstrap, the journal, generations, truncate, snapshots |
| [06-READ-PATH.md](06-READ-PATH.md) | 10 Read path, 11 Counts and aggregations | range reads, the search verb, routing, consistency levels, index status |
| [07-SEARCH.md](07-SEARCH.md) | 14 Lexical and vector search | BM25, vector stores with jvector, their cost model |
| [08-SCALABILITY.md](08-SCALABILITY.md) | 18 Scalability | reference deployments, adding nodes, larger machines |
| [09-OPERATIONS.md](09-OPERATIONS.md) | 19 Format versions and upgrades, 20 Settings, 21 Operations | upgrades, every setting and default, operator rules |
| [10-PROJECT.md](10-PROJECT.md) | 13 Changes outside the index, 16 Phases, 17 Decisions | what the fork must change, the delivery plan, every decision taken |

Beside the design: [COMPARISON-SUPER-SHREDDING.md](COMPARISON-SUPER-SHREDDING.md) compares it with the Data API's
shredded schema.

**Where to start.** For the query language: 03, then 02. For correctness and consistency: 3.2 in 01, then 04 and
06. For running it: 08, 09. For the work to do in Cassandra: 10.

## 1. Goals

A new secondary index implementation, independent of SAI, that indexes one JSON `text` column of a table.

- The index is **node-local and table-level**: not attached to sstables.
- Filters, sort on several JSON paths, arrays, nested objects and every JSON type, with the semantics of the
  [Data API](https://github.com/stargate/data-api).
- Additional indexes on the same column bind a custom analyzer to JSON paths.
- Tombstones and TTLs are first-class in the index: it does not depend on Cassandra compaction to stay correct.
- Its own compaction makes the index more efficient and drops obsolete entries.
- Works with streaming, repair, hints, LWT, drop, truncate, rebuild, several consistency levels and datacenters.
- Efficient Cassandra paging.
- Vector search (jvector), the remaining Data API capabilities, OpenSearch-style aggregations.
- **Scale: billions of documents per table**, hundreds of millions to a few billion per node ([section 18](08-SCALABILITY.md)).

Priorities: query efficiency first. Disk space is not a concern. The write path may be slower, but well under one
order of magnitude; the expensive work belongs to background indexing, flush and merges.

Non-goals: clustering columns, static columns, counters, indexing other columns, replacing SAI, CNDB.

## What it looks like

The syntax is defined in [03-CQL.md](03-CQL.md); vector and lexical search in [07-SEARCH.md](07-SEARCH.md),
counts and aggregations in [06-READ-PATH.md](06-READ-PATH.md).

**A table and its indexes.** One row per partition, one JSON `text` column. The first index is the document
index; the others bind an analyzer or a vector index to paths of the same column.

```sql
CREATE TABLE shop.products (id uuid PRIMARY KEY, doc text);

-- the document index: every path is filterable; sort and aggregations on the declared paths
CREATE CUSTOM INDEX products_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'sort_paths': 'price, name, createdAt', 'dedicated_paths': 'status, brand' };

-- an analyzer on one path
CREATE CUSTOM INDEX products_title_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'title', 'index_analyzer': 'standard' };

-- one analyzer on several paths: the "text" of every element of "reviews", and every member of "labels"
CREATE CUSTOM INDEX products_text_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'reviews.*.text, labels.*', 'index_analyzer': 'english' };

-- vector indexes, as many as needed, each on its own path
CREATE CUSTOM INDEX products_vector_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$vector', 'dimension': '1536', 'similarity_function': 'cosine' };
CREATE CUSTOM INDEX products_image_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'image.embedding', 'dimension': '512', 'similarity_function': 'dot_product' };
```

**Writes** are ordinary CQL, with LWT, TTL and deletes as usual:

```sql
INSERT INTO shop.products (id, doc) VALUES (5b6962dd-3f90-4c93-8f61-eabfa4a803e2, '{
  "title": "Trail running shoes", "brand": "acme", "status": "active", "price": 89.90,
  "tags": ["shoes", "outdoor"], "address": {"city": "Rome"},
  "reviews": [{"stars": 5, "text": "Light and comfortable"}],
  "createdAt": {"$date": 1766400000000}, "$vector": [0.12, 0.07, ...] }') USING TTL 2592000;
```

**Filters**: Data API operators, on any path, nested members and array elements included.

```sql
-- equality on a nested path and a range, combined (implicit $and)
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"address.city": "Rome", "price": {"$gte": 50, "$lt": 100}}}');

-- arrays: contains a value, contains all, by size, by position; existence; boolean operators
SELECT * FROM shop.products WHERE expr(products_idx, '{"filter": {
  "tags": "outdoor",
  "$or": [ {"tags": {"$all": ["shoes", "trail"]}}, {"reviews": {"$size": 0}}, {"reviews.0.stars": 5} ],
  "discount": {"$exists": false},
  "status": {"$nin": ["retired", "draft"]} }}');

-- by key: a point read, the index is not involved
SELECT * FROM shop.products WHERE expr(products_idx, '{"filter": {"_id": "5b6962dd-3f90-4c93-8f61-eabfa4a803e2"}}');

-- read your own write
SELECT * FROM shop.products WHERE expr(products_idx, '{"filter": {"brand": "acme"}, "refresh": "wait_for"}');
```

**Sort and paging**: on several declared paths, with an explicit cursor taken from the last row of a page.

```sql
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"status": "active"}, "sort": {"price": -1, "name": 1}}') LIMIT 20;

-- next page: [sort values of the last row, its token, its key]
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"status": "active"}, "sort": {"price": -1, "name": 1},
                            "after": [89.9, "Trail running shoes", -4069959284402364209,
                                      "5b6962dd-3f90-4c93-8f61-eabfa4a803e2"]}') LIMIT 20;
```

**Full text.** `$match` filters on an analyzed path: every term must be present, no ranking.

```sql
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"title": {"$match": "running shoes"}, "brand": "acme"}}');
```

**BM25 ranking.** A sort whose value is a string ranks by BM25 on an analyzed path: the reserved `$lexical`
field, as in the Data API, or any path that has an analyzer. It combines with filters.

```sql
CREATE CUSTOM INDEX products_lexical_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$lexical', 'index_analyzer': 'standard' };

-- the 10 best matches for the text
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"sort": {"$lexical": "light trail shoes"}}') LIMIT 10;

-- BM25 on another analyzed path, among the rows that pass a filter
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"status": "active", "price": {"$lt": 100}},
                            "sort": {"title": "waterproof running"}}') LIMIT 10;
```

**Vector search, on several vector indexes.** The table above has two: text embeddings in `$vector` (1,536
dimensions, cosine) and image embeddings in `image.embedding` (512 dimensions, dot product). The path of the sort
chooses the index; a query has one vector sort and can carry a filter.

```sql
-- nearest by text embedding, among one brand
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"brand": "acme"}, "sort": {"$vector": [0.11, 0.09, ...]}}') LIMIT 10;

-- nearest by image embedding; the vector in binary form
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"sort": {"image.embedding": {"$binary": "PczMzT3MzM0..."}}}') LIMIT 10;

-- a third vector index can be added later, without rebuilding the others
CREATE CUSTOM INDEX products_summary_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'summary.embedding', 'dimension': '768', 'similarity_function': 'cosine' };
```

**Counts and aggregations.** `count(*)` is checked on the rows and bounded; the index-only functions are
approximate and unbounded. The body of `aggs` follows OpenSearch; its exact grammar is not fixed yet.

```sql
SELECT count(*) FROM shop.products WHERE expr(products_idx, '{"filter": {"status": "draft"}}');

SELECT json_index_count(doc) FROM shop.products WHERE expr(products_idx, '{"filter": {"status": "active"}}');

SELECT json_index_aggs(doc) FROM shop.products WHERE expr(products_idx, '{
  "filter": {"status": "active"},
  "aggs": { "by_name":  {"terms": {"field": "name", "size": 10}},
            "prices":   {"stats": {"field": "price"}},
            "p95":      {"percentiles": {"field": "price", "percents": [95]}} }}');
```

Queries run at any consistency level and can be restricted with `token()`; what each kind of query guarantees is
in [section 3.2](01-ARCHITECTURE.md). A native CQL syntax for paths (instead of `expr`) is the last phase.

## The design in one page

**What it is.** A table with one row per partition has one JSON `text` column. On each node the table has one
index, cut into **shards**: one Lucene index per slice of the token ring, about 64 GiB each, sorted by token. The
index is not attached to sstables, so sstable compaction does not touch it. Every index query ends by reading
candidate rows from the base table and checking them with an in-memory **matcher**: the base table is
authoritative, and a returned row always satisfies the filter.

**A JSON document becomes one Lucene document** ([02](02-DOCUMENT-MODEL.md)). Each path gets typed fields, as in
the Data API model: no implicit array traversal, positional paths, whole-value hashes for objects and arrays.
Frequent paths have dedicated fields; the others share catch-all fields. Numbers are `long` or `double` with one
canonical, exact order. A document over a limit is rejected when it is written; one that slipped through is marked
per path, so queries treat it as a candidate instead of missing it.

**A write** ([04](04-WRITE-PATH.md)) costs the write thread an enqueue. Indexer threads parse the JSON and update
the shard, deciding between versions with Cassandra's own timestamp rules, so hints, repair and replay can arrive
in any order. A memtable flush waits for its entries and commits the shards, within a bound. When the index
cannot keep up, client writes are pushed back; writes that cannot be refused are applied and leave a **refresh
entry**, a key whose base row the indexer reads later. The same entry repairs the index after a crash. Tombstones
and TTLs are documents of the index, with their own, shorter retention; merges and a purge pass reclaim them.

**Data that arrives without a write** ([05](05-BUILDS-LIFECYCLE.md)): bootstrap, repair, import. Those sstables
are *pending* in the index's **journal** until an incremental build has indexed them. The journal is the one
durable state beside the Lucene commits: shards, confirmed flushes, sstables known. Whole-index rebuilds happen
only when the set of Lucene fields changes (a new analyzer or sort path): a new **generation**, built a rack at a
time while the old one serves.

**A query** ([03](03-CQL.md), [06](06-READ-PATH.md)) is `WHERE expr(idx, '<JSON>')`, with Data API operators. It
takes one of three paths:

| Query | Path | Rows found through |
| :--- | :--- | :--- |
| by partition key or `_id` | point read, no index | the base table |
| unsorted filter | Cassandra range read; replicas search their shards in token order | every replica of the consistency level |
| sort, BM25, vector, count, aggregation | **search verb**: replicas return keys and sort values, the coordinator fetches rows by key | one replica per range |

The last line is the most important limit of the design: those queries read their rows at the requested
consistency level, but find them through one replica. [Section 3.2](01-ARCHITECTURE.md) lists every case in
which a row can be missed. Search-verb queries are routed to one copy of the data on whole nodes: one rack, when
racks equal the replication factor.

**Lexical and vector search** ([07](07-SEARCH.md)) are path indexes on the same column. BM25 is Lucene's. Vectors
are not in Lucene: jvector graphs live in vector stores beside the shards, with FusedPQ and NVQ so that searches
read from disk with a bounded heap.

**What bounds it** ([08](08-SCALABILITY.md)). Writes, point reads and index size scale with nodes. A ring-wide
query is a scatter-gather: adding nodes shortens queries whose work is proportional to data and does nothing for
those with a fixed cost per node. A node should hold what keeps its keys in memory, about 100 bytes of page
cache per document.

**Running it** ([09](09-OPERATIONS.md)). The index has its own Lucene, behind an engine interface; the on-disk
format changes only by an operator command, after an upgrade is confirmed. A kill switch stops indexing on a node
without touching the base table.

## How the parts depend on each other

```mermaid
flowchart TD
  M[02 document model<br/>fields, numbers, limits] --> Q[03 query language<br/>operators to Lucene queries]
  M --> W[04 write path<br/>queues, versions, epochs]
  W --> J[05 journal<br/>epochs, sstables, shards]
  J --> B[05 builds, streams,<br/>generations]
  W --> F[04 failures:<br/>refresh entries, placeholders]
  F --> ST[06 index status<br/>per range, per node]
  B --> ST
  Q --> R[06 read path<br/>range read, search verb]
  ST --> R
  R --> G[01 guarantees<br/>section 3.2]
  W --> G
  R --> V[07 BM25 and vector]
  W --> V
  G --> S[08 scalability]
  V --> S
  J --> U[09 formats and upgrades]
```

A few mechanisms carry most of the design; each is defined once and used in several places:

| Mechanism | Defined in | Used by |
| :--- | :--- | :--- |
| The matcher on the base row | 3.2 | every query; it is why a stale index entry is never a wrong row |
| Version rules (last write wins) | 6.2 | writes, builds, streams: any arrival order gives the same document |
| Refresh entry | 6.3 | overload, crash placeholders (6.5), reconcile (9.3), late documents (7), stale sort entries (10.4) |
| Epochs and placeholders | 6.5 | crash recovery; the purge rule (7); snapshots (12) |
| Journal, pending and covered sstables | 9.3 | flush (6.5), streams (9.2), startup, truncate (12), format (19) |
| Ranges "not indexed", reported by the replica | 10.6 | failed shards (6.6), restores (9.3), truncate (12), routing (10.3, 10.4) |
| `_trunc` and `_recheck` candidates | 4.5 | documents over a limit, version ties, sort and aggregation accuracy |
| Search verb and whole-node routing | 10.4 | sorts, counts, aggregations (11), BM25 and vectors (14) |
| Generations and the build record | 9.4 | new analyzers and sort paths; schema-major format changes (19) |

## Open points

- Draft 8 has not been reviewed: refresh entries, per-range status and the vector store manifest are new.
- Nothing is measured on a cluster; the measurement list is in [section 6.7](04-WRITE-PATH.md), the recall and
  latency criteria for vectors in [section 14.2](07-SEARCH.md).
- The fork changes of [section 13](10-PROJECT.md) include three with a high risk for other workloads: grouped
  range reads, the lifecycle transaction hook, and the index status changes.
