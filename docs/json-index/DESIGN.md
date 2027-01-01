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

# JSON index: design overview (draft 13)

Status: **draft 13, implementation of the first milestones in progress**. On the implementation branch an index can be
created behind the setting `json_index.allow_create`. Through CQL it answers filters, sorts on declared paths (on
several nodes and while nodes join or leave), and counts with `json_index_count`; a path index adds a sort path to an
existing index. A node that restarts keeps its index: the journal tells what the shards hold, and only what was lost is
indexed again ([section 9.1](05-BUILDS-LIFECYCLE.md)). It is not usable beyond tests yet: there is no aggregation,
purge, operator command or kill switch. Draft 13 is
draft 12 with what the implementation and its reviews changed so far. The design is written against the goal of
**billions of documents in one table**. Every number in it is an estimate until the measurements of [section
6.7](04-WRITE-PATH.md) exist, except where it says "measured": those come from small test programs on Lucene 9.8 and
jvector, on one machine.

This document introduces the design and connects its parts. The details are in ten documents; section numbers are
shared by all of them.

## Documents

| Document | Sections | Read it for |
| :--- | :--- | :--- |
| this overview | 1 | goals, the design in one page, how the parts depend on each other |
| [01-ARCHITECTURE.md](01-ARCHITECTURE.md) | 2 Table restrictions, 3 Architecture, 3.1 Shards, 3.2 Contract and guarantees, 3.3 Why not attached to sstables | what the index is made of, and **what a query can miss** |
| [02-DOCUMENT-MODEL.md](02-DOCUMENT-MODEL.md) | 4 Lucene document model | how a JSON value becomes Lucene fields; numbers; limits |
| [03-CQL.md](03-CQL.md) | 5 CQL surface, 15 Data API coverage | `CREATE INDEX`, the `expr` query language, operators, `_id`, analyzers |
| [04-WRITE-PATH.md](04-WRITE-PATH.md) | 6 Write path, 7 TTL and tombstones, 8 Index compaction | queues, refresh entries, durability, failures, cost, purge, `nodetool json_index` |
| [05-BUILDS-LIFECYCLE.md](05-BUILDS-LIFECYCLE.md) | 9 Build, rebuild, streaming, 12 Lifecycle | builds, repair and bootstrap, the journal, generations, truncate, snapshots |
| [06-READ-PATH.md](06-READ-PATH.md) | 10 Read path, 11 Counts and aggregations | range reads, the search verb, routing, consistency levels, index status |
| [07-SEARCH.md](07-SEARCH.md) | 14 Lexical and vector search | BM25, vector stores with jvector, their cost model, hybrid search |
| [08-SCALABILITY.md](08-SCALABILITY.md) | 18 Scalability | reference deployments, adding nodes, larger machines |
| [09-OPERATIONS.md](09-OPERATIONS.md) | 19 Format versions and upgrades, 20 Settings, 21 Operations | upgrades, every setting and default, operator rules |
| [10-PROJECT.md](10-PROJECT.md) | 13 Changes outside the index, 16 Phases, 17 Decisions | what the fork must change, the delivery plan, every decision taken |

Beside the design:

- [IMPLEMENTATION-PLAN.md](IMPLEMENTATION-PLAN.md): milestones, tasks and gates;
- [COMPARISON-SAI.md](COMPARISON-SAI.md): the design compared with SAI, and why the index is not attached to
  sstables;
- [COMPARISON-DSE-SEARCH.md](COMPARISON-DSE-SEARCH.md): the query patterns of DSE Search, where each stands in the
  design, and what is still to be designed;
- [COMPARISON-SUPER-SHREDDING.md](COMPARISON-SUPER-SHREDDING.md): the design compared with the Data API's shredded
  schema.

**Where to start.** For the query language: 03, then 02. For correctness and consistency: 3.2 in 01, then 04 and
06. For running it: 08, 09. For the work to do in Cassandra: 10.

## 1. Goals

A new secondary index implementation, independent of SAI, that indexes one JSON `text` column of a table.

- The index is **node-local and table-level**: not attached to sstables. This is fundamental to the design. An index
  attached to sstables is built again by every compaction, although a compaction does not change the content of the
  table; this index indexes a document when it changes, and has a compaction of its own
  ([section 3.3](01-ARCHITECTURE.md)).
- Filters, sort on several JSON paths, arrays, nested objects and every JSON type, with the semantics of the
  [Data API](https://github.com/stargate/data-api).
- Additional indexes on the same column bind a custom analyzer to JSON paths.
- Tombstones and TTLs are first-class in the index: it does not depend on Cassandra compaction to stay correct.
- Its own compaction makes the index more efficient and drops obsolete entries.
- Works with streaming, repair, hints, LWT, drop, truncate, rebuild, several consistency levels and datacenters.
- Efficient Cassandra paging.
- Vector search (jvector), the remaining Data API capabilities, OpenSearch-style aggregations.
- **Scale: billions of documents per table.** Recommended density: up to **1 billion documents per node** with every
  query shape; more is allowed, for point-like filters only ([section 18.1](08-SCALABILITY.md)). Vector search: about 1
  billion vectors on tens of nodes in the first version ([section 14.2](07-SEARCH.md)).

Priorities: query efficiency first. Disk space is not a concern. The write path may be slower, but well under one
order of magnitude: the proposed goal is at least one fifth of the write throughput of the same table without the
index, for a document of 1 KB and 20 paths ([section 6.7](04-WRITE-PATH.md)). The expensive work belongs to background
indexing, flush and merges.

Non-goals: clustering columns, static columns, counters, indexing other columns, replacing SAI, CNDB.

## What it looks like

The syntax is defined in [03-CQL.md](03-CQL.md); vector and lexical search in [07-SEARCH.md](07-SEARCH.md), counts and
aggregations in [06-READ-PATH.md](06-READ-PATH.md). The examples show the complete design, which the release that
introduces the index has: phases 1 and 2 build the document index, with its `sort_paths`, and filters; the later phases
build the rest ([section 16](10-PROJECT.md)).

**A table and its indexes.** One row per partition, one JSON `text` column. The first index is the document
index; the others bind an analyzer, a wildcard index or a vector index to paths of the same column.

```sql
CREATE TABLE shop.products (id uuid PRIMARY KEY, doc text);

-- the document index: every path is filterable; sort and aggregations on the declared paths
CREATE CUSTOM INDEX products_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'sort_paths': 'price, name, createdAt', 'dedicated_paths': 'status, brand',
                   'value_paths': 'address' };

-- an analyzer on one path
CREATE CUSTOM INDEX products_title_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'title', 'index_analyzer': 'standard' };

-- one analyzer on several paths: the "text" of every element of "reviews", and every member of "labels"
CREATE CUSTOM INDEX products_text_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'reviews.*.text, labels.*', 'index_analyzer': 'english' };

-- vector indexes, each on its own path (at most 4 per table by default)
CREATE CUSTOM INDEX products_vector_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$vector', 'dimension': '1536', 'similarity_function': 'cosine' };
CREATE CUSTOM INDEX products_image_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'image.embedding', 'dimension': '512', 'similarity_function': 'dot_product' };
```

**Writes** are ordinary CQL, with LWT, TTL and deletes as usual:

```sql
INSERT INTO shop.products (id, doc) VALUES (5b6962dd-3f90-4c93-8f61-eabfa4a803e2, '{
  "name": "trail-runner-2", "title": "Trail running shoes", "$lexical": "light trail running shoes",
  "brand": "acme", "status": "active", "price": 89.90,
  "tags": ["shoes", "outdoor"], "address": {"city": "Rome"},
  "reviews": [{"stars": 5, "text": "Light and comfortable"}],
  "createdAt": {"$date": 1766400000000}, "$vector": [0.12, 0.07, ...] }') USING TTL 2592000;
```

**Filters**: Data API operators, on any path that the index does not leave out (`indexed_paths`, `excluded_paths`),
nested members and array elements included.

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

-- one element of an array meets several conditions: a review of 4 stars or more by one author;
-- the author leads, and the index leaves the stars to the check of the row when they are too many to read
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"reviews": {"$elemMatch": {"author": "ann", "stars": {"$gte": 4}}}}}');

-- patterns on exact strings: * is any sequence, ? one character; the whole value must match
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"brand": "acme", "name": {"$wildcard": "*trail*"}}}');

-- a regular expression, and a string at most two changes away, both on the whole value
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"name": {"$regexp": "trail-runner-[0-9]+"}, "brand": {"$fuzzy": "acmee"}}}');

-- a map has a value, under any key, on a path of value_paths
SELECT * FROM shop.products WHERE expr(products_idx, '{"filter": {"address": {"$hasValue": "Rome"}}}');

-- by key: a point read, the index is not involved
SELECT * FROM shop.products WHERE expr(products_idx, '{"filter": {"_id": "5b6962dd-3f90-4c93-8f61-eabfa4a803e2"}}');

-- sees the writes acknowledged before the query started, for an unsorted filter at a consistency level that
-- overlaps the write's
SELECT * FROM shop.products WHERE expr(products_idx, '{"filter": {"brand": "acme"}, "refresh": "wait_for"}');
```

**Sort and paging**: on several declared paths, with an explicit cursor taken from the last row of a page.

```sql
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"status": "active"}, "sort": {"price": -1, "name": 1}}') LIMIT 20;

-- next page: [sort values of the last row, its key]
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"status": "active"}, "sort": {"price": -1, "name": 1},
                            "after": [89.9, "trail-runner-2", "5b6962dd-3f90-4c93-8f61-eabfa4a803e2"]}') LIMIT 20;
```

**Full text.** `$match` filters on an analyzed path: every term must be present, no ranking.

```sql
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"title": {"$match": "running shoes"}, "brand": "acme"}}');

-- a phrase: adjacent words, or words within a distance
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"title": {"$phrase": {"query": "trail shoes", "slop": 1}}}}');

-- one word of the text, by a pattern, a regular expression or a fuzzy match
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"filter": {"title": {"$word": {"$wildcard": "run*"}}}}');
```

**BM25 ranking.** A sort whose value is a string ranks by BM25 on an analyzed path: the reserved `$lexical`
field, as in the Data API, or any path that has an analyzer. It combines with filters.

```sql
CREATE CUSTOM INDEX products_lexical_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$lexical', 'index_analyzer': 'standard' };

-- the 10 best matches for the text, with their scores
SELECT id, doc, json_index_score(doc) FROM shop.products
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
-- nearest by text embedding, among one brand, with the similarity
SELECT id, doc, json_index_similarity(doc) FROM shop.products
 WHERE expr(products_idx, '{"filter": {"brand": "acme"}, "sort": {"$vector": [0.11, 0.09, ...]}}') LIMIT 10;

-- nearest by image embedding; the vector in binary form (base64 of big-endian float32), recommended in
-- production for documents and queries; numbers as above are for demonstrations and quick tests
SELECT * FROM shop.products
 WHERE expr(products_idx, '{"sort": {"image.embedding": {"$binary": "PczMzT3MzM0..."}}}') LIMIT 10;

-- a third vector index can be added later, without rebuilding the others, at a path whose vectors are written
-- as {"$binary": ...}; here the compressed codes stay on disk instead of in memory
CREATE CUSTOM INDEX products_summary_idx ON shop.products (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'summary.embedding', 'dimension': '768', 'similarity_function': 'cosine',
                   'traversal_codes': 'disk' };
```

**Hybrid search.** A text and a vector in one sort, each on a path of its own. Each side gives its best rows, 50 by
default, and the rows are ordered by their places in the two lists. With this `LIMIT` the client gets all of them, with
their ranks, for a reranker of its own ([section 14.3](07-SEARCH.md)).

```sql
SELECT id, doc, json_index_lexical_rank(doc), json_index_vector_rank(doc) FROM shop.products
 WHERE expr(products_idx, '{"filter": {"status": "active"},
                            "sort": {"$hybrid": {"title": "light trail shoes", "$vector": [0.11, 0.09, ...]}},
                            "candidates": 50}') LIMIT 100;
```

**Counts and aggregations.** `count(*)` is checked on the rows and fails beyond `count_max_rows` (1,000) matches. The
index-only functions are approximate and have no limit on the documents they cover: `aggregation_timeout` (60 s) bounds
them, one at a time per node. Aggregations work on sort paths; the body of `aggs` and the result follow OpenSearch
([section 11](06-READ-PATH.md)).

```sql
SELECT count(*) FROM shop.products WHERE expr(products_idx, '{"filter": {"status": "draft"}}');

SELECT json_index_count(doc) FROM shop.products WHERE expr(products_idx, '{"filter": {"status": "active"}}');

SELECT json_index_aggs(doc) FROM shop.products WHERE expr(products_idx, '{
  "filter": {"status": "active"},
  "aggs": { "by_name":  {"terms": {"field": "name", "size": 10}},
            "prices":   {"stats": {"field": "price"}},
            "by_day":   {"date_histogram": {"field": "createdAt", "interval": "1d"}},
            "p95":      {"percentiles": {"field": "price", "percents": [95]}} }}');
```

Filters run at any consistency level but `NODE_LOCAL`; sorted queries, BM25, vectors, `json_index_count` and
aggregations also exclude `SERIAL` and `LOCAL_SERIAL` ([section 10.5](06-READ-PATH.md)). All can be restricted with
`token()`. What each kind of query guarantees is in [section 3.2](01-ARCHITECTURE.md). A native CQL syntax for paths
(instead of `expr`) is the last phase.

## The design in one page

**What it is.** A table with one row per partition has one JSON `text` column. On each node the table has one
index, cut into **shards**: one Lucene index per slice of the token ring, about 64 GiB each, sorted by token. The
index is not attached to sstables, so sstable compaction does no index work ([section 3.3](01-ARCHITECTURE.md)).
Every index query ends by reading candidate rows from the base table and checking them with an in-memory
**matcher**: the base table is authoritative, and a returned row always satisfies the filter.

**A JSON document becomes one Lucene document** ([02](02-DOCUMENT-MODEL.md)). Each path gets typed fields, as in the
Data API model: no implicit array traversal, positional paths, whole-value hashes for objects and arrays. The declared
paths, and the first others that a shard meets, have dedicated fields; the rest share catch-all fields. Which of the two
a path is, is decided in one atomic step per shard. Numbers are `long` or `double` with one canonical, exact order. A
document over a limit is rejected when it is written; one that slipped through is marked per path, so queries treat it
as a candidate instead of missing it.

**A write** ([04](04-WRITE-PATH.md)) costs the write thread an enqueue. Indexer threads parse the JSON and update the
shard, deciding between versions with Cassandra's own timestamp rules, so hints, repair and replay can arrive in any
order. Every document carries the **epoch** of the memtable that holds its version, or none when an sstable holds it: it
is always the source the version came from. A memtable flush waits for its entries, commits the shards and confirms the
epoch. The wait has a bound: 30 seconds by default, 20 for the flushes beyond those that may hold their thread for the
whole time, and less when writes have waited half a second for memtable space and the sstables of the flush are written.
A shard that is behind then gets a gap (below).

- When most local replicas of a key cannot keep up, **its coordinator refuses client writes before they are applied
  anywhere**. **A replica never refuses**: the base table takes the write, no hint is created because of the index, and
  a shard that is full gets a **gap**. It reads the sstable of that memtable later, and its token range is not indexed
  until then. A shard whose merges are too far behind counts as full too, on a slow replica as well, which admission
  does not protect. The limit is one value for all the shards of the node, computed so that their mapped files and their
  reader state fit in it together (1/8 of the heap for the second); shards for which even its floor of 10 segments does
  not fit are not added. Builds into a shard wait earlier, so that a build alone never closes admission. A shard that
  was closed, by a failure or by the kill switch, has its gap marked before it takes entries again.
- When the index cannot decide, a **refresh entry** makes it read the base row. The same entry repairs the index after a
  crash: a document whose epoch is still open may describe a lost write, so it becomes a **placeholder**, a candidate of
  every filter, until its row has been read.
- Epochs always end: confirmed by their flush, or retired, at the latest at the next start.
- Tombstones and TTLs are documents of the index, with their own, shorter retention; merges and a purge pass reclaim
  them.

**Data that arrives without a write** ([05](05-BUILDS-LIFECYCLE.md)): bootstrap, repair, import, the sstables of a
gap. Those token ranges are *pending* until an incremental build has indexed them. A bootstrapping node **joins as soon
as streaming ends**, and other replicas serve index queries for its ranges until they are built. The **journal** is the
only durable state beside the Lucene commits and the vector stores: shards, epochs, sstables known and the pending set.
It carries the identity of the index, a nonce written at `CREATE INDEX` and a fingerprint of the definition, compared
whenever the node opens the table, creates the index or reloads its schema: files of a dropped index are never taken for
those of a new one. A lost journal is rebuilt from the shards. By design the whole index is rebuilt only when a
path index is **added** that needs new Lucene fields (an analyzer, a sort path, a wildcard index or value paths), or
when a format change alters the fields: a new **generation**, built by one group of nodes at a time (a rack, in the
recommended deployment) while the old one serves. Dropping a path index needs no build.

**A query** ([03](03-CQL.md), [06](06-READ-PATH.md)) is `WHERE expr(idx, '<JSON>')`, with Data API operators. It
takes one of three paths:

| Query | Path | Rows found through |
| :--- | :--- | :--- |
| by partition key or `_id` | point read, no index | the base table |
| unsorted filter, `count(*)` | Cassandra range read; replicas search their shards in token order | every replica of the consistency level |
| sort, BM25, vector, `json_index_count`, aggregation | **search verb**: replicas return keys and sort values, the coordinator fetches rows by key | one replica per range |

A replica that reaches a limit in an unsorted filter says where it stopped and is continued from there, each replica
from its own position. The rows and entries a coordinator holds are bounded in bytes: those furthest in the order are
discarded and asked for again. The numbered rules of [section 10.3](06-READ-PATH.md) say which attempts then move back,
and where a replica that replaces another starts. Entries of a sort that the index holds out of place cannot be asked
for again, so they are bounded to half of the space, and a sort that needs more fails instead of missing a row.

The last line is the most important limit of the design: those queries read their rows at the requested
consistency level, but find them through one replica. [Section 3.2](01-ARCHITECTURE.md) lists every case in
which a row can be missed. Search-verb queries are routed to one copy of the data on whole nodes: one rack, when
racks equal the replication factor. A replica reports the token ranges it has not indexed, which are never used, and
those that are incomplete, which are used only when no other replica can serve, with a client warning, or an error with
`"strict": true`. Every answer says up to where it is complete, so a limit never drops rows silently.

The index can also keep documents whose rows left the base table with a drop of sstables or a truncate, in two
cases ([section 12](05-BUILDS-LIFECYCLE.md)). Queries that return rows reject them; `json_index_count` and aggregations
that do not verify may include them, with no bound on the time.

**Lexical and vector search** ([07](07-SEARCH.md)) are path indexes on the same column. BM25 is Lucene's. Vectors are
not in Lucene: jvector graphs live in vector stores beside the shards, one per vector index and data directory. A search
walks a graph on disk with compressed (PQ) codes that are **resident in memory by default**, outside the heap; the
option `traversal_codes: disk` puts them in the graph file instead, for cold data. Which vectors are live is derived
from the Lucene documents and held as one bit per stored vector, which changes at a refresh, with the documents: a
search by text and one by vector see the same rows. The index keeps the vectors with one byte per dimension and no full
copy: the replica ranks the best candidates with these, and the coordinator computes the exact similarity from the rows,
of which it reads 20% more than the `LIMIT`.

**What bounds it** ([08](08-SCALABILITY.md)). Writes, point reads and index size scale with nodes. A ring-wide
query is a scatter-gather: adding nodes shortens queries whose work is proportional to data and does nothing for
those with a fixed cost per node. A node should hold what keeps its keys in memory, about 100 bytes of page
cache per document, and at most 1 billion documents when every query shape is needed.

**Running it** ([09](09-OPERATIONS.md)). The index uses the Lucene 9.8 of this fork, the same as SAI, behind an engine
interface. The release that introduces the index has one on-disk format; a later one is written only after the operator
confirms the upgrade. A kill switch stops indexing on a node without touching the base table; write validation has a
switch of its own, `skip_validation`. Indexing uses half of the cores by default (`indexer_threads`), a value the first
measurements must confirm.

## How the parts depend on each other

```mermaid
flowchart TD
  M[02 document model<br/>fields, numbers, limits] --> Q[03 query language<br/>operators to Lucene queries]
  M --> W[04 write path<br/>queues, versions, epochs]
  W --> J[05 journal<br/>epochs, shards, pending set]
  J --> B[05 builds, streams,<br/>generations]
  W --> F[04 overload, failures:<br/>gaps, refresh entries, placeholders]
  F --> J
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
| The matcher on the base row | [3.2](01-ARCHITECTURE.md) | every query; it is why a stale index entry is never a wrong row |
| Version rules (last write wins) | [6.2](04-WRITE-PATH.md) | writes, builds, streams: any arrival order gives the same document |
| Admission on the coordinator, from the pressure its local replicas report | [6.3](04-WRITE-PATH.md) | overload of the queues, of merges ([6.7](04-WRITE-PATH.md)) and of the vector insert queue ([14.2](07-SEARCH.md)) |
| Refresh entry | [6.3](04-WRITE-PATH.md) | version ties, crash placeholders ([6.5](04-WRITE-PATH.md)), checked builds ([9.1](05-BUILDS-LIFECYCLE.md)), late documents ([7](04-WRITE-PATH.md)), stale sort entries ([10.4](06-READ-PATH.md)) |
| Epochs and placeholders | [6.5](04-WRITE-PATH.md) | crash recovery; the purge rule ([7](04-WRITE-PATH.md)); truncate and the journal of a snapshot ([12](05-BUILDS-LIFECYCLE.md)) |
| Effective backlog limit: one value for the shards of a node | [6.3](04-WRITE-PATH.md) | admission, gaps, builds ([9.1](05-BUILDS-LIFECYCLE.md)), refusal of new shards ([12](05-BUILDS-LIFECYCLE.md)) |
| Gaps: writes a shard did not keep; how a closed shard is opened | [6.5](04-WRITE-PATH.md) | overload ([6.3](04-WRITE-PATH.md)), slow flushes, shards reopened after a failure ([6.6](04-WRITE-PATH.md)), the kill switch ([8.2](04-WRITE-PATH.md)), truncate ([12](05-BUILDS-LIFECYCLE.md)) |
| Journal, its identity (nonce and fingerprint), the pending set with a cause and a report per entry | [9.3](05-BUILDS-LIFECYCLE.md) | flush ([6.5](04-WRITE-PATH.md)), streams ([9.2](05-BUILDS-LIFECYCLE.md)), startup, truncate and snapshots ([12](05-BUILDS-LIFECYCLE.md)), format ([19](09-OPERATIONS.md)) |
| Ranges "not indexed" and "incomplete", reported by the replica | [10.6](06-READ-PATH.md) | gaps, failed shards ([6.6](04-WRITE-PATH.md)), ownership changes, repair and imports ([9.2](05-BUILDS-LIFECYCLE.md)), truncate ([12](05-BUILDS-LIFECYCLE.md)), routing ([10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md)) |
| Range build in token windows, plain or checked | [9.1](05-BUILDS-LIFECYCLE.md) | new shards and generations ([9.4](05-BUILDS-LIFECYCLE.md)), shard rebuilds ([6.6](04-WRITE-PATH.md)), bootstrap ([9.2](05-BUILDS-LIFECYCLE.md)), a lost journal and sstables that disappeared ([9.3](05-BUILDS-LIFECYCLE.md)) |
| `_trunc` and `_recheck` candidates | [4.5](02-DOCUMENT-MODEL.md), [4.2](02-DOCUMENT-MODEL.md) | documents over a limit; placeholders and rejected documents; accuracy of sorts and aggregations |
| Fingerprint of the definitions in every expression | [5.2](03-CQL.md) | filters and point reads ([10.1](06-READ-PATH.md)), the search verb ([10.4](06-READ-PATH.md)): a replica with another definition fails the read instead of answering |
| One stop position per replica, bound of an answer; the rules for discards, substitutes and double failures | [10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md) | memory limits and guardrails of every query that uses the index, without lost rows |
| Search verb and whole-node routing | [10.4](06-READ-PATH.md) | sorts, `json_index_count`, aggregations ([11](06-READ-PATH.md)), BM25 and vectors ([14](07-SEARCH.md)) |
| View of a data directory: the readers of its shards and one version of the live vectors | [14.2](07-SEARCH.md) | BM25, vector and hybrid sorts, their continuation; freezes and graph compaction, which publish into it |
| Live set of the vectors, by position in their segment | [14.2](07-SEARCH.md) | vector searches and their filters, graph compaction, relocation of a shard ([3.1](01-ARCHITECTURE.md)) |
| Generations and the build record | [9.4](05-BUILDS-LIFECYCLE.md) | added analyzers, sort paths and wildcard indexes; format changes that alter the fields ([19](09-OPERATIONS.md)) |

## Open points

- **Draft 12 followed a narrow re-verification** of the merge backlog, the journal and builds, and the range reads.
- **Draft 13 follows the code**: the document model, the format of the documents, the query language, the engine and
  the first changes of shared code are implemented and reviewed, and each corrected the text where it was wrong or
  silent. Since then the write path, the read path (filters, sorts, counts, path indexes), builds and restarts are
  implemented too; lexical and vector search, aggregations, the purge and the operator commands are not.
- **Two parts are backed by executable models**, run on random interleavings: the journal with its gaps and builds
  ([sections 9.1, 9.3](05-BUILDS-LIFECYCLE.md)), and the rules of range reads ([section 10.3](06-READ-PATH.md)). They do
  not cover:
  - for the journal: versions and purge, a second generation, the two copies of the journal, a lost journal, snapshots;
  - for the reads: slow attempts of the search verb, sorts by score.
- **Two figures of the effective backlog limit await measurement** ([section 6.7](04-WRITE-PATH.md)): the reader state
  per segment, 0.5 to 1 MB with 200 paths, which decides whether a 31 GB heap with 30 such shards has room for a
  generation build; and the segments of a fully merged shard, which the budgets count outside the backlog, estimated
  only.
- **Nothing is measured on a cluster.** The measurement list is in [section 6.7](04-WRITE-PATH.md).
- **Proposed, to be confirmed by measurements:**
  - the write cost goal, one fifth of the throughput without the index ([section 6.7](04-WRITE-PATH.md)), which is the
    gate of phase 1, and the default of `indexer_threads`, half of the cores ([section 20](09-OPERATIONS.md));
  - for vectors, as targets and not promises, a recall of 0.95, 0.90 with a filter, with 2 million vectors in a segment,
    at the size of a full one, 3.9 to 6.1 million by default, and 8 million in one run with `vector_compaction_space` at
    1/4, and a 99th percentile under 100 ms at `LIMIT 10` on 125 million vectors per node, without a filter and at half
    of the maximum query rate: about 65 queries per second per rack on 24 nodes ([section 14.2](07-SEARCH.md));
  - for other workloads, at most 3% of regression at each milestone, or the spread between runs when that is larger
    ([section 16](10-PROJECT.md)).
- **Vectors, large segments and no full copy**: the recall of a full segment, 3.9 to 6.1 million vectors by default, of
  one of 8 million, and of graphs built several times from the stored vectors, is not measured; it is before the formats
  are frozen. With a vector index the heap budgets, the memtables, the reader state and the requests of Cassandra take
  up to 89% of a 31 GB heap, all at their limits ([section 20](09-OPERATIONS.md)).
- **Vector phase**: when a build ends with fewer vectors on a node than the training size of the codebook (64,000), how
  bulk logs larger than one freeze are converted is not defined yet ([section 14.2](07-SEARCH.md)).
- **High-risk changes in shared code** ([section 13](10-PROJECT.md)): the commit hook on the path of every flush and
  compaction of a table with a JSON index (C12), and two changes of grouped range reads, a path SAI uses too: one stop
  position per replica (C24) and the retry per range (C26).
