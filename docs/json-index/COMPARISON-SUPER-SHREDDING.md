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

# JsonIndex and the Data API super-shredded schema

A comparison of two ways to serve document queries on Cassandra:

- **Super-shredding**: what the [Data API](https://github.com/stargate/data-api) does today. Each document is
  written as its JSON plus eight collection columns that repeat its content in queryable form, each with an SAI
  index.
- **JsonIndex**: the design in [DESIGN.md](DESIGN.md) (draft 13). One JSON column and, on each node, one index per table
  made of Lucene shards by token range.

The two are not at the same stage. Super-shredding is in production; its description here was read from the Data
API source (commit `8640919e48`, files under `src/main/java/io/stargate/sgv2/jsonapi/`). JsonIndex is
being implemented: the status is at the top of [DESIGN.md](DESIGN.md). Every statement about it is what the design
intends, whether it is built or not, and every figure is an estimate except where "measured" is written.

## 1. In short

| | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| What is stored per document | the JSON, plus about three collection elements per scalar value | the JSON |
| Indexes | 8 SAI indexes per collection, 10 with vector and lexical | one index per table: Lucene shards, and jvector stores for vectors |
| Index location | per sstable, part of the sstable | per node and table, beside the sstables |
| A write becomes queryable | at once | after the indexing queue and a refresh (one to five seconds with the defaults) |
| Sort on a document field | in memory in the API, at most 10,000 matching rows, no paging | in the index, on declared paths, with a cursor; candidates come from one replica per range, rows are fetched by key at the requested consistency level |
| Count | capped at 1,000 unless asked otherwise | `count(*)` checked on the rows, an error beyond 1,000 matches; `json_index_count`, index-only and approximate, for any number |
| Aggregations | none | planned, OpenSearch style, on declared sort paths, approximate |
| Analyzers | one, on the `$lexical` field | on any path or pattern of paths |
| TTL | not supported by the API | supported |
| Changes to Cassandra | none | several ([section 13](10-PROJECT.md)) |

## 2. Storage

**Super-shredding.** `CreateCollectionOperation` creates this table (one row per partition, as JsonIndex requires):

| Column | Type | Content |
| :--- | :--- | :--- |
| `key` | `frozen<tuple<tinyint,text>>` | `_id`: a type code and the value as text |
| `tx_id` | `timeuuid` | version, for lightweight transactions |
| `doc_json` | `text` | the whole document |
| `exist_keys` | `set<text>` | every path |
| `array_size` | `map<text,int>` | length of each array |
| `array_contains` | `set<text>` | `path` + value hash, for every scalar and every array element |
| `query_bool_values`, `query_dbl_values`, `query_text_values`, `query_timestamp_values` | maps from path | typed values; numbers are `decimal`; objects and arrays are stored as a hash in the text map |
| `query_null_values` | `set<text>` | paths holding null |
| `query_vector_value`, `query_lexical_value` | `vector<float,n>`, `text` | optional |

A scalar value costs three collection elements (`exist_keys`, a typed map, `array_contains`); an array of `k`
scalars costs about `3 + 4k`, because each element is entered under the array and again under its position. A flat
document with `N` scalars is about `3N + 1` collection elements beside the JSON.

**JsonIndex.** The table has the JSON column only. The same information lives in the Lucene index: one document
per row, with typed fields per path, a catch-all field for positional and overflow paths, and system fields for the
version of the row.

| | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| Size of the base table | the JSON plus the shredded copy | the JSON |
| Size of the indexes | 8 SAI indexes over the shredded columns, per sstable | Lucene shards of about 64 GiB on each node; about 0.95 KB per document at 20 paths and 2.2 to 3.5 KB at 200 when merged (from measurements on synthetic data), up to 1.25 times that when live |
| Compaction of the base table | rewrites the shredded columns and rebuilds SAI components for each new sstable | rewrites the JSON only; the index is not touched |
| Tombstones in the base table | each update overwrites eight non-frozen collections, and Cassandra writes a collection deletion for each | none beyond the row's own |

## 3. Writes

| | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| Insert | `INSERT ... IF NOT EXISTS`, all columns: a lightweight transaction | whatever the client sends; the index adds nothing to the statement |
| Update | read the document, change it in the API, shred again, `UPDATE` all eight collections and the JSON `IF tx_id = ?`; retried up to three times | same client logic if it wants optimistic concurrency; one cell written |
| Delete | read `key, tx_id`, then `DELETE ... IF tx_id = ?` | a normal delete |
| Cost on the replica's write thread | the memtable applies the collections and SAI indexes every element | a queue reservation, at most one copy of the value, and an enqueue |
| Cost in the background | SAI index build at flush and at every compaction | JSON parsing and Lucene update on indexer threads; Lucene merges |
| Back-pressure | the memtable | a coordinator refuses client writes, before they are applied anywhere, when the index of most local replicas of the key is overloaded. A replica never refuses and the index never creates a hint: the base table takes the write, and what the index could not keep, because its queue was full or its merges were too far behind for the maps and the heap of the node, is indexed later from the flushed sstable |
| TTL | not supported by the API | per row, with the semantics of the base table |

The lightweight transactions are a choice of the Data API, not a property of shredding: they would be needed with
JsonIndex too for the same guarantees, and JsonIndex only requires tests for them.

## 4. Queries

### 4.1 Filters

Both use the same model: paths with array positions (`a.0.b`), no implicit traversal of arrays, `$not` pushed down
to each operator. JsonIndex takes its semantics from the Data API source, operator by operator; the differences are
listed in [section 15](03-CQL.md) of the design.

| Operator | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| `$eq`, `$in`, `$all` on scalars | `array_contains CONTAINS` | typed field or array-element terms |
| `$ne`, `$nin` | `NOT CONTAINS` | complement inside the valid documents |
| `$gt` .. `$lte` | range on a map entry | points, term ranges |
| `$elemMatch` (not in the Data API) | none | the terms of `_any`, joined on the position at their end; element terms |
| object and array equality | hash in `query_text_values` | hash field |
| `$exists`, `$size`, null | `exist_keys`, `array_size`, `query_null_values` | dedicated terms and points |
| `$or` | one statement, SAI `OR` | one Lucene boolean query |
| `$match` | on `$lexical` only | on any path that has an analyzer, including arrays and patterns of paths |
| `_id` `$eq` | partition key: a point read | a point read, from the CQL key or from a top-level `_id` in the expression |
| `_id` `$in` | one query per value, merged in the API | one parallel group of point reads, from CQL `IN` or `_id` `$in` |

In both, a filter that names no partition key is a scatter-gather over the ring: SAI and Lucene are node-local.

### 4.2 Sort, paging, count

| | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| Sort on a document path | the API reads every matching row (JSON and sort values) in pages of 100 and sorts in memory. More than 10,000 matches is an error | one replica per range returns its share of the best entries from the index, and more when asked; the coordinator merges and fetches the rows by key |
| Which paths | any indexed path | paths declared as sort paths |
| Paging of a sorted query | none | explicit cursor (`after`); `LIMIT + skip` at most 10,000 per page |
| Paging of an unsorted query | driver page state | native paging in token order |
| Consistency of a sorted query | `LOCAL_QUORUM` | the search reads one replica per range; the rows returned are read by key at the requested level |
| `countDocuments` | reads up to 1,001 keys and reports "more" beyond 1,000; `count(*)` on request | `count(*)` reads the matching rows and fails beyond 1,000; `json_index_count` counts in the index, approximately, whole tables included; it can include documents whose rows went with a drop of sstables or a truncate |
| Aggregations | none | planned (terms, stats, histograms, cardinality, percentiles), approximate, with an option to verify |

### 4.3 Vector and lexical

| | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| Vector | SAI vector index on `query_vector_value`; `ORDER BY ... ANN OF`, limit 1,000, at `LOCAL_ONE` | planned: jvector graphs in one vector store per vector index and data directory, compressed codes in memory by default, no full copy of the vectors, limit 1,000, about 1 billion vectors per table on tens of nodes in the first version; an update that does not change the vector does not touch the graph; one replica per range is searched. Graphs are rebuilt on the receiving node after a bootstrap (about 13 hours for 125 million vectors of 1,536 dimensions, calculated), where SAI's travel with their sstables. In both, a query searches every graph segment of a node |
| Lexical | SAI analyzed index on `query_lexical_value`; `BM25 OF`, limit 1,000 | planned: Lucene BM25 on analyzed paths, with the statistics of the node searched |
| Hybrid | `findAndRerank` in the API: one read per source, merged and reranked | planned: one statement returns the rows of both sides with their ranks and scores ([14.3](07-SEARCH.md)); the reranker stays in the API |

## 5. Consistency and freshness

This is where super-shredding is ahead.

| | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| A write is visible to index queries | as soon as it is in the memtable | after the indexing queue and the next refresh, on each replica independently |
| Read-your-writes on a filter at `QUORUM` | yes | no, inside that delay; yes for a read by key, or for an unsorted filter with `"refresh": "wait_for"` |
| A returned row matches the filter | yes | yes: every candidate is re-checked on the stored row |
| Reads at several consistency levels | yes | unsorted filters: yes, but restrictions on other columns only at `ONE` and `LOCAL_ONE`. Sorts, vector search, counts and aggregations find rows through one replica per range and read the returned rows at the requested level |
| Read repair on filter queries | none in this fork with its default grouping of range reads | the same; sorted queries repair the rows they fetch |
| Linearizable reads | by key | by key |

## 6. Operations

| | Super-shredding | JsonIndex |
| :--- | :--- | :--- |
| Streaming, bootstrap, repair | index components travel with their sstable | the receiver indexes the streamed data in the background; nothing waits for it. A bootstrapping node joins when streaming ends, and the other replicas serve index queries for its ranges until its index is built: 0.6 to 5.4 hours on an idle node for the reference deployments ([section 18.1](08-SCALABILITY.md)), 2 to 5 times longer under load. Ranges that received a small repair are used meanwhile only when no other replica can serve, with a warning; after a large one (10% of the keys by default) they are not used until built |
| Snapshot and restore | the index is in the snapshot | the index is hard-linked into the snapshot only on request (`nodetool snapshot --with-json-index`), never into automatic ones; restoring sstables without it indexes them again, with their ranges served by other replicas meanwhile when these have them: not after a restore of the whole cluster |
| Schema change | indexes are fixed at collection creation | adding an analyzer or a sort path rebuilds the index one group of nodes at a time, a rack in the recommended deployment (up to about two days per group under load, so a few days for a cluster of any size), while the old one serves; a node without room for the second set of shards (disk, mapped files, heap) refuses its build; dropping one takes effect at once, with no rebuild; adding a vector index scans the table without rebuilding |
| Crash recovery | commit log replay | commit log replay, plus a check of the documents written since the last confirmed flush: those that replay does not deliver again are read from the base table in the background. A failed shard is repaired or rebuilt alone; the node keeps serving its other token ranges meanwhile |
| Index maintenance | none separate: it follows sstable compaction | its own merges and purge, its own threads, memory and disk budgets |
| Indexes per table | 8 to 10, against server guardrails; the API budgets 10 per collection and limits collections per database | one document index, plus one per analyzer or vector path; sort paths are options of the document index, or an index each when they are added later |
| CNDB | supported | not supported |
| Encryption at rest | covered by the sstables | not supported: `CREATE INDEX` is rejected on such tables |

## 7. Limits

| | Super-shredding (Data API defaults) | JsonIndex (design defaults) |
| :--- | :--- | :--- |
| Document size | 4,000,000 characters | 4,000,000 bytes, checked at validation |
| Depth | 16 | 16, rejected beyond |
| Indexed values per document | 2,000 object properties, arrays of 1,000 elements | the same two limits, plus 10,000 indexed values in total; rejected beyond; rows over a limit that predate the index, or were written with validation switched off, are candidates of every filter that needs what was not indexed, and are checked on the stored row |
| String length | 8,000 bytes, rejected beyond | any; indexed by its first 1,024 bytes and checked on the stored row |
| Numbers | up to 100 digits, exact (`decimal`) | `long` or `double`, with exact comparison between the two; up to 100 characters |
| Array length | 1,000 | 1,000, rejected beyond; arrays at the path of a vector index are exempt |
| `$in` values, filter clauses | 100, 64 | 100, 64, 256 filter objects, and 65,535 bytes for the whole expression |
| Sorted results | 10,000 matching rows | no limit on matches; `LIMIT + skip` at most 10,000 per page, then the cursor |
| Vector dimension | 4,096 | 8,192 by default; about 12,000 fit a query in binary form |
| Vector indexes per table | one, on `$vector` | several, each on its own path; 4 by default |
| Documents per node and table | no specific limit | up to 1 billion recommended for every query shape, more for point-like filters only; shards are added automatically |

## 8. When each fits

**Super-shredding** fits when writes must be queryable at once, when the cluster cannot take changes to Cassandra,
on CNDB, and when operations should stay those of plain sstables (streaming, snapshots, no separate index to size).

**JsonIndex** is aimed at what shredding makes expensive or impossible:

- sort on document fields beyond 10,000 matches, with deep paging;
- analyzers on arbitrary paths, and aggregations;
- write amplification: one cell per document instead of the JSON plus eight collections and their tombstones, and
  no index work in sstable compaction;
- TTL on documents.

Its costs are the visibility delay, a second storage engine to operate on each node
(memory, disk and rebuild time of its own), and the changes it needs in Cassandra.

Whether its write path and queries are in fact cheaper has to be measured; the design lists the measurements
([section 6.7](04-WRITE-PATH.md)).
