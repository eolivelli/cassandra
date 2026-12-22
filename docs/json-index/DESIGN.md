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

# JSON index: design (draft 7)

Status: **design under review, nothing implemented**. Draft 7 addresses the third review round
([REVIEW-ROUND3.md](REVIEW-ROUND3.md)), made against the goal of **billions of documents in one table**. Earlier
rounds: [REVIEW-ROUND1.md](REVIEW-ROUND1.md), [REVIEW-ROUND2.md](REVIEW-ROUND2.md). Decisions are in
[section 17](#17-decisions). A comparison with the Data API's shredded schema is in
[COMPARISON-SUPER-SHREDDING.md](COMPARISON-SUPER-SHREDDING.md).

Main changes of draft 7:

- shards are small (tens of GB), created and split in place as data grows, placed on every data directory, and are
  the unit of failure and rebuild;
- sorted queries, BM25, vector search, counts and aggregations use a **search verb**: replicas answer from the index
  with keys and sort values, and the coordinator fetches the final rows by key at the requested consistency level;
- the write path no longer lets the index stall or fail the base table, and three ways of hiding a row after a
  crash or a failed write are closed;
- documents over a limit are rejected at validation; what bypasses validation is marked per path;
- vector stores are independent of Lucene generations, with larger graph segments and an explicit crash protocol;
- the format rule across Lucene upgrades is restated: a release ships the Lucene of the release before it.

Every number in this document is an estimate until section 6.7's measurements exist.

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
- **Scale: billions of documents per table**, hundreds of millions to a few billion per node (section 18).

Priorities: query efficiency first. Disk space is not a concern. The write path may be slower, but well under one
order of magnitude; the expensive work belongs to background indexing, flush and merges.

Non-goals: clustering columns, static columns, counters, indexing other columns, replacing SAI, CNDB.

## 2. Table restrictions

`CREATE INDEX` is rejected unless all of these hold:

- no clustering columns, no static columns, no counters, not compact storage (checked on the internal metadata);
- the target is a regular `text` column;
- the partitioner is `Murmur3Partitioner` (the token is stored as a `long`);
- the memtable type flushes and replays the commit log (`PersistentMemoryMemtable` is rejected);
- the table has no encryption at rest: the index files would hold keys, terms and vectors in clear. Index
  encryption is not designed yet;
- no custom `IndexBuildDecider` is configured (CNDB);
- every node of the cluster runs a version that has the index class. An unknown minimum version (during an upgrade)
  is a rejection.

While a JSON index exists, `ALTER TABLE` to an unsupported memtable type or to an encrypting compressor is
rejected. `cdc = true` is allowed: streamed data then arrives through the write path (section 6.3).

The partition key may have any type and any number of columns.

Consequences the design relies on: one row per partition, so **one Lucene document per partition key**; the
indexed value is one cell, so the document has **one version** (section 6.2).

## 3. Architecture

```mermaid
flowchart LR
  subgraph node
    W[write path<br/>Indexer] -->|enqueue| Q1[indexer queues<br/>FIFO per key]
    B[build / stream scan] -->|enqueue| Q1
    Q1 --> IT[indexer threads<br/>pinned to shards]
    IT --> SH[(shards: one Lucene index<br/>per token slice, sorted by token)]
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
- **One logical index per table**, shared by all its JSON indexes. A **generation** is one complete copy of it;
  normally there is one, two while the set of Lucene fields changes (section 9.4) or the format major changes.
- **Indexing is asynchronous**: the write thread enqueues, indexer threads parse and update Lucene (section 6.3).
- `JsonMatcher`: an in-memory evaluator of a query on one JSON value. It runs wherever a row is read: on replicas
  for every candidate of a filter query, and on coordinators.

### 3.1 Shards

A generation is split into **shards**: one Lucene index (and one vector store per vector index) per slice of the
token ring. Shards are small on purpose: write cost, query cost per page, heap and recovery time all follow the
size of one shard, not of the node.

- **Target size**: `shard_target_size` (default 32 GiB) or `shard_target_documents` (default 100 million),
  whichever is reached first. A shard of that size has about 40 to 60 segments. A node with 2 TB of index has
  about 64 shards. Lucene's limit of 2,147,483,519 documents per index is far away.
- **Shards follow the data directories.** Cassandra already splits the node's token ranges across its data
  directories (`DiskBoundaries`); each directory holds the shards of its own part of the ring. Index capacity and
  I/O scale with the disks, and a failed disk fails only its shards.
- **Creation.** A generation starts with one shard per data directory, or with `size estimate / target` shards
  when it is built for an existing table. Nothing is cut from an ownership the node does not know yet.
- **Split in place.** A shard that passes twice its target (or 25% of Lucene's document limit, counted with
  `IndexWriter.getPendingNumDocs`, which includes deletions not merged yet) is split at its median token:
  1. writes for the shard pause behind a barrier in its queue (seconds), the shard commits;
  2. its segment files are hard-linked into two directories; each half deletes the other half's token interval by
     query (one cheap range delete, the shard is sorted by token);
  3. the manifest switches to the two halves, the barrier is released, merges reclaim the space.

  No JSON is parsed and no sstable is read. Vector stores are split the same way (section 14.2).
- **Merge.** Two adjacent shards that shrank (range movement, cleanup, deletes) are merged with
  `IndexWriter.addIndexes`.
- **Disk boundaries change** (a disk added, ownership moved): shards crossing a boundary are split at it; a shard
  on the wrong directory is copied in the background and switched.
- Splits and merges on a node are serialized and rate limited. They appear in `compactionstats`.
- **A shard is the unit of failure** (section 6.6): a failed shard is rebuilt alone, the others keep serving
  writes.
- If a shard still reaches Lucene's limit, the indexer fails that shard explicitly. A write is never dropped
  silently.

### 3.2 Contract and guarantees

The contract between Lucene and the matcher has a direction:

- if the matcher accepts a stored row, the Lucene query must select its document. This is the correctness
  property; a property test checks it on random documents and queries, analyzers and the number boundaries of
  section 4.4 included;
- the Lucene query may select documents the matcher rejects. That only costs a read.

Guarantees for **row queries** (filters, with or without sort):

1. **A returned row always satisfies the filter.** The base table is authoritative: the index produces candidate
   keys, each row is read from the base table, and the matcher is applied to the row as stored.
2. **A matching row can be missed only in the cases listed here**:
   - inside the refresh lag (section 6.4);
   - on a replica that received sstables (repair, rebuild, bootstrap of a neighbour) until they are indexed
     (section 9.2): minutes to hours on a busy node. A query at `QUORUM` or above still sees the row through
     another replica; at `ONE` it can be missed;
   - in a datacenter being populated by `nodetool rebuild`, as for base reads (section 10.6);
   - rows that survive a truncate, until the rescan that follows it ends (section 12);
   - for a row that the operator actions listed in section 7 resurrected in the base table, until the shard is
     rebuilt;
   - for sorted queries, a row whose sort value changed inside the refresh lag can be ranked by its old value.

Other anomalies, none of them a wrong row:

- filter queries do no read repair when range reads are grouped by replica, which is the default (section 10.3);
- pages are not a snapshot: a row that changes behind the paging position is not seen.

Counts and aggregations computed from the index alone are approximate (section 11).

## 4. Lucene document model

One document per partition.

### 4.1 Field names

No user input can produce the name of another field:

- system fields start with `_`;
- every field derived from the JSON is `<type tag>:<escaped path>`. The path uses the Data API escaping: a literal
  `.` in a name is `&.`, a literal `&` is `&&`. An empty member name is an empty segment;
- a path index with an analyzer adds one field, `x:<index id>` (section 5.5).

Each field name has one fixed Lucene schema (section 4.6). Lucene rejects a field whose schema changes between
documents, so a path that holds a string in one row and a number in another uses two fields.

### 4.2 System fields

| Field | Use |
| :--- | :--- |
| `_pk` | partition key: lookup, upsert, key retrieval. The term is a type byte followed by the serialized key when it is at most 1024 bytes, else by a 128-bit hash. The binary doc value always holds the full key |
| `_token` | token-range restriction, index sort. Every document, tombstones included, carries exactly one |
| `_ver` | one binary doc value holding the version: timestamp, local deletion time, TTL, purge base, 64-bit value hash. One read per lookup |
| `_ldt` | local deletion time: expiration of a TTL cell, deletion time of a tombstone, else `Long.MAX_VALUE` |
| `_pb` | purge base: `_ldt` for a tombstone, `_ldt - ttl` for an expiring cell, else `Long.MAX_VALUE` (section 7) |
| `_epoch` | epoch of the memtable that produced the document; 0 for a document read from sstables only (section 6.5) |
| `_dead` | Lucene soft-deletes field: tombstone documents (section 7) |
| `_doc` | present on every document that holds valid JSON; the positive side of negations |
| `_recheck` | document that every query must treat as a candidate (section 6.6) |
| `_reindex` | placeholder of a document to re-index from the base row (section 6.5) |
| `_trunc` | paths whose values were not all indexed: the document is a candidate of every query on such a path (section 4.5) |
| `_exists`, `_null` | paths present, paths holding `null` |
| `_lossy` | paths where a string was indexed by its prefix (section 4.3) |
| `_big` | paths holding an integer of magnitude above 2^53 (section 4.4) |
| `_any`, `_anyn` | catch-all terms and catch-all numbers (section 4.5) |
| `_id` fields | partition key column, single-column keys only (section 5.4) |
| `_vord:<store>`, `_vvh:<store>` | vector id and vector hash, written with the document (section 14.2) |

Hashes (`_pk` of long keys, `h:p`, the value hash, vector hashes) use SHA-256 truncated to the stated width: a
collision cannot be crafted. They are still not treated as proof on destructive operations: a document is always
replaced **by document id**, after the full key in its doc value was compared.

Each shard is **sorted by `_token`**, and the shards follow the ring order.

### 4.3 JSON values: the Data API model

Arrays are **not** traversed implicitly: an object inside an array has the path `a.0.b`, never `a.b`. Ranges and
sort apply to the value at the exact path. For the value at path `p`:

| Value | Fields |
| :--- | :--- |
| any | term `p` in `_exists` |
| string | `s:p`: the bytes up to `max_exact_bytes` (default 1024). A longer string is indexed by that prefix and `p` is added to `_lossy` |
| number | `d:p` for every number; `l:p` and `_big:p` as well for a large integer (section 4.4) |
| boolean | `b:p` |
| `{"$date": n}` | `t:p` |
| `{"$uuid": ..}`, `{"$objectId": ..}` | as strings in `s:p`, after format validation, in lower case |
| null | term `p` in `_null` |
| array | `c:p`: one term per element; `h:p`: hash of the array; `n:p`: length. Elements are also indexed at the positional paths `p.0`, `p.1`, ... |
| object | `h:p`: hash (key order matters, numbers normalized); members at `p.child` |

- `c:p` holds **array elements only**: a typed term per scalar element, or the hash of a nested array or object.
  Equality on a scalar therefore queries the typed field **or** `c:p` (section 5.3). A capped string element adds
  both `p` and its positional path to `_lossy`.
- A single-key object whose key starts with `$` is an extended value when the key is `$date`, `$uuid`,
  `$objectId`, or `$binary` at the path of a vector index (section 14.2); any other `$` key and any member name
  starting with `$` is rejected by `Index.validate`.
- The top-level fields `$vector`, `$vectorize` and `$lexical` are reserved: they are not flattened and are only
  indexed by a path index, except for their `_exists` term. The same holds for any path that has a vector index.
- A top-level `_id` in the JSON is not indexed: `_id` always means the partition key (section 5.4).

### 4.4 Numbers

Numbers follow the Lucene and OpenSearch conventions, not the Data API's `BigDecimal`.

**One classifier**, shared by the indexer, the matcher, query literals and hashes, works on the JSON text: the
text is parsed as an exact decimal; if it is an integer that fits a `long` (`5.0`, `1e2`) the number is that
`long`; otherwise it is the nearest `double`. `-0` is 0. A number outside the `double` range is rejected by
`Index.validate`. Two `long`s compare exactly; any other pair compares as `double`s.

- `d:p` holds the `double` value of every number. For an integer above 2^53 in magnitude this is an
  approximation, so `l:p` holds the exact `long` as well and `p` is added to `_big`.
- Every numeric predicate has two forms:

| Literal | Candidate form (positive operators) | Exact form (what a negation may subtract) |
| :--- | :--- | :--- |
| `double`, or `long` within ±2^53 | `d:p` equal to, or in the range of, the literal | the same, restricted to documents without `_big:p` |
| `long` beyond ±2^53 | `l:p` exact, or `d:p` within the literal's `double` neighbourhood: bounds rounded **outward** (`nextDown`, `nextUp`) | `l:p` exact only |

  The matcher decides on the candidates. A negation never excludes a document on an approximate match.
- On a catch-all path the same forms apply to `_anyn` (section 4.5).

### 4.5 Path limits and the catch-all field

Lucene handles thousands of distinct fields poorly. A path is **dedicated** (its own fields) or **catch-all**:

- **sort paths** (section 5.1) and the paths listed in `dedicated_paths` are always dedicated;
- other named paths become dedicated in order of arrival up to `max_paths` (default 200) per shard. The set is
  recorded in the shard's manifest entry before a path is first used, so it survives a crash; a split copies it.
  Replicas and shards may differ on which undeclared paths are dedicated: that changes the cost of a filter, never
  its result. A path that matters for range queries should be declared;
- a path with an **all-digit segment** (`p.0`, `p.1.child`) is always catch-all, whether the segment is an array
  position or an object member named `"0"`.

A dedicated path uses up to nine Lucene fields (`s d l b t c h n`, and aggregation or sort fields on sort paths).

Catch-all values:

- `_any`: terms `<128-bit path hash><kind><value>` for strings, booleans, nulls, hashes, array elements and
  lengths. Strings are capped as in 4.3;
- `_anyn`: one two-dimensional point per number or date: the path hash, and the sortable value. A range on a
  catch-all path is one box query, not an enumeration of terms. Large integers also get an exact term in `_any`.

**Limits.** `Index.validate` rejects, on the coordinator, a document that exceeds: nesting depth, document size,
array length, path length, `max_indexed_values` (default 2000), or `max_analyzed_tokens` of a path index. The
Data API rejects such documents too.

A document can still reach the indexer over a limit: rows that existed before the index, hints and streams from
before a limit was lowered. It is never a failed write:

- values are indexed in document order up to the limit; every path that lost a value, and every analyzed path cut
  short, gets a term in `_trunc`. The document is then a candidate of every query that touches that path or one
  below it, and only of those;
- when the paths themselves cannot be recorded (path too long, too many of them) the document gets `_recheck`;
- every term length is checked before Lucene is called, and analyzed tokens inside the token stream.

### 4.6 Lucene schema of each field

Fixed for a generation.

| Field | Schema |
| :--- | :--- |
| `_pk` | keyword term (docs only, no norms) + binary doc value, in its own postings format: a bloom filter per segment, memory-mapped from its own file |
| `_token` | `LongPoint` + numeric doc value under the same name (required by the index-sort range query) |
| `_ver` | binary doc value |
| `_ldt`, `_pb`, `_epoch` | `LongPoint` + numeric doc value |
| `_vord:<store>`, `_vvh:<store>` | numeric doc values |
| `_dead` | numeric doc value only, the writer's soft-deletes field |
| `_doc`, `_recheck`, `_reindex`, `_trunc`, `_exists`, `_null`, `_lossy`, `_big`, `_any` | keyword terms |
| `_anyn` | binary point, 2 dimensions of 16 bytes |
| `d:p` | `DoubleField`: point + sorted-numeric doc value, sortable encoding |
| `l:p`, `t:p` | `LongField`: point + sorted-numeric doc value |
| `s:p` | `KeywordField`: term + sorted-set doc value |
| `b:p` | keyword term + numeric doc value |
| `c:p`, `h:p` | keyword terms |
| `n:p` | `IntPoint` |
| `o:p` | sort paths only: sorted doc value holding the **sort key** (section 10.4) |
| `an:p`, `as:p` | sort paths only: aggregation values, sorted-numeric for numbers and dates, sorted-set for strings and booleans (section 11) |
| `_id` typed fields | as `d`, `l`, `s`, `b`, `t` above, for the key types of section 5.4 |
| `x:<idx>` | analyzed text of a path index: frequencies and norms; positions when the path index asks for phrases |

- **Every dedicated scalar field has doc values**, so a range or a large `$in` can be verified per candidate
  (`IndexOrDocValuesQuery`) instead of building a set over the whole segment. Disk is not a concern.
- No stored fields (Lucene still writes their empty files). One similarity, BM25.
- `_pk` and the version doc values use their own per-field formats, so they live in their own files, outside
  compound files: they are what must stay in memory (section 18.3). The custom formats are registered by SPI and
  are part of the format version (section 19).

## 5. CQL surface

### 5.1 Indexes

```sql
CREATE CUSTOM INDEX doc_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'sort_paths': 'age, name, address.city', 'dedicated_paths': 'status, createdAt' };

CREATE CUSTOM INDEX doc_title_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'title', 'index_analyzer': 'standard', 'query_analyzer': '...' };

CREATE CUSTOM INDEX doc_price_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'price', 'sortable': 'true' };
```

- The first index (no `path`) is the **document index**; it must exist before a path index and is dropped last.
- **Sort paths** are the only paths a query may sort or aggregate on. They are declared in `sort_paths`, or added
  later by a path index with `sortable`. The coordinator rejects a sort on any other path. A sort path cannot
  contain an all-digit segment.
- A path index binds an analyzer to paths (section 5.5), makes a path sortable, or is a vector index (section 14).
- **Cost of changing it later.** Adding or dropping an analyzer or a sort path builds a new generation on every
  node: on a dense node that is a day or more of background work and a second copy of the index (section 9.4).
  Declare sort paths and dedicated paths at creation. A vector index does not need a new generation.
- `JsonIndex` is an alias registered next to `sai` in `IndexMetadata`, with its own entry in `IndexGuardrails`:
  a per-table limit on path indexes and a node-wide limit on the size of the gossiped index status (section 10.6).
- Options: `sort_paths`, `dedicated_paths`, path allow/deny list, and the per-index settings of section 20.
  **Defaults are written into the index options at `CREATE INDEX`**, so every node uses the same values whatever
  its local configuration.
- Two `CREATE INDEX` statements racing on two coordinators can both pass a check that depends on the other
  (same path, two analyzers). Every node resolves the conflict the same way: the index with the lowest id wins,
  the other is failed on every node with a reason.

### 5.2 Queries

One custom expression, of type `text`. Binding the whole JSON (`expr(doc_idx, ?)`) is the recommended form. The
index named is always the document index; naming a path index, or two `expr` clauses, is an error.

```sql
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"address.city": "Rome", "age": {"$gte": 21}},
                                         "sort": {"age": -1, "name": 1}}') LIMIT 20;
```

Top-level keys; an unknown key is an error:

| Key | Meaning |
| :--- | :--- |
| `v` | grammar version, default 1. The coordinator refuses a version or a feature that the minimum version of the cluster does not support |
| `filter` | Data API filter: implicit `$and`, paths in escaped form |
| `sort` | `{path: 1 or -1, ...}` on sort paths; a string for a BM25 sort, an array or `{"$binary": ..}` for a vector sort |
| `after` | search-after cursor of a sorted query (section 10.4) |
| `skip` | only with `sort` on paths |
| `refresh` | `"wait_for"` (section 6.4) |
| `aggs`, `verify` | section 11 |

Operators: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$size`, `$all`, `$and`, `$or`,
`$not`, `$match`. No `$nor`, `$elemMatch`, `$regex`. Limits: `$in` up to 100 values, up to 64 filter properties,
and the **serialized expression must fit 65,535 bytes** (the internode encoding of a custom expression), cursor
and query vector included.

Operands: an object is an extended value when its only key is `$date`, `$uuid` or `$objectId`, an operator object
when all its keys are operators, and a sub-document when none starts with `$`. `$all: []` matches nothing; `$size`
takes a non-negative integer; anything else is an error.

`$not` is **not** a logical complement. As in the Data API it is pushed down to each operator: `$eq`↔`$ne`,
`$in`↔`$nin`, `$gt`→`$lte`, `$gte`→`$lt`, `$lt`→`$gte`, `$lte`→`$gt`, `$exists` and `$size` operands flipped,
`$and`↔`$or`, and `$all` becomes "lacks at least one of the values". `$not` on `$match` is an error.

A row whose document is null, invalid or deleted matches **nothing**, negations included.

Errors are `InvalidRequestException`s raised on the coordinator, with the JSON path that failed. On a replica the
expression is parsed when it is executed, never while the message is deserialized, so a replica that cannot
evaluate it answers with a failure instead of dropping the message. Each replica-side limit has its own failure
reason.

Combination with the rest of the statement:

| CQL | Behaviour |
| :--- | :--- |
| partition key `=` / `IN` | point read: no Lucene (section 10.2) |
| `token()` range | intersected with `_token` |
| `LIMIT` | page or top-K size; required with `sort` |
| `PER PARTITION LIMIT` | no effect |
| other-column predicates with `ALLOW FILTERING` | post-filter; rejected with `sort` |
| `expr` under a CQL `OR`, CQL `ORDER BY` with `expr` | rejected |
| `SELECT count(*)` | counts matching rows on the row path, up to `count_max_rows` (default 1000); beyond it the query fails and points to `json_index_count` (section 11) |
| any projection | allowed: the expression adds the JSON column to the columns the replicas read |

The guardrail that disables index queries not restricted to a partition disables `expr` range queries too.

Native syntax (`doc['address.city'] = 'Rome'`) is a later phase: it touches `Cql.g`.

### 5.3 Operators and fields

Positive operators. `T(p, v)` is the typed field of a scalar `v` at `p`; on a catch-all path, the equivalent term
or point:

| Operator | Operand | Lucene candidates |
| :--- | :--- | :--- |
| `$eq`, each value of `$in` | scalar | `T(p, v)` or the element term in `c:p` |
| `$eq`, each value of `$in` | object or array | `h:p` only: the whole value at the exact path |
| `$eq` | `null` | `_null:p` only |
| value of `$in` | `null` | `_null:p` or the null element in `c:p` |
| `$all` | any | every value as an element term in `c:p` or, for a scalar, `T(p, v)` |
| `$gt`, `$gte`, `$lt`, `$lte` | number, string, date | range on the typed field at the exact path (numbers: section 4.4; strings by their capped prefix, inclusive) |
| `$exists: true` | | `_exists:p`; a `null` value exists |
| `$size: n` | | `n:p = n`; a non-array never matches |
| `$match` | string | all the analyzed tokens in the field of the path index that covers `p` (section 5.5) |
| `$in: []` | | nothing |

A positive operator never matches a missing path. Every positive clause on `p` is OR-ed with `_trunc:p` (and the
prefixes of `p`) and with `_recheck`.

Negations are complements inside `_doc`, so a **missing path matches**:

| Operator | Meaning |
| :--- | :--- |
| `$ne v` | not `$eq v`. `$ne null` matches a missing path |
| `$nin [..]` | none of the values; `$nin: []` matches every valid document |
| not `$all [v1..vn]` | at least one `vi` is not contained |
| `$exists: false` | not `_exists:p` |
| not `$size n` | not an array of length `n`: non-arrays match |

A negation subtracts only an **exact** match: the exact form of section 4.4 for numbers, and never a document
with `_lossy:p`, `_trunc:p` or `_recheck`.

So `{"a":{"x":1}}` does not match `{"a":[{"x":1}]}`, `{"a":null}` does not match `{"a":[null]}`, and
`{"a":{"$in":[null]}}` matches both `{"a":null}` and `{"a":[null]}`.

### 5.4 `_id`

`_id` is the partition key and nothing else.

- **A top-level `_id` equality is a point read.** When the filter is a conjunction that contains `_id` with `$eq`
  or `$in` on a single-column key, the statement restricts the read to those keys (a change in `SelectStatement`,
  section 13): the replicas of each key, one round, no Lucene, no refresh lag. The rest of the filter is applied
  by the matcher. `findOne` by `_id` therefore costs a base read.
- Other uses of `_id` (ranges, `$ne`, `_id` under `$or`) are index queries.
- Single-column key: `_id` literals are converted to the column type. Ranges and sort use typed `_id` fields when
  the type maps to one below; other types support equality only. Equality is byte equality of the serialized key
  in the index and in the matcher: for `decimal`, `1.1` and `1.10` are different keys, as in CQL.
- Composite key: `_id` is not accepted in the expression; the key columns are restricted in CQL.

| CQL type of the key | JSON literal | Range and sort |
| :--- | :--- | :--- |
| `text`, `ascii`, `varchar` | string | by UTF-8 bytes |
| `tinyint` .. `bigint`, `float`, `double` | number | numeric |
| `varint`, `decimal` | number | as numbers of section 4.4 |
| `boolean` | boolean | false before true |
| `timestamp` | `{"$date": n}` | by time |
| `uuid`, `timeuuid` | `{"$uuid": ".."}` or a string | equality only |
| `date`, `time`, `inet`, `blob`, others | string in the CQL literal form | equality only |

### 5.5 Analyzers on paths

```sql
CREATE CUSTOM INDEX doc_title_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'title', 'index_analyzer': 'standard' };

-- every "text" of the elements of the array "comments", and every direct member of "labels"
CREATE CUSTOM INDEX doc_text_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'comments.*.text, labels.*', 'index_analyzer': 'english' };
```

**What is analyzed.** `path` is a comma-separated list of paths. A segment may be `*`, which matches exactly one
segment: a member name or an array position. For every path the index covers, a string is analyzed, and an array
is analyzed element by element (each string element, one level deep). Other values are ignored.

**One Lucene field per path index**, whatever the number of paths it covers:

- an index on a single path without `*` stores plain tokens;
- an index on a list or a pattern stores each token twice at the same position: plain, and prefixed with the
  **declared** path or pattern it came from (`comments.*.text`), never with the concrete position. The vocabulary
  does not grow with the length of arrays, and the field length used by BM25 is not doubled.
- Values are separated by a position gap of 100, so a phrase never matches across two array elements or two
  paths. The matcher applies the same gap.

**Queries.** `$match` on `q` is answered by the one path index that covers `q`; there is no `$match` without one.
It requires all the analyzed query tokens:

| `q` | Tokens searched | Meaning |
| :--- | :--- | :--- |
| the single path of the index | plain | all tokens in the string, or anywhere in the elements of the array |
| one of the listed paths or patterns, as declared | prefixed with it | all tokens within the values that path or pattern covers |
| the whole `path` option, as declared | plain | all tokens anywhere in the values the index covers |

A concrete positional path under a pattern (`comments.3.text`) is not a `$match` target.

Tokens are a bag across the elements of an array and across the values of a pattern, as for a multi-valued text
field in OpenSearch: `$match: "red shoes"` matches `["red hat", "blue shoes"]`.

**Rules.** Two path indexes with an analyzer may not cover the same path. `sortable` needs a single path without
`*`. A BM25 sort is possible on the single path of an index, or on the whole `path` option as declared.

## 6. Write path

`Group.handles`: `UPDATE` only. `COMPACTION` and `CLEANUP` are not handled, no flush observer or sstable component
is produced, and `notifyIndexerAboutRowsInFullyExpiredSSTables` returns false.

### 6.1 Inputs

The version of a document comes only from:

- the JSON cell given by `insertRow` / `updateRow`: a value, an expiring value or a cell tombstone. An event
  without the JSON cell is ignored;
- `partitionDelete`, which is what a CQL `DELETE` produces on these tables. Row deletions and range tombstones
  are not reachable from CQL here; they are handled the same way.

Memtables do not deliver everything: a deletion or a cell that loses to what the memtable holds can be dropped.
In those cases the document already holds the winner. The row liveness is ignored: it does not shadow cells.

### 6.2 Versions and last write wins

Writes arrive out of order (hints, repair, replay, build). The index decides with **Cassandra's own rules**, from
what the indexer receives and what the document stores in `_ver`. No base table read. Applied in this order:

1. A stored tombstone or expired document that is **purgeable** (section 7) loses to any write.
2. Higher timestamp wins. A deletion wins over a value with the same timestamp; of two deletions with the same
   timestamp, the higher deletion time is kept.
3. Same timestamp, two values: tombstone, then expiring, then live; then the higher local deletion time; then the
   lower TTL.
4. Same timestamp, expiration and value hash: the same write again; skipped.
5. Still tied (same timestamp, different values): the index cannot compare the values. It indexes the new one and
   sets `_recheck`; the next write with another timestamp clears it.

Rules 2 to 4 do not depend on the order of arrival. Rule 1 depends on time and rule 5 on arrival order: both only
produce candidates the matcher re-checks, but aggregations can differ between replicas because of them.

### 6.3 Indexer queues

```mermaid
sequenceDiagram
  participant W as write thread
  participant Q as queue of the shard
  participant I as indexer thread
  participant L as shard (Lucene)
  W->>Q: prepareWrite: reserve space (client write: or fail)
  W->>Q: Indexer: add a hidden entry (key, cell or deletion, epoch)
  W->>Q: complete(success): publish or cancel the entry
  I->>Q: take
  I->>L: look up the stored version (map, bloom, reader)
  I->>L: apply section 6.2: replace by document id, add, or skip
```

**Admission** depends on where the write comes from (`prepareWrite` receives the origin):

| Origin | Queue full |
| :--- | :--- |
| Client write on a replica | fails with an overload error before anything is persisted. The coordinator treats the replica as it treats a replica that dropped the mutation, and writes a hint (to verify in this fork; a fork change otherwise): the base tables must not diverge because an index is slow |
| Commit log replay, hints, batchlog replay, read repair, Paxos commit, streaming through the write path | **never rejected**: the write waits for space **before** it enters the write order group (a change in the write handler, section 13), so a waiting write blocks no flush. Replay feeds the indexers at their pace |

- Live writes have a guaranteed share of the node-wide budget per table. Builds, incremental builds and rescans
  have their own budget and wait when it is full; they cannot make client writes fail.
- **A failed write is never indexed.** The `Indexer` adds its entry hidden. A new callback,
  `PreparedWrite.complete(success)`, called when the memtable update returns or throws, publishes or cancels it.
  Without it an entry could describe a write the memtable never received, and hide an older row forever.
- The write thread parses nothing and never calls Lucene. Events that carry no reservation (a repeated memtable
  callback, an index that became writable during the write) are charged to an overdraft counter.

**Indexer threads** (`indexer_threads`) are **pinned to shards**: a key goes to its shard's queue, and a shard is
served by one thread (two for a large shard, by key hash). Entries of a key are applied in order without a key
lock, and a shard has one or two Lucene indexing buffers, so a refresh creates one or two segments.

- A queue has two priorities: entries of a memtable being flushed go first, then live writes, then build, stream
  and rescan entries. Section 6.2 makes the result independent of this order.
- Range operations (cleanup, split, truncate) put a barrier in the queues of the shards they touch, never in
  another table's.
- A shard whose thread is blocked longer than `shard_stall_timeout` is failed (section 6.6) instead of holding up
  flushes.

**Lookup** of the stored version of a key:

1. an in-memory map of the keys written since the last refresh of the shard (two maps swapped at refresh);
2. per segment of the shard's reader: the `_pk` bloom filter, then a term seek only where the bloom answers
   "maybe". A key that does not exist costs no seek; an existing key about one. The reader used shows tombstone
   documents.

**Update.** The lookup returns the document id. The old version is deleted by id
(`IndexWriter.tryDeleteDocument`) and the new one added; when the reader has moved on, the fallback is a delete by
a query on the `_pk` term and the full key. A deletion writes a **tombstone document**: system fields only,
soft-deleted from the start.

**Merges never run on indexer or flush threads.** Each shard's writer has a merge scheduler that only submits to
the node-wide merge executor and never stalls its caller; back-pressure comes from the shard's own backlog of
segments, through admission. The executor shares one rate limiter (section 8.1).

### 6.4 Visibility

Near-real-time, as in OpenSearch. A shared scheduler refreshes each serving shard every `refresh_interval_ms`
(default 1000) when it has pending changes. A shard that is being built is not refreshed on a timer. A search
never refreshes. A write becomes visible to index queries after its time in the queue, plus up to one interval,
plus the refresh, on each replica independently. Metrics expose the queue delay and the refresh lag.

- A delete or update not visible yet: the stale hit is rejected by the matcher on the base row.
- A new row, or a row that starts matching: missed until visible, even at `QUORUM` after a `QUORUM` write.

Three ways around the lag:

- a query restricted to a partition key in CQL, or by a top-level `_id` equality, never uses Lucene;
- `"refresh": "wait_for"`: the coordinator stamps the query with its start time. Each shard publishes a
  watermark, "every entry enqueued before T is visible". A replica request that arrives before the watermark
  passes the stamp is parked **without a thread** and re-submitted to the read stage when it does; later rounds
  of the same query pass at once. The number of parked requests is capped.

### 6.5 Durability

Each memtable gets an **epoch**: (boot counter, sequence), so a restarted node never reuses a number. Queue
entries and the documents they produce carry it in `_epoch`. A document produced by a scan of sstables only
carries 0; **an entry produced by a read that can see memtables carries the current epoch**, because it may
describe a write that is not durable yet.

- **Flush.** `getBlockingFlushTask(Memtable)` waits until the queues hold no entry of that memtable, then commits
  every shard that received one. It runs on a flush thread that the whole node shares, so it must be bounded:
  - it never runs or waits for a merge (merge-on-commit is disabled; section 6.3);
  - it waits at most `flush_wait_timeout` (default 30 s). On expiry the shards still behind are **failed** and
    the flush of the base table completes;
  - **it never throws.** Any exception fails the shard concerned and the task returns normally. The same holds for
    every sstable notification handler. An index problem cannot fail a flush or keep commit log segments.
- **An epoch is confirmed only when its sstables are live.** The commit of the shards alone proves nothing. The
  epoch is confirmed in the notification that adds the flushed sstables, or that discards the memtable when the
  flush task ran for it or it was clean. A memtable dropped without a flush (truncate) is not confirmed. The
  journal (section 9.3) keeps the **set** of confirmed epochs: a flush that failed leaves a hole, not a mark that
  stops moving.
- A commit syncs every new file of the shard and one live-documents file per segment that received deletions.
  With small shards this is tens of files and a few megabytes.

**Startup**, in this order, synchronously, before commit log replay:

1. open the journal and the shards at their last commit;
2. for every document whose epoch was allocated but not confirmed: replace it, in one Lucene commit, by a
   **placeholder** holding `_pk`, `_token`, `_recheck` and `_reindex`. Such a document may describe a write the
   base table lost (crash during a flush, periodic commit log sync, `durable_writes = false`). The placeholder
   makes the key a candidate of every query, so queries stay correct from the first moment, and it is durable:
   a second crash loses nothing;
3. commit log replay goes through the indexer as ordinary writes, in a new epoch.

After the node has joined, a background task re-indexes every `_reindex` document from its base row and removes
the marker. The work is bounded by the writes of the unconfirmed memtables. The index is queryable meanwhile.

### 6.6 Failures

| Failure | Behaviour |
| :--- | :--- |
| Invalid JSON, a document over a limit | rejected by `Index.validate` on the coordinator. A document that reaches the indexer anyway is indexed as section 4.5 says (invalid JSON: system fields only, no `_doc`) |
| Lucene rejects one document without closing the writer | a placeholder with `_recheck` is indexed for the key |
| Lucene commit fails, tragic `IndexWriter` event, a merge fails, corruption found by a search, flush wait or stall timeout, document limit of a shard reached | the **shard** is failed |
| Disk full | the shard is failed and rebuilt when space returns; an alert is raised |
| I/O error on the index files | the shard is failed; a real disk error also goes to the disk failure policy. A checksum or format error in an index file does not |

- **A failed shard** stops serving. The node's JSON indexes for the table become not queryable (the status is per
  index, not per shard), and the entry in the journal survives a restart. Entries for the shard are dropped: the
  base table has them. The other shards keep indexing.
- The shard is **rebuilt alone**: a new empty shard for the slice, live writes routed to it, a scan of the slice's
  token range (section 9.1). On a node with 64 shards that is about a sixtieth of a full rebuild, well under an
  hour.
- A per-table metric counts `_recheck`, `_trunc` and `_reindex` documents.

### 6.7 Cost and resources

On the write thread: a space reservation, an enqueue, a completion. The budget "well under one order of
magnitude" then applies to **sustained throughput**: indexer threads must keep up, or admission fails client
writes.

Estimates per document, to be measured:

| Work | Cost |
| :--- | :--- |
| Parse 1 KB | 3–10 µs |
| Per indexed value | 0.3–1 µs |
| Lookup | a map probe; one bloom probe per segment (40–60); about one term seek and one doc-value read for an existing key |
| Merges, in the background | each byte rewritten 3–4 times across the tiers, plus the rewrites that reclaim replaced versions: about 5 more at 20% tolerated deletions for a uniform update workload |

That is roughly 60–150 µs of indexer time for a 20-path document, against 20–50 µs for the replica write itself,
and proportionally more for wide documents. With 4 KB documents of 200 values the estimate is 0.3–0.5 ms: 20,000
documents per second per node then need 6 to 10 indexer threads.

**Merge throughput is what bounds sustained ingest.** Index bytes written per second ≈ ingest bytes × (tier
rewrites + rewrites for deletions): 20,000 documents per second at 3.5 KB of index each is 70 MB/s of new
segments and 280–560 MB/s of merge writes. The merge rate limit therefore has its own setting, not the
compaction throughput, and its default follows the disks (section 20). `deletes_percent_allowed` (5 to 50) trades
disk for merge work on update-heavy tables.

To measure from phase 1, on both memtable types: CPU and allocation per write for 10, 100 and 1000 values;
saturation throughput over an hour with refresh and merges on; queue delay; refresh time; commit time at flush;
segments per shard; merge bytes per ingested byte; lookup cost with a cold page cache.

**Heap.** The data is read through memory mapping. What the index keeps on heap:

| On heap | Size |
| :--- | :--- |
| Budgets: indexer queues, Lucene indexing buffers, version maps, recent vector graphs, graph compaction | settings (section 20); about a third of the heap in total at their limits |
| Live-document bitsets | 2 bits per document per open reader generation, copied on write when a segment receives a deletion after a refresh: about 0.5 GB for 2 billion documents on a node. **This grows with the index** and is the accepted exception |
| Reader state | per segment and field: about 0.5–1 MB per segment with 200 dedicated paths. Bounded because segments per shard are bounded and shards have a target size: about 50 MB per shard |
| Per query | candidates of one page, buckets under `aggregation_space`, bitmaps under `vector_filter_space` |

A node-wide budget covers (tables × shards × segments × fields), mapped files and file handles together, with a
guardrail on the number of JSON-indexed tables per node. Lucene's JVM-wide query cache is disabled; filters are
mostly per query (token intervals, expiration), so there is no query cache by default.

Threads: indexer threads; one merge executor for all tables; one build executor (not the shared index-build
executor, which SAI and repair streams need). Off-heap: shards are memory-mapped and compete with sstables for
the page cache (section 18.3).

## 7. TTL and tombstones

- **Expiration** is evaluated against the `nowInSec` of the read command, as the base table does: a document is
  live when `_ldt > nowInSec`. Segments whose lowest `_ldt` is in the future skip the check. Only the cell's
  expiration counts. A legacy cell with an invalid deletion time is indexed as not expiring, with `_recheck`.
- An expired document or a tombstone still wins against older writes until it is purgeable.
- **Purgeable** in the index: `_ldt <= now` **and** `_pb < now - index_gc_grace`. The first condition matters: for
  an expiring cell `_pb` is its write time, and a live document with a TTL longer than the grace must not be
  purged.
- **`index_gc_grace`** (default 3 hours, the hint window; at most `gc_grace_seconds`) is the index's own
  retention. The base table keeps tombstones for `gc_grace_seconds` (10 days) because it has nothing else to stop
  old data from resurrecting; the index has the base row. Keeping 10 days of expired documents would make a table
  with a 1-day TTL hold eleven times its live data in the index.
- What a shorter retention costs: after the index purged a tombstone, older data that arrives later (repair, an
  old hint, an import) is indexed as live although the base table still has the tombstone. That is a **stale
  entry**: row queries reject it on the base row; index-only counts and aggregations include it until the key is
  written again or the shard is rebuilt.
- The purge is not synchronized with the base table's. If the base purges first and a zombie resurrects, rule 1
  of section 6.2 lets it in.

What happens in the base table without telling the index:

| Event | Index |
| :--- | :--- |
| Tombstone purge, expired cell turned into a tombstone, `garbagecollect`, fully expired sstable dropped | correct |
| `only_purge_repaired_tombstones`, purge delayed by overlap | stale entries possible; row queries correct |
| `gc_grace_seconds` raised after the base purged, forced compaction ignoring `gc_grace`, `unsafe_aggressive_sstable_expiration`, scrub dropping data, a cleanup interrupted after the index deleted the range and the range coming back | the base can hold data the index hides or lacks; rebuild the shards concerned (`nodetool rebuild_index` accepts a token range) |

## 8. Index compaction

### 8.1 Merges and purge

- **Replaced versions** are hard deletes, reclaimed by a tiered merge policy with explicit settings.
- **Tombstone documents** are Lucene soft deletes kept by a retention policy while not purgeable and dropped by
  the first merge afterwards.
- **Expired documents** are hidden by the `_ldt` filter.
- A periodic **purge pass** per shard:
  - replaces expired documents by tombstone documents (system fields only): their terms and doc values stop
    costing disk and merge work at once. It works on the window `_ldt` in (last pass, now], so it does not
    re-match what it already handled; an occasional full pass covers the rest;
  - deletes purgeable documents with one delete by query on the purge condition of section 7. A document matches
    by its own fields, so the pass cannot hit a newer version;
  - asks for a merge of the segments whose purgeable soft deletes exceed a threshold.
- The merge policy is the index's own: it wraps Lucene's soft-delete retention policy, caches the retained counts
  per segment and deletes generation (Lucene's recomputes them with a query at every call), and adds the purge
  trigger.
- Segments under 64 MiB use compound files, except for the key and version files.
- Merges keep the token sort; they take Lucene's sorted merge path, whose CPU cost is part of the measurements.
- **Rate and threads.** `merge_threads` and `merge_throughput` are the index's own (section 20). Index merges and
  sstable compaction reserve disk space from the same accounting of the data directory, so the two cannot both
  count the same free space.

### 8.2 Operations

- Builds, merges, splits and purge appear in `compactionstats` under a new operation type. They are not stopped
  by sstable operations and do not mark sstables as compacting. They stop on user request (`nodetool stop`),
  truncate, drop and shutdown. Stopping a build pauses it; it never fails the index.
- **Major**: a JMX operation expunges deletions shard by shard (`forceMergeDeletes`). It needs room for one shard.
- **Verify**: a JMX operation checks the checksums of every segment.
- **Rebuild of a token range or a shard**: `nodetool rebuild_index` with a range.
- **Virtual tables**: per shard, its directory, state, documents and pending documents, segments, size, queue
  delay, refresh lag, build progress; per table, covered and pending sstables, counts of `_recheck`, `_trunc` and
  `_reindex` documents.
- The index size is part of `tablestats`.

### 8.3 Cleanup

The per-key cleanup callbacks are ignored. A new hook, `Index.Group.onCleanup`, is called when `nodetool cleanup`
of the table **has finished** a set of ranges: the index deletes by token range every document outside the ranges
the node owns or is receiving. A barrier in the queues, a delete by query, the map entries removed, and a refresh
before the barrier is released, so no lookup reads a deleted document. Cleanup that was interrupted deleted
nothing in the index.

Until cleanup runs, documents of ranges the node no longer owns stay in the shards; the size metrics report them
separately, and they do not count toward merging shards.

### 8.4 Cost for the base table

Sstable compaction is not slowed by index callbacks. This fork disables cursor compaction for any table with an
index; a change keeps it enabled when no index group handles `COMPACTION`, none produces flush observers or
sstable components, and no index asks for rows of fully expired sstables.

## 9. Build, rebuild, streaming

### 9.1 Builds

A build fills empty shards: all the shards of a new generation (`CREATE INDEX`, a change of Lucene fields, a
format major), or the shards of a token range inside the serving generation (a failed shard,
`nodetool rebuild_index`, a reconcile).

1. Create the empty shards. From now on live writes for their slices go to them (and to the serving generation,
   when a whole generation is being built).
2. Flush. Everything written before step 1 is now in sstables.
3. Scan each shard's token range in **token windows**, merged and unfiltered: each key once, already reconciled.
   Deletions that are not purgeable become tombstone documents. Each window takes the sstables that are live at
   that moment and releases them at its end, so a long build does not keep compacted sstables on disk.
4. Scan entries go through the indexer queues with the ordinary lookup. For a key that no live write touched, the
   lookup is a map probe and bloom probes: no seek. There is no set of "keys written during the build" to keep.
5. After each window the shard commits and the journal records the window. **A restart resumes at the last
   window**, after deleting the documents beyond it.
6. When every shard is done: refresh, switch in the journal, mark the indexes built.

- Builds run on the index's own executor, `build_threads` shards at a time, under `build_throughput`. A building
  shard is flushed by memory, not by the refresh timer.
- A generation build needs room for a second copy; a shard rebuild for one shard.
- **Time.** Documents of the node divided by the slowest of: scan rate, indexing rate, merge rate. For 600
  million documents of 4 KB (2.5 TB of data, 2 TB of index) the estimate is one to one and a half days with the
  default merge rate, less than half with the rate raised to what NVMe disks sustain.
- Every maintenance operation applies to both generations while two exist.

### 9.2 Streaming, repair, import

Sstables added without a memtable are recorded in the journal as **pending**, with their token bounds, before
they are live. Their incremental build scans them unfiltered and sends the entries through the queues under
section 6.2; when it commits, they become covered.

| Source | When the build runs |
| :--- | :--- |
| Bootstrap, replace | the node does not join until its pending sstables are indexed (the pre-join task waits). It joins with a complete index |
| Repair, `nodetool rebuild`, a neighbour's movement, import | the stream completes at once; the build runs in the background on the index's executor. Until it ends this replica can miss the rows of those sstables (guarantee 2) |

- A failed or stopped incremental build is retried. It never fails the index and never blocks a stream or a
  repair session.
- These builds, and every build the index starts itself, are not full rebuilds for `SecondaryIndexManager`: they
  do not mark the index failed and do not collide with each other.
- A crash leaves the sstables pending in the journal; the build resumes at startup, after the node has joined.
- **Bootstrap time** is bound by indexing: documents received divided by the indexing rate, about the time of a
  full build of the node. With the bloom filter the incremental path costs no seek for keys the node never had.

### 9.3 Journal and covered sstables

A **journal** per table holds what must survive a crash and is not in a Lucene commit: generations, shards and
their slices, directories and dedicated paths, confirmed epochs, build windows, split and truncate markers, the
highest format written, and the **sstables the index covers**. It is an append-only log with a checksum per
record, synced per record, compacted into a checkpoint now and then; two checkpoints are kept. A journal that
cannot be read means a reconcile of the whole node, never an undefined state.

An sstable is identified by its id, the length of its data file and its digest: metadata rewritten in place
(repair status, level) does not change it. States: **pending** (known, not indexed yet) and **covered**.

- An sstable flushed from a memtable is covered when it is added.
- A streamed or imported sstable is pending when it is added and covered when its build commits.
- A rewrite (compaction, anticompaction, cleanup, scrub, upgrade, relocation, split): **before** the transaction
  commits, the journal records "these outputs replace these inputs". The outputs inherit the state of the inputs.

At startup the live sstables are compared with the journal:

| Found | Action |
| :--- | :--- |
| Outputs present and inputs absent, for a recorded replacement | nothing: the notification was lost in a crash |
| A pending sstable | its build resumes |
| An sstable the journal never saw (restored, copied in, written by an offline tool) | **reconcile** its token range |
| A covered sstable missing with no replacement recorded | **reconcile** its token range |

**Reconcile** of a token range makes the index agree with the base table for that range, whatever happened: every
key of the base table in the range is re-indexed from its merged row, replacing the stored version
unconditionally, and every document of the range whose key has no base row is deleted. It runs in the background,
after the node has joined, with the index queryable: stale entries are filtered by the matcher. When the ranges
cover most of a shard, the shard is rebuilt instead. With levelled compaction an sstable covers a small slice;
with size-tiered compaction a restored sstable can cover the ring, and the reconcile is a rebuild.

### 9.4 Path indexes

A Lucene document cannot gain an indexed field in place, so adding or dropping a path index with an analyzer or
`sortable` builds a new generation; **the current one keeps serving every query that does not use the new
index**. Path indexes created close together are coalesced into one build. A new path index becomes queryable on
a node at that node's switch; a query that uses it needs enough switched replicas for its consistency level
(section 10.5). If the build fails, only the new path indexes are failed.

Builds are staggered: at most `generation_build_concurrency` nodes per rack build a generation at the same time,
coordinated through the gossiped index status. A cluster of 200 nodes then needs weeks for a new sort path, which
is the reason to declare them at creation.

A vector index is built and dropped without a new generation (section 14.2).

## 10. Read path

Two paths reach the index:

| Path | Used by | Replicas | Rows come from |
| :--- | :--- | :--- | :--- |
| **Range read** with the custom expression | unsorted filter queries | the replicas of the consistency level, per range | the replicas that searched |
| **Search verb**: search, then fetch | sorted queries, BM25, vector search, `json_index_count`, aggregations | one queryable replica per range | point reads by key at the requested consistency level |

### 10.1 Plan

`JsonIndexGroup.queryPlanFor` returns one plan for the whole expression.

- **Indexes of the plan**: the document index and only the path indexes the expression uses (a `$match`, a sort
  on a path added by `sortable`, a vector or BM25 sort). The coordinator filters replicas by the status of these
  only, so a path index being built does not affect queries that do not use it.
- **Fingerprint.** The coordinator adds to the expression a fingerprint of the definitions it used: those
  indexes, and the options of the document index that shape fields. A replica accepts it when its serving
  generation contains them, and fails the read with `IndexNotAvailableException` otherwise.
- The expression is built through `Index.customExpressionFor` on coordinators and on replicas (a change to the
  deserialization of row filters). Its `isSatisfiedBy` runs the matcher.
- A range command with a custom expression and no plan on the replica fails instead of scanning.
- **Row estimate.** The plan estimates the matches of the query from the coordinator's own shards (document
  frequency or point count of the most selective clause, scaled to the ring) and gives it to the range-read
  machinery (`getEstimatedResultRows`, `shouldEstimateInitialConcurrency`). Without it this fork starts every
  page on `cores × 10` ranges, which on a large cluster is most of the nodes.

### 10.2 Point reads

A query whose CQL restrictions, or top-level `_id` equality (section 5.4), give the full partition key is a
single-partition read. This fork skips index plans for it: each replica reads the row and applies the matcher.

- Always fresh; one read. No index status is involved.
- Replica filtering protection, read repair and speculative retry apply. Correct at `SERIAL`.

### 10.3 Unsorted filter queries

**Coordinator.** A standard range read at the requested consistency level, shaped by the estimate:

| Estimate | Rounds |
| :--- | :--- |
| the page fills within a few ranges | starts on the few ranges that should fill it and grows; the limit sent to a replica that serves several ranges of a round is its share of the page, with a margin, not the whole page (a change to grouped range reads, section 13) |
| few matches in the whole ring | one round: every replica receives all its ranges in one request and returns at most `limit` rows; the coordinator merges by token |

Replica filtering protection is enabled: the coordinator asks the silent replicas for each returned key, merges,
and re-evaluates the filter with the matcher. It warns and then fails past its cached-rows thresholds. A replica
that fails or times out with an index error has its ranges sent to another queryable replica once.

**Replica.** One search per request over the shards that intersect its ranges, in ring order:

- The ranges become sorted, disjoint doc-id intervals per segment (the shard is sorted by token).
- Token order holds inside a segment only. The searcher advances through **token windows**: for each window it
  collects the matches of every segment and merges them by token, then key bytes. The window grows while it
  yields too few rows and is bounded in hits, so the memory of a request is bounded by its page.
- The lead clause is chosen by cost; the other clauses verify candidates from doc values where they have them.
- For each hit the replica reads the row with the JSON column, applies the matcher and returns the row as stored.
  A rejected candidate does not count against the tombstone thresholds of the read.
- One searcher per request, released when the iterator closes; never kept across pages.
- **Bounds.** The readers are wrapped so that the read's deadline interrupts term enumerations and point
  traversals. Two guardrails fail the request with their own reasons: `max_docs_visited` and
  `max_rejected_candidates` (candidates read and rejected by the matcher, `_recheck` and `_trunc` documents
  included).

**Cost of a page** on a replica: per shard it opens, the matches of the lead clause inside the token windows,
plus a fixed cost per segment and clause (about 50 segments per shard). It does not depend on the page number.
Shapes that degrade toward a scan of the window, and are stopped by the guardrails: filters made only of
negations when few rows qualify (`$exists: false`, `$ne`), `$nin` with many values, and paths with many `_trunc`
documents. A warning is returned for a negation-only filter.

**Read repair.** Range reads of this fork group ranges per replica by default, and that path repairs nothing.
With grouping disabled (a system property, or DSE compatibility) range reads repair, and send one request per
range. Monotonic reads hold for point reads only.

**Paging.** Standard `PartitionRangeQueryPager`: the next page starts after the last key. Pages never repeat a
key; a row that changes during paging may be missed or included.

### 10.4 Sorted queries: search, then fetch

```mermaid
sequenceDiagram
  participant C as coordinator
  participant R as one replica per range
  participant B as replicas of each key
  C->>R: search: filter, sort, cursor, K, exact ranges
  R-->>C: top K entries: sort key, token, partition key
  C->>C: merge, keep the best K plus a margin
  C->>B: read those rows by key, at the requested consistency level
  B-->>C: rows
  C->>C: matcher, recompute sort keys, final order and limit
  C->>R: more entries after the last one, if rows were dropped
```

- **Search.** A new internode verb. The coordinator picks one queryable replica per range and sends each replica
  **exactly the ranges it was chosen for** (routing below). A replica that fails or times out has its ranges sent
  to another queryable replica. The answer holds entries, not rows: for `LIMIT` 1000 on 200 nodes the coordinator holds
  at most 200,000 entries of about 100 bytes (a third of that with one rack), not 200,000 documents.
- **Fetch.** Point reads by key at the consistency level of the statement, with everything a point read has:
  freshness, read repair, replica filtering protection. A row that no longer matches, or whose recomputed sort
  key falls outside the page, is dropped, and the coordinator asks for more entries. Sorted queries are therefore
  **not limited to `ONE`**, and the rows returned are as consistent as a read by key. `SERIAL` is rejected.
- **Sort key.** Each sort path has one sorted doc value, `o:p`: a type byte followed by an order-preserving
  encoding of the value (numbers as sortable `double` then exact `long`; strings by their first
  `sort_key_bytes` bytes, default 256; dates; booleans). The order **is defined on this key**, in the index and in
  the matcher, so the index order needs no approximation. A query with several sort paths is one Lucene sort on
  `(o:p1, o:p2, …, _token)`: any number of keys, with native search-after.
- **Order.** Missing, null, number, string, object, array, boolean, date; descending reverses everything. Objects
  and arrays are unordered among themselves. Strings by UTF-8 bytes of their first `sort_key_bytes`. Ties: token,
  then key bytes, ascending in both directions; documents with the same token (a hash collision) are ordered by
  the replica outside Lucene.
- **`_recheck` and `_trunc` documents** of the sort paths have no usable sort key. The replica reads those rows
  (inside its ranges and the filter), computes their keys and merges them, up to `max_rejected_candidates`.
- **Paging.** Top-K queries are not pageable by the native protocol. Deep paging is explicit:
  `"after": [<sort keys>, <token>, <key>]`, at most a few hundred bytes per sort path. `skip` is served as a top
  (skip + limit) of entries, bounded by `search_merge_space` on the coordinator (replicas × (skip + limit) ×
  entry size). Pages are not a snapshot.
- A sorted query without `LIMIT` is rejected.

**Routing: one copy of the data, on as few nodes as possible.** Each range must be searched once, and the
replication factor (typically 3) gives a choice of replicas. Choosing them range by range would contact
practically every node and make each search a third of what it holds. The coordinator instead covers the ring
with **whole nodes**:

- with `NetworkTopologyStrategy` and at least as many racks as the replication factor, every rack holds exactly
  one replica of every range. The coordinator picks **one rack** of the datacenter and asks each of its nodes for
  all the ranges it replicates. A third of the nodes are contacted, each searches everything it has, and nothing
  is searched twice;
- otherwise it builds a cover greedily: the node that replicates the most ranges not yet assigned, until the ring
  is covered. About `N / RF` nodes for single-token rings, more with vnodes;
- the rack, or the first node of the cover, rotates per query, so the load spreads over all replicas;
- a node that is down, not queryable or failing has its ranges given to their other replicas, which then search
  only part of what they hold.

So a search-verb query costs **one copy's worth of work**, on `N / RF` nodes, and the cluster serves `RF` such
queries side by side. This holds for sorted queries, BM25, vector search, counts and aggregations.

**Cost.** Each contacted node searches for its top K; the fetch is K point reads. Adding nodes spreads one copy
over more machines: latency drops, and throughput grows with the nodes as long as a query's cost per node is
dominated by its data and not by fixed costs (section 18).

### 10.5 Consistency levels

| Level | Unsorted filter | Point read | Sorted (the fetch) |
| :--- | :--- | :--- | :--- |
| `ONE` | one queryable replica by snitch order, possibly in another datacenter when the local ones are building | as a base read | as a base read |
| `LOCAL_ONE` | one queryable replica of the local datacenter | as a base read | as a base read |
| `TWO`, `THREE`, `QUORUM`, `LOCAL_QUORUM` | that many queryable replicas, with replica filtering protection | as a base read | as a base read |
| `EACH_QUORUM` | as `QUORUM`; a datacenter still building shows up as an unavailable error | as a base read | as a base read |
| `ALL` | fails while any replica is building | as a base read | as a base read |
| `SERIAL`, `LOCAL_SERIAL` | runs as `QUORUM` / `LOCAL_QUORUM` without Paxos | linearizable | rejected |

- The **search** of a sorted query, a count or an aggregation always reads one queryable replica per range, in the
  local datacenter for `LOCAL_*` levels.
- When too few replicas have a queryable index the read fails with `INDEX_NOT_AVAILABLE` or
  `INDEX_BUILD_IN_PROGRESS`.
- **Availability.** A node whose index is not queryable counts as down for index queries. A ring-wide query at
  `QUORUM` with RF 3 fails when two replicas of any range are down or not queryable. This is why a failure
  concerns one shard and is repaired in well under an hour (section 6.6), and why generation builds keep the
  current generation serving. An operator option, `degraded_index_reads`, lets a coordinator serve a range from
  fewer queryable replicas than the level asks, with a client warning.
- No level gives read-your-writes inside the refresh window for a filter query.

### 10.6 Index status

Through `SecondaryIndexManager.makeIndexQueryable` / `makeIndexNonQueryable`, gossiped by `IndexStatusManager`.

- `isQueryable`: `BUILD_SUCCEEDED`; a peer whose status is unknown to a coordinator that just restarted is tried,
  and the replica answers with a clean error if it is not queryable.
- A failed shard makes the JSON indexes of the table non-queryable on that node until the shard is rebuilt.
- **Startup.** Before gossip starts the node's JSON indexes are not queryable. They become queryable when the
  shards are open and the placeholders are in place (section 6.5): minutes, not a rebuild. Nothing unbounded runs
  before the node joins, except the indexing of a bootstrap.
- A coordinator can hold a peer's old status after that peer restarts: peers reset a node's index statuses when
  its gossip generation changes (a change in `IndexStatusManager`), and a replica checks its own status on every
  read.
- All the index statuses of a node share one gossip value, which the serialization limits to 65,535 bytes;
  exceeding it would break the node's gossip. `CREATE INDEX` is refused when the value of any node would pass
  48 KiB, and `IndexStatusManager` checks the size before publishing.
- **A node receiving a datacenter rebuild** (`nodetool rebuild`) reports its JSON indexes as building until the
  operation ends when `rebuild_marks_index_building` is set, so `LOCAL_*` queries fail instead of returning partial
  results. By default it behaves as base reads do: no traffic before the rebuild completes.

## 11. Counts and aggregations

Index-only work goes through the search verb: one queryable replica per range, one message per replica with its
exact ranges, retried on another replica on failure, merged on the coordinator. Each token range is aggregated by
one replica, so replicated data is counted once.

**Count.** `SELECT json_index_count(doc) FROM t WHERE expr(...)` returns the number of index documents that match
the filter: one Lucene count per shard. It is approximate: it reflects the refresh lag, stale entries (section 7)
and the candidates that the matcher would reject (lossy strings, `_trunc` documents). `SELECT count(*)` is exact
and bounded (section 5.2).

**Aggregations** (later phase): OpenSearch-style, on **sort paths**.

- **Arrays are flattened, for aggregations only**: `an:p` and `as:p` hold every scalar reachable at `p` with
  arrays traversed at any level, duplicates kept for numbers, as OpenSearch does.
- **No global ordinals.** A terms aggregation counts per segment: a dense array when the segment has few distinct
  values, otherwise a hash map, both under `aggregation_space` per request; segments are merged by term bytes.
  A request that would exceed the budget fails. High-cardinality terms aggregations are therefore bounded, not
  unlimited.
- **Approximate by default**, for the same reasons as the count.
- **`"verify": true`.** The replica reads every matching row, drops what the matcher rejects and aggregates the
  values of the stored JSON. One base read per match: refused when the estimated matches exceed
  `verify_max_rows` (default 1,000,000 cluster-wide).
- Sub-aggregations are not supported in the first version.
- The read deadline cancels the search on the replica.

| Aggregation | Partial result of a replica | Merge | Error |
| :--- | :--- | :--- | :--- |
| count, sum, min, max, avg, stats | count, sum, min, max | sums and extremes | `double` arithmetic |
| terms | the top `shard_size` buckets with typed keys, the count of the last one, the count of the others | sum per key; the coordinator holds replicas × `shard_size` buckets | reported per bucket and in total, as OpenSearch |
| histogram, date histogram | counts per bucket | sum per bucket | none |
| cardinality | HyperLogLog sketch | sketch union | sketch error |
| percentiles | two HDR histograms, for negative and positive values | histogram sum | histogram resolution |

Mixed types at a path: numeric aggregations read `an:p` and ignore strings; terms aggregations read both and
keep typed keys. Sketches carry a format version and use libraries already in the build.

The result is OpenSearch's response JSON in one `text` cell: `SELECT json_index_aggs(doc) FROM t WHERE
expr(...)`.

## 12. Lifecycle

| Event | Behaviour |
| :--- | :--- |
| Drop table, drop the document index | close and delete the generations, status `DROPPED` |
| Add or drop a path index | section 9.4 |
| Truncate | see below |
| Restart | section 6.5, then section 9.3 |
| Snapshot | see below |
| Decommission, range movement | streaming on the receiver, cleanup on the others, shards merged or split as they shrink or grow |
| Failure | section 6.6 |

**Truncate.** The base table switches out its memtable, drops the sstables older than the truncation and calls the
index's truncate task. Writes that arrived after the switch survive in the base table, so they must survive in
the index, including those that had lost to a document the truncate removes:

1. on the truncation notification, record a marker with the truncation time in the journal; pause builds;
2. in the truncate task, which runs after the sstables are dropped: a barrier in the table's queues; entries of
   the memtable that was switched out are dropped;
3. delete every document of every shard (`IndexWriter.deleteAll`), drop the vector stores, clear the version
   maps, **refresh**, then release the barrier;
4. scan the table, which now holds only what survived, and index it through the queues, with the current epoch;
5. clear the marker.

At startup a marker means the truncate did not finish. If the base table still has sstables older than the
truncation time, the truncate never happened for the base table either: the marker is cleared. Otherwise steps 2
to 5 run, in the background after the node has joined; the table then holds only survivors, so the scan is small.

**Snapshots** (phase 2). A snapshot already flushes, and the flush commits every shard. A new hook on `Index`
then hard-links into the snapshot the files of that commit of each shard, the vector stores and a checkpoint of
the journal. Restoring the sstables and the index files of one snapshot together needs no rebuild: the journal's
covered set matches the restored sstables. Restoring sstables alone is a reconcile (section 9.3). Incremental
backups do not include the index.

**Storage.** `<data directory>/<table>/json_index/<generation>/<shard>/`, in the data directory that owns the
shard's slice (section 3.1), plus the journal in the first directory with a copy in a second one.

- Sstable listing and startup cleanup ignore the directory.
- Files are memory-mapped. Lucene 9.8 uses its newer mapping implementation on JDK 19 to 21 only; on the other
  supported JDKs it maps in chunks of 1 GiB. Mapped files: about 20 per segment, so about
  shards × 50 × 20 per table: 64,000 for a node with 64 shards. `vm.max_map_count` must allow it; the number is
  reported.
- Index reservations for merges, builds and splits go through the free-space accounting of the data directory
  that sstable compaction uses.

## 13. Changes outside the index

| Change | Needed for | Phase |
| :--- | :--- | :--- |
| Alias `JsonIndex` in `IndexMetadata`; entry in `IndexGuardrails` | `CREATE INDEX` | 1 |
| A custom index expression adds its target column to the queried columns | projections that omit the JSON column | 1 |
| Row filter deserialization builds a custom expression through `Index.customExpressionFor`, lazily | point reads; clean replica errors | 1 |
| A range command with a custom expression and no plan fails on the replica | mixed states | 1 |
| The no-op index created for an unknown class is not queryable | mixed versions | 1 |
| `PreparedWrite.complete(success)`, called after the memtable update | a failed write is not indexed | 1 |
| Write handler: non-droppable origins wait for index admission before entering the write order group | replay, hints, Paxos commit, streams | 1 |
| Coordinator hints a replica that rejected a write on index admission (if not already the case) | no base divergence | 1 |
| `SelectStatement`: top-level `_id` equality becomes a key restriction | `findOne` by `_id` | 1 |
| Grouped range reads: per-replica limit proportional to its ranges; one-round mode; retry of a replica's ranges on an index error | unsorted queries at scale | 1 |
| `IndexStatusManager`: size check, reset of a peer's statuses on restart | gossip safety, restarts | 1 |
| Operation type for index builds and maintenance | `compactionstats`, `nodetool stop` | 2 |
| `Index.Group.onCleanup`, called when cleanup finishes | cleanup | 2 |
| Sstable replacement recorded before the transaction commits (a hook in the lifecycle transaction) | covered sstables | 2 |
| Index reservations in the directories' free-space accounting; index size in `tablestats` | disk space | 2 |
| Cursor compaction condition (section 8.4) | compaction speed | 2 |
| Snapshot hook on `Index` | snapshots | 2 |
| `nodetool rebuild_index` with a token range; virtual tables | operations | 2 |
| Search verb: per-replica range lists, entries, coordinator merge and fetch; `SERIAL` rejected, `LIMIT` required | sorted queries, count, aggregations, BM25, vector | 4 |
| `json_index_count`, `json_index_aggs` functions | counts, aggregations | 4, 5 |
| A second Lucene, relocated, in the build (section 19) | format upgrades | first release that changes the Lucene codec |
| Grammar and restrictions for JSON paths | native syntax | 7 |

Existing hooks used as they are: `Index.prepareWrite`, the sstable and truncation notifications, the truncate
task, `getPreJoinTask`.

Dependencies: Lucene 9.8 `core` and `analysis-common`, jvector, and the sketch libraries already in the build. The
bloom filter on `_pk` is the index's own postings format, not `lucene-codecs`. The relocated previous Lucene of
section 19 is a new artifact and needs approval when it first becomes necessary.

## 14. Lexical and vector search (later phase)

### 14.1 Lexical

- `$lexical` is one reserved top-level field with one analyzer: a path index on `$lexical`. Any other path can
  have an analyzer too (section 5.5). `$match` is the AND of the analyzed query tokens; the BM25 sort scores
  documents containing any of them.
- BM25 is Lucene's default similarity. A BM25 sort runs as section 10.4: the entries carry the **score** computed
  by the replica, the coordinator orders by it and fetches the rows. The score cannot be recomputed from the row.
- **BM25 statistics are local.** Document frequencies and field lengths are those of one shard of one replica;
  there is no step that collects statistics across shards or nodes (OpenSearch's `dfs_query_then_fetch`). So:
  - the same document can score differently depending on the shard and the replica that scored it, and the
    replica chosen for a range can change between two runs of a query;
  - replaced versions and expired documents count until a merge or the purge pass removes them;
  - the score belongs to the indexed version, even when the fetched row is newer.

  Shards hold random slices of the ring of similar size, so their statistics converge; the effect matters on
  small tables and rare terms.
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
  `construction_beam_width`.
- **Values.** An array of exactly `dimension` numbers, or `{"$binary": "<base64 of little-endian float32>"}` as
  the Data API accepts, in documents and in queries. `Index.validate` rejects other values, non-finite numbers,
  values that overflow a `float`, and the zero vector with `cosine`. The vector hash is computed on the `float`
  bits, so `[0.1]` and `[0.10]` are the same vector.
- **Dimension.** jvector has no maximum. The practical ceilings are the query expression (65,535 bytes: about
  3,000 dimensions as text, about 12,000 as `$binary`) and cost, which is linear in the dimension: the recent
  graph, the codebook (256 × dimension floats), disk. A guardrail, `vector_max_dimension` (default 8,192), states
  it.
- **The path of a vector index is not flattened** by the document index: only its `_exists` term. Filters other
  than `$exists` on that path are rejected.
- `after` and `skip` are rejected with a vector or BM25 sort. `LIMIT` is capped by `vector_max_limit` (1,000).
- `$vectorize` is the client's business.

**Vectors are not Lucene fields.** Lucene document ids change at every update and merge, every update rewrites
the whole document, and Lucene 9.8 has no product quantization. Each shard slice has one **vector store** per
vector index, beside its Lucene index. **Vector stores do not belong to a generation**: a new generation of the
Lucene index (a new analyzer, a new sort path, a format major of the Lucene side) reuses them; its documents carry
the same vector ids.

```mermaid
flowchart LR
  D[Lucene document<br/>_vord = vector id<br/>_vvh = vector hash] -. vector id .-> IT
  subgraph vector store
    IT[id table<br/>id to segment, ordinal]
    R[recent graph<br/>on heap + vector log]
    S1[(graph segment)]
    S2[(graph segment)]
    R -->|frozen| S1
    S1 --> C[graph compaction]
    S2 --> C
  end
```

**Files of a store**, all memory-mapped except the recent graph:

| Part | Content |
| :--- | :--- |
| Id table | fixed-width array indexed by vector id: segment and ordinal, or "recent", or "dead". 8 bytes per id ever allocated; rewritten in place by freeze and compaction for the ids they move |
| Recent graph | mutable jvector graph on heap with raw vectors; concurrent adds and searches. Each addition is appended to the **vector log** (id, key, token, vector) |
| Graph segment | an immutable jvector graph file with the node's vector in **NVQ** form inline (when smaller than the raw vector), the neighbours' quantized codes next to the edges (**FusedPQ**), and the full vectors as jvector's separated feature, read by compaction, training and exact scoring only |
| Per segment, by ordinal | vector id, token, local deletion time, key. The token and the expiration let a search reject a node without touching Lucene or the base table |
| Per segment | a bitmap of dead ordinals, copy-on-write, mapped |
| Backfill file | for a store built on existing documents: key → (vector id, hash), sorted by token, written once by the build scan |

NVQ and FusedPQ exist in the jvector this fork ships and SAI can write them, but both are off by default in SAI:
their recall at 1,536 and 3,072 dimensions is an exit criterion of the phase.

**Codebook.** FusedPQ needs a 256-cluster product quantization. One codebook per vector index per node, trained
when the node holds `vector_pq_training_vectors` vectors (default 64,000), and retrained when the stores have
grown tenfold; the code size is derived from the dimension and capped (192 bytes), not taken from the source
model, because the fused feature costs code size × graph degree per vector. A segment records the codebook it
uses; only the codebooks in use are on heap. Segments frozen before the first training have no fused codes and
are searched exactly; they are small.

**Segment size.** A search visits every segment of the shards it covers, so the design aims at **one or a few
segments per store**:

- graph compaction merges by size tiers up to `vector_max_segment_vectors`;
- how large a segment can be depends on how compaction is done (below). With the rebuild path the default is
  what `vector_compaction_space` allows, about 6 million vectors of 1,536 dimensions for 4 GiB; with jvector's
  compactor, tens of millions;
- segments of a store are searched in parallel on the search executor.

**Writes.** The indexer thread already holds the stored document of the key:

| Case | Lucene document | Vector store |
| :--- | :--- | :--- |
| Update that leaves the vector unchanged (same hash) | rewritten with the same vector id | nothing |
| New or changed vector | new vector id | add to the recent graph and the log; mark the old id dead |
| Vector removed, row deleted | no vector id | mark the old id dead |
| Purge, cleanup by range | deleted by query | the pass first collects the vector ids of what it deletes and marks them dead |
| Truncate | everything deleted | stores dropped |

The old id comes from the document's doc value or, for a document not rewritten since the store was built, from
the backfill file. Marking dead is one id-table read and one bit. Updates of other fields, the common case, cost
nothing in the vector store.

**Search on a replica** answers the search verb with entries (approximate score, token, key); no row is read:

1. In each segment and in the recent graph: traversal with the fused codes, then a re-score of the best
   candidates from their NVQ vectors. The accepted-nodes set rejects dead ordinals, ordinals whose token is
   outside the replica's ranges, and expired ones. It also counts the nodes visited and checks the deadline: a
   search that runs away is cancelled from inside.
2. The candidates of all segments and shards are merged by score into one bounded heap; each segment's search is
   closed before the next result is needed, and resumed at most `vector_max_resumes` times.
3. The coordinator merges the entries of the replicas, fetches the rows of the best K plus a margin by key, applies
   the matcher, and **recomputes the similarity from the vector of the stored row** with jvector's similarity
   functions on `float` values. A stale graph entry cannot return a wrong row or a wrong score.

With the routing of section 10.4 a contacted node is normally asked for **all** its ranges: its graphs are
searched whole, with no token filter and no over-query. Only a node covering for a failed one searches graphs of
which it wants a part, and pays an over-query for those.

**Filters.** Chosen per segment, from the estimated matches of the filter in that segment:

| Matches in the segment | Strategy |
| :--- | :--- |
| few (up to `vector_exact_max_matches`) | no graph: read the full vector of every match and score it exactly |
| intermediate | one pass over the Lucene matches reads each `_vord`, looks it up in the id table and sets a bit in the bitmap of its segment; the bitmaps are the accepted nodes. Heap: one bit per vector of the store, under `vector_filter_space` |
| most of the segment | search without the filter and check each candidate against the Lucene filter by key; resume until enough survive |

When the estimate is wrong (a filter that excludes exactly the neighbourhood of the query), the visit counter
stops the graph search and the segment falls back to the first strategy if the matches allow it; otherwise the
replica returns what it has with a warning.

**Graph compaction.**

- **Rebuild, the first implementation**: as SAI does at sstable compaction. The output graph is built from the
  full vectors of the live nodes, with the graph and the codes on heap during the build (about 600 bytes per
  vector, under `vector_compaction_space`), then written with any layout. It accepts sources of any kind.
- **jvector's compactor, once measured**: it merges on-disk graphs with about 12 bytes of heap per vector. As
  shipped it has limits the design must work around: it is marked experimental; it needs the full vectors in the
  graph file (which is why they are stored as jvector's separated feature); it requires all sources to have the
  same features; it retrains a codebook for each output, reading up to 128,000 sample vectors on heap; it does
  not carry NVQ to its output, so a second pass re-adds it; and without the upper layers of the graph it takes a
  slower path; its memory budgets derive from the heap and it uses a process-wide thread pool unless given one. Adopting it needs either upstream changes or those workarounds, and measurements.
- Compaction renumbers ordinals. It writes the new segment, then updates the id table for the ids it moved.
- Policy: tiers of 4; a segment is also compacted when its dead fraction passes
  `vector_compaction_dead_percent`. A vector is rewritten about twice before it reaches a full-size segment.
- Graph compaction has its own threads and heap budget.

**Durability.** One protocol for freeze, compaction and commit:

1. a new segment is written and synced, then the id table entries it covers;
2. at each commit of the shard, the vector log is synced first; then Lucene commits, and the commit records the
   set of segments of the store and the highest vector id allocated;
3. only after that commit are the log truncated up to the frozen ids and the replaced segments deleted.

At startup: segments not named by the commit are deleted; the log is replayed into the recent graph; every id
above the committed highest id is dead; the vector ids of the documents that section 6.5 turns into placeholders
are marked dead **before** those documents are replaced. Dead bitmaps are saved with the commit. A store that is
missing or corrupt is failed and rebuilt alone by the scan below; the rest of the index keeps serving.

**Creating a vector index needs no rebuild of the Lucene index, and no update of it.**

1. The index becomes writable: live writes add their vectors and carry the vector id in their document.
2. Flush, then scan each shard's token range in windows (section 9.1). For each row whose stored document has no
   vector id for this store, the vector is added to the store and `key → (id, hash)` is appended to the
   **backfill file**, in token order.
3. When every shard is done the index is queryable on that node.

A search result leads to its key through the segment, so queries never need the backfill file. Writes use it only
to find the old id of a document that was not rewritten since. Dropping a vector index deletes its stores. A
store is identified by the index id and a creation counter: an index dropped and created again under the same
name never reads the old ids.

**Shard split and merge.** The store of a split shard is rebuilt as two stores from the full vectors, in the
background, while the old store serves both halves filtered by token; jvector's compactor has an N-to-M mode
that could do it without a rebuild.

**Builds, streaming, bootstrap.** Vectors of scanned and streamed rows go through the indexer like writes. Graph
construction costs 1–2 ms of CPU per vector at 1,536 dimensions: 100 million vectors take one to two hours on 32
cores, plus compaction. It runs on its own threads (`vector_build_threads`). A bootstrapping node may join with
its vector indexes still building (not queryable) while everything else is queryable.

**Cost model.** A query is searched on one copy of the data: `N / RF` nodes, each traversing all its segments,
a few hundred graph nodes per segment, each node read being about 8 KB (fused codes and NVQ) at 1,536
dimensions. The graph files do not fit in memory at this scale, so a traversal is mostly random reads from NVMe,
as in DiskANN: that is what FusedPQ and inline NVQ are for.

Vector search at billions of vectors is sized with **tens of machines**; these are estimates for 5 billion
vectors of 1,536 dimensions at RF 3, with 6-million-vector segments searched in parallel:

| | 48 nodes | 96 nodes |
| :--- | :--- | :--- |
| Vectors per node | 312 million | 156 million |
| Disk per vector | about 14 KB: full vector 6.1 KB, NVQ 1.6 KB, fused codes 6.1 KB at degree 32 and 192-byte codes | same |
| Vector stores per node | about 4.4 TB, of which 2.5 TB is read by searches | 2.2 TB, 1.25 TB |
| Nodes searched per query | 16 (one rack) | 32 |
| Segments per node | about 50 | about 25 |
| Random reads per query per node, nothing cached | about 15,000 | about 7,500 |
| Latency of the search on a node | one segment traversal, about 30 ms at 100 µs per read, when `search_threads` covers its segments | same, with half the threads |
| Queries per second, per rack | search threads of a node ÷ (segments × time per segment): about 10 with 16 threads | about 20 |
| Queries per second, cluster | 3 racks: about 30 | about 60 |

- Throughput grows with the nodes and with the replication factor; latency is set by one segment traversal as
  long as a node has threads for its segments. More memory raises both: the hot part of the graph files stays in
  the page cache.
- Larger segments (jvector's compactor) divide the segments per node, and the reads and threads with them: that
  is the next step in efficiency, not a precondition.
- Beyond that, a query could be routed to a subset of segments (segments cut by coarse cluster instead of by
  time); jvector has the clustering code but no such index.
- The phase measures recall, reads per query and latency on such a cluster before any figure is promised.

**Heap of the vector stores:**

| On heap | Bounded by |
| :--- | :--- |
| Recent graphs: raw vectors and graph nodes, about 6.5 KB per vector at 1,536 dimensions; twice a store's share while it is being frozen; the id-to-key map of the recent vectors | `vector_recent_space`, across all vector indexes |
| Codebooks in use: one per vector index, about 2 MB at 1,536 dimensions | the dimension |
| Searchers | a pool per search thread, not one per segment |
| Per query | visited sets; the filter bitmaps under `vector_filter_space` |
| Graph compaction | `vector_compaction_space` |

jvector's variant of the on-heap graph that reads vectors from a file instead of holding them (experimental)
would cut the recent graph to about 0.5 KB per vector; it is an option to measure. The graphs are built without
jvector's upper layers, which it keeps on heap in proportion to the vectors; the setting is passed explicitly to
every build, because jvector's process-wide default is the opposite. Segment files are read through Cassandra's
file handles, as SAI does, not jvector's default reader.

**Reuse.** SAI's vector code that does not depend on sstables or row ids can be shared: vector value storage,
compression and source-model policies, memory estimation, validation.

## 15. Data API coverage

| Data API | Index |
| :--- | :--- |
| `$eq`, `$in`, `$all`, `$ne`, `$nin` | section 5.3 |
| `$gt`, `$gte`, `$lt`, `$lte` | points and doc values at the exact path |
| `$exists`, `$size` | `_exists`, `n:p` |
| `$and`, `$or`, `$not` | boolean query, `$not` pushed down |
| equality on arrays and sub-documents | `h:p`: the whole value at the exact path |
| positional paths (`a.0.b`) | catch-all fields: filters only |
| `$date`; `$uuid`, `$objectId` | `t:p`; strings |
| `_id` | partition key; equality is a point read (section 5.4) |
| sort on several paths, `skip`, limit, `findOne` with sort | section 10.4, on declared sort paths |
| `countDocuments` with `upperBound` | `SELECT count(*)`, bounded by `count_max_rows`; the failure past the bound plays the role of `moreData` |
| `estimatedDocumentCount` | table estimates, or `json_index_count` without a filter |
| `$lexical`, `$match`, `$vector` with `$binary`, hybrid | section 14 |
| `includeSimilarity`, `includeScores`, `includeSortVector` | the coordinator has the similarity and the score of each returned row; exposing them as a selectable function is part of phase 6 |
| document limits | rejected at validation, as the Data API does (section 4.5) |
| projection, update operators, `findOneAnd*`, `$vectorize` | not index features: coordinator or client |

Differences from the Data API:

- writes are visible to index queries after the indexing and refresh delay, except point reads, `_id` equality and
  `"refresh": "wait_for"`;
- sort and aggregations work only on declared sort paths; the Data API sorts on any path in memory, up to 10,000
  matching documents;
- sorted queries have a cursor and no limit of 10,000 sorted documents;
- sort order: objects and arrays are groups of their own, unordered inside. Strings sort by UTF-8 bytes of their
  first 256 bytes. Ties are broken by token and key;
- `_id` is the partition key with its CQL type;
- several vector indexes per table, on any path, up to 8,192 dimensions by default; the Data API has one, on
  `$vector`, up to 4,096;
- numbers are `long` or `double`; the Data API compares exact decimals. Two decimals that differ beyond the
  precision of a `double` are equal here;
- BM25 scores use the statistics of one shard of one replica;
- strings longer than 1024 bytes are indexed by prefix and checked by the matcher; the Data API rejects strings
  over 8,000 bytes;
- an empty `$in` under `$or` matches nothing; the Data API drops the clause;
- `$uuid` elements of an array are typed strings; the Data API hashes them as objects.

To verify against the Data API source before phase 1: whether `$eq` with a sub-document also matches an array
containing it.

## 16. Phases

1. Skeleton: validation and limits, document model, shards on every data directory, indexer queues, admission by
   origin, the completion hook, versions, epochs and placeholders, flush and commit, journal, restart, the `_pk`
   bloom filter, filter queries with `expr` at any consistency level with the row estimate, point reads and `_id`
   equality, `"refresh": "wait_for"`, token paging, status, drop, truncate, and the phase 1 changes of section 13.
2. Builds by token window, shard rebuild, split and merge, streaming, covered sstables and reconcile, cleanup,
   TTL, tombstones, index compaction, resource accounting, snapshots, virtual tables.
3. Path indexes: analyzers, sortable paths, generations.
4. The search verb: sorted queries with search-then-fetch and the cursor, `json_index_count`.
5. Aggregations.
6. Vector search with jvector (section 14.2), BM25, hybrid.
7. Native CQL syntax.

Each phase ships unit tests and in-JVM distributed tests (several nodes, several datacenters, consistency levels,
LWT, streaming, restart, crash at each step of flush, truncate, split and freeze, a failed memtable write, both
memtable types, projections that omit the JSON column) and, from phase 1, the measurements of section 6.7 and the
matcher-versus-Lucene property test.

## 17. Decisions

| Id | Decision |
| :--- | :--- |
| Q1 | One index per table, shared by all its JSON indexes. |
| Q2 | Near-real-time visibility with a refresh interval, as in OpenSearch. No refresh on search. |
| Q3 | First version queries through `expr(idx, '<JSON>')`. |
| Q4 | Numbers are `long` or `double`, in the index and in the matcher, following Lucene and OpenSearch conventions. |
| Q5 | The number of dedicated paths is capped; beyond the cap values go to the catch-all fields. Revised by P3 and P10. |
| Q6 | Replaced by P7: shards are placed on every data directory. |
| Q7 | Replaced by P11: the index is part of snapshots, in phase 2. |
| Q8 | Replaced by P1. |
| Q9 | Aggregations read one replica per range. |
| Q10 | A document index must exist before any path index, and is dropped last. |
| Q11 | Alias `JsonIndex`, package `org.apache.cassandra.index.json`. |
| Q12 | `refresh_interval_ms` defaults to 1000. |
| Q13 | Deep paging of sorted queries uses the explicit `"after"` cursor in the expression. |
| Q14 | Filter queries without sort keep the requested consistency level, with replica filtering protection. |
| O1 | Arrays and paths follow the Data API model: positional paths, no implicit traversal. |
| O2 | An index ahead of the base table after a crash is repaired at startup. |
| O3 | Cursor compaction is kept for tables whose indexes ignore compaction. Major compaction of the index is a JMX operation. |
| O4 | Superseded by P1: sorted queries use the search verb, with its `SelectStatement` checks. |
| O5 | Queries restricted to a partition key bypass Lucene. `"refresh": "wait_for"` is in phase 1. |
| O6 | `_id` is the partition key only. The partition key may have any supported type. |
| O7 | Aggregations are approximate by default, with an option to verify against the base table. |
| O8 | Replaced by P9. |
| O9 | Filter queries do no read repair; documented. |
| O10 | Indexing is asynchronous: bounded queues ordered per key, indexer threads, flush waits for the queue, within a bound. |
| O11 | The table's index is split into Lucene indexes by token range. |
| O12 | Sort only on paths declared in the index options. |
| O13 | Aggregations flatten arrays, as OpenSearch; filters and sort do not. |
| O14 | Fork changes are made as needed (section 13). |
| O15 | No limit on the vector dimension in the design; a configurable guardrail states the practical ceiling. |
| O16 | A vector index is created and dropped by a scan, without rebuilding the Lucene index. Mechanism revised by P4. |
| O17 | Several vector indexes per table, each on its own path. |
| O18 | Heap is bounded by settings, with the stated exceptions of section 6.7. Vector segments use FusedPQ. Revised by P5. |
| O19 | Vector segments store NVQ vectors inline for re-scoring and keep the full vectors. Compaction revised by P6. |
| O20 | A full indexing queue fails client writes. Refined by P13. |
| O21 | `$match` on an array treats the tokens of all elements as one bag, as OpenSearch. |
| O22 | Every limit and budget is configurable, with the defaults of section 20. |
| O23 | The on-disk format has a `major.minor` version; a minor change never requires a rebuild. |
| O24 | CNDB is not supported. |
| O25 | A release reads and writes the format of the release it upgrades from. The new format is written only after the upgrade is confirmed. Mechanism: P2. |
| P1 | Sorted queries, BM25 and vector search are search-then-fetch: replicas return keys and sort values, the coordinator fetches rows by key at the requested consistency level. |
| P2 | A release that changes the Lucene codec ships the previous Lucene, relocated, and writes through it until the point of no return. |
| P3 | Documents over a limit are rejected at validation. What bypasses validation is marked per path. |
| P4 | Creating a vector index writes a backfill file in the vector store; no in-place update of Lucene documents. |
| P5 | Vector graph segments of millions to tens of millions of vectors; the heap rule is a formula with stated exceptions. |
| P6 | Graph compaction by rebuild first; jvector's compactor once measured. |
| P7 | Shards have a target size, are created and split in place, and are placed on every data directory. |
| P8 | The shard is the unit of failure and rebuild. |
| P9 | A top-level `_id` equality inside `expr` is a point read. |
| P10 | `dedicated_paths` option; the set of dedicated paths is recorded per shard. |
| P11 | The index is part of snapshots (phase 2). |
| P12 | The index has its own retention for tombstones and expired documents, `index_gc_grace`. |
| P13 | Full queue: client writes fail; replay, streams, hints, read repair and Paxos commits wait. |
| P14 | `CREATE INDEX` is rejected on tables with encryption at rest. |
| P15 | Several vectors per document in one vector index: later phase. |
| P16 | `count(*)` is exact and bounded; `json_index_count` is index-only and approximate. |
| P17 | Search-verb queries are routed to one copy of the data on whole nodes: one rack when racks allow, else a greedy cover. Vector search at billions is sized with tens of machines at RF 3. |

## 18. Scalability

Nothing here is measured. The figures are estimates built from Lucene's and jvector's encodings; they say what
grows with what and where the limits are.

Notation: `D` documents in the table, `N` nodes in a datacenter, `RF` its replication factor. A node holds
`D × RF / N` documents.

### 18.1 Reference deployments

| Per node | 1 billion documents of 1 KB, 20 paths, 12 nodes | 10 billion of 4 KB, 200 paths, 48 nodes | 50 billion of 1 KB, 20 paths, 48 nodes |
| :--- | :--- | :--- | :--- |
| Documents | 250 million | 625 million | 3.1 billion |
| JSON | 250 GB | 2.5 TB | 3.1 TB |
| Index, about 0.4 KB per document at 20 paths and 3.5 KB at 200 | 105 GB | 2.2 TB | 1.3 TB |
| Shards of 32 GiB | 4 | 70 | 40 |
| Page cache for keys and versions, about 100 bytes per document, plus 1.2 bytes of bloom filter | 25 GB | 65 GB | 310 GB |
| Live-document bitsets on heap | 0.1 GB | 0.2 GB | 0.8 GB |
| Full build, default merge rate | 2–3 hours | 1–1.5 days | about a day |

The third column shows the practical bound on density: 3 billion small documents per node need more memory for
key lookups than most machines have. **A node should hold at most what keeps its keys in memory**: about 100
bytes of RAM per document, beside what sstables need. Beyond that, add nodes.

Index size follows the number of indexed values and the bytes of distinct strings (up to `max_exact_bytes`), not
the size of the JSON. Arrays are indexed twice (element terms and positional paths).

### 18.2 Horizontal: adding nodes

**What scales linearly with nodes.** Writes (each replica indexes its own copy), point reads and `_id` lookups,
index size, memory and merge work per node.

**What does not: queries that must look at the whole ring.** The index is local to each node, so a query without
a partition key is a scatter-gather:

| Query | Nodes contacted | Effect of adding nodes |
| :--- | :--- | :--- |
| Filter that fills its page quickly | those of the first ranges the estimate asks for | none |
| Selective filter (few matches in the table) | every node, once, in one round | more requests per query; latency follows the slowest node |
| Sorted query, BM25, vector, count, aggregation | one copy of the data: one rack, or about `N / RF` nodes (section 10.4) | each node holds less, so the query is faster; the cluster serves `RF` of them side by side |

- For unsorted filters that must walk the ring, every node takes part at the requested consistency level: the
  work of one node shrinks as nodes are added, but the per-node fixed costs remain. For search-verb queries one
  copy of the data is searched, on a third of the nodes at RF 3: adding nodes shortens them, and their throughput
  is that of `RF` copies. Queries whose cost per node is small (selective filters, top-K on an index sort) gain
  little from more nodes; queries bound by the data per node (vector search, aggregations) gain in proportion.
- A node that is slow or fails is retried on another replica for its ranges, once. The probability of meeting one
  grows with `N`.
- The coordinator of a sorted query holds `N / RF × (skip + limit)` entries of about 100 bytes; of a terms
  aggregation, `N / RF × shard_size` buckets.
- The Data API on its shredded schema has the same shape: SAI is node-local too.

**Topology.**

- **Bootstrap and replace** take about the time of a full build of the node (section 9.2): hours to more than a
  day on a dense node, with one replica fewer for a replace. This, with memory, bounds the density of a node.
- **The other nodes** run cleanup, which for the index is one delete by token range per shard.
- **Vnodes**: a replica receives its ranges in one request; the cost is in the coordinator's fan-out.
- **Several datacenters**: `LOCAL_*` levels keep queries in one datacenter; each datacenter indexes independently.
- **Schema changes**: a new sort path or analyzer is a generation build on every node, staggered per rack, with
  twice the index space on the nodes that are building.
- **Format major**: the same, once per release that changes the Lucene codec.
- **Many tables**: the node-wide budgets (heap, threads, mapped files) are shared; a guardrail bounds the number
  of indexed tables per node.

### 18.3 Vertical: larger machines

**Disk.** More and faster disks mean more shards, each on the disk that owns its slice, and faster merges. The
index needs room for the largest merge of a shard on each disk, and twice its size during a generation build.
Merge throughput (`merge_throughput`) should follow what the disks sustain: it is what bounds ingest and build
time.

**Memory.**

- *Heap*: the budgets of section 20 scale with the heap; live-document bitsets and reader state follow the
  formula of section 6.7.
- *Page cache* is what makes the index fast, and the index competes for it with sstables. What must stay
  resident: the `_pk` bloom filters and term files, the version doc values, then the fields of the frequent
  queries. They are in their own files, so the operating system can keep them without keeping the rest.
- **Limit:** when keys and versions no longer fit, each update costs a disk read, indexer throughput drops and
  client writes start failing on admission. Memory, not CPU, is then the resource to add.
- For vector search the graph files (about 8 KB per vector at 1,536 dimensions) decide latency: in memory, a
  query costs milliseconds per segment; on disk, the random reads of section 14.2.

**CPU.**

| Work | Runs on | Setting |
| :--- | :--- | :--- |
| Indexing (parse, analyze, Lucene update) | indexer threads, pinned to shards | `indexer_threads` |
| Merges, purge, splits | the merge executor | `merge_threads`, `merge_throughput` |
| Builds | the build executor | `build_threads`, `build_throughput` |
| Graph construction and compaction | their own threads | `vector_build_threads` |
| Searches | the read stage; segments of sorted, count, aggregation and vector searches in parallel on a search executor | `concurrent_reads`, `search_threads` |

- Indexing and merging scale with cores until the disk or the page cache becomes the limit.
- **Limit:** one unsorted query runs on one thread per replica.
- **Limit:** the entries of one shard are applied by one or two threads; a table with very few shards does not
  use more indexers.
- **Limit:** a memtable flush waits for the indexers to catch up, within `flush_wait_timeout`, and then for one
  commit per shard that received writes.

**Scaling up or out.** Up is the answer to ring-wide query throughput and latency (fewer, larger nodes mean less
fan-out), until memory for keys and replace time limit the density. Out is the answer to data volume and write
throughput.

## 19. Format versions and upgrades

The index is node-local: its files are never streamed or read by another node. The on-disk format concerns one
node at a time. What crosses nodes (the query grammar, the fingerprint, search entries, sketches) is versioned
separately and gated by the minimum version of the cluster.

**Version.** `major.minor`, starting at `1.0`. It covers the journal, the document model, **the exact Lucene
codec and the index's own per-field formats**, and the vector stores (their files and the jvector file format).
The journal records the version of each generation and the **highest version ever written** on the node; each
vector store records its own.

| Change | Meaning | What the node does |
| :--- | :--- | :--- |
| **Minor** | the files of the old minor stay valid and the old release can read what the new one writes in compatibility mode | nothing: **no rebuild, no pause** |
| **Major** | a field changes schema, an encoding changes, or **the Lucene codec changes** | builds a new generation in the new format in the background and switches |

- **A minor bump is never a reason to rebuild.** Typical minor changes: a new optional field, a new journal
  record.
- **A Lucene upgrade that changes the default codec is a format major, even between two minor versions of
  Lucene.** Lucene writes only its current codec, older codecs are read-only, and an older Lucene cannot open a
  codec it does not know.
- **A release reads and writes the format of the release it upgrades from.** During a Cassandra upgrade a node on
  the new release must keep writing the old format until the upgrade is confirmed, because until then it may be
  rolled back. With a new codec this is possible in one way only: **the release ships the Lucene of the previous
  release as well, relocated under another package, and writes the old generation through it** until the point of
  no return. One previous Lucene at a time.
- After the switch the node serves and indexes on the old generation, through the old Lucene, while the new
  generation is built with the new one. Every format major rebuilds every shard, so an index never carries the
  creation version of a Lucene two majors back, which Lucene refuses to open.
- jvector: the file format version written by freeze and compaction is pinned with the format version. A vector
  store with an older major is rebuilt by its scan, without touching the Lucene shards.

**Rolling upgrade.**

1. Upgrade the nodes one at a time. Each node opens its generations as they are and keeps **writing the old
   format**. Until step 2 any node can be rolled back.
2. **Point of no return.** The format written follows `storage_compatibility_mode`, the existing setting that
   marks the end of a Cassandra upgrade and that SAI's format version already follows; a property overrides it.
   When the operator moves the cluster out of compatibility mode, each node starts writing the new format.
3. For a minor bump nothing else happens. For a major bump each node builds its new generation, staggered per
   rack (section 9.4): on a large cluster that takes weeks, during which nothing is unavailable.

- A path index or an option that needs the new format is accepted by `CREATE INDEX` at any time; a node that
  does not write that format yet reports it as building, with the reason.
- **Downgrade.** A release that finds a "highest version written" it cannot read **refuses to start** with a clear
  error, unless the operator asks for a rebuild. Silent rebuilds of dense nodes are worse than a refusal.
- **Several hops.** The upgrade from A to B must be confirmed, and its generation builds finished, before the
  upgrade to C starts: C reads only B's format.

## 20. Settings

Every limit and budget is configurable. **Per-index** values are index options; their defaults are written into
the options at `CREATE INDEX`. **Node-wide** values are in `cassandra.yaml` under `json_index`, visible in the
settings virtual table, and changeable at runtime where noted (a runtime change does not survive a restart).
Defaults are starting points to confirm by measurement.

**Per index**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `shard_target_size`, `shard_target_documents` | 32 GiB, 100 million | a shard splits at twice the target |
| `max_paths` | 200 | dedicated paths per shard |
| `max_exact_bytes` | 1024 | longer strings are indexed by prefix |
| `sort_key_bytes` | 256 | prefix of a string in a sort key |
| `max_indexed_values` | 2000 | per document; validation limit |
| `max_analyzed_tokens` | 10,000 | per document and path index; validation limit |
| `refresh_interval_ms` | 1000 | |
| `index_gc_grace` | 3 hours | at most `gc_grace_seconds` |

**Node-wide: write path and memory**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `indexer_threads` | max(2, cores / 4) | startup only |
| `queue_space` | 1/16 of the heap | live writes; a guaranteed share per table |
| `build_queue_space` | 1/32 of the heap | builds, streams, rescans |
| `indexing_buffer_space` | 1/16 of the heap | Lucene indexing buffers of all shards |
| `version_map_space` | 1/64 of the heap | reaching a shard's share forces its refresh |
| `flush_wait_timeout` | 30 s | then the shards behind are failed |
| `shard_stall_timeout` | 60 s | |
| `refresh_wait_max_requests` | 1024 | parked `"refresh": "wait_for"` requests |
| `max_indexed_tables` | 32 | guardrail |

**Node-wide: merges, builds, purge**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `merge_threads` | max(2, cores / 4) | Lucene merges, splits |
| `merge_throughput` | 256 MiB/s | its own limiter, not the compaction throughput; runtime |
| `max_segment_size` | 2 GiB | so that a shard at its target has tens of segments, not hundreds |
| `deletes_percent_allowed` | 20 | 5 to 50; higher trades disk for merge work on update-heavy tables |
| `build_threads` | max(2, cores / 4) | shards built at the same time |
| `build_throughput` | unlimited | runtime |
| `generation_build_concurrency` | 1 node per rack | |
| `purge_interval` | 10 minutes | |
| `purge_merge_threshold_percent` | 10 | |

**Node-wide: queries**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `max_docs_visited` | 10 million | per replica request |
| `max_rejected_candidates` | 10,000 | per replica request, and relative: at least 10 × the page |
| `count_max_rows` | 1000 | `SELECT count(*)` |
| `search_threads` | cores / 2 | parallel segments of search-verb requests |
| `search_merge_space` | 64 MiB | per coordinator request |
| `aggregation_space` | 64 MiB | per replica request |
| `aggregation_max_buckets` | 65,535 | per request, as OpenSearch |
| `verify_max_rows` | 1,000,000 | |
| `degraded_index_reads` | false | runtime |

**Node-wide: vector search**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `vector_max_dimension` | 8,192 | guardrail |
| `vector_recent_space` | 1/16 of the heap | recent graphs of all vector indexes |
| `vector_compaction_space` | 1/8 of the heap | graph compaction by rebuild |
| `vector_max_segment_vectors` | what `vector_compaction_space` allows; 32 million with jvector's compactor | |
| `vector_pq_training_vectors` | 64,000 | |
| `vector_compaction_dead_percent` | 20 | |
| `vector_build_threads` | cores / 2 | graph construction and compaction |
| `vector_filter_space` | 64 MiB | filter bitmaps per request |
| `vector_exact_max_matches` | 10,000 | per segment |
| `vector_max_resumes` | 3 | per segment and request |
| `vector_max_limit` | 1,000 | largest `LIMIT` of a vector sort |

The budgets on heap add up to about a third of the heap at their limits (queues, indexing buffers, version maps,
recent graphs, graph compaction), beside memtables. Graph construction and re-scoring parameters are options of
each vector index, with SAI's defaults.
