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

# JSON index: design (draft 8)

Status: **design under review, nothing implemented**. Draft 8 addresses the fourth review round
([REVIEW-ROUND4.md](REVIEW-ROUND4.md)), made against the goal of **billions of documents in one table**. Earlier
rounds: [1](REVIEW-ROUND1.md), [2](REVIEW-ROUND2.md), [3](REVIEW-ROUND3.md). Decisions are in
[section 17](#17-decisions). A comparison with the Data API's shredded schema is in
[COMPARISON-SUPER-SHREDDING.md](COMPARISON-SUPER-SHREDDING.md).

Main changes of draft 8:

- one repair mechanism, the **refresh entry** (a key whose base row the indexer reads itself), replaces waiting on
  a full queue, the unconditional overwrite of reconcile and the repair of placeholders;
- a slow or failed part of the index never fails shards in bulk: a slow flush leaves its sstable **pending**, and a
  node keeps serving the token ranges of its healthy shards;
- what a query at each consistency level can miss is restated: search-verb queries find rows through **one replica
  per range**;
- sort keys are indexed so that a sorted query skips documents; numbers have one canonical, transitive order;
- vector stores are cut by vector count, independently of Lucene shards, with logical ids and their own manifest;
- the index has **its own Lucene**, behind an engine interface; a codec change migrates through merges, and the
  format moves only by an operator command.

Every number in this document is an estimate until the measurements of section 6.7 exist, except where it says
"measured": those come from the reviewers' test programs on Lucene 9.8.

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
- the target is a regular `text` column, not masked;
- the partitioner is `Murmur3Partitioner` (the token is stored as a `long`);
- the memtable type flushes and replays the commit log (`PersistentMemoryMemtable` is rejected);
- the table has no encryption at rest: the index files would hold keys, terms and vectors in clear. Index
  encryption is not designed yet;
- the table has no materialized view (a view changes how streams and writes reach the table; not designed);
- no custom `IndexBuildDecider` is configured (CNDB);
- every node of the cluster runs a release that has the index, and `storage_compatibility_mode` is not before 5.
  An unknown minimum version is a rejection. This test runs at `CREATE INDEX` only;
- for the first JSON index of a cluster: the operator has set `json_index.enabled` (section 19). **Creating the
  first JSON index is a point of no return for the release that introduces it**: an older release cannot load a
  schema that names the index class. The runbook step before a rollback is "drop the JSON indexes".

While a JSON index exists, `ALTER TABLE` to an unsupported memtable type, to an encrypting compressor, or adding a
mask to the column is rejected, and so is `CREATE MATERIALIZED VIEW` on the table. These checks run in the index's
option validation, which runs on every `ALTER TABLE`; the document index always has options (its defaults are
written at creation), so the validation is never skipped. `cdc = true` is allowed: streamed data then arrives
through the write path (section 6.3).

The partition key may have any type and any number of columns. LWT conditions on the JSON column work as on any
`text` column; they do not use the index.

Consequences the design relies on: one row per partition, so **one Lucene document per partition key**; the
indexed value is one cell, so the document has **one version** (section 6.2).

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
  Lucene side; normally there is one, two while the set of Lucene fields changes (section 9.4).
- **Indexing is asynchronous**: the write thread enqueues, indexer threads parse and update Lucene (section 6.3).
- `JsonMatcher`: an in-memory evaluator of a query on one JSON value. It runs wherever a row is read: on replicas
  for every candidate of a filter query, and on coordinators.
- **The engine.** Everything that touches Lucene types (documents, queries, collectors, merge policy and
  scheduler, analyzers, per-field formats) sits behind a Lucene-free interface, `ShardEngine`: apply a batch,
  commit, refresh, search an expression, count, aggregate, merge, split. The index's Lucene is its own artifact
  (section 19).
- **The journal** (section 9.3) is the only durable state outside the Lucene commits and the vector stores.

### 3.1 Shards

A generation is split into **shards**: one Lucene index per slice of the token ring. Write cost, query cost per
page, heap and recovery time follow the size of one shard, not of the node. Vector stores are cut separately
(section 14.2).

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
     it (section 6.3). The shard refreshes, which empties its version maps, and commits. Running merges are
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
- **A shard is the unit of failure** (section 6.6), and the node keeps serving the other shards' token ranges
  (section 10.6).
- If a shard still reaches Lucene's limit, the shard is failed explicitly. A write is never dropped silently.

### 3.2 Contract and guarantees

The contract between Lucene and the matcher has a direction:

- if the matcher accepts a stored row, the Lucene query must select its document. This is the correctness
  property; a property test checks it on random documents and queries, analyzers and the number boundaries of
  section 4.4 included;
- the Lucene query may select documents the matcher rejects. That only costs a read.

**Guarantee 1, every query that returns rows: a returned row always satisfies the filter.** The base table is
authoritative: the index produces candidate keys, each row is read from the base table, and the matcher is
applied to the row as stored.

**Guarantee 2: which rows are found.** It depends on the path (section 10):

| Query | Rows are found through |
| :--- | :--- |
| Partition key or top-level `_id` equality | the base table: nothing can be missed |
| Unsorted filter (range read) | the index of **every replica of the consistency level**, merged |
| Sort, BM25, vector, `json_index_count`, aggregations (search verb) | the index of **one replica per range**, at every consistency level. The rows returned are read at the requested level; the set of candidates has the consistency of one replica |

A matching row can be missed by one replica's index only in these cases:

| Case | Window |
| :--- | :--- |
| Refresh lag (section 6.4) | the queue delay plus one refresh interval |
| The replica did not receive the write (it was down, the hint expired) | until hint delivery, read repair or repair, as for a base read at `ONE` |
| Sstables received without a memtable (repair, `nodetool rebuild`, a neighbour's movement, import) | until their incremental build ends (section 9.2): minutes to hours |
| A datacenter being populated by `nodetool rebuild` | as for base reads (section 10.6) |
| Rows that survive a truncate | until the rescan ends (section 12); large rescans report the ranges as not indexed |
| A row the operator actions of section 7 resurrected in the base table | until the shard is rebuilt |
| A client-chosen `nowInSec` in the past (protocol v5) | rows the purge pass already reduced to tombstones |
| `degraded_index_reads` enabled (section 10.5) | lowers the effective level of the ranges it applies to |
| Vector and BM25 search after a crash | documents turned into placeholders, until they are re-indexed (section 6.5) |
| A changed vector | between the write and the refresh that shows the new document (section 14.2) |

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
  silent miss (section 10.6).

Other anomalies, none of them a wrong row:

- filter queries do no read repair when range reads are grouped by replica, which is the default (section 10.3);
- pages are not a snapshot. For sorted queries a row whose sort value changes during a traversal, or whose indexed
  value is stale on the replica searched, can be **missed by the whole traversal or returned twice** (section
  10.4).

Counts and aggregations computed from the index alone are approximate (section 11).

## 4. Lucene document model

One document per partition.

### 4.1 Field names

No user input can produce the name of another field:

- system fields start with `_`;
- every field derived from the JSON is `<type tag>:<escaped path>`. The path uses the Data API escaping: a literal
  `.` in a name is `&.`, a literal `&` is `&&`. An empty member name is an empty segment;
- a path index with an analyzer adds the fields `x:<index id>` and `xp:<index id>` (section 5.5).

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
| `_late` | document admitted with an old timestamp over a missing or purgeable version (section 7) |
| `_trunc` | paths whose values were not all indexed (section 4.5) |
| `_exists`, `_null` | paths present, paths holding `null` |
| `_lossy` | paths where a string was indexed by its prefix (section 4.3) |
| `_big` | paths holding an integer of magnitude 2^53 or more (section 4.4) |
| `_any`, `_anyn` | catch-all terms and catch-all numbers (section 4.5) |
| `_id` fields | partition key column, single-column keys only (section 5.4) |
| `_vord:<index id>`, `_vvh:<index id>` | vector id and vector hash, written with the document (section 14.2) |

Hashes (`_pk` of long keys, `h:p`, the value hash, vector hashes, catch-all path hashes) use SHA-256 truncated to
the stated width: a collision cannot be crafted. They are still not treated as proof on destructive operations:
the full key in the doc value is compared before a document is replaced.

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
| `{"$date": n}` | `t:p`. `n` is an integer that fits a `long`, negative values included |
| `{"$uuid": ..}`, `{"$objectId": ..}` | as strings in `s:p`, after format validation, in lower case. They are equal to the plain string with the same text, in the index and in the matcher, as in the Data API |
| null | term `p` in `_null` |
| array | `c:p`: one term per element; `h:p`: hash of the array; `n:p`: length. Elements are also indexed at the positional paths `p.0`, `p.1`, ... |
| object | `h:p`: hash (key order matters); members at `p.child` |
| on a sort path | also `o:p`, and `an:p`, `at:p`, `as:p` (sections 10.4, 11) |

- `c:p` holds **array elements only**: a typed term per scalar element, or the hash of a nested array or object.
  Equality on a scalar therefore queries the typed field **or** `c:p` (section 5.3). A capped string element adds
  both `p` and its positional path to `_lossy`.
- Numbers inside `c:p`, `h:p`, `_any`, sort keys and aggregation keys are written in their **canonical form**
  (section 4.4), so two numbers the matcher calls equal produce the same bytes.
- `h:p` and `n:p` are computed on the **whole** value, even when a limit stops the indexing of its members.
- Strings are compared and indexed as their UTF-8 bytes. A lone surrogate is rejected by `Index.validate`; in a
  document that bypassed validation the matcher compares the same encoded bytes the indexer wrote.
- **Duplicate member names** in one object are rejected by `Index.validate`. In a document that bypassed
  validation the last one wins, in the indexer and in the matcher.
- A single-key object whose key starts with `$` is an extended value when the key is `$date`, `$uuid`,
  `$objectId`, or `$binary` at the path of a vector index (section 14.2); any other `$` key and any member name
  starting with `$` is rejected by `Index.validate`. In a document that bypassed validation such a member is
  indexed and matched as an ordinary member name.
- The top-level fields `$vector`, `$vectorize` and `$lexical` are reserved: they are not flattened and are only
  indexed by a path index, except for their `_exists` term. The same holds for any path that has a vector index.
- A top-level `_id` in the JSON is not indexed: `_id` always means the partition key (section 5.4).

### 4.4 Numbers

Numbers are `long` or `double`, as in Lucene and OpenSearch, not the Data API's `BigDecimal`.

**One classifier**, shared by the indexer, the matcher, query literals, hashes, sort keys and aggregation keys,
works on the JSON text and produces a **canonical value**:

1. a number token longer than `max_number_length` characters (default 100, as the Data API) is rejected by
   `Index.validate` before it is parsed: exact decimal parsing is quadratic in the digits. In a document that
   bypassed validation the path gets a `_trunc` term and the matcher applies the same rule;
2. the text is parsed as an exact decimal. An integer that fits a `long` (`5.0`, `1e2`) is that `long`;
3. otherwise it is rounded to the nearest `double`. A result outside the `double` range is rejected by
   `Index.validate`; an underflow is 0. `-0.0` is 0. A rounded `double` that is integral and fits a `long` becomes
   that `long`.

So a canonical `double` is never an integer within the `long` range. **Equality is "same class and same value";
order is the exact mathematical order**, also between a `long` and a `double`. Both are total and transitive,
which hashes, element terms, `$in` and aggregation keys need.

- `d:p` holds the `double` nearest to every number. For an integer of magnitude 2^53 or more this is an
  approximation, so `l:p` holds the exact `long` as well and `p` is added to `_big`.
- Every numeric predicate has two forms:

| Literal (canonical) | Candidate form (positive operators) | Exact form (what a negation may subtract) |
| :--- | :--- | :--- |
| `double`, or `long` of magnitude **strictly below** 2^53 | `d:p` equal to, or in the range of, the literal | the same, restricted to documents without `_big:p` |
| `long` of magnitude 2^53 or more | `l:p` exact, or `d:p` within the literal's `double` neighbourhood: bounds rounded **outward** (`nextDown`, `nextUp`) | `l:p` exact only |

  The matcher decides on the candidates. A negation never excludes a document on an approximate match.
- Element terms in `c:p`, hashes in `h:p` and terms in `_any` hold the canonical value itself (class byte, then
  the `long` or the `double` bits): equality on them is exact for every number, so they need no second form.
- On a catch-all path, ranges use `_anyn` with the candidate form on the `double` (section 4.5); the matcher
  decides.
- The property test includes ±2^53, ±(2^53+1), ±2^63, `Long.MAX_VALUE`, `1e19`, `±1e-400`, `-0`, `5.0`,
  `9007199254740993.0`.

Two decimals that differ beyond the precision of a `double` are equal here; the Data API compares them exactly.

### 4.5 Path limits and the catch-all field

Lucene handles thousands of distinct fields poorly. A path is **dedicated** (its own fields) or **catch-all**:

- **sort paths** (section 5.1) and the paths listed in `dedicated_paths` are always dedicated; both are fixed at
  creation and changed only with a new generation (section 9.4);
- other named paths become dedicated in order of arrival up to `max_paths` (default 200) per shard; a path that
  arrives when the set is full stays catch-all in that shard. The order of arrival differs between replicas and
  shards: that changes the cost of a filter, never its result. A deterministic choice would need the same view of
  the data on every replica, which they do not have. A path that matters for range queries should be declared;
- a path with an **all-digit segment** (`p.0`, `p.1.child`) is always catch-all, whether the segment is an array
  position or an object member named `"0"`.

The journal records, per shard and path, a **state**: dedicated, catch-all, or **both**. A path is recorded
before its first use (records are batched per commit, not synced one by one). A split copies the states. A merge
of two shards gives "both" to a path that was dedicated in one and catch-all in the other: queries on a "both"
path OR the two forms, negations subtract from both, and a later rebuild of the shard returns it to one form. If
the union of dedicated paths passes `max_paths`, the merged shard keeps them all; no new undeclared path becomes
dedicated there.

A dedicated path uses up to eight Lucene fields (`s d l b t c h n`), eleven on a sort path (`o`, and two of `an`,
`at`, `as`).

Catch-all values:

- `_any`: terms `<128-bit path hash><kind><value>` for strings, booleans, nulls, **every number** (canonical
  form), hashes, array elements and lengths. Strings are capped as in 4.3. Equality, `$in` and negations on a
  catch-all path use these terms;
- `_anyn`: one point per number or date, **one dimension of 16 bytes**: the 64-bit hash of (path, kind), then the
  8-byte sortable value (the `double` of a number, the `long` of a date). A range is one interval query. A hash
  collision between two paths only adds candidates. One dimension is merged by merge sort and measured about
  twice as fast as a two-dimensional point.

`_any` and `_anyn` have no doc values: a range or a large `$in` on a catch-all path builds its set over the
segment at every page (section 10.3). Their size is about 25 bytes plus the value per indexed value.

**Limits.** `Index.validate` rejects, on the coordinator, a document that exceeds one of these (frozen in the
index options at creation, defaults as the Data API where it has one):

| Limit | Default |
| :--- | :--- |
| `max_document_bytes` | 4,000,000 |
| `max_depth` | 16 |
| `max_properties` (object members in the whole document) | 2,000 |
| `max_array_length` | 1,000 |
| `max_path_length` | 1,000 characters |
| `max_number_length` | 100 characters |
| `max_indexed_values` (scalars and containers, array elements included) | 10,000 |
| `max_analyzed_tokens` (per path index) | 10,000 |

A document can still reach the indexer over a limit: rows that existed before the index, hints and streams from
before the index existed. It is never a failed write:

- sort paths and declared dedicated paths are indexed first, then the rest in document order up to the limit;
- `_trunc` records what was lost, with three kinds of terms:
  - **cut at** `q`: the value at `q`, or everything below it, was not indexed;
  - **cut below** `a`: for every proper ancestor `a` of a cut path;
  - **analysis cut** `<index id>`: the tokens of a path index were cut short. Only `$match` and BM25 on that
    index look at it;
- a query on `p` treats as a candidate every document cut at `p`, cut at an ancestor of `p`, or, for the
  operators that read the whole value at `p` (`$eq` on an object or array, `$in` with one, `$all`, `$size`),
  cut below `p`. Positive clauses and negations use the same rule;
- when the paths themselves cannot be recorded (path too long, too many of them) the document gets `_recheck`;
- every term length is checked before Lucene is called, and analyzed tokens inside the token stream.

### 4.6 Lucene schema of each field

Fixed for a generation.

| Field | Schema |
| :--- | :--- |
| `_pk` | keyword term (docs only, no norms) + binary doc value, in its own postings format with a bloom filter per segment, memory-mapped |
| `_token` | `LongPoint` + numeric doc value under the same name (required by the index-sort range query): two field instances on every document |
| `_ver` | binary doc value |
| `_ldt`, `_pb`, `_epoch` | `LongPoint` + numeric doc value |
| `_vord:<index id>`, `_vvh:<index id>` | numeric doc values |
| `_dead` | numeric doc value only, the writer's soft-deletes field |
| `_doc`, `_recheck`, `_reindex`, `_late`, `_trunc`, `_exists`, `_null`, `_lossy`, `_big`, `_any` | keyword terms |
| `_anyn` | binary point, 1 dimension of 16 bytes |
| `d:p` | `DoubleField`: point + sorted-numeric doc value, sortable encoding |
| `l:p`, `t:p` | `LongField`: point + sorted-numeric doc value |
| `s:p` | `KeywordField`: term + sorted-set doc value |
| `b:p` | keyword term + numeric doc value (two field instances) |
| `c:p` | keyword terms + sorted-set doc value |
| `h:p` | keyword terms |
| `n:p` | `IntPoint` + numeric doc value |
| `o:p` | sort paths only: the **sort key** (section 10.4) as a keyword term **and** a sorted doc value. Every document with `_doc` has one, a "missing" key included |
| `an:p`, `at:p`, `as:p` | sort paths only: aggregation values (section 11): sorted-numeric for numbers, sorted-numeric for dates, sorted-set for strings and booleans with a type byte, capped at `max_exact_bytes` |
| `_id` typed fields | as `d`, `l`, `s`, `b`, `t` above, and `o:_id`, for the key types of section 5.4 |
| `x:<idx>` | analyzed text of a path index: frequencies and norms; positions always (the position gap of section 5.5 needs them) |
| `xp:<idx>` | pattern indexes only: the same tokens prefixed with the declared path or pattern; no norms |

- **Every dedicated field a filter can verify has doc values**, so a range or a large `$in` is verified per
  candidate (`IndexOrDocValuesQuery`) instead of building a set over the whole segment. Disk is not a concern.
- No stored fields (Lucene still writes their empty files). One similarity, BM25. The boolean clause limit is set
  explicitly (section 5.3).
- **No compound files.** Lucene's compound format swallows every file of a segment, per-field formats included,
  so the key and version files could not stay separate. Small segments are instead bounded by the refresh policy
  (section 6.4) and merged first. Per-field formats give `_pk` and the version doc values their own files: they
  are what must stay in memory (section 18.3).
- **Bloom filter**: 2 bytes per key, about 0.05% false positives: with 50 segments about 2% of the lookups of an
  absent key do one useless seek. A merge rebuilds the filter from the merged terms. The custom formats are
  registered by SPI under the index's own names and are part of the format version (section 19).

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
  node, a rack at a time (section 9.4): days on a large cluster, and a second copy of the index on the rack that
  is building. Declare sort paths and dedicated paths at creation. A vector index does not need a new generation.
- `JsonIndex` is an alias registered next to `sai` in `IndexMetadata`, with its own entry in `IndexGuardrails`:
  `max_path_indexes_per_table` (default 32) and the size of the gossiped index status (section 10.6).
- **Options frozen in the schema** are those that shape documents or validation, because every node and every
  coordinator must agree on them: `sort_paths`, `dedicated_paths`, `max_paths`, `max_exact_bytes`,
  `sort_key_bytes` and the validation limits of section 4.5. Their defaults are written into the options by
  `CreateIndexStatement` (a change, section 13). There is no `ALTER INDEX`: changing one of them is a new index.
  Every other setting is node-wide with a per-table override that changes at runtime (section 20).
- Two `CREATE INDEX` statements racing on two coordinators can both pass a check that depends on the other
  (same path, two analyzers). Every node resolves the conflict the same way: the index with the lowest id wins;
  the other is never built, reports `BUILD_FAILED`, and its reason is in the virtual table of every node. It stays
  failed if the winner is dropped later: the operator drops and recreates it.
- `CREATE INDEX` returns when the schema has propagated, before anything is built. A virtual table shows, per
  index and node, state, generation, format, progress, estimated end and reason, and per index a summary: "usable
  at `LOCAL_QUORUM` in datacenter X" (section 8.2).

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
| `v` | grammar version, default 1 |
| `filter` | Data API filter: implicit `$and`, paths in escaped form. Absent or `{}`: every valid document |
| `sort` | `{path: 1 or -1, ...}` on sort paths; a string for a BM25 sort, an array or `{"$binary": ..}` for a vector sort |
| `after` | search-after cursor of a sorted query (section 10.4) |
| `skip` | only with `sort` on paths |
| `refresh` | `"wait_for"` (section 6.4) |
| `aggs`, `verify` | section 11 |

**Version gates.** DDL is gated on the minimum version of the cluster; an unknown minimum is a rejection. A query
is gated by the coordinator on the release versions of **the replicas it contacts**, which gossip always has for a
live node: a gate on the cluster minimum would reject queries for a minute after every coordinator restart. The
search verb is never sent to a node that does not know it.

Operators: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$size`, `$all`, `$and`, `$or`,
`$not`, `$match`. No `$nor`, `$elemMatch`, `$regex`, no phrase operator. Limits: `$in`, `$nin` and `$all` up to
`max_in_values` (100) values, up to `max_filter_properties` (64) filter properties, an empty path is an error,
and the **serialized expression must fit 65,535 bytes** (the internode encoding of a custom expression), cursor
and query vector included.

Operands:

- an object is an extended value when its only key is `$date`, `$uuid` or `$objectId`, an operator object when it
  is not empty and all its keys are operators, and a sub-document otherwise: `{"a": {}}` is equality with the
  empty object;
- `$all: []` and `$in: []` match nothing; `$and: []` matches every valid document, `$or: []` nothing; `$size`
  takes a non-negative integer; anything else is an error.

`$not` is **not** a logical complement. As in the Data API it is pushed down to each operator: `$eq`↔`$ne`,
`$in`↔`$nin`, `$gt`→`$lte`, `$gte`→`$lt`, `$lt`→`$gte`, `$lte`→`$gt`, `$exists` and `$size` operands flipped,
`$and`↔`$or`, and `$all` becomes "lacks at least one of the values" (`$not` of `$all: []` matches nothing too).
`$not` on `$match` is an error.

A row whose document is null, invalid or deleted matches **nothing**, negations included.

Errors are `InvalidRequestException`s raised on the coordinator, with the JSON path that failed. On a replica the
expression is parsed when it is executed, never while the message is deserialized, so a replica that cannot
evaluate it answers with a failure instead of dropping the message. Each replica-side limit has its own
`RequestFailureReason` code (a change, section 13; older peers decode an unknown code as `UNKNOWN`).

Combination with the rest of the statement:

| CQL | Behaviour |
| :--- | :--- |
| full partition key `=` / `IN` | point read: no Lucene (section 10.2) |
| part of a composite partition key | rejected with `expr`: restrict the whole key or none |
| `token()` range | intersected with `_token` |
| `LIMIT` | page or top-K size; required with `sort`, at most `search_max_limit` |
| page size with `sort` | ignored: all `LIMIT` rows return in one page, which is what the memory bounds of section 10.4 cover |
| `PER PARTITION LIMIT` | no effect |
| `SELECT DISTINCT` | rejected with `expr` |
| other-column predicates with `ALLOW FILTERING` | post-filter; rejected with `sort` |
| `expr` under a CQL `OR`, CQL `ORDER BY` with `expr` | rejected |
| `SELECT count(*)` and every other aggregate, `GROUP BY`, user-defined aggregates | computed on the row path over at most `count_max_rows` (default 1000) matching rows: the read asks for one more, and the query fails beyond it, pointing to `json_index_count` (section 11). Rejected with `sort`. Point reads are not bounded |
| `json_index_count(doc)`, `json_index_aggs(doc)` | section 11 |
| any projection | allowed: the expression adds the JSON column to the columns the replicas read |

**Permissions.** `expr` and the two functions need `SELECT` on the table (and `EXECUTE` on the functions). The
column cannot be masked (section 2), so a filter or an aggregation cannot probe masked data. Audit logs contain
the expression in clear.

The guardrail that disables index queries not restricted to a partition disables `expr` range queries too.

Native syntax (`doc['address.city'] = 'Rome'`) is a later phase: it touches `Cql.g`.

### 5.3 Operators and fields

Positive operators. `T(p, v)` is the typed field of a scalar `v` at `p`; on a catch-all path, the equivalent term
or point; on a "both" path, the two:

| Operator | Operand | Lucene candidates |
| :--- | :--- | :--- |
| `$eq`, each value of `$in` | scalar | `T(p, v)` or the element term in `c:p` |
| `$eq`, each value of `$in` | object or array | `h:p` only: the whole value at the exact path. A sub-document does **not** match an array that contains it |
| `$eq` | `null` | `_null:p` only |
| value of `$in` | `null` | `_null:p` or the null element in `c:p` |
| `$all` | any | every value as an element term in `c:p` or, for a scalar, `T(p, v)` |
| `$gt`, `$gte`, `$lt`, `$lte` | number, string, date, boolean | range on the typed field at the exact path (numbers: section 4.4; strings by their capped prefix, inclusive; false before true) |
| `$exists: true` | | `_exists:p`; a `null` value exists |
| `$size: n` | | `n:p = n`; a non-array never matches |
| `$match` | string | section 5.5 |

A positive operator never matches a missing path. The candidates of `_trunc` (section 4.5) and `_recheck` are
OR-ed **once per operator**, not once per value, so `$all` and `$in` with 100 values stay far below the clause
limit, which is set explicitly to 4,096. Lucene still chooses the lead clause by cost inside such an OR.

Negations are complements inside `_doc`, so a **missing path matches**:

| Operator | Meaning |
| :--- | :--- |
| `$ne v` | not `$eq v`. `$ne null` matches a missing path |
| `$nin [..]` | none of the values; `$nin: []` matches every valid document |
| not `$all [v1..vn]` | at least one `vi` is not contained |
| `$exists: false` | not `_exists:p` |
| not `$size n` | not an array of length `n`: non-arrays match |

A negation subtracts only an **exact** match: the exact form of section 4.4 for numbers, and never a document
with `_lossy:p`, a `_trunc` term relevant to `p` (same rule as positives) or `_recheck`.

So `{"a":{"x":1}}` does not match `{"a":[{"x":1}]}`, `{"a":null}` does not match `{"a":[null]}`, and
`{"a":{"$in":[null]}}` matches both `{"a":null}` and `{"a":[null]}`.

### 5.4 `_id`

`_id` is the partition key and nothing else.

- **A top-level `_id` equality is a point read.** When the filter is a conjunction that contains `_id` with `$eq`
  or `$in` on a single-column key, the statement restricts the read to those keys: the replicas of each key, no
  Lucene, no refresh lag. The rest of the filter is applied by the matcher.
  - The rewrite is an index API, not a JSON special case in `SelectStatement`: at execution, after values are
    bound, the statement asks the index of a custom expression for **key restrictions**
    (`Index.partitionKeysFor(expression)`); whether a statement is a key-range statement is decided at prepare
    time, so that branch moves to execution for statements with a custom expression.
  - The keys are read as **one group, in parallel**, in windows of `fetch_window` keys (section 10.4), also when
    the statement is paged; today a paged multi-partition read is sequential.
  - The guardrail on partition keys in a select applies with the number of `_id` values.
  - Intersections: with a CQL key restriction or a second `_id` clause, the intersection of the key sets; with a
    `token()` restriction, the keys inside it.
  - An `_id` literal that cannot be converted to the key type is an invalid request.
  - `$in` at `SERIAL` is rejected (one partition only). A prepared statement with `_id` inside the bound JSON
    carries no partition key index, so drivers cannot route it by token: `WHERE pk = ? AND expr(...)` is the
    efficient form.
- **With `sort`, `skip`, a vector sort, a count or an aggregation**, the keys are all read without the limit, the
  matcher is applied, and the coordinator computes the sort keys or the similarity from the rows, sorts and cuts;
  counts and aggregations are computed from those rows. The same holds for `pk IN (...)` in CQL. A BM25 sort
  with a key restriction is rejected: the score cannot be computed from a row.
- Other uses of `_id` (ranges, `$ne`, `_id` under `$or`) are index queries.
- Single-column key: `_id` literals are converted to the column type. Ranges and sort use typed `_id` fields and
  `o:_id` when the type maps to one below; other types support equality only. Equality is byte equality of the
  serialized key in the index and in the matcher: for `decimal`, `1.1` and `1.10` are different keys, as in CQL.
  A `varint` or `decimal` key outside the `double` range, and a text key longer than `max_exact_bytes`, are
  indexed for equality; ranges and sort on `_id` treat them as section 4.4 and `_lossy` do.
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

**Fields.** `x:<idx>` holds the plain tokens of everything the index covers; BM25 uses its norms. An index on a
list or a pattern also has `xp:<idx>`: the same tokens prefixed with the **declared** path or pattern they came
from (`comments.*.text`), never with the concrete position, without norms. The vocabulary does not grow with the
length of arrays, and the lengths BM25 uses count each token once (copies in the same field would double the
average length: measured).

Values are separated by a position gap of 100. The matcher applies the same analysis, gap, token-length filter
and token limit as the indexer.

**Queries.** `$match` on `q` is answered by the one path index that covers `q`; there is no `$match` without one.

| `q` | Field | Meaning |
| :--- | :--- | :--- |
| the single path of the index | `x` | in the string, or anywhere in the elements of the array |
| one of the listed paths or patterns, as declared | `xp`, prefixed | within the values that path or pattern covers |
| the whole `path` option, as declared | `x` | anywhere in the values the index covers |

- The query string is analyzed with the **query analyzer**; the row, in the matcher, with the index analyzer.
- `$match` requires every **position** of the analyzed query: tokens at the same position (query-time synonyms)
  are alternatives. Multi-word synonyms at query time are not supported in the first version.
- A query that analyzes to no token matches nothing.
- A concrete positional path under a pattern (`comments.3.text`) is not a `$match` target.
- Tokens are a bag across the elements of an array and across the values of a pattern, as for a multi-valued text
  field in OpenSearch: `$match: "red shoes"` matches `["red hat", "blue shoes"]`.
- A document whose analysis was cut by `max_analyzed_tokens` is a candidate of `$match` on that index only
  (section 4.5).

**Rules.** Two path indexes with an analyzer may not cover the same path. `sortable` needs a single path without
`*`. A BM25 sort is possible on the single path of an index, or on the whole `path` option as declared.

**Analyzer version.** Tokenizers and stemmers can change with the Lucene version, so the analyzer implementation
is part of a generation (section 19): the index and the queries of a generation use the same one, and the
coordinator's matcher uses the version the cluster agreed on.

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
  reconcile (section 9.3), late documents (section 7), keys a coordinator found stale (section 10.4), a memtable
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
| Any, when the refresh allowance is full too | the write is applied and the shard's token range is marked **dirty** in memory and in the journal: it is reconciled (section 9.3), and reported as not indexed past `max_dirty_keys` |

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
   as **pending for those shards** (section 9.3), before the commit log segments can be discarded. They become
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
  (section 10.6): the node is not chosen for it while it would fail or crawl;
- vector and BM25 search cannot return a placeholder's row at its right rank (section 3.2).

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
| Invalid JSON, a document over a limit | rejected by `Index.validate` on the coordinator. A document that reaches the indexer anyway is indexed as section 4.5 says (invalid JSON: system fields only, no `_doc`) |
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
  scan of the slice's token range (section 9.1). Sstables are scanned by range, so the scan reads one shard's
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
merges and the rest for builds, splits and rebuilds (section 20). `deletes_percent_allowed` (5 to 50) trades disk
for merge work on update-heavy tables.

To measure from phase 1, on both memtable types: CPU and allocation per write for 10, 100 and 1000 values;
saturation throughput over an hour with refresh and merges on; queue delay; refresh time; commit time at flush;
segments per shard; merge bytes per ingested byte; lookup cost with a cold page cache; bytes of index per
document.

**Heap.** The data is read through memory mapping. What the index keeps on heap, for a dense node (31 GB heap,
600 million documents, 30 shards):

| On heap | Size | Example |
| :--- | :--- | :--- |
| Budgets: indexer queues, Lucene indexing buffers, version maps, vector budgets when a vector index exists | settings (section 20): about a fifth of the heap without vectors, a third with | 6–10 GB |
| Memtables (not the index's) | a quarter of the heap by default | 7.8 GB |
| Live-document bitsets | 2 bits per document per open reader generation, cloned when a segment receives a deletion after a refresh (a 5 GiB segment: about 0.6 MB per clone, at most one per segment per refresh). **Grows with the index**: the accepted exception. Metric: `live_docs_bytes` | 0.2–0.8 GB |
| Reader state | per segment and field: 0.5–1 MB per segment with 200 dedicated paths, about 50 MB per shard; doubled during a generation build | 1.5–3 GB |
| Vector stores | section 14.2 | |
| Per query | candidates of one page; node-wide budgets for search merges, aggregations and vector filters | 1 GB |

A startup check compares these with the heap and refuses to open more shards than `max_shards_per_node` (derived
from the heap: 1 per 256 MB) allows; beyond it shards are not split further and an alert is raised. Lucene's
JVM-wide query cache is disabled; filters are mostly per query (token intervals, expiration).

Threads: indexer threads; a commit executor; one merge executor for all tables; one build executor (not the
shared index-build executor, which SAI and repair streams need); a search executor. Off-heap: shards are
memory-mapped and compete with sstables for the page cache (section 18.3).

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
    marked dead first (section 14.2);
  - it asks for a merge of the segments whose purgeable soft deletes exceed a threshold.
  No purge runs in a shard that is being built for anything newer than the build's start, and rule 1 of section
  6.2 is off there: the scan could otherwise index an old row over a deletion that was purged meanwhile.
- The merge policy is the index's own: it wraps Lucene's soft-delete retention policy, caches the retained counts
  per segment and deletes generation (Lucene's recomputes them with a query at every call), excludes hard-deleted
  tombstones from them (after a split or a cleanup they would otherwise never trigger a merge), and adds the
  purge trigger.
- Merges keep the token sort; they take Lucene's sorted merge path, whose CPU cost is part of the measurements.
- **Rate and threads.** `merge_threads` and `merge_throughput` are the index's own (section 20). Index merges and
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
| `builds`, `pause`, `resume`, `start --force` | generation builds across the cluster (section 9.4) |
| `upgrade_format` | section 19 |
| `relocate` | moves shards between data directories (section 3.1) |
| `set <table> <setting> <value>` | per-table override of a node-wide setting (section 20) |
| `forcemerge <table>` | expunges deletions shard by shard (`forceMergeDeletes`); needs room for one shard |
| `verify <table>` | checks the checksums of every segment |

- **Virtual tables**: per index and node, the readiness view of section 5.1; per generation, its format, fields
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

## 9. Build, rebuild, streaming

### 9.1 Builds

A build fills empty shards: all the shards of a new generation (`CREATE INDEX`, a change of Lucene fields), or the
shards of a token range inside the serving generation (a failed shard, `nodetool json_index rebuild`).
Incremental builds (section 9.2) and reconciles (section 9.3) work in place on serving shards.

1. Create the empty shards. From now on live writes for their slices go to them (and to the serving generation,
   when a whole generation is being built).
2. Flush. Everything written before step 1 is now in sstables.
3. Scan each shard's token range in **token windows** of `build_window_bytes` (default 2 GiB of data), merged and
   unfiltered: each key once, already reconciled. Deletions that are not purgeable become tombstone documents.
   Each window takes the sstables that are live at that moment and releases them at its end, so a long build does
   not keep compacted sstables on disk.
4. Scan entries go through the indexer queues with the ordinary lookup and section 6.2. For a key that no live
   write touched, the lookup is a map probe and bloom probes: no seek. There is no set of "keys written during
   the build" to keep: a key scanned before or after a live write, scanned twice, or arriving in a streamed
   sstable ends with the winning version.
5. After each window the shard commits and the journal records the window. **A restart resumes at the last
   recorded window and scans it again**: nothing is deleted first, because the shard also holds live and replayed
   writes that exist only in a memtable, and a second scan of a window is idempotent.
6. When every shard is done: refresh, switch in the journal, mark the indexes built.

- Builds run on the index's own executor, `build_threads` shards at a time, with their share of indexer time and
  of the merge rate. A building shard is flushed by memory, not by the refresh timer.
- A generation build needs room for a second copy of the Lucene side; a shard rebuild for one shard. A preflight
  check of free disk runs before a build starts and a build that runs out of space pauses, with an alert.
- Sstables covered by the serving generation are covered per shard: for a failed or building shard, "covered"
  holds only once its build has passed them. An incremental build that runs during a generation build feeds both
  generations, windows already scanned included.
- **Time.** Documents of the node divided by the slowest of: scan rate, indexing rate, merge rate. For 600
  million documents of 4 KB (2.5 TB of data, 1.3 TB of index) on an otherwise idle node: about 9 hours of indexer
  CPU on 8 threads and 6 to 10 hours of merges at the NVMe default; under live load the build has its guaranteed
  shares only, and takes a day or more.
- Every maintenance operation applies to both generations while two exist.

### 9.2 Streaming, repair, import

Sstables added without a memtable are **pending**: known to the journal with their token bounds, not indexed yet.
Their incremental build scans them unfiltered and sends the entries through the queues under section 6.2; when
the shards commit, they become covered.

| Source | When the build runs |
| :--- | :--- |
| Bootstrap, replace | the node does not join until its pending sstables are indexed (the pre-join task waits). The decision is taken **from the journal** (pending bootstrap sstables), not from the bootstrap state, which this fork marks completed before the pre-join tasks: a node that crashes during the indexing still waits when it restarts |
| Repair, `nodetool rebuild`, a neighbour's movement, import | the stream completes at once; the build runs in the background on the index's executor. Until it ends this replica can miss the rows of those sstables (guarantee 2), and it tells coordinators so (section 10.4) |

- The record "these stream sstables are pending" is written by the lifecycle hook **before the stream's
  transaction commits**: sstables are durable before the table is notified, so a crash in between would
  otherwise leave sstables the journal never saw.
- **Compaction of pending sstables.** A compaction output carries the **set of pending source ids** of its
  inputs, not a flag: compacting a small pending sstable with a large covered one does not make the large one
  pending. A running build holds references to its sources, so they stay readable after they are compacted away;
  when it commits, their ids are removed from every descendant. Only after a crash is a descendant scanned
  itself, from the token watermark recorded for the pending source. A tombstone that compaction purges from a
  pending sstable is still seen by the build, which reads its own reference.
- A failed or stopped incremental build is retried. It never fails the index and never blocks a stream or a
  repair session.
- These builds, and every build the index starts itself, are not full rebuilds for `SecondaryIndexManager`: they
  do not mark the index failed and do not collide with each other (they bypass its build accounting, section 13).
- **Bootstrap time** is bound by indexing: documents received divided by the indexing rate, about the time of a
  full build of the node. A bulk mode that would skip lookups was not adopted: with the bloom filter the lookup
  of a key the node never had costs no seek.

### 9.3 Journal and covered sstables

A **journal** per table holds what must survive a crash and is not in a Lucene commit: the boot counter,
generations, shards with their slices, directories and path states, confirmed epochs, build windows, split,
truncate and disable markers, dirty ranges, failed shards, the format written (section 19), vector store
manifests' versions, and the **sstables the index knows** with their token bounds.

- **Form.** An append-only log with a checksum per record, synced per record, compacted into a checkpoint now and
  then; the log is kept back to the older of two checkpoints. It is written to the first data directory and
  copied to a second one in the same order; at startup the copy with the highest valid sequence wins.
- **Reading.** A torn last record is the normal trace of a crash and is truncated. A checksum error elsewhere, or
  no readable copy, is a lost journal: every sstable is then unknown (below), and the boot counter restarts above
  the highest epoch in the shards' commit data.
- **Order with Lucene.** The Lucene commit comes first, the journal record that depends on it second, and every
  record is safe to repeat.
- **Writing never fails a base operation.** The lifecycle hook runs in the commit of a transaction, just before
  its log commits (not in its prepare step, which anticompaction runs twice). If the record cannot be written the
  hook does not throw: the record is kept in memory and retried, and section 6.5 applies. A record for a
  transaction that then aborts (inputs present, outputs absent) is ignored at startup.

An sstable is identified by its id, the length of its data file and its digest: metadata rewritten in place
(repair status, level) does not change it. States, **per shard** the sstable overlaps: **pending** (known, not
indexed yet) and **covered**.

- An sstable flushed from a memtable is recorded with its epoch before the flush transaction commits; it is
  covered for the shards that committed the epoch, pending for the others (section 6.5).
- A streamed or imported sstable is pending when it is added and covered when its build commits.
- A rewrite (compaction, anticompaction, cleanup, scrub, upgrade, relocation, split): the journal records "these
  outputs replace these inputs" before the transaction commits. The outputs inherit the pending source ids of
  the inputs (section 9.2).

At startup the live sstables are compared with the journal:

| Found | Action |
| :--- | :--- |
| Outputs present and inputs absent, for a recorded replacement | nothing: the notification was lost in a crash |
| A pending sstable | its build resumes |
| An sstable the journal never saw (restored, copied in, written by an offline tool, or every sstable after a lost journal) | it is **pending**, and its token range is reported as **not indexed** until its build ends: it may hold rows the index never saw, on every replica at once after a cluster restore |
| A covered sstable missing with no replacement recorded | **reconcile** its recorded token range: the index may hold documents the base no longer has |

`nodetool refresh` and import add sstables to a live table: they are pending like streams, without the "not
indexed" report.

**Reconcile** of a token range makes the index agree with the base table for that range. It enqueues a **refresh
entry** for every key of the base table in the range and for every document of the index in the range; each is
resolved by the indexer from the base row at that moment (section 6.3), so a concurrent live write cannot be
overwritten or deleted. It runs in the background with the index queryable when it can only remove or correct
entries (a covered sstable that disappeared, a dirty range under `max_dirty_keys`). When the ranges cover most of
a shard, the shard is rebuilt instead.

### 9.4 Path indexes and generations

A Lucene document cannot gain an indexed field in place, so adding or dropping a path index with an analyzer or
`sortable` builds a new generation; **the current one keeps serving every query that does not use the new
index**. A vector index is built and dropped without a new generation (section 14.2). A codec change is not a
generation either (section 19).

**A rack at a time.** Every node of one rack per datacenter builds at the same time, then the next rack.

- With as many racks as the replication factor, a rack holds one replica of every range: at most one replica per
  range is building, and when the first rack has switched, search-verb queries that use the new index can already
  run on it (section 10.4). Unsorted queries that use it need enough switched replicas for their level.
- Time: racks × the build time of a node, a few days for any cluster size, instead of nodes × that time.
- Disk: the building rack holds two copies of the Lucene side.

**Coordination** is a **build record** per table in a distributed system table
(`system_distributed.json_index_builds`), not the gossiped index status, which has five fixed codes and no room
for "waiting", "building generation 2" or a lease:

| Field | Use |
| :--- | :--- |
| build id, target definition (the set of path indexes and options) | what is being built |
| rack order | by rack name; an operator command advances or reorders |
| per node: state (waiting, building, switched, failed), progress, lease with expiry | a node renews its lease while it builds; an expired lease frees its place, and the node resumes from its journal when it returns |

- A node starts when its rack is current and the preflight check of free disk passed **on every node of the
  rack**.
- A node that is down when its rack builds does not block the next rack after `generation_build_rack_timeout`;
  it builds when it returns. A node that joins or replaces during a build indexes directly at the target
  definition. Repairs and topology changes are allowed throughout.
- **A second schema change** during a build: nodes that have not started switch their target to the new
  definition; nodes that are building or have switched finish, then build again. Path indexes created close
  together are thus coalesced.
- If a node's build fails, only the new path indexes are failed on it; the old generation keeps serving.
- `nodetool json_index builds` shows the record; `pause`, `resume`, `start --force` act on it.

## 10. Read path

Two paths reach the index:

| Path | Used by | Replicas | Rows come from |
| :--- | :--- | :--- | :--- |
| **Range read** with the custom expression | unsorted filter queries | the replicas of the consistency level, per range | the replicas that searched |
| **Search verb**: search, then fetch | sorted queries, BM25, vector search, `json_index_count`, aggregations | one replica per range | point reads by key at the requested consistency level |

### 10.1 Plan

`JsonIndexGroup.queryPlanFor` returns one plan for the whole expression, and **no plan for a single-partition
read**: point reads never use the index (section 10.2).

- **Indexes of the plan**: the document index and only the path indexes the expression uses (a `$match`, a sort
  on a path added by `sortable`, a vector or BM25 sort). The coordinator filters replicas by the status of these
  only, so a path index being built does not affect queries that do not use it.
- **Fingerprint.** The coordinator adds to the expression a fingerprint of the definitions it used: those
  indexes, and the options of the document index that shape fields. A replica accepts it when its serving
  generation contains them, and fails the read with `IndexNotAvailableException` otherwise.
- The expression is built through `Index.customExpressionFor` on coordinators and on replicas (a change to the
  deserialization of row filters, opt-in per index class). Its `isSatisfiedBy` runs the matcher.
- A range command with a custom expression and no plan on the replica fails instead of scanning.
- **Row estimate.** The range-read machinery of this fork asks the plan for the matches **on the local node**
  (`getEstimatedResultRows`) and divides by the tokens and the replication factor itself. The plan returns the
  local count of the most selective clause (document frequency or point count; a string range is estimated by a
  bounded walk of its terms, because Lucene's own estimate for it is the size of the field). A coordinator with
  no local shards for the table (another datacenter, a coordinator-only node, an index being built) asks one
  replica for the estimate with a small request, and caches it per query shape for a few seconds.

### 10.2 Point reads

A query whose CQL restrictions, or top-level `_id` equality (section 5.4), give the full partition key is a
single-partition read: each replica reads the row and applies the matcher.

- Always fresh; one read. No index status is involved.
- Replica filtering protection, read repair and speculative retry apply. Correct at `SERIAL` for one key.

### 10.3 Unsorted filter queries

**Coordinator.** A standard range read at the requested consistency level, shaped by the estimate:

| Local estimate | Rounds |
| :--- | :--- |
| enough to fill the page within a few ranges | starts on the few ranges that should fill it and grows |
| zero or a few matches | **one round**: every replica receives all its ranges in one request (the cap of `cores × 10` ranges per round is lifted for it) and returns at most `limit` rows; the coordinator merges by token. Its memory is bounded by `search_merge_space`: when replicas return more than it holds the query continues in rounds |

Changes to grouped range reads (section 13), all opt-in by the plan so that SAI's queries keep today's behaviour:

- **Per-replica limit with a stop position.** A replica that serves several ranges of a round is asked for its
  share of the page, with a margin, and its response says **where it stopped**: a token, or "ranges complete". The
  coordinator emits rows only up to the lowest stop position among the replicas still open, then sends one new
  grouped request for the rest. Without the stop position a share limit loses rows: at `ONE` there is no
  short-read protection, and above it the replica looks exhausted.
- **Concurrency.** The existing code counts the returned rows twice when it recomputes the concurrency of the next
  round; that is fixed.
- **Replica filtering protection in batches.** The coordinator asks the silent replicas for the returned keys,
  merges, and re-evaluates the filter with the matcher. Today it sends one blocking request per key; the
  completion reads of a page are batched per replica. With one row per partition its cached-rows thresholds never
  trigger: the bound is the read deadline.
- **Retry.** A replica that answers with an index error, or that reports part of a range as not indexed, has
  those ranges sent to another replica, with a second request context for that endpoint (the grouped coordinator
  allows one per endpoint today). An attempt owns its ranges: answers of an abandoned attempt are discarded
  whole.
- **Deadlines.** Every phase of a statement counts from its start, so a retry after a full timeout has no time
  left. Each replica attempt gets `search_attempt_timeout` (default a third of the range timeout); when it
  passes, the ranges go to another replica while the first is still awaited.

**Replica.** One search per request over the shards that intersect its ranges, in ring order:

- The ranges become sorted, disjoint doc-id intervals per segment (the shard is sorted by token).
- Token order holds inside a segment only. The searcher advances through **token windows**: for each window it
  collects the matches of every segment and merges them by token, then key bytes. The window grows geometrically
  while it yields too few rows and is bounded in hits, so the memory of a request is bounded by its page.
- The lead clause is chosen by cost; the other clauses verify candidates from doc values where they have them.
- For each hit the replica reads the row with the JSON column, applies the matcher and returns the row as stored.
  A rejected candidate does not count against the tombstone thresholds of the read.
- One searcher per request, released when the iterator closes; never kept across pages.
- **Bounds.** The readers are wrapped so that the read's deadline interrupts term enumerations and point
  traversals. Two guardrails fail a **range read** with their own reasons: `max_docs_visited` and
  `max_rejected_candidates` (candidates read and rejected by the matcher; placeholders are not counted, accepted
  rows neither). They do not apply to the search verb, which has its own bounds (section 10.4).

**Cost of a page** on a replica: per shard it opens, the matches of the lead clause inside the token windows,
plus a fixed cost per segment, clause **and window** (30 to 60 segments per shard; a selective filter needs a few
windows per page). It does not depend on the page number when the clauses that verify have doc values. Shapes
that degrade toward building a set over the segment, or a scan of the window, and are stopped by the guardrails:
ranges and large `$in` on **catch-all** paths; filters made only of negations when few rows qualify
(`$exists: false`, `$ne`); `$nin` with many values; paths with many `_trunc` documents. A warning is returned for
a negation-only filter.

**Read repair.** Range reads of this fork group ranges per replica by default, and that path repairs nothing.
With grouping disabled (a system property, or DSE compatibility) range reads repair, and send one request per
range. Monotonic reads hold for point reads only.

**Paging.** Standard `PartitionRangeQueryPager`: the next page starts after the last key. Pages never repeat a
key; a row that changes during paging may be missed or included.

### 10.4 Search verb: search, then fetch

```mermaid
sequenceDiagram
  participant C as coordinator
  participant R as one replica per range
  participant B as replicas of each key
  C->>R: search: filter, sort, cursor, K, exact ranges
  R-->>C: top K entries (sort key or score, token, key) + ranges not completely indexed
  C->>R: those ranges, on another replica
  C->>C: merge, keep the best K plus a margin
  C->>B: read those rows by key, at the requested consistency level, in windows
  B-->>C: rows
  C->>C: matcher, recompute sort keys, final order and limit
```

**The invariant.** The coordinator assigns **every range of the query to exactly one replica**, checks it before
sending, and fails the query if a range has no assignable replica. Everything below about routing is an
optimization on top of it.

**Protocol.** A new internode verb, `JSON_INDEX_SEARCH`, never sent to a node whose release does not know it.

| | |
| :--- | :--- |
| Request | expression with fingerprint, kind (sort, count, aggregation), exact token ranges, K, `nowInSec` of the statement (replicas and matcher must agree on what is expired), elapsed time, deadline, tracing session |
| Response | entries or partial aggregates; the sub-ranges **not indexed** and the sub-ranges **incomplete** (pending sstables, section 9.2); warnings; counters for tracing |
| Stage and limits | the read stage; per node at most `search_max_concurrent` requests, beyond which the replica answers overloaded and the coordinator moves the ranges; payload bounded by K and `aggregation_space` |
| Ownership | a replica rejects, with a retriable reason, a range it does not own or no longer has (range reads do not check this; here it is cheap) |
| Timeout | `search_attempt_timeout` per attempt inside the statement's budget; the coordinator cancels the request when it gives up |
| Not supported | `NODE_LOCAL`, transient replicas (rejected) |

**Search.** Each replica answers with its top K entries, not rows: an entry is the sort key (up to 257 bytes per
string sort path) or the score, the token and the key. The coordinator's memory is replicas × K × entry size,
under `search_merge_space` per request and `search_space` node-wide (requests wait for it briefly, then fail).

- A range reported **not indexed** is searched on another replica; if none can, the query fails
  (`INDEX_NOT_AVAILABLE`).
- A range reported **incomplete** is searched on another replica when one is complete; otherwise the first answer
  is used and the response to the client carries a warning.

**Fetch.** Point reads by key at the consistency level of the statement, with everything a point read has:
freshness, read repair, speculative retry. The reads carry no row filter: the matcher runs on the coordinator
after reconciliation, so replica filtering protection is not involved. `SERIAL` is rejected.

- Keys are read in windows of `fetch_window` (default 128) in flight, in final order, and the fetch stops when
  `LIMIT` rows are accepted. Its memory is bounded in bytes by `search_merge_space`.
- A row that no longer matches, or whose recomputed sort key falls outside the page, is dropped. The coordinator
  fetches a **margin** (`fetch_margin`, default 10% of K, at least 10) beyond K; when that is not enough it
  searches again for the entries after the last one it has, at most `search_max_rounds` (3) times, then fails
  with "too many stale entries".
- **Dropped keys are reported back** to the replica that supplied them, which enqueues refresh entries: a stale
  entry at the top of a sort is paid for once, not by every query.
- **Time.** The statement has one budget: the search attempts share the range timeout, and the fetch must start
  with at least `fetch_min_time` left or the query fails early with a timeout.

**Sort key.** Each sort path has one field, `o:p`, indexed as a keyword term **and** a sorted doc value: a type
byte followed by an order-preserving encoding of the canonical value (numbers by their exact order: the sortable
`double`, then for integers of magnitude 2^53 or more the exact `long`; strings by their first `sort_key_bytes`
bytes, default 256; dates; booleans). Every valid document has a key for every sort path, with an explicit
"missing" key, so a segment is dense in the field. The order **is defined on this key**, in the index and in the
matcher. A query with several sort paths is one Lucene sort on `(o:p1, o:p2, …, _token)`.

**Skipping.** With the terms index Lucene's comparator skips documents that cannot enter the top K; with a doc
value alone it visits every match. Measured on 2 million documents in one segment, match-all, K = 10:

| Sort field | Documents visited |
| :--- | :--- |
| doc value only (draft 7) | 2,000,000 |
| term + doc value | 82,873 |
| term + doc value, K = 1000 | 2,000,000 |
| two keys, the first with 5 distinct values | 400,436 |
| numeric point field | 3,012 |

So: a single-key sort with a small K skips most of a segment; a large K, or a first key with few distinct values,
does not; and a sort path that only ever holds numbers or dates is better served by its point field (`d:p`,
`t:p`), which the replica uses as the leading sort when the path's `o:p` terms show one type in the segment.
Tombstones have no key and use a missing value that is never competitive (last ascending, first descending), so
they do not stop the skipping. Segments are searched in parallel on the search executor in groups: the first
group fixes a bottom value that the later ones start from, since Lucene 9.8 shares no bound between slices.

- **Bounds for the search verb**: the deadline, and `search_max_docs_visited` per replica request (default 500
  million, a few seconds of one thread at the 70 million documents per second measured in memory). A broad sort
  with a large K, a count and an aggregation are scans of their matches by nature; the limit is there to state
  it.
- **Order.** Missing, null, number, string, object, array, boolean, date; descending reverses everything. Objects
  and arrays are unordered among themselves. Strings by UTF-8 bytes of their first `sort_key_bytes`. Ties: token,
  then key bytes, ascending in both directions. Lucene would break a full tie by document id, which differs
  between replicas, so the replica searches after the cursor's sort keys and token with no document id, collects
  the whole group of documents that share that token, and drops the keys up to the cursor itself.
- **`_recheck` and `_trunc` documents.** A rule-5 tie and a legacy cell have a valid sort key and are sorted
  normally. A placeholder, or a document cut on a sort path, has none: it is excluded from the Lucene top K, and
  the replica reads those rows (inside its ranges and the filter), computes their keys and merges them, up to
  `max_rejected_candidates`. Past that bound the range is reported not indexed.
- **Paging.** Top-K queries are not pageable by the native protocol. Deep paging is explicit:
  `"after": [<sort key of each path>, <token>, <key>]`, taken from the last row of the previous page:
  - a sort key element is the JSON value itself, with `{"$missing": true}` for a missing path; a string longer
    than `sort_key_bytes` may be sent whole and is cut by the coordinator; the token is the row's `token(pk)`;
    the key is the `_id` literal, or its 128-bit hash in hexadecimal when longer than 1024 bytes;
  - an optional `"route"` value returned in a client warning of the first page pins the choice of replicas for
    the following pages, when they are still available.
  `skip` is served as a top (skip + limit) of entries, bounded by `search_merge_space`; it counts index entries,
  not verified rows, so stale entries inside the skipped part shift the page.
- **Pages are not a snapshot.** A row whose indexed sort value is stale on the replica searched is dropped on the
  page where the index puts it and lies before the cursor afterwards: the traversal never returns it. A row
  updated to a later position after it was returned comes back again. Pinning the route narrows both; reported
  stale keys shorten them.
- A sorted query without `LIMIT`, or with a `LIMIT` above `search_max_limit` (default 10,000), is rejected.
- Rejected with `sort`: aggregates, `GROUP BY`, `DISTINCT`.

**Routing: one copy of the data, on as few nodes as possible.** Each range must be searched once, and the
replication factor gives a choice of replicas. Choosing them range by range contacts practically every node and
makes each search a part of what it holds. The coordinator instead covers the ring with **whole nodes**:

- **When a datacenter has exactly as many racks with nodes as its replication factor** (with
  `NetworkTopologyStrategy`), every rack holds exactly one replica of every range, with vnodes and with racks of
  different sizes. The coordinator picks **one rack** and asks each of its nodes for all the ranges it
  replicates. A third of the nodes are contacted at RF 3, each searches everything it has, nothing is searched
  twice. **This is the deployment the design recommends for search-heavy tables**;
- with more racks than the replication factor a rack does **not** hold every range (replicas go to RF distinct
  racks out of more), and with one rack or `SimpleStrategy` there is no such structure. The coordinator then
  builds a cover greedily: the node that replicates the most unassigned ranges, ties broken at random, until the
  ring is covered. Simulated with 16 tokens per node at RF 3 this contacts 56% to 71% of the nodes (42% with
  single tokens), most of which search part of what they hold;
- the rack, or the first node of the cover, is chosen per query among the candidates whose nodes are all live,
  queryable and not reported incomplete, weighted by the snitch's scores; a rack with fewer nodes holds a copy on
  fewer machines and is weighted down;
- a node that is down, not queryable or failing has its ranges given to their other replicas;
- **datacenter**: the local one for `LOCAL_*` levels and whenever it replicates the keyspace; otherwise the
  nearest datacenter that does.

**Cost.** A search-verb query costs one copy's worth of work. For work proportional to the data, cluster
throughput is proportional to the number of nodes divided by the data, whatever the replication factor: a higher
RF contacts fewer nodes that each hold more. Adding nodes shortens such queries and raises their throughput in
proportion. Queries whose cost per node is fixed and small gain nothing from more nodes (section 18).

### 10.5 Consistency levels

| Level | Unsorted filter | Point read | Search verb: the fetch |
| :--- | :--- | :--- | :--- |
| `ONE` | one queryable replica by snitch order, possibly in another datacenter when the local ones are building | as a base read | as a base read |
| `LOCAL_ONE` | one queryable replica of the local datacenter | as a base read | as a base read |
| `TWO`, `THREE`, `QUORUM`, `LOCAL_QUORUM` | that many queryable replicas, with replica filtering protection | as a base read | as a base read |
| `EACH_QUORUM` | as `QUORUM`; when the queryable replicas are too few in total the read fails with an index reason, when one datacenter alone lacks them it is an unavailable error | as a base read | as a base read |
| `ALL` | fails while any replica is building | as a base read | as a base read |
| `SERIAL`, `LOCAL_SERIAL` | runs as `QUORUM` / `LOCAL_QUORUM` without Paxos | linearizable, one key | rejected |

- The **search** of a search-verb query reads one replica per range at every level (guarantee 2).
- When too few replicas have a queryable index the read fails with `INDEX_NOT_AVAILABLE` or
  `INDEX_BUILD_IN_PROGRESS`.
- **Availability.** A node whose index is not queryable counts as down for index queries, and a range a node
  reports as not indexed counts as down for that range only. A ring-wide query at `QUORUM` with RF 3 fails when
  two replicas of any range are down or not indexed. This is why a failure concerns one shard's range, why most
  failures are repaired in minutes (section 6.6), and why generation builds keep the current generation serving.
- `degraded_index_reads` (node-wide, per table, or `"degraded": true` in the expression) lets a coordinator serve
  a range from fewer queryable replicas than the level asks, with a client warning and a metric. It lowers the
  effective level and is listed in guarantee 2.
- No level gives read-your-writes inside the refresh window for a filter query.

### 10.6 Index status

Through `SecondaryIndexManager.makeIndexQueryable` / `makeIndexNonQueryable`, gossiped by `IndexStatusManager`
with the existing five codes; nothing new is added to gossip.

**Two levels.**

- **Per range, reported by the replica in its answers**: not indexed (a failed, rebuilding or disabled shard, an
  unindexed unknown sstable, a dirty range past `max_dirty_keys`, too many placeholders, a rescan after truncate)
  and incomplete (pending sstables). Coordinators route around them range by range (sections 10.3, 10.4) and
  remember them for a short time.
- **Per node, gossiped**: the JSON indexes of a table become not queryable on a node when more than
  `max_unindexed_percent` (default 25) of its token span is not indexed, when the journal cannot be written, or
  when the index is disabled.

- `isQueryable`: `BUILD_SUCCEEDED`.
- **Startup.** The node publishes its JSON indexes as not queryable in the first gossip state of its new
  generation. They become queryable when the shards are open and the placeholders are in place (section 6.5):
  minutes, not a rebuild. Nothing unbounded runs before the node joins, except the indexing of a bootstrap.
- **A peer that restarted.** Peers reset a node's index statuses when its gossip generation changes (a change in
  `IndexStatusManager`) and treat it as **not queryable until its status arrives**, with a timeout after which it
  is tried; this differs from a peer never heard of by a coordinator that just started, which is tried at once
  and answers with a clean error if it is not ready. A replica checks its own status on every read.
- **Size of the gossiped value.** All the index statuses of a node share one gossip value, limited to 65,535
  bytes by its serialization; exceeding it breaks the node's gossip. Every node publishes every index of the
  schema, so the size is computed **from the schema**, in the legacy status format (about twice the compact one,
  written whenever the cluster's minimum version is unknown, which includes the minute after any restart) and
  with the longest status name. `CREATE INDEX` is refused above 48 KiB of that. If a value is still too long at
  publish time the node keeps its previous value and raises an alert.
- **A node receiving a datacenter rebuild** (`nodetool rebuild`) reports its JSON indexes as building until the
  operation ends when `rebuild_marks_index_building` is set, so `LOCAL_*` queries fail instead of returning
  partial results. By default it behaves as base reads do: no traffic before the rebuild completes.
- **Availability arithmetic**, 200 nodes, RF 3, one shard failure per node per month repaired in 30 minutes:
  with per-range reporting a `QUORUM` query fails only when two replicas of the **same shard-sized range** are
  out together, minutes per year; with whole-node status it was about 5 hours a month.

## 11. Counts and aggregations

Index-only work goes through the search verb: one replica per range, exact ranges, each range owned by one
attempt (a late answer of an abandoned attempt is discarded whole), merged on the coordinator. Replicated data is
counted once.

**How `SELECT` reaches it.** A native function cannot redirect execution by itself: `SelectStatement` detects
`json_index_count(doc)` or `json_index_aggs(doc)` as the **only** selection and replaces the read with a
search-verb request (a change, section 13). Accepted forms: that single selection, an optional `expr` (without
it, every valid document), an optional `token()` range. Rejected: other selected columns, two such functions,
`GROUP BY`, `LIMIT`, `sort`. With a partition key or `_id` restriction the result is computed from the rows read
(section 5.4).

**Count.** `SELECT json_index_count(doc) FROM t WHERE expr(...)` returns the number of index documents that match
the filter: one Lucene count per shard. It is approximate: it reflects the refresh lag, stale and `_late` entries
(section 7), the one replica read per range, and the candidates that the matcher would reject (lossy strings,
`_trunc` documents, placeholders). `SELECT count(*)` is checked against the base rows and bounded (section 5.2);
it is still subject to guarantee 2.

**Aggregations** (later phase): OpenSearch-style, on **sort paths**.

- **Arrays are flattened, for aggregations only**: `an:p` (numbers), `at:p` (dates) and `as:p` (strings and
  booleans, with a type byte, capped at `max_exact_bytes`: longer strings share the bucket of their prefix) hold
  every scalar reachable at `p` with arrays traversed at any level. A numeric aggregation counts a document once
  per value; a terms aggregation once per distinct value.
- **No global ordinals.** A terms aggregation counts per segment: a dense array when the segment has few distinct
  values, otherwise a hash map, both under `aggregation_space` per request; segments are merged by term bytes.
  A request that would exceed the budget fails.
- **Coordinator bound.** The request names `shard_size` (default `size × 1.5 + 10`, as OpenSearch); the
  coordinator fails it when replicas × `shard_size` exceeds `aggregation_max_buckets`, and holds the partial
  results under `search_merge_space`.
- **Approximate by default**, for the same reasons as the count, and because documents cut on the path
  (`_trunc`) contribute partial values: the response returns their number.
- **`"verify": true`.** The replica reads every matching row, drops what the matcher rejects and aggregates the
  values of the stored JSON. One base read per match: refused when the estimated matches exceed
  `verify_max_rows` (default 1,000,000 cluster-wide).
- Sub-aggregations are not supported in the first version.
- The deadline cancels the search on the replica.

| Aggregation | Partial result of a replica | Merge | Error |
| :--- | :--- | :--- | :--- |
| count, sum, min, max, avg, stats | count, sum, min, max | sums and extremes | `double` arithmetic |
| terms | the top `shard_size` buckets with typed keys, the count of the last one, the count of the others | sum per key | reported per bucket and in total, as OpenSearch |
| histogram, date histogram | counts per bucket | sum per bucket | none |
| cardinality | HyperLogLog sketch | sketch union | sketch error |
| percentiles | a log-bucketed sketch over the sign, exponent and leading mantissa bits of the `double` | bucket sums | 1% relative, on any range of values |

HDR histograms were measured unusable here: one that recorded 1e-9 throws on 1e12. Mixed types at a path: numeric
aggregations read `an:p`, date ones `at:p`, terms aggregations read all three and keep typed keys. Sketches carry
a format version; HyperLogLog comes from a library already in the build.

The result is OpenSearch's response JSON in one `text` cell.

## 12. Lifecycle

| Event | Behaviour |
| :--- | :--- |
| Drop table, drop the document index | close and delete the generations and vector stores, status `DROPPED` |
| Add or drop a path index | section 9.4 |
| Truncate | see below |
| Restart | section 6.5, then section 9.3 |
| Snapshot | see below |
| Decommission, range movement | streaming on the receiver, cleanup on the others, shards merged or split as they shrink or grow |
| Failure | section 6.6 |
| Disable, enable | section 8.2 |

**Truncate.** The base table switches out its memtable, drops the sstables older than the truncation and calls the
index's truncate task. Writes that arrived after the switch survive in the base table, so they must survive in
the index, including those that had lost to a document the truncate removes:

1. on the truncation notification, record a marker in the journal with **the ids of the sstables live at that
   moment**; pause builds;
2. in the truncate task, which runs after the sstables are dropped: a barrier in the table's queues; every
   published entry is dropped (step 4 rescans everything); hidden ones are kept, they are published afterwards;
3. delete every document of every shard (`IndexWriter.deleteAll`), empty the vector stores, clear the version
   maps, refresh, **commit every shard**, record "truncate applied" in the journal, release the barrier. **The
   task never throws**: the base table saves its truncation record after it, and an index error must not prevent
   that;
4. outside the task: flush, then scan the sstables of the table, which now hold only what survived, and index
   them through the queues with epoch 0. While the scan covers more than `max_dirty_keys` rows the table's ranges
   are reported not indexed;
5. clear the marker.

At startup a marker means the truncate did not finish. If any sstable listed in the marker is still live, the
truncate never happened for the base table: the marker is cleared. (The age of an sstable cannot be used: a
reader opened at startup has no earlier age than the start.) Otherwise the steps not recorded as applied run. If
the snapshot or the drop of sstables fails after the notification on a running node, the marker is cleared by the
same test after `truncate_marker_timeout`.

**Snapshots** (phase 2). A new hook on `Index`, called with the sstables the snapshot actually links:

- it is skipped for ephemeral snapshots (sequential repair takes them, with a predicate);
- each shard's last commit is **pinned** (`SnapshotDeletionPolicy`) while its files are hard-linked, since a later
  commit would delete them; when the snapshot did not flush (`skipMemtable`, or a clean memtable), the commit
  linked is simply the last one;
- the vector stores are linked at the manifest version that commit names;
- the snapshot's journal is **written from the set of sstables linked**, not copied from the live one, so it
  agrees with them whatever ran in between;
- a snapshot taken during a split or a generation build takes the serving shards as the journal describes them
  at that moment.

Restoring the sstables and the index files of one snapshot together, on the same token ranges and directory
layout, needs no rebuild. Any other restore (sstables alone, another token layout, `nodetool refresh`, import)
makes the sstables pending. Incremental backups do not include the index.

**Storage.** `<data directory>/<table>/json_index/<generation>/<shard>/` for Lucene shards and
`<data directory>/<table>/json_index/vectors/<index id>-<counter>/<store>/` for vector stores, in the data
directory that holds them, plus the journal in the first directory with a copy in a second one.

- Sstable listing and startup cleanup ignore the directory (a change if they do not already).
- Files are memory-mapped. Lucene 9.8 uses its newer mapping implementation on JDK 19 to 21 only; on the other
  supported JDKs it maps in chunks of 1 GiB. Without compound files a segment has about 25 files (Lucene
  groups fields by format, so the per-field formats add one set for `_pk` and one for the version doc values, not
  files per path): about 40,000 mapped files for 30 shards of 50 segments. `vm.max_map_count` must allow it; the
  number is reported and checked at startup.
- Index reservations for merges, builds and splits go through the free-space accounting of the data directory
  that sstable compaction uses.

## 13. Changes outside the index

Every change that alters a shared code path is **opt-in**: by a capability of the index group or of the query
plan, never by the index class, so tables without a JSON index, and SAI, keep today's behaviour.

| Change | Needed for | Risk for other workloads | Phase |
| :--- | :--- | :--- | :--- |
| Alias `JsonIndex` in `IndexMetadata`; entry in `IndexGuardrails`; `json_index` section of `cassandra.yaml` and its settings virtual table | `CREATE INDEX`, settings | none | 1 |
| `CreateIndexStatement` writes the frozen defaults into the options | same values on every node | none | 1 |
| Option validation hooks: `ALTER TABLE` and `CREATE MATERIALIZED VIEW` rejections | section 2 | none | 1 |
| A custom index expression adds its target column to the queried columns | projections that omit the JSON column | small, custom expressions only | 1 |
| Row filter deserialization builds a custom expression through `Index.customExpressionFor`, lazily | point reads; clean replica errors | opt-in: other custom indexes would otherwise start running their own `isSatisfiedBy` | 1 |
| A range command with a custom expression and no plan fails on the replica | mixed states | small | 1 |
| The no-op index created for an unknown class is not queryable | a node that lacks the class, when the operator chose to ignore unknown classes | small | 1 |
| New `RequestFailureReason` codes for the index's replica-side limits and for "range not indexed" | clean errors, per-range retry | older peers decode them as `UNKNOWN` | 1 |
| Completion callback on `Indexer`, called in `ColumnFamilyStore.apply` after the memtable put | a failed write is not indexed as a success | small | 1 |
| Index admission errors in the rate-limited log statements | overload | none | 1 |
| `Index.partitionKeysFor(expression)`: a custom expression can yield key restrictions at execution; multi-key reads as one parallel group | `findOne` by `_id` | medium: moves a prepare-time decision to execution for statements with a custom expression | 1 |
| `SelectStatement`: aggregates over a non-point `expr` query are bounded by `count_max_rows`; `DISTINCT` and partial keys rejected with `expr` | bounded counts | none without `expr` | 1 |
| Grouped range reads, opt-in by plan: per-replica limit with a stop position; one-round mode without the range cap; a second request context per endpoint for retries; batched completion reads of replica filtering protection; the double count of returned rows fixed | unsorted queries at scale | **high**: SAI uses this path; the stop position interacts with short-read protection. Tests with skewed ranges | 1 |
| Replica reads parked and re-submitted for `"refresh": "wait_for"` | read-your-writes | opt-in by plan | 1 |
| `IndexStatusManager`: size computed from the schema in the legacy format; reset of a peer's statuses on restart; "not queryable until heard" | gossip safety, restarts | medium: changes SAI's availability right after a peer restarts | 1 |
| Replica selection honours `degraded_index_reads` | section 10.5 | opt-in | 1 |
| `dtest-jar` merges `META-INF/services` files | the index's codec and format services would otherwise hide, or be hidden by, Lucene's in the in-JVM upgrade tests | build only | 1 |
| The index's Lucene artifact (section 19) | format upgrades | build only | 1 |
| Lifecycle transaction hook, called in the commit of compaction, flush and stream transactions before their log commits; never throws | covered and pending sstables | **high**: on the commit path of every compaction of a table with a JSON index; adds one journal sync. Opt-in per table | 2 |
| Operation type for index builds and maintenance; `nodetool json_index` | `compactionstats`, operations | none | 2 |
| `Index.Group.onCleanup`, called when cleanup finishes | cleanup | none | 2 |
| Index builds outside `SecondaryIndexManager`'s build accounting | incremental builds do not mark the index failed | small | 2 |
| Index reservations in the directories' free-space accounting; index size in `tablestats`; sstable listing ignores the index directory | disk space | medium | 2 |
| Cursor compaction condition (section 8.4) | compaction speed | small | 2 |
| Snapshot hook on `Index`, with the linked sstables | snapshots | none | 2 |
| Pre-join decision from the journal | bootstrap after a crash | none | 2 |
| `system_distributed.json_index_builds` | generation builds | none | 3 |
| Search verb `JSON_INDEX_SEARCH`: routing, entries, merge and fetch; `SERIAL` rejected, `LIMIT` required | sorted queries, count, aggregations, BM25, vector | new code path; sender-side version gate | 4 |
| `SelectStatement` intercepts `json_index_count` / `json_index_aggs` as the only selection | counts, aggregations | none | 4, 5 |
| Grammar and restrictions for JSON paths | native syntax | grammar | 7 |

Existing hooks used as they are: `Index.prepareWrite` (it already receives `WriteOptions`), the sstable and
truncation notifications, the truncate task, `getPreJoinTask`, coordinator hints for a replica that failed a
write.

Dependencies: the index's own Lucene artifact (9.8 `core`, `analysis-common` and `backward-codecs`, section 19),
jvector, and stream-lib for HyperLogLog, already in the build. The bloom filter on `_pk` is the index's own
postings format, not `lucene-codecs`. The Lucene artifact is new and needs approval.

## 14. Lexical and vector search (later phase)

### 14.1 Lexical

- `$lexical` is one reserved top-level field with one analyzer: a path index on `$lexical`. Any other path can
  have an analyzer too (section 5.5). `$match` requires every position of the analyzed query; the BM25 sort
  scores documents containing any of its tokens.
- BM25 is Lucene's default similarity. A BM25 sort runs as section 10.4: the entries carry the **score** computed
  by the replica, the coordinator orders by it and fetches the rows. The score cannot be recomputed from the row,
  so:
  - the coordinator's matcher checks that the fetched row **still contains at least one query token**; otherwise
    the row is dropped;
  - there is no stable cursor: `after` and `skip` are rejected, and the "search again" round of section 10.4 is a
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
pinned, section 19) and SAI can write them, but both are off by default in SAI: their recall at 1,536 and 3,072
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
| Expired document turned into a tombstone, purge, cleanup by range | section 8.1 | the pass collects the vector ids of what it changes and marks them dead |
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
construction. Placeholders (section 6.5) keep their vector ids alive until the key is refreshed: by the argument
of step 4 above, a stale graph entry is harmless. A store that is missing or corrupt is failed and rebuilt alone
by the scan below; the rest of the index keeps serving.

**Creating a vector index needs no rebuild of the Lucene index, and no update of it.**

1. The index becomes writable: live writes add their vectors and carry the vector id in their document.
2. Flush, then scan the table in token windows (section 9.1). For each row whose stored document has no vector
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
everything else is queryable; this is the exception to "joins with a complete index" in section 9.2.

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

## 15. Data API coverage

| Data API | Index |
| :--- | :--- |
| `$eq`, `$in`, `$all`, `$ne`, `$nin` | section 5.3 |
| `$gt`, `$gte`, `$lt`, `$lte` | points and doc values at the exact path; numbers, strings, dates and booleans |
| `$exists`, `$size` | `_exists`, `n:p` |
| `$and`, `$or`, `$not` | boolean query, `$not` pushed down |
| equality on arrays and sub-documents | `h:p`: the whole value at the exact path |
| positional paths (`a.0.b`) | catch-all fields: filters only |
| `$date`; `$uuid`, `$objectId` | `t:p`; strings, equal to the plain string |
| `_id` | partition key; equality is a point read (section 5.4) |
| sort on several paths, `skip`, limit, `findOne` with sort | section 10.4, on declared sort paths |
| `countDocuments` with `upperBound` | `SELECT count(*)`, bounded by `count_max_rows`; the failure past the bound plays the role of `moreData` |
| `estimatedDocumentCount` | table estimates, or `json_index_count` without a filter |
| `$lexical`, `$match`, `$vector` with `$binary`, hybrid | section 14 |
| `includeSimilarity`, `includeScores`, `includeSortVector` | the coordinator has the similarity and the score of each returned row; exposing them as a selectable function is part of phase 6 |
| document limits | the same definitions and defaults (section 4.5), rejected at validation |
| projection, update operators, `findOneAnd*`, `$vectorize` | not index features: coordinator or client |

Differences from the Data API:

- writes are visible to index queries after the indexing and refresh delay, except point reads and `_id`
  equality; `"refresh": "wait_for"` covers unsorted filters (section 6.4);
- sorted queries, counts and vector search find rows through one replica per range (section 3.2);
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
- `max_indexed_values` (10,000, array elements included) is an additional limit: the Data API bounds properties
  and array lengths only;
- an empty `$in` under `$or` matches nothing; the Data API drops the clause. `$all: []` matches nothing; the Data
  API rejects it;
- `$uuid` elements of an array are typed strings; the Data API hashes them as objects.

## 16. Phases

Phases 1 and 2 together are the **first release**. Phase 1 alone is an internal milestone behind
`json_index.enabled`, with no format promise: it has no builds, so it cannot index a table that already has data,
receive a stream or repair a shard. **Format 1.0 is frozen at the first release** and already contains the fields
of the later phases (`o:`, `an:`, `at:`, `as:`, `x:`, `xp:`, `_vord:`, `_vvh:`), so adding those features later
changes no schema.

1. Skeleton, on empty tables: validation and limits, document model, shards, the engine interface and the index's
   Lucene artifact, indexer queues, admission, refresh entries, the completion callback, versions, epochs and
   placeholders, flush and commit, journal (flush records in memory order only: the lifecycle hook is phase 2,
   and a restart after a compaction makes the outputs pending), restart, the `_pk` bloom filter, filter queries
   with `expr` at any consistency level with the row estimate, point reads and `_id` equality,
   `"refresh": "wait_for"`, token paging, status with per-range reporting, the kill switch, drop, and the phase 1
   changes of section 13.
2. Builds by token window, incremental builds, shard rebuild, split, merge and relocation, streaming, the
   lifecycle hook, pending and covered sstables, reconcile, truncate, cleanup, TTL, tombstones, `_late`, index
   compaction and purge, resource accounting, snapshots, `nodetool json_index`, virtual tables,
   `degraded_index_reads`, `rebuild_marks_index_building`, the format upgrade command.
3. Path indexes: analyzers, sortable paths, generations, the build record.
4. The search verb: sorted queries with search-then-fetch and the cursor, `json_index_count`.
5. Aggregations.
6. Vector search with jvector (section 14.2), BM25, similarity and score functions, hybrid.
7. Native CQL syntax.

Each phase ships unit tests and in-JVM distributed tests (several nodes, several datacenters, racks equal to and
different from RF, consistency levels, LWT, streaming, restart, crash at each step of flush, truncate, split,
freeze and graph compaction, a failed memtable write, a full queue for each kind of write, both memtable types,
projections that omit the JSON column, skewed ranges for grouped reads, upgrade tests with the format command)
and, from phase 1, the measurements of section 6.7 and the matcher-versus-Lucene property test.

## 17. Decisions

| Id | Decision |
| :--- | :--- |
| Q1 | One index per table, shared by all its JSON indexes. |
| Q2 | Near-real-time visibility with a refresh interval, as in OpenSearch. No refresh on search. |
| Q3 | First version queries through `expr(idx, '<JSON>')`. |
| Q4 | Numbers are `long` or `double`, in the index and in the matcher. Refined by D15. |
| Q5 | The number of dedicated paths is capped; beyond the cap values go to the catch-all fields. Revised by P3, P10. |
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
| O3 | Cursor compaction is kept for tables whose indexes ignore compaction. |
| O4 | Superseded by P1. |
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
| O16 | A vector index is created and dropped by a scan, without rebuilding the Lucene index. Mechanism: P4, D14. |
| O17 | Several vector indexes per table, each on its own path. |
| O18 | Heap is bounded by settings, with the stated exceptions of section 6.7. Vector segments use FusedPQ. |
| O19 | Vector segments store NVQ vectors inline for re-scoring and keep the full vectors. |
| O20 | A full indexing queue fails client writes. Refined by D3. |
| O21 | `$match` on an array treats the tokens of all elements as one bag, as OpenSearch. |
| O22 | Every limit and budget is configurable, with the defaults of section 20. |
| O23 | The on-disk format has a `major.minor` version; a minor change never requires a rebuild. |
| O24 | CNDB is not supported. |
| O25 | A release reads and writes the format of the release it upgrades from. The new format is written only after the upgrade is confirmed. Mechanism: D8, D9. |
| P1 | Sorted queries, BM25 and vector search are search-then-fetch: replicas return keys and sort values, the coordinator fetches rows by key at the requested consistency level. Contract: D1. |
| P2 | Replaced by D9. |
| P3 | Documents over a limit are rejected at validation. What bypasses validation is marked per path. |
| P4 | Creating a vector index writes a backfill file in the vector store; no in-place update of Lucene documents. |
| P5 | Vector graph segments of millions to tens of millions of vectors; the heap rule is a formula with stated exceptions. |
| P6 | Graph compaction by rebuild first; jvector's compactor once measured. |
| P7 | Shards have a target size, are created and split in place, and are placed on every data directory. Size: D6. |
| P8 | The shard is the unit of failure and rebuild. Availability: D5. |
| P9 | A top-level `_id` equality inside `expr` is a point read. |
| P10 | `dedicated_paths` option; the state of each path is recorded per shard. Undeclared paths become dedicated in order of arrival: a deterministic choice across replicas was not adopted, because replicas do not see the same data in the same order; only cost differs. |
| P11 | The index is part of snapshots (phase 2). |
| P12 | The index has its own retention for tombstones and expired documents, `index_gc_grace`. Mechanism: D16. |
| P13 | Replaced by D3. |
| P14 | `CREATE INDEX` is rejected on tables with encryption at rest. |
| P15 | Several vectors per document in one vector index: later phase. |
| P16 | `count(*)` is checked against the base rows and bounded; `json_index_count` is index-only and approximate. |
| P17 | Search-verb queries are routed to one copy of the data on whole nodes. Requirement: D2. |
| D1 | Search-verb queries find rows through one replica per range at every consistency level; this is the stated contract. Replicas report ranges that are not completely indexed and the coordinator searches them elsewhere. Searching as many replicas as the level asks is a later opt-in. |
| D2 | Racks equal to the replication factor is the recommended deployment for search-heavy tables: one rack is then one copy. Otherwise a greedy cover of more than half the nodes. |
| D3 | No write waits on, or fails for, a full index queue except a client write received from another coordinator (which is hinted) and commit log replay (which waits). The others are applied and leave a refresh entry: a key whose base row the indexer reads. The same entry repairs placeholders, runs reconcile and handles late documents. |
| D4 | A slow flush never fails a shard: its sstable is pending for the shards behind. Shards fail on corruption, a tragic event or a thread without progress. |
| D5 | A node keeps serving its healthy shards: an unindexed range is reported per range and served by another replica. |
| D6 | Shard target 64 GiB, segments of at most 5 GiB. |
| D7 | Merged shards with different dedicated paths keep a "both" state per path. |
| D8 | The format written changes only by an operator command, gated by the cluster's minimum version. |
| D9 | The index has its own Lucene artifact, with a versioned package, behind an engine interface. A codec change migrates through merges, without a rebuild. |
| D10 | Generation builds run a rack at a time, coordinated by a build record in a distributed system table. |
| D11 | Only options that shape documents or validation are frozen in the schema; the rest is node-wide with a per-table override at runtime. No `ALTER INDEX`. |
| D12 | A kill switch per node (`nodetool json_index disable`) and a reads-only switch. |
| D13 | The first release is phases 1 and 2. The first `CREATE INDEX` of this type is a point of no return for the release that introduces it. |
| D14 | Vector stores are cut by vector count, independently of Lucene shards, with logical ids, a manifest, the PQ codes also by ordinal and kept in memory, and an exact rerank on the replica. |
| D15 | Numbers have a canonical form with exact, transitive equality and order. |
| D16 | The short index retention is kept, with the `_late` mark and a refresh when a write loses to a late document. |
| D17 | Limits follow the Data API's definitions and defaults; duplicate member names are rejected. |

## 18. Scalability

Nothing here is measured on a cluster. The figures are estimates built from Lucene's and jvector's encodings and
from the reviewers' single-node test programs; they say what grows with what and where the limits are.

Notation: `D` documents in the table, `N` nodes in a datacenter, `RF` its replication factor. A node holds
`D × RF / N` documents.

### 18.1 Reference deployments

Index bytes per document were measured on synthetic data with the schema of section 4.6, merged to one segment:
81 bytes of system fields; 842 bytes for 20 paths in a 1 KB document, 956 with 3 sort paths; 2,166 for 200 short
paths. Each distinct string is stored twice (term dictionary and doc values); arrays add an element term and a
positional entry per element. Per value: about 25 bytes plus the value for a dedicated scalar, about 40 plus the
value on a catch-all path.

| Per node | 1 billion documents of 1 KB, 20 paths, 12 nodes | 10 billion of 4 KB, 200 paths, 48 nodes | 50 billion of 1 KB, 20 paths, 48 nodes |
| :--- | :--- | :--- | :--- |
| Documents | 250 million | 625 million | 3.1 billion |
| JSON | 250 GB | 2.5 TB | 3.1 TB |
| Index, 0.95 KB per document at 20 paths and 2.2–3.5 KB at 200 | 240 GB | 1.4–2.2 TB | 3 TB |
| Shards (between one and two targets of 64 GiB) | 3–4 | 15–30 | 30–45 |
| Disk: data + index + a second index copy during a generation build + compaction and merge room | 1 TB | 8 TB | 12 TB |
| Page cache for keys and versions, about 100 bytes per document, plus 2 bytes of bloom filter | 26 GB | 65 GB | 320 GB |
| Heap: budgets, memtables, reader state, bitsets (section 6.7), 31 GB heap | fits | fits; 2–3 GB of reader state | does not fit comfortably: bitsets 0.8 GB, reader state 3 GB during a build |
| Sustained ingest assumed | 5,000 documents/s | 20,000 | 20,000 |
| Full build, idle node, NVMe merge rate | 3–4 hours | about a day | about a day and a half |
| Rebuild of one full shard, all build threads | 20 minutes | 1 hour | 1 hour |
| With a 1-day TTL on a 10-day `gc_grace_seconds` | the index holds live data plus 3 hours of expired documents as tombstones (system fields only): a few percent | | |

The third column shows the practical bound on density: 3 billion small documents per node need more memory for
key lookups than most machines have, and 12 TB of disk. **A node should hold at most what keeps its keys in
memory**: about 100 bytes of RAM per document, beside what sstables need. Beyond that, add nodes. For vector
search add the rows of section 14.2: 20 KB of disk and 0.4 KB of memory per 1,536-dimension vector.

### 18.2 Horizontal: adding nodes

**What scales linearly with nodes.** Writes (each replica indexes its own copy), point reads and `_id` lookups,
index size, memory and merge work per node.

**What does not: queries that must look at the whole ring.** The index is local to each node, so a query without
a partition key is a scatter-gather:

| Query | Nodes contacted | Effect of adding nodes |
| :--- | :--- | :--- |
| Filter that fills its page quickly | those of the first ranges the estimate asks for | none |
| Selective filter (few matches in the table) | every node, once, in one round | more requests per query; latency follows the slowest node, bounded by the attempt timeout |
| Sorted query, BM25, vector, count, aggregation | one copy of the data: one rack when racks equal RF (a third of the nodes at RF 3), else 56–71% of the nodes with 16 tokens | each node holds less, so a query bound by data is faster |

- Throughput of queries whose work is proportional to the data is proportional to `N / D`: it grows with nodes
  and does not depend on RF. Throughput of queries with a small fixed cost per node (selective filters, top-K
  that skips) does not grow with nodes.
- A node that is slow has its ranges moved to another replica after the attempt timeout. The probability of
  meeting one grows with `N`.
- The coordinator of a sorted query holds contacted nodes × (skip + limit) entries of up to 257 bytes per string
  sort path plus the key; of a terms aggregation, contacted nodes × `shard_size` buckets.
- The Data API on its shredded schema has the same shape: SAI is node-local too.

**Topology.**

- **Bootstrap and replace** take about the time of a full build of the node (section 9.2): hours to more than a
  day on a dense node, with one replica fewer for a replace. This, with memory, bounds the density of a node.
- **The other nodes** run cleanup, which for the index is one delete by token range per shard.
- **Vnodes**: a replica receives its ranges in one request; the cost is in the coordinator's fan-out, and in the
  greedy cover when racks differ from RF.
- **Several datacenters**: `LOCAL_*` levels keep queries in one datacenter; each datacenter indexes independently.
- **Schema changes**: a new sort path or analyzer is a generation build, a rack at a time: racks × one node's
  build time, with twice the Lucene side on the rack that is building.
- **Format changes**: a codec change costs merges only (section 19).
- **Many tables**: the node-wide budgets (heap, threads, mapped files) are shared; guardrails bound the number of
  indexed tables and of shards per node.

### 18.3 Vertical: larger machines

**Disk.** More and faster disks mean more shards and faster merges. The index needs room for the largest merge of
a shard on each disk, for the shards being split, and twice its Lucene side during a generation build. Merge
throughput should follow what the disks sustain: it is what bounds ingest and build time.

**Memory.**

- *Heap*: section 6.7. The budgets scale with the heap; reader state and bitsets with shards and documents.
- *Page cache* is what makes the index fast, and the index competes for it with sstables. What must stay
  resident: the `_pk` bloom filters and term files, the version doc values, then the fields of the frequent
  queries; for vector search, the ids and codes by ordinal, then the graph files. They are in their own files,
  so the operating system can keep them without keeping the rest.
- **Limit:** when keys and versions no longer fit, each update costs a disk read, indexer throughput drops and
  client writes start failing on admission. Memory, not CPU, is then the resource to add.

**CPU.**

| Work | Runs on | Setting |
| :--- | :--- | :--- |
| Indexing (parse, analyze, Lucene update) | indexer threads, one at a time per shard | `indexer_threads` |
| Shard commits | the commit executor | `commit_threads` |
| Merges, purge, splits | the merge executor | `merge_threads`, `merge_throughput` |
| Builds | the build executor | `build_threads`, `build_share` |
| Graph construction and compaction | their own threads | `vector_build_threads` |
| Searches | the read stage; segments of search-verb requests in parallel | `concurrent_reads`, `search_threads`, `vector_search_threads` |

- Indexing and merging scale with cores until the disk or the page cache becomes the limit.
- **Limit:** one unsorted query runs on one thread per replica.
- **Limit:** the entries of one shard are applied by one or two threads.
- **Limit:** a memtable flush waits for the indexers and for one commit per shard, within `flush_wait_timeout`.

**Scaling up or out.** Up is the answer to ring-wide query latency for queries with fixed costs per node (fewer,
larger nodes mean less fan-out), until memory for keys and replace time limit the density. Out is the answer to
data volume, write throughput and data-bound queries.

## 19. Format versions and upgrades

The index is node-local: its files are never streamed or read by another node. The on-disk format concerns one
node at a time. What crosses nodes (the query grammar, the fingerprint, the search verb and its entries, sketches,
failure reasons, the build record) is versioned separately and gated as section 5.2 says.

**The index has its own Lucene.** A separately built artifact contains Lucene `core`, `analysis-common` and
`backward-codecs` under a versioned package (`org.apache.cassandra.index.json.lucene98`), and the index is
compiled against it, behind the `ShardEngine` interface.

- Package names never change between releases; SAI can move to another Lucene independently, and the index is not
  forced to follow.
- Relocation does not change the files: codec and format names are looked up by their SPI name, not by Java
  package. Verified by experiment: an index written by a relocated 9.8 is opened and written by a plain 9.8, and
  back.
- Packaging rules found by the same experiment: classes under `META-INF/versions/` must be relocated too (as
  built by the default tooling the jar fails on JDK 21); Lucene's system properties are renamed by the
  relocation, so the index sets what it needs through the API; the artifact carries Lucene's LICENSE and NOTICE,
  has its own entry in the dependency scan, and security fixes to it are this project's to apply.
- The index's Lucene is upgraded only for a reason (security, a JDK, a feature the index needs), not with SAI's.
  Lucene 10 needs Java 21, which this fork does not require.

**Version.** `major.minor`, starting at `1.0` at the first release. It covers the journal, the document model,
the Lucene codec and the index's own per-field formats, the analyzer implementations, and the vector stores
(their files and the jvector file format: FusedPQ needs 6, the current is 7, the writers accept the version to
write). The journal records, per table, the **format the node writes**; each generation and each vector store
record theirs.

| Change | What the node does after the operator's command |
| :--- | :--- |
| **Minor**: new optional field, new journal record | nothing. The old release reads what the new one writes while the format written is still the old one |
| **Codec change** (a newer Lucene for the index) | the shard's writer is reopened with the new engine. New segments are written with the new codec beside the old ones, and merges migrate the rest: no rebuild, no second copy. Verified by experiment with a newer Lucene and `backward-codecs` on a 9.8 index |
| **Schema major** (a field changes schema or encoding, an analyzer changes its tokens) | a new generation, a rack at a time (section 9.4) |
| jvector file format | new segments are written in the new format; old ones are rewritten by compaction |

- Only a **transition release** carries two engines: the old one frozen, receiving bug fixes only, and removed one
  release later.
- Lucene refuses an index **created** two majors back, whatever was merged since: the journal records the created
  version of each shard, and a shard is rebuilt in the background before a second Lucene major is adopted.
- The index's own per-field formats keep a reader for their previous version.
- **Analyzers.** A generation records the analyzer version it was built with; its index and its queries use that
  version, and the coordinator's matcher uses the version the format command agreed on while nodes differ.

**The format written never changes by itself.**

1. Upgrade the binaries, one node at a time. Each node opens its files as they are and keeps **writing the format
   recorded in its journal**, with the old engine when the codec differs. Any node can be rolled back.
2. **Point of no return: `nodetool json_index upgrade_format`.** It is refused unless every node of the cluster
   runs a release that supports the target, checked on the cluster's minimum version, which must be known. It
   records the target as the cluster-agreed format (in the same distributed table as the build records); each
   node then switches its journal and acts as the table above says. New indexes and joining nodes use the agreed
   format.
3. `storage_compatibility_mode` plays no part: it separates the 4.x and 5.x lines only, so it is not a point of
   no return for upgrades inside a line. The only rule that uses it is that a JSON index cannot be created before
   5.

- **A node that finds a format it cannot read** (a rollback after step 2, a skipped release) **starts**, with its
  base tables serving and its JSON indexes disabled as by the kill switch, an error in the log and a metric. The
  operator rolls forward, or asks for a rebuild in the format the node writes. A node never refuses to start for
  an index and never rebuilds a dense node silently. The first release already contains this check, and the
  journal header is readable by any release.
- **Supported paths.** A release reads the format of the releases it can be upgraded from; skipping a release is
  possible when both write formats the new one reads, which is the case inside one Lucene major. The format
  command for A→B must have run, and its schema-major builds must be finished, before the upgrade to C.
- **The first JSON index** is itself a point of no return for the release that introduces the feature (section 2).

## 20. Settings

Every limit and budget is configurable.

- **Frozen in the index options** at `CREATE INDEX` (they shape documents or validation; every node must agree):
  changing one is a new index.
- **Node-wide**, in `cassandra.yaml` under `json_index`, visible in the settings virtual table. Those marked
  *override* can be set per table with `nodetool json_index set`, at runtime, persisted in the node's journal.

**Frozen in the index options**

| Setting | Default |
| :--- | :--- |
| `sort_paths`, `dedicated_paths` | none |
| `max_paths` | 200 dedicated paths per shard |
| `max_exact_bytes` | 1024 |
| `sort_key_bytes` | 256 |
| `max_document_bytes`, `max_depth`, `max_properties`, `max_array_length`, `max_path_length`, `max_number_length`, `max_indexed_values`, `max_analyzed_tokens` | section 4.5 |
| vector index: `dimension`, `similarity_function`, `source_model`, `maximum_node_connections`, `construction_beam_width`, `pq_code_bytes` | section 14.2 |

**Node-wide: shards and write path**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `enabled`, `disabled_on_startup` | false, false | sections 2, 8.2 |
| `shard_target_size`, `shard_target_documents` | 64 GiB, 200 million | override; split at 1.5 to 2.5 times the target |
| `shard_relocation_imbalance` | 30% | between data directories |
| `max_shards_per_node` | heap / 256 MB | guardrail |
| `max_indexed_tables`, `max_path_indexes_per_table` | 32, 32 | guardrails |
| `indexer_threads` | max(2, cores / 4), at most 32 | |
| `commit_threads` | data directories × 2 | |
| `queue_space` | 1/16 of the heap, at most 4 GiB | live writes; each shard also bounded in drain time |
| `refresh_queue_space` | 1/128 of the heap | refresh entries |
| `build_queue_space` | 1/32 of the heap | builds, streams, rescans |
| `build_share` | 20% of indexer time | 50% for a shard whose range is not indexed |
| `indexing_buffer_space` | 1/16 of the heap | Lucene indexing buffers of all shards |
| `version_map_space` | 1/64 of the heap | reaching a shard's share forces its refresh |
| `flush_wait_timeout` | 30 s | then the sstable is pending for the shards behind |
| `shard_stall_timeout` | 120 s | no progress at all: the shard is failed |
| `shard_rebuild_max_attempts` | 3 | |
| `max_dirty_keys`, `max_placeholders` | 100,000, 100,000 | per shard; beyond, its range is not indexed |
| `max_unindexed_percent` | 25 | beyond, the node's indexes are not queryable |
| `refresh_interval_ms`, `refresh_min_bytes`, `refresh_max_interval_ms` | 1000, 1 MiB, 5000 | override |
| `refresh_wait_max_requests` | 1024 | parked `"refresh": "wait_for"` requests |
| `index_gc_grace` | 3 hours | override; the live `gc_grace_seconds` when that is lower |
| `truncate_marker_timeout` | 1 hour | |

**Node-wide: merges, builds, purge**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `merge_threads` | max(2, cores / 4), at most 16 | smallest merges first, one slot reserved for them |
| `merge_throughput` | per data directory: 400 MiB/s on NVMe, 100 MiB/s otherwise | runtime; its own limiter |
| `merge_live_share` | 60% | of the rate, guaranteed to merges of live indexing; the rest to builds, splits, rebuilds |
| `max_segment_size` | 5 GiB | |
| `deletes_percent_allowed` | 20 | override; 5 to 50 |
| `build_threads` | max(2, cores / 4), at most 16 | |
| `build_window_bytes` | 2 GiB | data scanned between two commits of a build |
| `generation_build_rack_timeout` | 1 hour | a down node does not hold its rack |
| `purge_interval` | 10 minutes | |
| `purge_merge_threshold_percent` | 10 | |
| `rebuild_marks_index_building` | false | section 10.6 |

**Node-wide: queries**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `max_in_values`, `max_filter_properties` | 100, 64 | coordinator |
| `max_docs_visited` | 10 million | per replica request of a range read |
| `max_rejected_candidates` | 10,000 | per replica request, and relative: at least 10 × the page |
| `count_max_rows` | 1000 | aggregates on the row path |
| `search_attempt_timeout` | a third of the range timeout | |
| `search_max_concurrent` | 2 × `search_threads` | search-verb requests per node |
| `search_threads` | cores / 2, at most 32 | parallel segments of search-verb requests |
| `search_max_docs_visited` | 500 million | per replica request of the search verb |
| `search_max_limit` | 10,000 | largest `LIMIT` (plus `skip`) of a sorted query |
| `search_max_rounds`, `fetch_margin`, `fetch_window`, `fetch_min_time` | 3, 10%, 128, 500 ms | section 10.4 |
| `search_merge_space` | 64 MiB | per coordinator request |
| `search_space` | 1/32 of the heap | all coordinator requests of the node |
| `aggregation_space` | 64 MiB | per replica request, inside 1/32 of the heap node-wide |
| `aggregation_max_buckets` | 65,535 | per request, as OpenSearch |
| `verify_max_rows` | 1,000,000 | |
| `degraded_index_reads` | false | runtime, override |
| `gossip_status_max_bytes` | 48 KiB | section 10.6 |

**Node-wide: vector search** (budgets are allocated only when a vector index exists)

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `vector_max_dimension` | 8,192 | guardrail |
| `vector_store_target_vectors` | 64 million | a store splits beyond it |
| `vector_recent_space` | 1/16 of the heap | recent graphs of all vector indexes |
| `vector_min_freeze_vectors` | 50,000 | |
| `vector_insert_queue` | 100,000 vectors | per store |
| `vector_compaction_space` | 1/8 of the heap | graph compaction by rebuild; a quarter reserved for small tiers |
| `vector_max_segment_vectors` | what `vector_compaction_space` allows; 32 million with jvector's compactor | |
| `vector_pq_training_vectors` | 64,000 | |
| `vector_compaction_dead_percent` | 20 | |
| `vector_build_threads` | cores / 2 | graph insertion and compaction |
| `vector_search_threads` | 4 × cores, at most 256 | sized for I/O |
| `vector_filter_space` | 1/32 of the heap | filter bitmaps, node-wide |
| `vector_max_visits` | 20,000 | graph nodes per segment search |
| `vector_max_limit` | 1,000 | largest `LIMIT` of a vector sort |

**Profiles.** Heap budgets at their limits: about a fifth of the heap without a vector index (queues, indexing
buffers, version maps, search and aggregation space), about 40% with one, beside memtables. Below an 8 GB heap
the fractions are halved and each thread pool has 2 threads; the per-pool maxima above keep a 128-core machine
from starting hundreds of threads.

## 21. Operations

What an operator has to know, in one place; the runbook is written with the first release.

| Topic | Rule |
| :--- | :--- |
| Disk headroom | the largest merge of a shard on each disk; the shards being split; a second copy of the Lucene side on a rack that builds a generation (checked before the build starts; a build that runs out of space pauses) |
| Memory | about 100 bytes of page cache per document for keys and versions; heap as section 6.7; for vectors section 14.2 |
| Alerts | queue delay, refresh lag, writes rejected and downgraded, dirty ranges, pending sstables and their age, failed shards, placeholders, journal write failures, free space |
| An incident caused by the index | `nodetool json_index disable`: the base table keeps serving reads and writes; `enable` afterwards |
| A dead index disk | its shards are rebuilt on the remaining directories or on the replaced disk; the node serves the other ranges meanwhile |
| Restore | sstables and index files of the same snapshot on the same token layout: no rebuild. Anything else: the sstables are pending and their ranges not indexed until built |
| Rolling restart | at most one node of a range at a time, as for the base table; restarting during a generation build is safe: the lease is taken again |
| Upgrade | binaries first; `upgrade_format` when the upgrade is confirmed |
| Rollback | before `upgrade_format`: roll back the binaries. After it: the old release starts with the indexes disabled and rebuilds on request. Before the first release that has the index: drop the JSON indexes first |
| Moving the index | `nodetool json_index relocate` |
