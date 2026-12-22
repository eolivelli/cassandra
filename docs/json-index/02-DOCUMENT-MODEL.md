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

# JSON index design: document model

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds section 4; section numbers are shared by all the documents.

## 4. Lucene document model

One document per partition.

### 4.1 Field names

No user input can produce the name of another field:

- system fields start with `_`;
- every field derived from the JSON is `<type tag>:<escaped path>`. The path uses the Data API escaping: a literal
  `.` in a name is `&.`, a literal `&` is `&&`. An empty member name is an empty segment;
- a path index with an analyzer adds the fields `x:<index id>` and `xp:<index id>` ([section 5.5](03-CQL.md)).

Each field name has one fixed Lucene schema (section 4.6). Lucene rejects a field whose schema changes between
documents, so a path that holds a string in one row and a number in another uses two fields.

### 4.2 System fields

| Field | Use |
| :--- | :--- |
| `_pk` | partition key: lookup, upsert, key retrieval. The term is a type byte followed by the serialized key when it is at most 1024 bytes, else by a 128-bit hash. The binary doc value always holds the full key |
| `_token` | token-range restriction, index sort. Every document, tombstones included, carries exactly one |
| `_ver` | one binary doc value holding the version: timestamp, local deletion time, TTL, purge base, 64-bit value hash. One read per lookup |
| `_ldt` | local deletion time: expiration of a TTL cell, deletion time of a tombstone, else `Long.MAX_VALUE` |
| `_pb` | purge base: `_ldt` for a tombstone, `_ldt - ttl` for an expiring cell, else `Long.MAX_VALUE` ([section 7](04-WRITE-PATH.md)) |
| `_epoch` | epoch of the memtable that produced the document; 0 for a document read from sstables only ([section 6.5](04-WRITE-PATH.md)) |
| `_dead` | Lucene soft-deletes field: tombstone documents ([section 7](04-WRITE-PATH.md)) |
| `_doc` | present on every document that holds valid JSON; the positive side of negations |
| `_recheck` | document that every query must treat as a candidate ([section 6.6](04-WRITE-PATH.md)) |
| `_reindex` | placeholder of a document to re-index from the base row ([section 6.5](04-WRITE-PATH.md)) |
| `_late` | document admitted with an old timestamp over a missing or purgeable version ([section 7](04-WRITE-PATH.md)) |
| `_trunc` | paths whose values were not all indexed (section 4.5) |
| `_exists`, `_null` | paths present, paths holding `null` |
| `_lossy` | paths where a string was indexed by its prefix (section 4.3) |
| `_big` | paths holding an integer of magnitude 2^53 or more (section 4.4) |
| `_any`, `_anyn` | catch-all terms and catch-all numbers (section 4.5) |
| `_id` fields | partition key column, single-column keys only ([section 5.4](03-CQL.md)) |
| `_vord:<index id>`, `_vvh:<index id>` | vector id and vector hash, written with the document ([section 14.2](07-SEARCH.md)) |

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
  Equality on a scalar therefore queries the typed field **or** `c:p` ([section 5.3](03-CQL.md)). A capped string element adds
  both `p` and its positional path to `_lossy`.
- Numbers inside `c:p`, `h:p`, `_any`, sort keys and aggregation keys are written in their **canonical form**
  (section 4.4), so two numbers the matcher calls equal produce the same bytes.
- `h:p` and `n:p` are computed on the **whole** value, even when a limit stops the indexing of its members.
- Strings are compared and indexed as their UTF-8 bytes. A lone surrogate is rejected by `Index.validate`; in a
  document that bypassed validation the matcher compares the same encoded bytes the indexer wrote.
- **Duplicate member names** in one object are rejected by `Index.validate`. In a document that bypassed
  validation the last one wins, in the indexer and in the matcher.
- A single-key object whose key starts with `$` is an extended value when the key is `$date`, `$uuid`,
  `$objectId`, or `$binary` at the path of a vector index ([section 14.2](07-SEARCH.md)); any other `$` key and any member name
  starting with `$` is rejected by `Index.validate`. In a document that bypassed validation such a member is
  indexed and matched as an ordinary member name.
- The top-level fields `$vector`, `$vectorize` and `$lexical` are reserved: they are not flattened and are only
  indexed by a path index, except for their `_exists` term. The same holds for any path that has a vector index.
- A top-level `_id` in the JSON is not indexed: `_id` always means the partition key ([section 5.4](03-CQL.md)).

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

- **sort paths** ([section 5.1](03-CQL.md)) and the paths listed in `dedicated_paths` are always dedicated; both are fixed at
  creation and changed only with a new generation ([section 9.4](05-BUILDS-LIFECYCLE.md));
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
segment at every page ([section 10.3](06-READ-PATH.md)). Their size is about 25 bytes plus the value per indexed value.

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
| `o:p` | sort paths only: the **sort key** ([section 10.4](06-READ-PATH.md)) as a keyword term **and** a sorted doc value. Every document with `_doc` has one, a "missing" key included |
| `an:p`, `at:p`, `as:p` | sort paths only: aggregation values ([section 11](06-READ-PATH.md)): sorted-numeric for numbers, sorted-numeric for dates, sorted-set for strings and booleans with a type byte, capped at `max_exact_bytes` |
| `_id` typed fields | as `d`, `l`, `s`, `b`, `t` above, and `o:_id`, for the key types of [section 5.4](03-CQL.md) |
| `x:<idx>` | analyzed text of a path index: frequencies and norms; positions always (the position gap of [section 5.5](03-CQL.md) needs them) |
| `xp:<idx>` | pattern indexes only: the same tokens prefixed with the declared path or pattern; no norms |

- **Every dedicated field a filter can verify has doc values**, so a range or a large `$in` is verified per
  candidate (`IndexOrDocValuesQuery`) instead of building a set over the whole segment. Disk is not a concern.
- No stored fields (Lucene still writes their empty files). One similarity, BM25. The boolean clause limit is set
  explicitly ([section 5.3](03-CQL.md)).
- **No compound files.** Lucene's compound format swallows every file of a segment, per-field formats included,
  so the key and version files could not stay separate. Small segments are instead bounded by the refresh policy
  ([section 6.4](04-WRITE-PATH.md)) and merged first. Per-field formats give `_pk` and the version doc values their own files: they
  are what must stay in memory ([section 18.3](08-SCALABILITY.md)).
- **Bloom filter**: 2 bytes per key, about 0.05% false positives: with 50 segments about 2% of the lookups of an
  absent key do one useless seek. A merge rebuilds the filter from the merged terms. The custom formats are
  registered by SPI under the index's own names and are part of the format version ([section 19](09-OPERATIONS.md)).
