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

# JSON index design: cQL surface and Data API coverage

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 5, 15; section numbers are shared by all the documents.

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
- A path index binds an analyzer to paths (section 5.5), makes a path sortable, or is a vector index ([section 14](07-SEARCH.md)).
- **Cost of changing it later.** Adding or dropping an analyzer or a sort path builds a new generation on every
  node, a rack at a time ([section 9.4](05-BUILDS-LIFECYCLE.md)): days on a large cluster, and a second copy of the index on the rack that
  is building. Declare sort paths and dedicated paths at creation. A vector index does not need a new generation.
- `JsonIndex` is an alias registered next to `sai` in `IndexMetadata`, with its own entry in `IndexGuardrails`:
  `max_path_indexes_per_table` (default 32) and the size of the gossiped index status ([section 10.6](06-READ-PATH.md)).
- **Options frozen in the schema** are those that shape documents or validation, because every node and every
  coordinator must agree on them: `sort_paths`, `dedicated_paths`, `max_paths`, `max_exact_bytes`,
  `sort_key_bytes` and the validation limits of [section 4.5](02-DOCUMENT-MODEL.md). Their defaults are written into the options by
  `CreateIndexStatement` (a change, [section 13](10-PROJECT.md)). There is no `ALTER INDEX`: changing one of them is a new index.
  Every other setting is node-wide with a per-table override that changes at runtime ([section 20](09-OPERATIONS.md)).
- Two `CREATE INDEX` statements racing on two coordinators can both pass a check that depends on the other
  (same path, two analyzers). Every node resolves the conflict the same way: the index with the lowest id wins;
  the other is never built, reports `BUILD_FAILED`, and its reason is in the virtual table of every node. It stays
  failed if the winner is dropped later: the operator drops and recreates it.
- `CREATE INDEX` returns when the schema has propagated, before anything is built. A virtual table shows, per
  index and node, state, generation, format, progress, estimated end and reason, and per index a summary: "usable
  at `LOCAL_QUORUM` in datacenter X" ([section 8.2](04-WRITE-PATH.md)).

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
| `after` | search-after cursor of a sorted query ([section 10.4](06-READ-PATH.md)) |
| `skip` | only with `sort` on paths |
| `refresh` | `"wait_for"` ([section 6.4](04-WRITE-PATH.md)) |
| `aggs`, `verify` | [section 11](06-READ-PATH.md) |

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
`RequestFailureReason` code (a change, [section 13](10-PROJECT.md); older peers decode an unknown code as `UNKNOWN`).

Combination with the rest of the statement:

| CQL | Behaviour |
| :--- | :--- |
| full partition key `=` / `IN` | point read: no Lucene ([section 10.2](06-READ-PATH.md)) |
| part of a composite partition key | rejected with `expr`: restrict the whole key or none |
| `token()` range | intersected with `_token` |
| `LIMIT` | page or top-K size; required with `sort`, at most `search_max_limit` |
| page size with `sort` | ignored: all `LIMIT` rows return in one page, which is what the memory bounds of [section 10.4](06-READ-PATH.md) cover |
| `PER PARTITION LIMIT` | no effect |
| `SELECT DISTINCT` | rejected with `expr` |
| other-column predicates with `ALLOW FILTERING` | post-filter; rejected with `sort` |
| `expr` under a CQL `OR`, CQL `ORDER BY` with `expr` | rejected |
| `SELECT count(*)` and every other aggregate, `GROUP BY`, user-defined aggregates | computed on the row path over at most `count_max_rows` (default 1000) matching rows: the read asks for one more, and the query fails beyond it, pointing to `json_index_count` ([section 11](06-READ-PATH.md)). Rejected with `sort`. Point reads are not bounded |
| `json_index_count(doc)`, `json_index_aggs(doc)` | [section 11](06-READ-PATH.md) |
| any projection | allowed: the expression adds the JSON column to the columns the replicas read |

**Permissions.** `expr` and the two functions need `SELECT` on the table (and `EXECUTE` on the functions). The
column cannot be masked ([section 2](01-ARCHITECTURE.md)), so a filter or an aggregation cannot probe masked data. Audit logs contain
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
| `$gt`, `$gte`, `$lt`, `$lte` | number, string, date, boolean | range on the typed field at the exact path (numbers: [section 4.4](02-DOCUMENT-MODEL.md); strings by their capped prefix, inclusive; false before true) |
| `$exists: true` | | `_exists:p`; a `null` value exists |
| `$size: n` | | `n:p = n`; a non-array never matches |
| `$match` | string | section 5.5 |

A positive operator never matches a missing path. The candidates of `_trunc` ([section 4.5](02-DOCUMENT-MODEL.md)) and `_recheck` are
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

A negation subtracts only an **exact** match: the exact form of [section 4.4](02-DOCUMENT-MODEL.md) for numbers, and never a document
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
  - The keys are read as **one group, in parallel**, in windows of `fetch_window` keys ([section 10.4](06-READ-PATH.md)), also when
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
  indexed for equality; ranges and sort on `_id` treat them as [section 4](02-DOCUMENT-MODEL.md).4 and `_lossy` do.
- Composite key: `_id` is not accepted in the expression; the key columns are restricted in CQL.

| CQL type of the key | JSON literal | Range and sort |
| :--- | :--- | :--- |
| `text`, `ascii`, `varchar` | string | by UTF-8 bytes |
| `tinyint` .. `bigint`, `float`, `double` | number | numeric |
| `varint`, `decimal` | number | as numbers of [section 4.4](02-DOCUMENT-MODEL.md) |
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
  ([section 4.5](02-DOCUMENT-MODEL.md)).

**Rules.** Two path indexes with an analyzer may not cover the same path. `sortable` needs a single path without
`*`. A BM25 sort is possible on the single path of an index, or on the whole `path` option as declared.

**Analyzer version.** Tokenizers and stemmers can change with the Lucene version, so the analyzer implementation
is part of a generation ([section 19](09-OPERATIONS.md)): the index and the queries of a generation use the same one, and the
coordinator's matcher uses the version the cluster agreed on.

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
| sort on several paths, `skip`, limit, `findOne` with sort | [section 10](06-READ-PATH.md).4, on declared sort paths |
| `countDocuments` with `upperBound` | `SELECT count(*)`, bounded by `count_max_rows`; the failure past the bound plays the role of `moreData` |
| `estimatedDocumentCount` | table estimates, or `json_index_count` without a filter |
| `$lexical`, `$match`, `$vector` with `$binary`, hybrid | [section 14](07-SEARCH.md) |
| `includeSimilarity`, `includeScores`, `includeSortVector` | the coordinator has the similarity and the score of each returned row; exposing them as a selectable function is part of phase 6 |
| document limits | the same definitions and defaults ([section 4.5](02-DOCUMENT-MODEL.md)), rejected at validation |
| projection, update operators, `findOneAnd*`, `$vectorize` | not index features: coordinator or client |

Differences from the Data API:

- writes are visible to index queries after the indexing and refresh delay, except point reads and `_id`
  equality; `"refresh": "wait_for"` covers unsorted filters ([section 6.4](04-WRITE-PATH.md));
- sorted queries, counts and vector search find rows through one replica per range ([section 3.2](01-ARCHITECTURE.md));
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
