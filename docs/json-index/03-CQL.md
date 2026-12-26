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

# JSON index design: CQL surface and Data API coverage

Part of the JSON index design (draft 12): start with the [overview](DESIGN.md), which maps every section to its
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

CREATE CUSTOM INDEX doc_vector_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': '$vector', 'dimension': '1536', 'similarity_function': 'cosine' };
```

- The first index (no `path`) is the **document index**; it must exist before a path index and is dropped last.
- **Sort paths** are the only paths a query may sort or aggregate on, with `_id` for the key types of section 5.4
  (sort only). They are declared in `sort_paths`, or added later by a path index with `sortable`. The coordinator
  rejects a sort on any other path. A path is declared sortable once: a second declaration is rejected.
- A path index binds an analyzer to paths (section 5.5), makes one path sortable, speeds up patterns on its paths
  (`wildcard`, section 5.6), or is a vector index ([section 14](07-SEARCH.md)). One index does one of the four.
- **Vector index options**: `dimension`, which makes the index a vector index; `similarity_function`, `source_model`,
  `maximum_node_connections`, `construction_beam_width`; `pq_code_bytes`; `traversal_codes`, `memory` or `disk`.
  [Section 14.2](07-SEARCH.md) defines them, and the client warnings of its `CREATE INDEX`: racks different from the
  replication factor, `dot_product` for vectors that are not unit length.
- **Which release accepts what.** The first release accepts the document index without `sort_paths`. A `path` (analyzer,
  `sortable`, `wildcard`, vector options) and `sort_paths` are rejected with an `InvalidRequestException` that names the
  feature. Each feature is enabled when the minimum version of the cluster is a release that ships it; an unknown
  minimum is a rejection. Every HCD 2 build gossips the same release, so this check refuses older releases but cannot
  tell an HCD 2 build without the index from one with it: `json_index.allow_create` stays false until every node runs a
  release with the index, and a node without it is recovered as [section 21](09-OPERATIONS.md) says (K160). A table
  indexed with the first release gets sort paths later through path indexes with `sortable`. A path index already in the
  schema whose feature the release does not have (a node rolled back from a later release) is registered as not
  queryable, with a log line; it never fails the table. When it has `dimension`, its path stays a vector path for
  validation and for the walk ([section 14.2](07-SEARCH.md)).
- **Table restrictions** are in [section 2](01-ARCHITECTURE.md). Among them: a table with materialized views or a masked
  JSON column is rejected, and so are a view or a mask added while a JSON index exists.
- **Cost of changing it later.** Adding an analyzer, a sort path or a wildcard index builds a new generation in groups
  of nodes, a rack at a time in the recommended deployment ([section 9.4](05-BUILDS-LIFECYCLE.md)): days on a large
  cluster, and a second copy of the index on the nodes that are building. **Dropping** a path index takes effect at once
  and needs no build; its disk space returns at the next build. The `sort_paths` of the document index cannot be dropped
  one by one. Declare sort paths and dedicated paths at creation. A vector index does not need a new generation.
- `JsonIndex` is an alias registered next to `sai` in `IndexMetadata`. Its entry in `IndexGuardrails` has no threshold:
  the index class checks its own limits on the coordinator of the statement ([section 13](10-PROJECT.md), C1 and C2):
  `max_indexed_tables` (default 32, fewer on small heaps, [section 20](09-OPERATIONS.md)), `max_path_indexes_per_table`
  (default 32) and the size of the gossiped index status ([section 10.6](06-READ-PATH.md)).
- **Size of the definitions**: the definitions of the JSON indexes of a table, each index's name, nonce and options with
  the lengths that the journal writes before them, are at most **256 KiB** together; `CREATE INDEX` refuses an index
  that would pass it. The journal writes all of them in one record of at most 1 MiB ([section 9.3](05-BUILDS-LIFECYCLE.md)),
  which with its other fields stays under 300 KiB whatever `max_path_indexes_per_table` allows, more than three times
  below its limit.
- **Options frozen in the schema** are those that shape documents or validation, because every node and every
  coordinator must agree on them. [Section 20](09-OPERATIONS.md) lists them, path index and vector options included.
  `CreateIndexStatement` writes their defaults and the creation nonce, under the key `nonce`
  ([section 9.3](05-BUILDS-LIFECYCLE.md)), into the options (a change, [section 13](10-PROJECT.md)). There is no
  `ALTER INDEX`: changing one of them is a new index.
  The other settings are node-wide; those marked "override" there can also be set per table.
- **The default of a frozen option never changes in a later release, and its range never narrows.** An equal existing
  index is found by comparing complete options, so `CREATE CUSTOM INDEX IF NOT EXISTS` without a name, which an
  application may run at every start, stays a no-op after an upgrade.
  An option that a later release adds is absent from the indexes created before it, and reads as its default there,
  also in the comparison.
- **An equal existing index is searched before the statement rules and the limits of the index class**, so none of them
  refuses such a statement. `secondary_indexes_enabled`, the thresholds of `IndexGuardrails`, which this class does not
  have, and the ranges of the options are checked before the search.
- **Ranges**, checked at `CREATE INDEX` with those of [section 4.5](02-DOCUMENT-MODEL.md): `max_paths` 0 – 1,000,
  `max_exact_bytes` 64 – 8,192, `sort_key_bytes` 16 – 1,024. An unknown option or a malformed value is an error.
- Two `CREATE INDEX` statements racing on two coordinators can both pass a check that depends on the other (same path,
  two analyzers or two wildcard indexes). Every node resolves the conflict the same way: the index with the lowest id
  wins; the other is never built, reports `BUILD_FAILED`, and its reason is in `system_views.json_index_status` of every
  node. It stays failed if the winner is dropped later: the operator drops and recreates it. Two document indexes: the
  lowest id wins too, and the loser owns no directory and handles no write, but it is built when the winner is dropped
  ([section 2](01-ARCHITECTURE.md)). Two statements with the same index **name** leave one index: the options of the
  later statement win as a whole, nonce included, on every node ([section 9.3](05-BUILDS-LIFECYCLE.md)).
  A sort path and a vector index accepted at once on the same path follow the rule of the lowest id too, and the builder
  of documents and `Index.validate` also ignore the losing index: its path is not a sort path, or not a vector path. A
  losing vector index does not count for the vector paths when the winner is dropped either, until it is created again.
- `CREATE INDEX` returns when the schema has propagated, before anything is built. `system_views.json_index_status`
  shows, per index and node, state, generation, format, progress, estimated end and reason, and per index a summary:
  "usable at `LOCAL_QUORUM` in datacenter X" ([section 8.2](04-WRITE-PATH.md)).
- `CREATE INDEX` of a path index that needs a generation gives a client warning when the cluster has several
  datacenters and `system_distributed` does not use `NetworkTopologyStrategy` ([section 9.4](05-BUILDS-LIFECYCLE.md)).

**Path lists** (`sort_paths`, `dedicated_paths`, `path`):

- entries are separated by commas; spaces around an entry are dropped; an empty entry is an error;
- an entry is a path in the escaped form of section 5.2, with three more escapes, valid only in options: `&,` a
  comma, `&*` a literal `*`, `& ` (ampersand, space) a space at the start or the end of a name;
- a segment `*` is allowed only in the `path` of an index with an analyzer (section 5.5); a `*` inside a longer
  segment must be written `&*`, unescaped it is an error;
- `sort_paths` and `dedicated_paths` accept no all-digit segment, no `_id`, and no segment starting with `$`; `path`
  accepts `$lexical` (analyzer) and `$vector` (vector index) besides. The `path` of a wildcard index follows the rule of
  `dedicated_paths`;
- lists are compared as **sets** of normalized entries: order and spaces do not matter. A duplicate is an error, and
  so is a path that is both in `sort_paths` and in `dedicated_paths`: a sort path is already dedicated. A path of
  `dedicated_paths` can become a sort path later, through a path index with `sortable`;
- a path cannot be both a sort path and the path of a vector index: the statement that would make it so is rejected,
  whichever of the two comes first;
- an entry longer than `max_path_length`, or with more segments than `max_depth`
  ([section 4.5](02-DOCUMENT-MODEL.md)), is an error: no accepted document has a value there. A `*` counts as one
  segment and, like an array position, no character;
- a table has at most **64 sort paths**, those added by path indexes included: a constant. `dedicated_paths` has at
  most **256 entries** by default; the system property `cassandra.json_index.max_dedicated_paths` changes this ceiling,
  which counts the paths of the wildcard indexes too (section 5.6). Only the coordinator of `CREATE INDEX` reads it: an
  index never meets it again, so the value of one node cannot refuse a later statement or the schema of another. Both
  bound the Lucene fields that `max_paths` does not count. `max_paths` is another limit: the undeclared paths that
  become dedicated in each shard, an option of the index.

### 5.2 Queries

One custom expression, of type `text`. Binding the whole JSON (`expr(doc_idx, ?)`) is the recommended form. The
index named is always the document index; naming a path index, or two `expr` clauses, is an error.

```sql
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"address.city": "Rome", "age": {"$gte": 21}},
                                         "sort": {"age": -1, "name": 1}}') LIMIT 20;
```

- A `?` inside the JSON literal is text, not a bind marker.
- A null, unset or empty value is an `InvalidRequestException`.
- The JSON is read by the parser of [section 4.3](02-DOCUMENT-MODEL.md). A duplicate key anywhere in it is an error, and
  so is a lone surrogate, in a name or in a string: replaced by U+FFFD, as in a document that bypassed validation, it
  would match rows that hold that character.
- The value sent to the replicas, fingerprint included, must fit **65,535 bytes**, the internode encoding of a custom
  expression. The coordinator checks the final bytes, since the serializer checks them only with an assertion. About
  65,000 are usable, cursor and query vector included.

**What is sent to the replicas** is the client's text with a prefix, the fingerprint of
[section 10.1](06-READ-PATH.md):

```
1:<nonce>[:<nonce> ...]<the client's text, unchanged>
```

- `1` is the version of this layout. Each nonce is 32 lower-case hexadecimal digits after a colon: first that of the
  document index, always present, then those of the path indexes the expression uses, in ascending order, each once. The
  text starts at the first character after a nonce that is not a colon: an expression starts with `{` or white space.
- Example: nonce `00112233445566778899aabbccddeeff` and the text `{}` give `1:00112233445566778899aabbccddeeff{}`, 36
  bytes.
- **The two forms have two entry points and are never guessed** ([section 13](10-PROJECT.md), row C19).
  `Index.customExpressionFor` takes the value of a CQL statement, which is plain JSON, so one that starts with a
  prefix is an error and a client cannot supply a fingerprint. `Index.customExpressionForReplica` takes the value read
  from an internode message, the search verb included, which must have the prefix; without it, or with another
  version, the replica fails the read with `INDEX_NOT_AVAILABLE`.
- For a point read the replica compares the nonces with its schema only, since it does not use the index.

**Top-level keys.** An unknown key is an error, and so is a key used with a query it does not apply to:

| Key | Type | Valid with | Meaning | Phase |
| :--- | :--- | :--- | :--- | :--- |
| `v` | integer | all | grammar version: 1, the default | 1 |
| `filter` | object | all | the filter below. Absent or `{}`: every valid document | 1 |
| `refresh` | `"wait_for"` | all | [section 6.4](04-WRITE-PATH.md) | 1 |
| `strict` | boolean, default false | all | fail with `INDEX_RANGE_INCOMPLETE` instead of using a range that is not completely indexed ([section 10.6](06-READ-PATH.md)) | 1 |
| `degraded` | boolean, default false | unsorted filters | [section 10.5](06-READ-PATH.md); an error together with `"strict": true` | 2 |
| `sort` | object or array | rows | below | 4 |
| `after` | array | `sort` on paths | cursor ([section 10.4](06-READ-PATH.md)); not with `skip` | 4 |
| `skip` | integer | `sort` on paths | [section 10.4](06-READ-PATH.md) | 4 |
| `route` | string | `sort` on paths | `"new"`, or a value returned before ([section 10.4](06-READ-PATH.md)) | 4 |
| `rerank_factor` | number, 0.5 to 10 | vector sort | multiplies the candidates that are scored exactly ([section 14.2](07-SEARCH.md)) | 6 |
| `aggs`, `verify` | object, boolean | `json_index_aggs` | [section 11](06-READ-PATH.md) | 5 |

`consistency` is reserved for a later version and is an error today.

Whether a key applies is decided without looking at `_id`, because a bound value may turn the query into a **point
read** (section 5.4) only at execution. The keys that steer the use of the index (`refresh`, `strict`, `degraded`,
`route`, `rerank_factor`, `verify`) are then checked and have no effect; the others have their usual meaning.

**Grammar of a filter:**

```
filter      = "{" [ condition { "," condition } ] "}"          all the conditions hold
condition   = ( "$and" | "$or" ) ":" "[" [ filter { "," filter } ] "]"
            | "$not" ":" filter
            | path ":" operand
operand     = literal                                          implicit $eq
            | "{" operator { "," operator } "}"                all the operators hold
            | "{" "$match" ":" string "}"                      alone in its operand
operator    = ( "$eq" | "$ne" ) ":" literal
            | ( "$gt" | "$gte" | "$lt" | "$lte" ) ":" ordered
            | ( "$in" | "$nin" ) ":" "[" [ literal { "," literal } ] "]"
            | "$all" ":" "[" literal { "," literal } "]"
            | "$exists" ":" boolean
            | "$size" ":" integer
            | "$wildcard" ":" string                           a pattern, section 5.6
ordered     = number | string | boolean | extended
literal     = null | ordered | array | object
extended    = { "$date": n } | { "$uuid": "s" } | { "$objectId": "s" }
```

Everything else is an error, with the JSON path that failed. In particular there is no `$nor`, `$elemMatch`, `$regex`
and no phrase operator; patterns are `$wildcard` (section 5.6), in the first release. `$match` is
phase 3, `json_index_count` phase 4, `json_index_aggs` phase 5; an earlier release
rejects them with an error that names the feature, as it does the keys of later phases.

- **An object as operand** is decided in this order:
  1. empty: equality with the empty object;
  2. one member, named like an extended value: the extended value; an invalid content is an error;
  3. a member name starts with `$`: every name must be an operator, otherwise an error (`{"$gte ": 5}`,
     `{"$gt": 1, "x": 2}`), and `$match` must be the only one;
  4. otherwise a sub-document: equality with the whole object.
- **Inside a literal** a member name starting with `$` is legal only in an extended value. An operator object is not
  a literal: `{"a": {"$in": [{"$gt": 1}]}}` is an error. `$binary` is not a filter literal.
- **`$not`** exists at the logical level only and takes one filter: `{"$not": {"a": 1, "b": 2}}` negates the
  conjunction, `{"a": {"$not": ..}}` is an error, `{"$not": {}}` matches nothing.
- **Integers** (`$size`, `skip`, `v`) are numbers whose canonical value ([section 4.4](02-DOCUMENT-MODEL.md)) is a
  `long` of 0 or more: `2.0` and `1e1` are accepted. A `v` other than 1 is an error that names the versions known.
- A number that is unrepresentable ([section 4.4](02-DOCUMENT-MODEL.md)) is an error, except in `after`, where a
  stored one can come back. The special objects of `after` (`$missing`, `$type`, `$number`, `$hash`) are in
  [section 10.4](06-READ-PATH.md) and exist nowhere else.
- **Empty lists**: `$in: []` and `$or: []` match nothing; `$nin: []`, `$and: []` and `{}` match every valid document;
  `$all: []` is an error, as in the Data API.
- **The parser works in this order**, on the coordinator and on the replicas:
  1. the whole text is parsed and every part is checked, also a part that step 3 removes: duplicate keys first, then
     `v`, then the other keys. Two checks are made by the coordinator only. The limits below are node-wide settings: a
     replica applies their maxima. The paths of vector indexes depend on the schema, which can differ for a moment: on a
     replica such a path is an ordinary one, whose documents are candidates by their "cut at" term ([section
     4.5](02-DOCUMENT-MODEL.md)), and the matcher decides;
  2. `$not` is pushed down to the operators (below);
  3. constants are **simplified away**: `{}`, the empty lists above, and `$exists` on `_id`, which every row has. A
     condition that matches every valid document is dropped from a conjunction and makes a disjunction match every
     valid document; one that matches nothing is dropped from a disjunction and makes a conjunction match nothing. A
     conjunction or disjunction of one filter is that filter; groups of the same kind are not merged. What is left is a
     filter without constants, or one constant. Beside it the parser gives every condition on `_id`, those removed
     included, because their literals are checked against the key type (section 5.4);
  4. the `_id` clauses that give a point read are taken from the result (section 5.4).

**Paths** in a filter, a sort and the options are in the Data API's escaped form (the key of a `$match` is a path list,
section 5.5, so the parser reads a key after its operand): segments separated by `.`; `&.` is a
literal `.`, `&&` a literal `&`; any other character after `&`, or none, is an error. `a.` and `.a` have an empty
segment. The path `""` is an error. A segment that starts with `$` is an error, except these top-level fields:

| Path | Accepted |
| :--- | :--- |
| `$vector`, `$vectorize`, and the path of an existing vector index | `$exists` |
| `$lexical` | `$exists`; `$match` with a path index on it |
| any path below one of them | nothing |
| `_id` | section 5.4; nothing below it |

**Limits**, checked by the coordinator:

| Limit | Default | Counts |
| :--- | :--- | :--- |
| `max_in_values` | 100, at most 1,000 | values of one `$in`, `$nin` or `$all` |
| `max_filter_properties` | 64, at most 100 | operators in the filter as written, each implicit `$eq` included |
| `max_filter_objects` | 256, at most 1,000 | filter objects as written, empty ones included: the value of `filter`, each member of an `$and` or `$or`, the operand of each `$not` |
| `max_filter_depth` | 16 | nested `$and`, `$or`, `$not`, as written; one directly in `filter` has depth 1 |
| `max_wildcard_bytes`, `max_filter_wildcards` | 256, at most 1,000; 4, at most 16 | bytes of one pattern; `$wildcard` operators in the filter (section 5.6) |

A replica applies the largest values that the settings allow, as constants: 1,000 values in a list, 100 operators, 16
of them `$wildcard`, patterns of 1,000 bytes and 1,000 filter objects, which also bound the depth as written to 1,000. A
parsed filter has therefore at most 100 conditions on any node and, since a group has at least two members, at most 99
levels of groups: code that goes through it can be recursive.

**Sort.** `{"age": -1, "name": 1}`, or `[{"age": -1}, {"name": 1}]` for clients that do not keep the order of members.
Each object of the array has one member.

| Value of the key | Sort |
| :--- | :--- |
| `1` or `-1` | by a sort path, in the order listed; a path appears once |
| string | BM25 on a path with an analyzer (section 5.5); an error on any other path |
| array of numbers, or `{"$binary": "<base64 of big-endian float32>"}` | vector search on the path of a vector index |

The query vector follows the rules of a stored vector ([section 14.2](07-SEARCH.md)): exact length, finite components of
at most 1E17 in absolute value and, with `cosine`, not effectively zero (a component above 1E-6 in absolute value).

A BM25 or vector key must be the only key. `{}` and `[]` mean no sort. Anything else is an error.

**`$not` is not a logical complement.** As in the Data API it is pushed down to each operator: `$eq`↔`$ne`,
`$in`↔`$nin`, `$gt`→`$lte`, `$gte`→`$lt`, `$lt`→`$gte`, `$lte`→`$gt`, `$and`↔`$or`; `$exists`, `$size` and `$wildcard`
become their negation, and `$all` becomes "lacks at least one of the values". So `{"$not": {"a": {"$gt": 5}}}` does not
match a row without `a`. A `$match` that is negated once every `$not` is pushed down is an error; under two `$not` it is
accepted.

A row whose document is null, invalid or deleted matches **nothing**, negations included.

**Errors** are `InvalidRequestException`s raised on the coordinator. On a replica the expression is parsed when it is
executed, never while the message is deserialized, so a replica that cannot evaluate it answers with a failure
instead of dropping the message; an index the replica does not know fails with `INDEX_NOT_AVAILABLE`, and so does an
expression that the replica cannot parse although its coordinator could: another replica may. The index has
three `RequestFailureReason` codes of its own: `INDEX_OVERLOADED`, `INDEX_RESULT_TOO_LARGE`,
`INDEX_RANGE_INCOMPLETE` (a change, [section 13](10-PROJECT.md); older peers decode an unknown code as `UNKNOWN`).

**Version gates.** DDL is gated on the minimum version of the cluster; an unknown minimum is a rejection. A query is
gated by the release versions of **the replicas it contacts**, which gossip always has for a live node: a gate on the
cluster minimum would reject queries for a minute after every coordinator restart. The check is part of replica
planning (`Index.QueryPlan.filterReplicas(keyspace, consistencyLevel, range, endpoints)`,
[section 13](10-PROJECT.md)): a replica whose release lacks the index counts as down and is never put back, also when
too few are left for the level. The search verb is never sent to a node that does not know it.

**Combination with the rest of the statement:**

| CQL | Behaviour |
| :--- | :--- |
| full partition key `=` / `IN` | point read: no Lucene ([section 10.2](06-READ-PATH.md)) |
| part of a composite partition key | rejected with `expr`: restrict the whole key or none |
| `token()` range | intersected with `_token` |
| restrictions on columns outside the primary key, with `ALLOW FILTERING` | accepted at `ONE` and `LOCAL_ONE`, as a filter after the matcher. **Rejected at every other level**, point reads included, and with `sort` |
| `LIMIT` | page or top-K size; required with `sort`, where `LIMIT + skip` is at most `search_max_limit` |
| page size with `sort` | ignored: all `LIMIT` rows return in one page, which is what the memory bounds of [section 10.4](06-READ-PATH.md) cover |
| `PER PARTITION LIMIT` | no effect |
| `SELECT DISTINCT` | rejected with `expr` |
| `expr` under a CQL `OR`, at any depth and at every consistency level; CQL `ORDER BY` with `expr` | rejected: the index would select the rows of one branch only. `$or` in the filter is the way to write it |
| `SELECT count(*)` and every other aggregate, `GROUP BY`, user-defined aggregates | computed on the row path over at most `count_max_rows` (default 1000) matching rows, in the whole statement; for a paged `GROUP BY` without `OFFSET`, on each client page, so smaller pages get past the bound. The read asks for one more, and the query fails beyond it; once `json_index_count` exists ([section 11](06-READ-PATH.md)) the message points to it for a plain count, which it can replace, not for a `GROUP BY`. Rejected with `sort`. Point reads, the reads of the keys of `_id` included, are not bounded |
| `json_index_count(doc)`, `json_index_aggs(doc)` | [section 11](06-READ-PATH.md) |
| `json_index_similarity(doc)`, `json_index_score(doc)` | a `float` per row, beside any other selected column: the similarity of a vector sort, the score of a BM25 sort ([section 14](07-SEARCH.md)). An error with any other query, and on any column but the indexed one. Phase 6 |
| any projection | allowed: the expression adds the JSON column to the columns the replicas read |

**Why other columns are rejected above `ONE`.** The JSON that matches may be on replica A only and `other = 1` on
replica B only. The merged row matches, but A drops it for the other column, and B's index does not select the key:
the row would be missing without a sign. The replicas cannot disagree on the primary key of a row, so clustering columns
can be restricted at every level. The level is known at execution, so the check runs there.

**Permissions.** `expr` and the `json_index_*` functions need `SELECT` on the table (and `EXECUTE` on the functions).
The column cannot be masked ([section 2](01-ARCHITECTURE.md)), so a filter or an aggregation cannot probe masked data.
The audit log contains the expression, cut at `logged_expression_max_bytes` (default 1,024) where it is a string
literal of a statement that parsed and was valid; else it is logged whole. The slow query log prints only the name of
the index.

The guardrail that disables index queries not restricted to a partition disables `expr` range queries too. It is
evaluated at execution, because `_id` in a bound expression can make the statement a point read.

Native syntax (`doc['address.city'] = 'Rome'`) is a later phase: it touches `Cql.g`.

### 5.3 Operators and fields

For each filter the index gives **candidates**, and the matcher decides on the row. Two rules:

- the candidates contain every document that the matcher accepts;
- a document in `_trunc` or `_recheck` may be a false candidate; for the others the table says when there are any.

**Building blocks.** Each is one Lucene query. On a "both" path ([section 4.5](02-DOCUMENT-MODEL.md)) it is the OR of
the dedicated and the catch-all form; `TV` and `PT` are defined in [section 4.7](02-DOCUMENT-MODEL.md).

| Block | Documents whose | Dedicated path | Catch-all path |
| :--- | :--- | :--- | :--- |
| `V(p, v)`, null | value at `p` is `null` | term `PT(p)` in `_null` | the same |
| `V(p, v)`, string | value at `p` is `v` | `KeywordField.newExactQuery(s:p, cap(v))` | term of kind "value", `TV(v)`, in `_any` |
| `V(p, v)`, number | the same | point query on `d:p` or `l:p`, by the table of [section 4.4](02-DOCUMENT-MODEL.md) | the same `_any` term |
| `V(p, v)`, boolean | the same | term in `b:p` | the same |
| `V(p, v)`, date | the same | point query on `t:p` | the same |
| `V(p, v)`, array, object | the same, whole value | term `TV(v)` in `h:p` | the same |
| `E(p, v)` | array at `p` has the element `v`, of any type | term `TV(v)` in `c:p` | term of kind "element" in `_any` |
| `N(p, n)` | array at `p` has `n` elements | point query on `n:p` | term of kind "length" in `_any` |
| `X(p)` | path `p` exists | term `PT(p)` in `_exists` | the same |
| `R(p, op, v)`, number | value at `p` is a number in the range | range on `d:p`, by the table of [section 4.4](02-DOCUMENT-MODEL.md) | one interval of `_anyn`, the same bounds |
| `R(p, op, v)`, date | the same, a date | range on `t:p` | one interval of `_anyn` |
| `R(p, op, v)`, string | the same, a string | term range on `s:p` | term range on `_any` between the ends of (path, "value", tag `50`) |
| `R(p, op, v)`, boolean | the same, a boolean; false before true | the set of the at most two terms inside it, in `b:p` | the set of the at most two terms inside it, of kind "value", in `_any` |
| `RE(p, range)`, string | array at `p` has a string element in the range | term range on `c:p`, between `50 ‖` the bounds | term range on `_any` between `50 ‖` the bounds after (path, "element") |
| `Cut(p)`, `Cut⁺(p)`, `CutX(n)` | content is incomplete | one set query on `_trunc` ([section 4.5](02-DOCUMENT-MODEL.md)) | the same |
| `U` | JSON is valid, or was too long to be parsed | term in `_doc` | the same |

- **Types do not mix**: `V` and `R` match only values of the operand's type. A path that holds a string in one row and
  a number in another needs nothing special. An unrepresentable number is in no block but `X`. A `$uuid` or an
  `$objectId`, in a document or as an operand, is a string for both: it equals the string of its text in lower case and
  is ordered as that string.
- **Capped strings.** A literal **shorter** than `max_exact_bytes` equals a term only when the whole strings are equal,
  so `V`, `E` and exclusive range bounds are exact. A longer or equal literal is replaced by its prefix: `V` and `E`
  then give false candidates, and a range bound becomes inclusive.
- **Catch-all numbers and dates in ranges.** `_anyn` names the path by 63 bits of its hash, so a range on a catch-all
  path can have false candidates: the numbers or dates of another path whose hash starts with the same 63 bits. Such a
  pair is found with about 10^10 hashes.
- **Extreme dates**: `$gt` of `Long.MAX_VALUE` and `$lt` of `Long.MIN_VALUE` match nothing; the bound is not computed.
- **Ranges and sets of points** (`d:p`, `l:p`, `t:p`) are the `newRangeQuery` and `newSetQuery` of the field classes,
  which build an `IndexOrDocValuesQuery`.
- **Ranges and sets of terms** (`s:p`, `b:p`, `c:p`, `h:p`, `_any`, `_trunc`) are a **query class of the index**
  around a range of terms of its own, which reads the terms from the lower bound to the upper one (Lucene's
  `TermRangeQuery` refuses bounds of about 1,000 bytes or more), or `TermInSetQuery`. It changes one thing: the cost
  its scorer supplier reports. Lucene's is about the size of the field, also for a range or a set with 10 matches,
  which makes the choice of the lead clause ([section 10.3](06-READ-PATH.md)) wrong. The class adds up the document
  frequencies of the terms it matches in the segment; after 256 terms it extrapolates from the terms counted: a set by
  its size (256 of its values, spread over the set, are counted), a range on a field with doc values (`s:p`, `c:p`) by
  the number of terms between its bounds, which the doc values give in two lookups; on the other fields a range
  reports the documents that have the field. The result is computed once per segment and request while the request
  keeps the segment's plan ([section 10.3](06-READ-PATH.md)): a string range and a set with 20 and 10 matches report
  about 20 and 10, not the documents of the field. A set of keys on `_pk` is not this class: each key is a term query
  of its own, looked up with the exact seek that the bloom filter of `_pk` answers
  ([section 4.6](02-DOCUMENT-MODEL.md)).
- On `s:p` and `c:p` that class is the index side of an `IndexOrDocValuesQuery`, whose other side is
  `SortedSetDocValuesField.newSlowRangeQuery` for a range, and for a set a query of the index that reads the values of
  each candidate in the doc values and keeps the ordinals of the terms of the set, not Lucene's `DOC_VALUES_REWRITE`,
  which takes a bit per distinct value of the field. `KeywordField` has no range builder. A range or a set on `b:p` is
  the set of the at most two terms inside it; its other side is `NumericDocValuesField.newSlowRangeQuery`. The other
  fields have no doc values and use the class alone.

**Operators.** `∨`, `∧`, `−` are OR, AND, AND NOT. `n` below stands for the size.

| Operator | Operand | Candidates | False candidates | Matcher: the row matches when |
| :--- | :--- | :--- | :--- | :--- |
| `$eq` | string, number, boolean, date | `V ∨ E ∨ Cut⁺` | capped string | the value equals the operand, or is an array with an element equal to it |
| `$eq` | null | `V ∨ Cut` | none | the value is `null`; an array that holds a null does not match |
| `$eq` | array, object | `V ∨ Cut` | none | the value equals the operand as a whole, in member order; an array that contains it does not match |
| `$in` | list | `V` of each value, `∨ E` of each scalar and null, `∨ Cut⁺` | capped string | one of the values matches as with `$eq`, except that null also matches an array with a null element |
| `$all` | list | `(∧ over the values of (V ∨ E for a scalar or null, E for an array or object)) ∨ Cut⁺` | capped string | each value equals an element of the array or, for a scalar or null, the value itself |
| `$gt` `$gte` `$lt` `$lte` | number, string, boolean, date | `R ∨ Cut` | a bound that is a capped string, a large `long` or 2^63 | the value has the type of the operand and compares as asked. Elements of an array are not looked at |
| `$exists: true` | | `X ∨ Cut` | none | the path exists; `null` exists |
| `$size` | n | `N ∨ Cut` | none | the value is an array of `n` elements |
| `$match` | string | section 5.5 | none | section 5.5 |
| `$wildcard` | pattern | section 5.6 | capped string; any row when the condition is left to the matcher (section 5.6) | a string at the path, or a direct string element of an array there, matches the whole pattern |
| not `$wildcard` | pattern | `U −` the whole strings that match, section 5.6 | capped string; as above | not `$wildcard` |
| `$ne` | as `$eq` | `U − (V ∨ E)`, or `U − V` as in `$eq` | a capped string literal: `U` | not `$eq` |
| `$nin` | list | `U −` the OR of the `$in` row, capped strings left out | capped string | not `$in` |
| not `$all` | list | `U −` the AND of the `$all` row | with a capped string in the list: `U` | not `$all` |
| `$exists: false` | | `U − X` | none | the path does not exist |
| not `$size` | n | `U − N` | none | not an array of `n` elements |
| `$and`, `$or` | filters | AND, OR of the candidates | | all, one |

- **A positive operator never matches a missing path; a negation always does.** `{"a": {"$ne": null}}` matches a row
  without `a`.
- **Negations subtract only what is certain**: a term that is present is true, so documents in `_trunc` need no
  special case. A capped literal is not certain, so it subtracts nothing.
- **`_recheck` is added once, at the root**: the candidates of a query are `(filter) ∨ _recheck`, and `U ∨ _recheck`
  without a filter. This equals adding it to every operator, by distributivity, and no negation can remove a
  placeholder.
- **Constants** reach the builder only as a whole filter (section 5.2): "every valid document" is `U`, "nothing"
  searches nothing, `_recheck` included.
- **An operator that can match nothing for another reason** is not simplified away: a `$match` without a token, an
  empty key, `$size` above `Integer.MAX_VALUE`, an extreme date. The parser does not look for them, so it runs no
  analyzer. The builder puts a query without documents in the place of the operator, which counts as one in the clause
  limits. The negation of such a `$size`, and `$ne` of an empty key, are `U`; the negation of a range is, as always, the
  opposite range.
- **Element terms cover the direct elements only.** An element at a known position is a value at its own path: `$eq`,
  ranges and the rest apply to `reviews.0.stars` on the catch-all fields. `{"a": [[1], 2]}` matches `{"a": {"$all":
  [[1]]}}`, and does not match `{"a": 1}`.
- **The matcher resolves a path** segment by segment: in an object by member name, in an array by position in canonical
  form ([section 4.1](02-DOCUMENT-MODEL.md)), in anything else it is missing.

Examples:

| Filter | Matches | Does not match |
| :--- | :--- | :--- |
| `{"a": 5}` | `{"a": 5}`, `{"a": 5.0}`, `{"a": [1, 5]}` | `{"a": "5"}`, `{"a": [[5]]}` |
| `{"a": null}` | `{"a": null}` | `{}`, `{"a": [null]}` |
| `{"a": {"$in": [null]}}`, `{"a": {"$all": [null]}}` | `{"a": null}`, `{"a": [null]}` | `{}` |
| `{"a": {"x": 1}}` | `{"a": {"x": 1}}` | `{"a": [{"x": 1}]}`, `{"a": {"x": 1, "y": 2}}` |
| `{"a": []}` | `{"a": []}` | `{"a": [[]]}`, `{}` |
| `{"a": {"$size": 0}}` | `{"a": []}` | `{"a": {}}`, `{"a": ""}` |
| `{"a": {"$gt": 4}}` | `{"a": 5}` | `{"a": [5]}`, `{"a": "5"}` |
| `{"$not": {"a": {"$gt": 4}}}` | `{"a": 3}` | `{}`, `{"a": "x"}` |
| `{"$not": {"a": {"$size": 1}}}` | `{}`, `{"a": 3}`, `{"a": [1, 2]}` | `{"a": [3]}` |

**Clause limits.** Lucene has two, both 1,024 and set by one process-wide value that is shared with SAI, so it is not
changed: the leaf queries of a whole query, and the clauses of one `BooleanQuery`. A whole query is one query class of
the index, which Lucene does not look into: Lucene runs only the queries on fields, and the index runs the
conjunctions, disjunctions and exclusions per segment, led by the clause of lowest cost; the other clauses verify its
candidates. Neither Lucene limit applies, to searches or to `deleteMatching`, whose rewrite by the writer counts one
leaf; a conjunction or disjunction has at most 1,024 members (the largest filters, 100 `$all` of 1,000 values and an
`$or` of 100 `$in` of 1,000 values on "both" paths, fit within these bounds).

**The rules above were checked with an executable model** of the walk, the fields, the queries and the matcher:
180 million (document, filter) pairs over 450,000 random documents, a quarter of them over a limit, in shards that merge
while they are written, gave no missed row, and no accepted document was cut. The property test of phase 1 does the
same with the real classes, and covers over-limit arrays, "both" paths, hashed paths, a sort path declared while a full
shard of the old generation is written, every operand type and every negation.

### 5.4 `_id`

`_id` is the partition key and nothing else.

- **A top-level `_id` equality is a point read.** Top-level means: in the filter as the parser leaves it (section 5.2,
  `$not` pushed down and constants removed), an `_id` clause with `$eq` or `$in` that is the whole filter or is
  reached through `$and` only, at any depth. `{"$and": [{"_id": 1}, ..]}` and `{"$not": {"_id": {"$ne": 1}}}` are;
  `_id` in one of several members of an `$or` is not. On a single-column key, the statement restricts the read to
  those keys: the replicas of each key, no Lucene, no refresh lag. The rest of the filter is applied by the matcher.
  - The rewrite is an index API, not a JSON special case in `SelectStatement`: at execution, after values are
    bound, the statement asks the index of a custom expression for **key restrictions**
    (`Index.partitionKeysFor(expression)`) and, when it yields keys, reads them instead of ranges, as
    single-partition reads without a plan. This is decided at execution; what the statement checks at prepare time
    does not change. An `included_indexes` hint that names the index is rejected for such a statement, as for any
    read that cannot use the index.
  - The keys are read in token order as **one group, in parallel**, in windows of `fetch_window` keys ([section
    10.4](06-READ-PATH.md)), also when the statement is paged; elsewhere a paged multi-partition read is
    sequential. A window is read only when the rows of the windows before it fill neither the page nor the limit.
  - The guardrail on partition keys in a select applies with the number of keys left after the intersections; the
    guardrail on index queries without a key restriction does not apply.
  - Intersections: with a CQL key restriction (`IN` included, which Cassandra accepts beside a custom expression:
    its refusal of `IN` beside an index concerns indexed columns) or a second `_id` clause, the intersection of the
    key sets; with a `token()` restriction, the keys inside it. Two literals of an `$in` that give the same key (`1`
    and `1.0`) are one key, read once. An empty set of keys returns no row and reads nothing, also when the rest of
    the filter matches nothing.
  - `$in` with several keys at `SERIAL` is rejected (one partition only); with no key the statement returns no row
    and runs no Paxos round. A prepared statement with `_id` inside the bound JSON carries no partition key index,
    so drivers cannot route it by token: `WHERE pk = ? AND expr(...)` is the efficient form.
- **With `sort`, `skip`, a vector sort, a count or an aggregation**, the keys are all read without the limit, the
  matcher is applied, and the coordinator computes the sort keys or the similarity from the rows, sorts and cuts;
  counts and aggregations are computed from those rows. The same holds for `pk IN (...)` in CQL. A BM25 sort
  with a key restriction is rejected: the score cannot be computed from a row.
- Other uses of `_id` (ranges, `$ne`, `$nin`, `_id` under `$or`) are index queries.
- Composite key: `_id` is not accepted in the expression; the key columns are restricted in CQL.

**Operators on `_id`:**

| Operator | Candidates |
| :--- | :--- |
| `$eq`, `$in` | `U ∧` the set of terms on `_pk`: a document whose JSON is not valid matches no filter |
| `$ne`, `$nin` | `U −` the set of terms |
| `$gt`, `$gte`, `$lt`, `$lte` | `R` on the typed fields `s:_id`, `d:_id` with `l:_id`, `b:_id`, `t:_id`, for the types below that have an order |
| `$exists` | constant: a row always has its key |
| a null operand, also inside a list, `$size`, `$all`, `$match`, `$wildcard`, a path below `_id` | an error |

**Literals.** Equality is byte equality of the serialized key, in the index and in the matcher. The literal is
converted to the key type from its **text**, not from its canonical number. A literal of another kind than the table
says (`{"$uuid": ..}` on a `text` key, a string on a `timestamp`), or one that cannot be converted, is an invalid
request, as a range bound too. A range on a type marked "equality only" is an error, as a sort is.

| CQL type of the key | JSON literal | Range and sort |
| :--- | :--- | :--- |
| `text`, `ascii`, `varchar` | string | by UTF-8 bytes |
| `tinyint` .. `bigint` | number that is exactly an integer in the type's range | numeric |
| `float`, `double` | number, rounded once from its text (`Float.parseFloat`, `Double.parseDouble`: rounding the `double` again gives another `float` for some decimals); for `float` also as a range bound. A number that would become infinite (`1e39` for `float`) is an error; one that becomes zero is zero | numeric |
| `varint` | number written without fraction and exponent | as numbers of [section 4.4](02-DOCUMENT-MODEL.md) |
| `decimal` | number, with the scale it is written with: `1.1` and `1.10` are different keys, as in CQL | the same |
| `boolean` | boolean | false before true |
| `timestamp` | `{"$date": n}` | by time |
| `uuid`, `timeuuid` | `{"$uuid": ".."}` or a string | equality only |
| `date`, `time`, `inet` | string with what CQL has between the quotes: `"2026-12-22"`, `"127.0.0.1"` | equality only |
| `blob`, tuples, frozen collections and user-defined types | string with the CQL literal: `"0xcafe"`, `"(1, 'a')"`, `"[1, 2]"` | equality only |
| geometric and date range types | string with the CQL literal, its quotes included, or its bytes: `"'POINT(1 1)'"`, `"'[2026 TO 2027]'"`, `"0x01.."` | equality only |
| any other custom type | string with its bytes: `"0xcafe"` | equality only |

- **`float` and `double`**: the key, and a literal compared with it, first take the key type. The typed fields and the
  order use the exact value of the result, as a `double`, through steps 2 to 4 of
  [section 4.4](02-DOCUMENT-MODEL.md). So the `float` key `0.1` is ordered as 0.10000000149011612, and on a `double`
  key 9007199254740993 stands for 9007199254740992, in a range as in an equality.
- In `after`, a number, the key included, can also be written `{"$number": "<text>"}`
  ([section 10.4](06-READ-PATH.md)): the text is read as that number would be.
- A CQL literal is parsed as a term of the key type, up to the end of the string, with at most 32 levels of brackets.
  It holds constants only: a function call, a cast, an operation, a bind marker or `null` is an error.
- **A literal gives the same key on every node**, whatever its clock, time zone, locale and network are. An `inet` is an
  IPv4 or IPv6 address in ASCII, without a scope, never the name of a host. A `timestamp` inside another type is its
  milliseconds, or a date and time with `Z` or a numeric offset: `"('2026-12-22T10:00:00Z')"`. The other forms that CQL
  accepts (`'now'`, `'2026-12-22'`, the name of a zone) are errors. Both rules hold at any level of a tuple, a
  collection or a user-defined type.
- The key is validated by its type, as in an `INSERT`. A key over 65,535 bytes is an error.
- A literal that gives an empty key (`""` for `text`, `uuid`, `timeuuid` and `inet`, `"0x"` for `blob`) is equal to no
  key, since a partition key is never empty: `$eq` and `$in` select nothing with it, `$ne` and `$nin` exclude nothing.
  As a bound, `""` is below every key.
- **Keys that a literal cannot name.** `NaN`, the infinities, and a `varint` or `decimal` that is unrepresentable by
  [section 4.4](02-DOCUMENT-MODEL.md): outside the `double` range, or with a text longer than `max_number_length`. The
  indexer and the matcher classify the text of the key (`toString()` of the `BigInteger` or `BigDecimal`) with the
  same function as a literal. These keys are selected with a CQL restriction. In the order they behave as
  unrepresentable numbers: outside every range, after all numbers in a sort. `-0.0` is ordered as 0, but is not equal
  to it: JSON's `-0.0` selects it. A `decimal` whose own text is too long can be named by a shorter form
  (`111..1e-99`): equality finds it, ranges do not. A `decimal` literal whose scale does not fit an `int`
  (`1e-99999999999`) is an error. A key with a null component cannot be named by a literal that writes the `null`. In a
  user-defined type the field can be left out, which gives the same key, as in CQL; a tuple with fewer components is
  another key than one with nulls. A `decimal` key can have a scale and no digits: it behaves as an unrepresentable
  number. A `text` key can have bytes that are not well-formed UTF-8 (`61c080`), which no literal gives. The typed field
  and the order of a `text` or `ascii` key use its bytes as they are, so it is in ranges and sorts like any other.
- Equality on a text key is exact at any length; ranges and sort use its prefix, as for any string.

### 5.5 Analyzers on paths

```sql
CREATE CUSTOM INDEX doc_title_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'title', 'index_analyzer': 'standard' };

-- every "text" of the elements of the array "comments", and every direct member of "labels"
CREATE CUSTOM INDEX doc_text_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'comments.*.text, labels.*', 'index_analyzer': 'english' };
```

**Options.** `index_analyzer` and `query_analyzer` take the values SAI accepts, read by the same parser
(`JSONAnalyzerParser`): a built-in name in any case (`standard`, `simple`, `whitespace`, `stop`, `lowercase`, `keyword`,
a language such as `english`) or a JSON object with `tokenizer`, `filters`, `charFilters`. `query_analyzer` defaults to
the index analyzer and is an error without `index_analyzer`.

**What is analyzed.** `path` is a list of paths (section 5.1). A segment may be `*`, which matches exactly one
segment: a member name or an array position. It does not match the top-level `_id`, nor a name that starts with `$`.
For every path the index covers, a string is analyzed, and an array is analyzed element by element (each string
element, one level deep). Other values are ignored, `$uuid` and `$objectId` values included: they are identifiers, not
text. The analysis reads the parsed document, whatever `max_indexed_values` cut from the other fields.

**Overlaps are rejected**, inside one list and between two indexes with an analyzer: no value may be analyzed twice.
Two entries overlap when they have the same number of segments and each pair of segments is equal or has a `*`; or when
one ends with `*` and overlaps the other without it, because a path covers the elements of an array (`labels` and
`labels.*`). A pattern has no all-digit segment.

**Fields.** `x:<n>` holds the plain tokens of everything the index covers; BM25 uses its norms. An index that lists two
or more entries also has `xp:<n>`: the same tokens prefixed with the **declared** entry they came from
(`comments.*.text`), never with the concrete position, without norms. The vocabulary does not grow with the length of
arrays, and the lengths BM25 uses count each token once (copies in the same field would double the average length:
measured).

- **Order**: the entries as listed, the values of an entry in document order, with a position gap of 100 between values.
- **Positions are indexed though no operator reads them**: they are reserved for a phrase operator, and adding them
  later would change the format and rebuild every index. The gap keeps a later phrase from crossing two values.
- **Tokens longer than 8,192 bytes are dropped** by a filter at the end of the chain, in the index, in the query and in
  the matcher.
- **`max_analyzed_tokens`**: after that many tokens of a document, the index stops adding tokens, writes the analysis
  cut in `_trunc` ([section 4.5](02-DOCUMENT-MODEL.md)) and counts the document in a metric. **The matcher analyzes the
  whole text.**

**Queries.** `$match` on `q` is answered by the one path index that covers `q`; there is no `$match` without one. `q`
is read with the syntax of the `path` option, `*` included, and compared after normalization. This is why `$match` is
alone in its operand: for every other operator the same key is one path, in which `,` and `*` are ordinary characters.
`{"a,b": {"$match": "x", "$exists": true}}` is an error; an `$and` of two conditions expresses it.


| `q` | Field | Meaning |
| :--- | :--- | :--- |
| the whole `path` option, single path or list | `x` | anywhere in the values the index covers |
| one of several listed entries | `xp`, prefixed | within the values that entry covers |

- **Candidates**: for each position of the analyzed query, the OR of its tokens; the AND of the positions;
  `∨ CutX(n)`. There is no negation.
- **Matcher**: the values that `q` covers are analyzed with the index analyzer, and each position of the query finds one
  of its tokens.
- The query string is analyzed with the **query analyzer**. Tokens at the same position (query-time synonyms) are
  alternatives. Multi-word synonyms at query time are not supported in the first version.
- A query that analyzes to no token matches nothing. More than 512 tokens are an error.
- A concrete path under a pattern, by member name or by position, is not a `$match` target: `labels.color` under
  `labels.*`, `comments.3.text` under `comments.*.text`.
- Tokens are a bag across the elements of an array and across the values of a pattern, as for a multi-valued text
  field in OpenSearch: `$match: "red shoes"` matches `["red hat", "blue shoes"]`.

**Other rules.** `sortable` needs a single path without `*`. A BM25 sort is possible on the whole `path` option of an
index, not on one of several entries; it scores a document over `max_analyzed_tokens` on the tokens that were indexed
([section 14.1](07-SEARCH.md)).

**Analyzer version.** Tokenizers and stemmers can change with the Lucene version, so the analyzer implementation
is part of a generation ([section 19](09-OPERATIONS.md)): the index and the queries of a generation use the same one.
The first release has one version; once there is a second, the coordinator's matcher uses the one the cluster agreed on
([section 19.4](09-OPERATIONS.md)).

### 5.6 Wildcard patterns

```sql
-- a prefix, a suffix, an infix, and one unknown character
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"sku": {"$wildcard": "AB-2024-*"}}}');
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"email": {"$wildcard": "*@example.com"}}}');
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"city": "Rome", "name": {"$wildcard": "*son*"}}}');
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"code": {"$wildcard": "A?C\\*"}}}');
```

`$wildcard` follows the conventions of the `wildcard` query of Lucene and OpenSearch on a keyword field, but for the
errors on `\` below. It works on **every path**, without a declaration. A pattern without a literal start (`*son*`) can
read every distinct string of its path, up to a budget per shard; an index on the path (below) makes it cheap.

**The pattern** is a string:

| In the pattern | Matches |
| :--- | :--- |
| `*` | any sequence of characters, the empty one included |
| `?` | exactly one character (one Unicode code point) |
| `\*`, `\?`, `\\` | the character itself. A `\` before anything else, or at the end, is an error; Lucene takes it for the next character, or for itself. In JSON every `\` is written twice, as in the last example |
| any other character | itself |

- **The whole value must match**: `"son"` matches only the string `son`; "contains" is `"*son*"`. The empty pattern
  matches the empty string only.
- **Runs of wildcards** are put in one form first: several `*` in a row count as one, and in a run of `*` and `?` the
  `?` come first (`*?*?` is `??*`). `???` matches the strings of three characters.
- **Exact strings, not tokens**: case and accents count, no analyzer runs. Words are the business of `$match` (section
  5.5). Patterns that ignore case and regular expressions are not designed: whether they come is open.
- **What it matches**, as `$eq` does: a string at the path, or an array at the path with a direct string element that
  matches. `$uuid` and `$objectId` values are strings. Numbers, booleans, dates, null, objects never match.
- **Beside other operators**: `{"a": {"$wildcard": "x*", "$ne": "xy"}}` is a conjunction, as with any two operators.
- **Negation**: `{"$not": {"a": {"$wildcard": "x*"}}}` matches every row that the pattern does not, a row without `a`
  included.
- `_id` does not take it (section 5.4).

**Limits**, checked by the coordinator; a replica applies the maxima:

| Limit | Default | Counts |
| :--- | :--- | :--- |
| `max_wildcard_bytes` | 256, at most 1,000 | UTF-8 bytes of one pattern as written |
| `max_filter_wildcards` | 4, at most 16 | `$wildcard` operators in one filter; each also counts in `max_filter_properties` |

A third one, `max_wildcard_terms`, bounds the work on a replica (below).

**The walk** compares a pattern with a string, on code points in the matcher and on bytes in the index, with the same
answer:

- the *head*, what comes before the first `*`, is compared at the start of the value, then the piece after the last `*`
  at its end; the pieces between two `*` are found from left to right, each at its first place before that end. A piece
  without `?` is searched without ever going back in the value (Knuth-Morris-Pratt), so in linear time; one with a `?`
  can cost its length times that of the value. The value must be at least as long as head and tail together: the tail
  begins after the end of the head, so `ab*ba` does not match `aba`. A `?` of the tail is compared going back one code
  point;
- so one value costs at most **pattern × value** steps, whatever the pattern is, and no pattern explodes. The matcher
  compares the whole string, not its indexed prefix: a pattern of 256 bytes on one string of 4 MB took 0.5 to 2.7 s in a
  walk without these searches and without a check of the deadline (measured);
- **the deadline**: the walk counts the bytes it compares and asks the stop signal every 65,536 of them, a fraction of a
  millisecond, inside a value and from one value to the next; the enumeration of terms asks it every 16 terms, as every
  enumeration of the index does ([section 10.3](06-READ-PATH.md)). On the coordinator the deadline is that of the
  statement.

**Candidates.** `lit` is the literal start of the pattern: the bytes before its first `*` or `?`, unescaped.

| Pattern | Candidates |
| :--- | :--- |
| no `*` and no `?` | those of `$eq` with the unescaped string |
| `*` alone, dedicated path | the documents with a value in `s:p`, from its doc values, `∨ RE` of all strings `∨ Cut⁺`: exact |
| `*` alone, catch-all path | `X ∨ Cut⁺`: the matcher keeps the strings. In a search without a matcher, the string terms of the path (below) |
| `lit*` and nothing more | the string range of `lit`, `R ∨ RE ∨ Cut⁺` |
| anything else | `W ∨ Cut⁺` |

- **The range of `lit`** starts at `lit`, included, and ends before `lit` with its last byte plus one, which is never
  `FF` since UTF-8 has no such byte. For an empty `lit` it is every string: up to the tag `51` in `c:p` and `_any`,
  without an end in `s:p`.
- **`lit` is cut like a value.** When it has `max_exact_bytes` bytes or more it is replaced by `cap(lit)`, and the range
  is the single term `cap(lit)`, on the value and on the elements. That term is a capped one: a candidate, and never
  subtracted by a negation. The stored term of a longer string sorts before the whole `lit`, so a range that started
  there would lose the row.

`W(p, pattern)` is a third **query class of the index**, beside the range and the set of terms of section 5.3:

- **It reads the terms of the range of `lit`** in `s:p` and in `c:p` (after the tag `50`), or in `_any` after (path,
  kind "value" or "element", tag `50`), and keeps those that the walk accepts. On a catch-all path it reads the strings
  of that path only, never the field.
- **A capped term** (one whose string part has exactly `max_exact_bytes` bytes, [section 4.7](02-DOCUMENT-MODEL.md)) is
  kept when it is the *beginning* of a string that the pattern accepts: once the head is matched and a `*` follows,
  always, since the rest can be in the part that is not stored; otherwise when no byte of it contradicts the pattern.
  The cut may fall inside a code point. These are the only false candidates of `W`.
- **A head with a `?`** (`j?mes*`, `A?C`) can skip the blocks of the dictionary that cannot match. This is done when a
  literal character is among the first **two** of the head and when the head, counting four bytes for each `?`, is at
  most 256 bytes and shorter than `max_exact_bytes`, so that no capped term ends inside it. After more `?` hardly any
  block can be skipped, and the plain enumeration is as fast.
  - The automaton is that of the head, turned into bytes, followed by **any bytes** (`Automata.makeAnyBinary`), and
    compiled as a binary one. "Any characters" would be wrong: a capped term can end inside a code point, which no
    automaton of characters accepts, and its row would be lost. The prefix of the field (the tag in `c:p`; path, kind
    and tag in `_any`) is put before it as bytes. The walk then decides on each term.
  - It drives Lucene's `AutomatonTermsEnum` over the enumeration of the index, so **every term read and every seek** is
    counted and asks the stop signal. `Terms.intersect` returns only the terms that the automaton accepts: one call can
    read millions of others (0.15 to 0.43 s on 5 million terms, measured), which neither the budget nor the deadline
    would see. `intersect` was 4 to 11 times faster than the plain enumeration on three of the four patterns tried
    (measured); the gain of the counted one is still to be measured.
  - The head has no `*`, so its automaton has no loop before its end and no choice to undo: at most a few states per
    byte. **No automaton is built of anything after a `*`**, where the number of states can double with each `?`.
- **Cost**: about 0.1 µs per term when the dictionary is in memory (measured: 56 to 214 ns on 5 million distinct strings
  of 31 bytes). With a literal start it reads the strings of the path that begin with it. Without one (`*son`, `???`) it
  reads every distinct string of the path in every segment searched: about **1 s per shard and request for 10 million
  distinct strings, 10 s for 100 million** (scaled, not measured at that size; the second is beyond the default budget,
  below), and a cold cache adds the read of the dictionary, about 16 bytes per term. The work is **repeated by each
  request**: each page, each continuation and each round. A frequent pattern on a dedicated path avoids it (below); for
  the others the answer is a selective condition beside the pattern, or a wildcard index.

**The budget of terms.** `max_wildcard_terms` (default 10 million, from 1 million to 100 million, read by the replica at
each request) is the number of terms that one request may read for its `$wildcard` operators, added up over the
operators and the segments.

- **It is a budget per shard.** When the next shard does not fit in what is left, and the request has finished at least
  one, it ends there with its stop position, as at `max_docs_visited`, and the coordinator continues it: the next
  request starts at that shard with a whole budget. Shards whose slices overlap count as one. So the read is in danger
  only when the patterns read more than the budget **in one shard**, whatever the number of shards of the node.
- The default is what about one second of a thread reads, a tenth of the default `range_request_timeout`, so a statement
  that needs several requests can still end. The maximum is about the whole of that timeout.
- On a dedicated path the doc values give the number of terms of a range before the first one is read. On a catch-all
  path, and with the automaton of a head, the terms are counted while they are read, so a shard that does not fit can be
  found only after a part of it was read; that part, at most one budget, is read again by the next request. The two
  rewrites into a range (`*`, `lit*`) are not counted: they read what `$gte` reads.
- **When the terms do not fit in one shard**, the request takes the other way, if the path has one: the doc values on a
  dedicated path, also after a wrong sample; on a catch-all path, leaving the member out where that is allowed (below).
  Each request then ends with a stop position after `max_wildcard_terms` ÷ 23 values looked up in doc values, or after
  `max_rejected_candidates` candidates rejected, about 1 s of work, and is continued.
- **The read fails**, with `INDEX_RESULT_TOO_LARGE`, when there is no other way, or when such a request ends **without
  one accepted row** and its lead still has more than ten times that number to go in the shard: with the defaults, more
  than 100,000 candidates or about 4.3 million values, at least 10 s, the default timeout. So a page with matches always
  advances, and a hopeless read fails after a second or two in place of holding its thread until the timeout.
- **What the client sees** is a `READ_FAILURE` with the reason 506 for the replica. The coordinator does not try another
  replica, whose shards have about the same strings, and the first such failure fails the statement at any consistency
  level. The code carries no data, so the coordinator writes the message: the paths of the `$wildcard` operators, each
  cut at 100 characters, the settings that can cause it, `max_wildcard_terms` and `filter_read_space` (below), and the
  advice of a literal start, a selective condition beside the pattern, or a wildcard index on the path.

**How `W` is answered in a segment:**

| Path | `W` reads |
| :--- | :--- |
| dedicated | the doc values of `s:p` and `c:p`, document by document, when 23 × the values to look up is below the terms of the range of `lit`, or when those terms do not fit in the budget; otherwise those terms |
| catch-all | the terms of the range of `lit`: there are no doc values |

- **The values to look up** are the documents to look at × the average number of values per document in the field: 1 for
  `s:p`, `getSumDocFreq` ÷ `getDocCount` for `c:p`, since an array has up to 1,000 elements by default. The documents to
  look at are the rows that the request still wants divided by the share of values that pass (for a negation, that do
  not match), and at most the documents of the clause that leads: those with a string in the range when `W` leads
  itself. They are counted inside the token intervals that the request still has to search.
- **The share** comes from a sample of 256 values of the range, spread by ordinal; it costs 0.5 ms (measured), so a
  range of fewer than 5,000 terms is read without one, and none is taken when the documents of the lead alone decide.
  The factor is 2.3 µs per value looked up against 0.1 µs per term, both with a warm cache: with a cold one a lookup is
  a random read, and the terms are read in order.
- **Reading doc values repeats nothing**: it advances with the token windows and the stop position. The first 100
  matches of `*son*` took 2.6 ms and 1,030 documents this way, and 492 ms through 5 million terms (measured). It counts
  in `max_docs_visited`, and not in `max_wildcard_terms`. When a segment has looked up as many values as its terms
  divided by 23 and the rows are not found, it reads the terms from the next window on, if they fit in the budget, so
  with a warm cache a wrong sample costs at most the double.
- **The answers for the last ordinals are remembered** in one table of fixed size per operator and request, 65,536
  entries, 512 KiB. The key is the **field** (`s:p` or `c:p`), the segment, by a number that the request gives to each
  segment it opens in **any** of its shards, and the ordinal. An entry holds the whole key beside the answer, 8 bytes in
  all, and the whole key is compared; segments are numbered from 1, so an empty entry is no key. Two keys that share a
  place replace each other, and one that is not there is walked again. A hash alone, or an ordinal alone, would give the
  answer of another value and lose rows. A search on several threads has one table per thread.
  - `{"city": "Rome", "name": {"$wildcard": "*son*"}}` costs one walk for a frequent name of a row in Rome, whatever the
    number of names in the shard. A bit per distinct value would take 12.5 MB for 50 million values, per segment and
    field.
  - A table is created at the first lookup in doc values, and only when it takes at most 1/32 of `filter_read_space`;
    otherwise it is smaller, by powers of two, or absent.
- **The set of documents built from the terms is kept as long as the request searches the shard**, also when the segment
  releases its plan and in reduced mode ([section 10.3](06-READ-PATH.md)): reading the terms again costs far more than
  the set, at most one bit per document of the segment.
- **With it the request keeps, per segment and operator, the choice**: the set, the doc values with the values looked up
  so far, or left out. A segment planned again, and a member opened again for a candidate, make no new choice and read
  no term, so the terms of a segment are read, and count in the budget, once per request. The next request chooses
  again.
- Set and tables count in `filter_read_space`, as what a request always holds. When the set does not fit, the request
  takes the other way, as when the terms do not fit in the budget.
- **What it reports as cost** is the cost of the term range of `lit`, an upper bound, so another selective clause of a
  conjunction leads.
- **As the row estimate** of the plan ([section 10.1](06-READ-PATH.md)) it gives the share of the sample that passes
  times the documents of the range, zero when no value does. The upper bound would start a pattern without a match on a
  few ranges and read the dictionary again in each round. On a catch-all path the values cannot be sampled: the filter
  has no estimate, so the read is one round.

**What may be left to the matcher.** On a catch-all path, when another member of a conjunction leads, reading its
candidates can be cheaper than reading the terms. Only a **whole member of a conjunction** may be left out of a segment,
at any level of the filter; that only adds candidates.

| Place of the operator | What may be left out |
| :--- | :--- |
| a member of a conjunction | all of `W ∨ Cut⁺`, both forms on a "both" path |
| inside an `$or` that is a member of a conjunction | the whole `$or`, never one of its members |
| negated, a member of a conjunction | the whole `U − …`, never something inside its subtracted side |
| no other member of a conjunction leads | nothing: the terms are read, but for the small token interval below |

- `W` alone is never taken out of a disjunction, not even out of `W ∨ Cut⁺`: every match without a mark in `_trunc`
  would be lost. Nor does it become "every document" in a subtracted side: that would subtract every row.
- **When**: a member reads its terms until it has read 1,000 × the documents that the lead reports in the segment,
  inside the token intervals that the request still has to search, or until the budget is spent. If its ranges end
  first, its set verifies the candidates; otherwise the member is left out of that segment. A candidate read from the
  base table and parsed costs about as much as 1,000 terms (0.1 ms, assumed; to be measured), so the terms read for
  nothing cost at most what reading the candidates does. With the default budget the first limit comes first behind
  leads of up to 10,000 documents in all, the default of `max_rejected_candidates`. Behind a larger one the matcher goes
  on in requests of bounded work, as above: with 1 million rows in Rome, 2% of them with a match, a page of 100 rows
  reads about 5,000.
- **A small token interval.** Without another member that leads, every valid document of the intervals (`U`) leads when
  1,000 × their number is below the terms read so far, and the operator is left to the matcher. A client that splits the
  ring in many `token()` ranges, and the last pages of a range, then do not read whole dictionaries for few rows.
- **One member is always searched.** A conjunction whose members may all be left out, and a filter that may be left out
  as a whole (a `$wildcard` alone, an `$or`, an exclusion), are searched as `U ∧ …`: `U` is the member that leads then.
- **For range reads only**, where the matcher reads every candidate. `json_index_count`, `json_index_aggs` and every
  other search of the search verb ([section 10.4](06-READ-PATH.md)) never leave a member out, since nothing would reject
  what it lets through, and they answer `*` alone on a catch-all path with the string terms of the path, value and
  element, not with `X`. They have the same budget per shard, though a count has 60 s and several threads: it bounds
  what one search takes from the node. When the terms of a shard do not fit, a dedicated path is read in doc values to
  its end, without steps, since a count cannot stop in the middle, if at most ten steps of values are to be looked up;
  otherwise, and on a catch-all path, the search fails.

**Negated**, for every row of the table of candidates: `U −` the documents of the **whole** string terms that match,
value and element. The rewrites follow the same rule:

| Pattern | Subtracted |
| :--- | :--- |
| no `*` and no `?` | what `$ne` subtracts |
| `*` alone | every string term of the path, value and element. Never `X`, which also holds the numbers, booleans, dates, nulls, arrays and objects, whose rows match the negation |
| `lit*` and nothing more | the string range, capped terms included: a term that begins with the whole `lit` is certain. Nothing when `lit` was cut |
| anything else | the whole terms that match; a capped term subtracts nothing |

**What an operator sees**: the terms read so far of each running query in `system_views.json_index_queries` ([section
8.2](04-WRITE-PATH.md)), the metric `WildcardTermsRead` ([section 21.1](09-OPERATIONS.md)), the number in the trace of a
traced request, and a line of the index in the log for a request that lasts longer than `slow_query_log_timeout`: the
name of the index and the terms read, never the expression.

**With a wildcard index on the path** (phase 3) an infix or suffix pattern reads a few terms in place of every string of
the path:

```sql
CREATE CUSTOM INDEX doc_names_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'name, tags, address.street', 'wildcard': 'true' };
```

- **Options.** `path` is a list of plain paths: a `*` segment, an all-digit segment, `_id` and a segment that starts
  with `$` are refused. `wildcard` excludes `index_analyzer`, `sortable` and the vector options: one index, one purpose.
  A path may also have an analyzer, a sort declaration or both, in other indexes, and may be in `sort_paths` or
  `dedicated_paths` too; two wildcard indexes on one path are refused.
- **Its paths are declared paths** ([section 4.5](02-DOCUMENT-MODEL.md)) from the generation that contains the index on.
  With those of `dedicated_paths` they are at most as many as the ceiling of `dedicated_paths`, 256 by default (section
  5.1).
- **Field `g:<n>:p`**, `<n>` being the nonce of the index: for the string at the path and each direct string element,
  the **3-grams** of code points of the **whole string**, not of `cap(s)`, without positions, frequencies or norms. The
  end of the string counts as one more code point, the byte `FE`, which UTF-8 never has: `Edson` gives `Eds`, `dso`,
  `son`, `on‖FE`. A string of fewer than two code points gives none.
- **Its bounds.** A string of more than 32,768 bytes gives the grams of its first 32,768 bytes, cut back to a whole code
  point, without the end mark, and the term `FF`, which no gram can be and which says that grams of a string are
  missing. So one string gives at most **32,767 terms** of at most 12 bytes. A document gives at most **262,144 grams**
  per wildcard index, counted before repeated ones are removed, in the order in which its values are visited: the
  strings that no longer fit give only `FF`.
  - Without the second bound one document of 4 MB gave 2 million distinct grams, 84 MB of heap in the writer and 2.8 s;
    with it, 9 to 11 MB and about 0.13 s (measured). `max_indexed_values` does not help: it counts strings, not their
    length.
  - Both are constants of the writer, not settings: no table needs another value, and a new one would act only on
    documents written after it. They are not part of the format either: a reader needs only `FF`, so a release can
    change them.
  - The grams are made while Lucene reads the string, never held as a list, and a repeated one is written once per
    document. A string counts once in `max_indexed_values`, and its grams follow it: a value that the document walk does
    not visit has none and is marked in `_trunc`, which `Cut⁺` covers. `max_exact_bytes` plays no part, so a path of
    long texts keeps a useful index.
- **Queries.** Each run of literal code points between wildcards, taken **after** unescaping, gives its 3-grams; the run
  at the end of the pattern has the end mark as its last code point, so `*son` reads `son` and `on‖FE`, and `*it` reads
  `it‖FE`. With at least one gram, `W` becomes `(AND of the grams ∨ FF) ∧ verified`: each candidate is verified in the
  doc values of `s:p` and `c:p` as above, so no term of the budget is spent. A pattern without a gram (`*a*`, `?b*`)
  uses the terms.
  - At most 32 grams, spread over the runs, are looked up in a segment (1.2 µs each, measured), and the 8 rarest are
    read. A gram that is absent ends the segment, but for its documents with `FF`.
  - With both a literal start and a gram the cheaper leads: the range of `lit` at 0.1 µs per term, or the rarest gram at
    2.3 µs per document. `mary.wood*@posteo.de` reads 5,582 terms in 1.2 ms from its literal start.
- **A shard's grams are used only when the path indexes in its commit data ([section 9.3](05-BUILDS-LIFECYCLE.md))
  contain, by nonce, a wildcard index of the schema on the path.** Then a segment without the field has no string of two
  characters or more there. In every other shard, those of the serving generation while the new one is built included,
  the terms are read. That a segment has the field proves nothing: a merge joins documents written with and without it.
  - The test is made **after** the reader is taken, against the nonces that the shard's writer maintains, and the writer
    drops a nonce before it writes the first document without its grams, as for the set of dedicated paths ([section
    10.3](06-READ-PATH.md)). A query that looked at the schema before a drop and took its reader after it would
    otherwise miss the documents written in between.
  - A release that does not support wildcard indexes writes documents without grams, and its commits do not name the
    index. After such a rollback the shard uses the terms until it is built again ([section
    9.3](05-BUILDS-LIFECYCLE.md)).
  - The index changes the cost of a query, never its result, so it is **not** one of the indexes that an expression uses
    ([section 10.1](06-READ-PATH.md)): its nonce is not in the fingerprint and no replica is excluded for its status.
    Each replica decides by its shards.
- **Cost** on disk: about the size of the strings of the path again (measured: 132 MB for 149 MB of distinct e-mails,
  beside 143 MB of `s:p`). Writes pay the grams of each new value: for a string of n code points, n − 1 terms beside the
  one of `s:p`.
- It is built and dropped as every path index ([section 9.4](05-BUILDS-LIFECYCLE.md)). `g:<n>:p` is part of format 1.0,
  as `x:<n>` is: the first release refuses the option and writes no such field, and the release that has wildcard
  indexes adds them without a change of format.

## 15. Data API coverage

| Data API | Index |
| :--- | :--- |
| `$eq`, `$in`, `$all`, `$ne`, `$nin` | section 5.3 |
| `$gt`, `$gte`, `$lt`, `$lte` | points and doc values at the exact path; numbers, strings, dates and booleans |
| `$exists`, `$size` | `_exists`, `n:p` |
| `$and`, `$or`, `$not` | boolean query, `$not` pushed down, at the logical level only |
| equality on arrays and sub-documents | `h:p`: the whole value at the exact path |
| positional paths (`a.0.b`) | catch-all fields: filters only |
| `$date`; `$uuid`, `$objectId` | `t:p`; strings, equal to the plain string |
| `_id` | partition key; equality is a point read (section 5.4) |
| sort on several paths, `skip`, limit, `findOne` with sort | [section 10.4](06-READ-PATH.md), on declared sort paths |
| `countDocuments` with `upperBound` | `SELECT count(*)`, bounded by `count_max_rows`; the failure past the bound plays the role of `moreData` |
| `estimatedDocumentCount` | `json_index_count` without a filter, read from per-segment statistics ([section 11](06-READ-PATH.md)) |
| `$lexical`, `$match`, `$vector` with `$binary` | [section 14](07-SEARCH.md) |
| `includeSimilarity`, `includeScores`, `includeSortVector` | `json_index_similarity(doc)`, `json_index_score(doc)` (section 5.2), phase 6; the sort vector is the one the client sent |
| document limits | the same definitions and defaults ([section 4.5](02-DOCUMENT-MODEL.md)), rejected at validation; differences below |
| hybrid search (`findAndRerank`), projection, update operators, `findOneAnd*`, `$vectorize` | not index features: coordinator or client |

Differences from the Data API:

- **Visibility**
  - writes are visible to index queries after the indexing and refresh delay, except point reads and `_id`
    equality; `"refresh": "wait_for"` covers unsorted filters ([section 6.4](04-WRITE-PATH.md));
  - sorted queries, counts and vector search find rows through one replica per range
    ([section 3.2](01-ARCHITECTURE.md)).
- **Filters**
  - `{"a": {}}` is equality with the empty object; the Data API adds no condition for it;
  - `{"a": [1, 2]}`, an array as an implicit `$eq`, is accepted; the Data API asks for `$eq`;
  - `$match` works on any path that has an analyzer and in any position that is not negated; the Data API has it on
    `$lexical` only;
  - `$wildcard` (section 5.6) is an addition: the Data API has no pattern operator. Against DSE Search three things are
    missing: patterns that ignore case, patterns on the words of an analyzed text, and regular expressions
    ([COMPARISON-DSE-SEARCH.md](COMPARISON-DSE-SEARCH.md)). None is designed, and the first and the last wait for a
    decision of the owner;
  - `_id` is accepted under `$or` and several times;
  - an empty `$in` under `$or` matches nothing; the Data API drops the clause;
  - `$uuid` elements of an array are typed strings; the Data API hashes them as objects.
- **Sort**
  - sort and aggregations work only on declared sort paths; the Data API sorts on any path in memory, up to 10,000
    matching documents;
  - sorted queries have a cursor and no limit of 10,000 sorted documents; one page returns at most
    `search_max_limit` rows;
  - `sort` can also be an array of single-member objects;
  - objects and arrays are groups of their own, unordered inside. Strings sort by UTF-8 bytes of their first 256
    bytes. Ties are broken by token and key;
  - BM25 scores use the statistics of the node that is searched.
- **Values**
  - `_id` is the partition key with its CQL type;
  - numbers are `long` or `double`; the Data API compares exact decimals. Two decimals that differ beyond the
    precision of a `double` are equal here, and a large decimal with a fraction is rounded, so it can compare below an
    integer that it exceeds ([section 4.4](02-DOCUMENT-MODEL.md));
  - several vector indexes per table, on any path, up to 8,192 dimensions by default; the Data API has one, on
    `$vector`, up to 4,096.
- **Limits**
  - strings longer than 1024 bytes are indexed by prefix and checked by the matcher; the Data API rejects strings
    over 8,000 bytes;
  - `max_document_bytes` counts bytes; the Data API counts characters;
  - `max_properties` counts the whole document, as the Data API does; its additional limit of 1,000 per object is not
    applied;
  - `max_indexed_values` (10,000, array elements included) is an additional limit: the Data API bounds properties
    and array lengths only;
  - `max_parsed_values` (100,000, the content of `_id`, reserved fields and vectors included) is another: it bounds the
    memory of a parsed document;
  - a text with more tokens than `max_analyzed_tokens` is accepted (section 5.5).
