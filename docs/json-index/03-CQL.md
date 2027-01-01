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

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 5, 15; section numbers are shared by all the documents.

## 5. CQL surface

### 5.1 Indexes

```sql
CREATE CUSTOM INDEX doc_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'sort_paths': 'age, name, address.city', 'dedicated_paths': 'status, createdAt',
                   'value_paths': 'attributes' };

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
  (`wildcard`, section 5.6), makes its paths value paths (`values`), or is a vector index ([section 14](07-SEARCH.md)).
  One index does one of the five.
- **Value paths** are objects whose members can be asked for by value, whatever their names, with `$hasValue` (section
  5.3). They are listed in `value_paths` when the index is created, or added later by a path
  index with `'values': 'true'`, phase 3, which builds a new generation. A value path is declared once: a second
  declaration, in either form, is rejected. The limit of **32** for a table, a constant, counts both kinds.
- **Vector index options**: `dimension`, which makes the index a vector index; `similarity_function`, `source_model`,
  `maximum_node_connections`, `construction_beam_width`; `code_type`, only `pq`; `code_bytes`; `traversal_codes`,
  `memory` or `disk`.
  [Section 14.2](07-SEARCH.md) defines them, and the client warnings of its `CREATE INDEX`: racks different from the
  replication factor, `dot_product` for vectors that are not unit length.
- **`id_format`** says what the partition key holds, for the order of `_id`. Absent, a value of the CQL type of the
  key, whatever the type is. `data_api`, its only value: the key is the `_id` of a document of the Data API, a type and
  a text in a `tuple<tinyint, text>`, and has the order of section 5.4. `CREATE INDEX` refuses it unless this is the
  type of the only partition key column. It is part of the definition, like a path list: an index with it is not equal
  to one without it. The name can change until the format is frozen.
- **What is built.** The release that introduces the index has every feature of this section. While the work goes on, a
  `path` with `wildcard`, `values` or vector options is rejected until its rows of the [plan](IMPLEMENTATION-PLAN.md)
  are built, with an `InvalidRequestException` that names the feature. No release has only a part of the features, so
  none is tested node by node. The index as a whole is: every node of the cluster must run a release that has it, and an
  unknown release is a rejection. Every HCD 2 build gossips the same release, so this check refuses older releases but
  cannot tell an HCD 2 build without the index from one with it: `json_index.allow_create` stays false until every node
  runs a release with the index, and a node without it is recovered as [section 21](09-OPERATIONS.md) says (K160). A
  table gets further sort paths later through path indexes with `sortable`. The documents have the fields of the sort
  paths from the creation of the index. The path of an index with `dimension` is a vector path for validation and for
  the walk ([section 14.2](07-SEARCH.md)).
- **Table restrictions** are in [section 2](01-ARCHITECTURE.md). Among them: a table with materialized views or a masked
  JSON column is rejected, and so are a view or a mask added while a JSON index exists.
- **Cost of changing it later.** Adding a sort path, with `sortable`, writes the documents of the table again in the
  shards that serve ([section 9.4](05-BUILDS-LIFECYCLE.md)): the read of the table and the indexing of a first build,
  on every replica at the same time. The replaced documents take about as much disk as the index until they are merged
  away. The other queries are answered meanwhile; a sort on the new path is refused by each replica until its own
  build ends. **Built first**: until there are generations (rows 8.4 to 8.6 of the [plan](IMPLEMENTATION-PLAN.md)) an
  index with an analyzer is built in the same way. Adding an analyzer, a wildcard index or value paths builds a new
  generation in groups of nodes, a rack at a time in the recommended deployment
  ([section 9.4](05-BUILDS-LIFECYCLE.md)): days on a large cluster, and a second copy of the index on the nodes that
  are building. **Dropping** a path index takes effect at once and needs no
  build; its disk space returns at the next build. The `sort_paths` of the document index cannot be dropped one by
  one. Declare sort paths and dedicated paths at creation. A vector index does not need a new generation.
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
  wins; the other is not built, reports `BUILD_FAILED`, and its reason is in `system_views.json_index_status` of every
  node. When the winner is dropped, a loser with `sortable` or with an analyzer is built, as if it were created then; a
  loser of the other kinds stays failed: the operator drops and recreates it. A new index with an analyzer that overlaps
  a loser is refused, as one that overlaps the winner. Two document indexes: the lowest id wins too, and the loser owns
  no directory and handles no write, but it is built when the winner is dropped ([section 2](01-ARCHITECTURE.md)). Two
  statements with the same index **name** leave one index: the options of the later statement win as a whole, nonce
  included, on every node ([section 9.3](05-BUILDS-LIFECYCLE.md)). A sort path and a vector index accepted at once on
  the same path follow the rule of the lowest id too, and the builder of documents and `Index.validate` also ignore the
  losing index: its path is not a sort path, or not a vector path. A losing vector index does not count for the vector
  paths when the winner is dropped either, until it is created again.
- `CREATE INDEX` returns when the schema has propagated, before anything is built. `system_views.json_index_status`
  shows, per index, its state, progress and reason on the node that answers, and its state on the others as that node
  knows it ([section 21](09-OPERATIONS.md)). Generation, format, estimated end and a summary, "usable at `LOCAL_QUORUM`
  in datacenter X", come later ([section 8.2](04-WRITE-PATH.md)).
- **How a client knows that an index answers.** Not at once, also on an empty table: each node first opens its shards.
  Until a replica is ready, the queries that need it fail with the reason `INDEX_BUILD_IN_PROGRESS`; point reads work.
  A client repeats `SELECT key FROM t WHERE expr(idx, '{}') LIMIT 1` until it does not fail, at `ALL` to know it of
  every replica of the ranges read. The same after a `TRUNCATE`. No table of `system` lists a JSON index as built.
- **Quote the name of an index** that is made from the name of a table. An index name is unique in its **keyspace**, and
  an unquoted one is lower-cased: with the tables `docs` and `"Docs"`,
  `CREATE CUSTOM INDEX IF NOT EXISTS Docs_idx ON "Docs" ...` finds `docs_idx`, the index of the other table, succeeds
  and creates nothing.
- **`indexed_paths` or `excluded_paths`** say which paths of the documents the index has; without them it has every
  path (`max_paths` and `dedicated_paths` only choose the fields that a path goes to). An index has one of the two, not
  both, and like the other options they never change: another list is another index.

  | Option | Indexed |
  | :--- | :--- |
  | none, or `'indexed_paths': '*'` | every path |
  | `'indexed_paths': 'name, address.city'` | `name`, `address.city`, everything below them, and the fields that start with `$` |
  | `'excluded_paths': 'notes, address.geo'` | every path but `notes`, `address.geo` and everything below them |
  | `'excluded_paths': '*'` | the fields that start with `$` |

  - An entry covers everything below it, and the elements of an array are at the path of the array: `address.geo` also
    excludes that member of each object of an array `address`. Of two entries of which one is below the other, the
    shorter one counts.
  - `_id` is accepted in both lists and changes nothing: it is the partition key, and is queried in every index.
    `$vector`, `$vectorize` and `$lexical` have their existence term unless `excluded_paths` names them, as in the Data
    API: a non-empty `allow` adds the three to the list, `deny: ["*"]` keeps them, and another `deny` leaves out those
    that it names.
  - **An excluded value is one that the document does not have**, for everything the index does: it has no term, no sort
    key and no part in the hash of a container around it, and the matcher compares the documents without it. So
    `{"address": {"street": "x"}}` finds a document whose address has that street and an excluded `geo`, and
    `{"address": {}}` one whose address has nothing but a `geo`.
  - **What is not indexed cannot be named**: a filter of any operator, `$exists` and `$size` included, or a sort on such
    a path is an error, never an empty answer. So is a literal with an excluded member, `{"address": {"geo": ...}}`,
    also in an `$in`, `$nin` or `$all`: no document would be equal to it.
  - With `indexed_paths`, a path **above** an entry is not indexed: with `address.city`, a filter on `address` is an
    error. With `excluded_paths` it is, without the members that are excluded.
  - **An all-digit segment** is a position or the name of a member, as in a query. With `excluded_paths`, a path of a
    query is an error when one of its readings, position or name, is excluded: with `address.geo`, `address.0.geo` is.
    With `indexed_paths` it must be in the list as it is written: with `address.city`, neither `address.0.city` nor any
    other path through an array at `address` is indexed; with `tags.0`, a filter on `tags.0` or below it finds arrays
    and objects, and one on `tags` or `tags.1` is an error. An array of which a position is in the list is indexed as a
    whole, so the limits bind on all of it.
  - **The limits of [section 4.5](02-DOCUMENT-MODEL.md) do not bind on excluded values**, nor do the rules on `$` names,
    extended values and unrepresentable numbers. Those of the text as a whole do: `max_document_bytes`,
    `max_parsed_values`, which bounds the memory of the parser, valid JSON of at most 1,000 nested levels, no duplicate
    member and no lone surrogate.
  - A path of `sort_paths`, `dedicated_paths` or `value_paths`, and the `path` of a path index with `sortable` or
    `dimension`, must be indexed: `CREATE INDEX` refuses it otherwise.
- `CREATE INDEX` of a path index that needs a generation gives a client warning when the cluster has several
  datacenters and `system_distributed` does not use `NetworkTopologyStrategy` ([section 9.4](05-BUILDS-LIFECYCLE.md)).

**Path lists** (`sort_paths`, `dedicated_paths`, `value_paths`, `indexed_paths`, `excluded_paths`, `path`):

- entries are separated by commas; spaces around an entry are dropped; an empty entry is an error;
- an entry is a path in the escaped form of section 5.2, with three more escapes, valid only in options: `&,` a
  comma, `&*` a literal `*`, `& ` (ampersand, space) a space at the start or the end of a name;
- a segment `*` is allowed only in the `path` of an index with an analyzer (section 5.5); a `*` inside a longer
  segment must be written `&*`, unescaped it is an error;
- `sort_paths`, `dedicated_paths` and `value_paths` accept no all-digit segment, no `_id`, and no segment starting
  with `$`; `path` accepts `$lexical` (analyzer) and `$vector` (vector index) besides. The `path` of a wildcard index,
  or of an index with `values`, follows the rule of `dedicated_paths`. A path of `value_paths` may be in any other
  list but `excluded_paths`;
- `indexed_paths` and `excluded_paths` accept all-digit segments, `_id`, and `$vector`, `$vectorize` and `$lexical`
  alone in their entry; no other entry may start with `$`. They also accept a path that no valid document has, which
  changes nothing: below `_id`, with a later segment that starts with `$`, or over `max_depth` or `max_path_length`. `*`
  is accepted as the only entry; `'indexed_paths': '*'` is the default, and the schema does not keep it. An empty list is
  an error whose text gives the two alternatives: omit the option to index every path, or use `'excluded_paths': '*'` to
  index none;
- the schema keeps each list in its **normalized form**: the entries in the order of the statement, separated by a comma
  and a space, escaped where the rules above need it and nowhere else. A list that was not given is absent. This is what
  a client reads, in the map `options` of `system_schema.indexes`, in the metadata of the drivers and in `DESCRIBE`:
  `'price,address.city ,a&.b, c&,d'` reads back as `price, address.city, a&.b, c&,d`, four paths. To read a list, split
  it at the commas that no `&` escapes (`&&` is an escaped `&`), drop the space after each comma, and replace `&,` and
  `&*` by the character alone, and `& ` by a space: the result is the path as the `sort` and the filters of section 5.2
  write it, with `&.` and `&&` kept. The sort paths of a table are those of the document index and the `path` of each
  index with `sortable`;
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
  expression. The coordinator checks the final bytes, since the serializer checks them only with an assertion. The
  prefix below takes 34 bytes, and 33 more for each path index that the expression uses, so the JSON has at most
  **65,501 bytes** of UTF-8, cursor and query vector included.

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
| `refresh` | `"wait_for"` | all; for what a `sort` then sees, [section 10.4](06-READ-PATH.md) | [section 6.4](04-WRITE-PATH.md) | 1 |
| `strict` | boolean, default false | all | fail with `INDEX_RANGE_INCOMPLETE` instead of using a range that is not completely indexed ([section 10.6](06-READ-PATH.md)). Refused until row 4.3 of the plan | 1 |
| `degraded` | boolean, default false | unsorted filters | [section 10.5](06-READ-PATH.md); an error together with `"strict": true` | 2 |
| `sort` | object or array | rows | below | 4 |
| `after` | array | `sort` on paths | cursor ([section 10.4](06-READ-PATH.md)); not with `skip` | 4 |
| `skip` | integer | `sort` on paths | [section 10.4](06-READ-PATH.md) | 4 |
| `max_count` | integer, 1 to 2147483647 | `json_index_count` | the answer is the lower of the count and this value, and each replica stops there ([section 11](06-READ-PATH.md)). An error with `sort`; no effect on any other statement | 4 |
| `route` | string | `sort` on paths | `"new"`, or a value returned before ([section 10.4](06-READ-PATH.md)) | 4 |
| `rerank_factor` | number, 0.5 to 10 | vector sort, `$hybrid` | multiplies the candidates of the vector search and the extra rows read for their exact similarity ([section 14.2](07-SEARCH.md)) | 6 |
| `candidates` | integer, or object with one integer for each of the two paths; from 1 to `search_max_hybrid_candidates` (100), or `search_max_limit` or `vector_max_limit` when lower | `sort` with `$hybrid` | rows that each side gives, 50 by default ([section 14.3](07-SEARCH.md)) | 6 |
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
            | "{" text "}"                                     alone in its operand, section 5.5 or 5.7
operator    = ( "$eq" | "$ne" ) ":" literal
            | ( "$gt" | "$gte" | "$lt" | "$lte" ) ":" ordered
            | ( "$in" | "$nin" ) ":" "[" [ literal { "," literal } ] "]"
            | "$all" ":" "[" literal { "," literal } "]"
            | "$exists" ":" boolean
            | "$size" ":" integer
            | "$hasValue" ":" literal                          a member of the object has this value
            | "$elemMatch" ":" ( filter | "{" elemop { "," elemop } "}" )
                                                               one element meets them all, section 5.8
            | pattern
elemop      = "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$size" as in operator, or pattern;
              or "$elemMatch" alone
pattern     = "$wildcard" ":" string                           section 5.6
            | "$regexp" ":" string                             section 5.7
            | "$fuzzy" ":" ( string | object )                 section 5.7
text        = "$match" ":" string                              section 5.5
            | "$phrase" ":" ( string | object )                section 5.7
            | "$word" ":" "{" pattern "}"                      section 5.7
ordered     = number | string | boolean | extended
literal     = null | ordered | array | object
extended    = { "$date": n } | { "$uuid": "s" } | { "$objectId": "s" }
```

Everything else is an error, with the JSON path that failed. In particular there is no `$nor` or `$regex` (the operator
is `$regexp`, section 5.7). `$wildcard` and `$hasValue` are part of phase 1. `$elemMatch`, `$fuzzy` and `$regexp`
come at the end of phase 2, `$match`, `$phrase` and `$word` are phase 3, `json_index_count` phase 4, `json_index_aggs`
phase 5; until each is built it is rejected with an error that names the feature, as are the keys of later phases.

**Not built yet**: `$elemMatch` (rows 7.17a to 7.17c of the [plan](IMPLEMENTATION-PLAN.md)), `$fuzzy`, `$regexp`,
`$phrase` and `$word`. The parser refuses them, `$elemMatch` as an "Unknown operator".

- **An object as operand** is decided in this order:
  1. empty: equality with the empty object;
  2. one member, named like an extended value: the extended value; an invalid content is an error;
  3. a member name starts with `$`: every name must be an operator, otherwise an error (`{"$gte ": 5}`,
     `{"$gt": 1, "x": 2}`), and `$match`, `$phrase` or `$word` must be the only one;
  4. otherwise a sub-document: equality with the whole object.
- **Inside a literal** a member name starting with `$` is legal only in an extended value. An operator object is not
  a literal: `{"a": {"$in": [{"$gt": 1}]}}` is an error. `$binary` is not a filter literal.
- **`$not`** exists at the logical level only and takes one filter: `{"$not": {"a": 1, "b": 2}}` negates the
  conjunction, `{"a": {"$not": ..}}` is an error, `{"$not": {}}` matches nothing. The logical level includes the operand
  of an `$elemMatch` that is a filter.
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

**Paths** in a filter, a sort and the options are in the Data API's escaped form (the key of a `$match`, a `$phrase` or
a `$word` is a path list, section 5.5, so the parser reads a key after its operand): segments separated by `.`; `&.` is
a literal `.`, `&&` a literal `&`; any other character after `&`, or none, is an error. `a.` and `.a` have an empty
segment. The path `""` is an error. A segment that starts with `$` is an error, except these top-level fields:

| Path | Accepted |
| :--- | :--- |
| `$vector`, `$vectorize`, and the path of an existing vector index | `$exists` |
| `$lexical` | `$exists`; `$match`, `$phrase` and `$word` with a path index on it |
| any path below one of them | nothing |
| a path that `indexed_paths` or `excluded_paths` leaves out (section 5.1) | nothing |
| `_id` | section 5.4; nothing below it |

**Limits**, checked by the coordinator:

| Limit | Default | Counts |
| :--- | :--- | :--- |
| `max_in_values` | 100, at most 1,000 | values of one `$in`, `$nin` or `$all` |
| `max_filter_properties` | 64, at most 100 | operators in the filter as written, each implicit `$eq` included, `$elemMatch` and those inside it too |
| `max_filter_objects` | 256, at most 1,000 | filter objects as written, empty ones included: the value of `filter`, each member of an `$and` or `$or`, the operand of each `$not` and of each `$elemMatch` that is a filter |
| segments of one path that can be an array position | 4, a constant | canonical all-digit segments (`0`, `17`) as written, in the whole path from the root: those in the paths of the `$elemMatch` operators around it are included. Each can be a position or a member name (section 5.3) |
| `max_filter_depth` | 16 | nested `$and`, `$or`, `$not`, `$elemMatch`, as written; one directly in `filter` has depth 1 |
| `max_pattern_bytes`, `max_filter_patterns` | 256, at most 1,000; 4, at most 16 | bytes of one pattern or `$fuzzy` value; `$wildcard`, `$regexp` and `$fuzzy` operators in the filter, those in a `$word` included (sections 5.6, 5.7) |

A replica applies the largest values that the settings allow, as constants: 1,000 values in a list, 100 operators, 16
of them patterns, patterns of 1,000 bytes and 1,000 filter objects, which also bound the depth as written to 1,000. A
parsed filter has therefore at most 100 conditions on any node and, since a group has at least two members, at most 99
levels of groups: code that goes through it can be recursive.

**Sort.** `{"age": -1, "name": 1}`, or `[{"age": -1}, {"name": 1}]` for clients that do not keep the order of members.
Each object of the array has one member.

| Value of the key | Sort |
| :--- | :--- |
| `1` or `-1` | by a sort path, in the order listed; a path appears once |
| string | BM25 on a path with an analyzer (section 5.5); an error on any other path. It returns the rows with **any** word of the string; a `$match` in the filter requires all of them ([section 14.1](07-SEARCH.md)). At most `search_max_sort_words` tokens, 64 by default, repeated ones included; the error names the setting |
| object, under the key `$search` | BM25 over one or more paths with analyzers, with a weight for each (below). Designed, not built: phase 6 |
| array of numbers, or `{"$binary": "<base64 of big-endian float32>"}` | vector search on the path of a vector index. `$binary` is the recommended form, for production and benchmarks; numbers are for demonstrations and quick tests ([section 4.3](02-DOCUMENT-MODEL.md)). The path chooses the index when the table has several. The rows come in the order of their exact similarity; which rows they are is approximate ([section 14.2](07-SEARCH.md)) |
| object, under the key `$hybrid` | a text and a vector together: `{"$hybrid": {"<text path>": "<text>", "<vector path>": <vector>}}`. Exactly one of each, on any two paths, in the form that each has as a sort of its own. The rows of both are ordered by their places in the two lists ([section 14.3](07-SEARCH.md), with all the refusals). Rows are counted, not vectors: many rows with one vector, as boilerplate or empty texts give, can fill the vector list. A filter that leaves them out, or more `candidates`, is the answer. Designed, not built: phase 6 |

The query vector follows the rules of a stored vector ([section 14.2](07-SEARCH.md)): exact length, finite components of
at most 1E17 in absolute value and, with `cosine`, not effectively zero (a component above 1E-6 in absolute value).

A BM25 or vector key, `$search` and `$hybrid` included, must be the only key. `{}` and `[]` mean no sort. Anything else
is an error.

**Ranking over several paths** (designed, not built: phase 6, after the BM25 sort on one path). Until it is
built the key `$search` is refused.

```
search = "$search" ":" "{" "query" ":" string ","
                           "path" ":" ( string | "[" string { "," string } "]"
                                      | "{" string ":" weight { "," string ":" weight } "}" )
                           [ "," "matchCriteria" ":" ( "any" | "all" | integer ) ] "}"
```

| Member | Default | Meaning |
| :--- | :--- | :--- |
| `query` | required | the text, analyzed by the query analyzer of each path |
| `path` | required | 1 to 16 paths, each the **whole** `path` option of one index with an analyzer (section 5.5); a path appears once. An object gives a weight to each, a number from 0.01 to 100; without one the weight is 1 |
| `matchCriteria` | `"any"` | how many words of the query a row must have, in any of the paths: one, all of them, or at least this many, an integer from 1. An integer above the number of words means all |

The score is in [section 14.1](07-SEARCH.md), the rules on paths and analyzers are in section 5.5.

**`$not` is not a logical complement.** As in the Data API it is pushed down to each operator: `$eq`↔`$ne`,
`$in`↔`$nin`, `$gt`→`$lte`, `$gte`→`$lt`, `$lt`→`$gte`, `$lte`→`$gt`, `$and`↔`$or`; `$exists`, `$size`, `$hasValue`,
`$elemMatch`, the patterns and the operators on analyzed text become their negation, and `$all` becomes "lacks at least
one of the values". So `{"$not": {"a": {"$gt": 5}}}` does not match a row without `a`. Two `$not` cancel out.

A row whose document is null, invalid or deleted matches **nothing**, negations included.

**Errors** are `InvalidRequestException`s raised on the coordinator. On a replica the expression is parsed when it is
executed, never while the message is deserialized, so a replica that cannot evaluate it answers with a failure
instead of dropping the message; an index the replica does not know fails with `INDEX_NOT_AVAILABLE`, and so does an
expression that the replica cannot parse although its coordinator could: another replica may. The index has
three `RequestFailureReason` codes of its own: `INDEX_OVERLOADED`, `INDEX_RESULT_TOO_LARGE`,
`INDEX_RANGE_INCOMPLETE` (a change, [section 13](10-PROJECT.md); older peers decode an unknown code as `UNKNOWN`).
A search verb that reaches a node which has opened no JSON index fails with `INCOMPATIBLE_SCHEMA`, since the node cannot
read the message.

**The client warnings of the index.** An answer that can miss rows, or a count that is an estimate, comes with a
warning for each cause, once for each response. All start with `The answer of the JSON index `, a **contract** like the
beginnings of the messages below; a test pins each whole sentence. `<name>` is the name of the index.

| Warning | When |
| :--- | :--- |
| `The answer of the JSON index <name> can miss rows received by an import or a repair until they are indexed` | a replica whose answer was used has received sstables of few rows that its index does not have yet ([section 10.6](06-READ-PATH.md)), at every consistency level; for a sort, only when no other replica has the range complete. A build that was stopped, or whose sstables an import or a repair left when it failed, does not start again by itself: the operator sees it in `IncompleteRanges` ([section 9.1](05-BUILDS-LIFECYCLE.md)) |
| `The answer of the JSON index <name> can miss rows written while a replica was down, until its hints are delivered` | a sort or a count, when the only replica left for a range was down and still waits for its hints ([section 10.6](06-READ-PATH.md)). Not for a sort that searches several replicas of the range |
| `The answer of the JSON index <name> can miss rows with a lower score: a replica gives <n> of them at most, search_max_limit, and too few match` | a BM25 sort, when many rows were changed or deleted and the index of the replica searched does not show it ([section 14.1](07-SEARCH.md)) |
| `The answer of the JSON index <name> has <n> rows with the score of a part of their text: the rest, after max_analyzed_tokens, is not indexed` | a BM25 sort that returns such rows; no row is missing ([section 14.1](07-SEARCH.md)) |
| `The answer of the JSON index <name> can miss up to <n> rows whose documents the sort cannot place` | a sort by path, when every replica of a range has more cut or rejected documents than a request may read ([section 10.4](06-READ-PATH.md)). Two replicas can count the same document |
| `The answer of the JSON index <name> can miss up to <n> rows: their documents have no indexed text` | a BM25 sort, for the documents over a limit, rejected, or waiting to be indexed again that the filter can match ([section 14.1](07-SEARCH.md)). Two replicas can count the same document |
| `The answer of the JSON index <name> can be off because of <n> documents: the index cannot tell whether they match, and they are too many to be read` | `json_index_count`, when a replica whose answer was used has more documents that its index cannot decide on than a request may read ([section 11](06-READ-PATH.md)), unless `max_count` is reached without them |

A read that fails for a reason of the index has another one, `The read of the JSON index <name> failed: <reasons>`, also
a contract, pinned by a test ([section 10.6](06-READ-PATH.md)). `<name>` is that of the index in `expr(...)`, also when
the index that is not ready is a path index that the expression uses.

A sort with `$hybrid` has the warnings of a BM25 sort and those of a vector sort.

A read by key has no warning: it does not use the index. The warnings of `CREATE INDEX` and `ALTER TABLE` are not
about an answer and have their own texts.

**What a client can rely on to tell the errors apart.** The class of the exception, and these beginnings of the message,
which are a **contract**: a later release changes none, and a test pins each. The text after them is for people and can
change, but for the name of the setting in a query that is too expensive (below).

| The message of an `InvalidRequestException` starts with | Cause |
| :--- | :--- |
| `Invalid document for the JSON index ` | the document of a write is refused ([section 4.5](02-DOCUMENT-MODEL.md)) |
| `The expression of the JSON index ` | the JSON of `expr` is refused, a null, unset or empty value included |
| `The query of the JSON index <name> is too expensive: ` | the query was run, and needs more than a limit allows because of what it asks |

A refused sort goes on with the name of the index and ` has a sort: `; a client that can sort the rows itself does so
for any message that has both.

**A query that is too expensive** is one that needs less only when it is changed: another replica has about the same
data and, in general, the same limits. The client is to change it, not to send it again. The message goes on with the
limit, its setting with the value, and what to change:

- `its patterns read more strings in a shard than json_index.max_pattern_terms allows (10000000 on the coordinator, a
  replica can have less): start the pattern with the first characters of the strings, or add a selective condition`. The
  replica that refuses sends only a code, so the value is that of the coordinator;
- `a page of its sort needs more than json_index.search_merge_space (67108864 bytes on the coordinator): use a
  lower LIMIT or skip, or a smaller page`;
- `its filter matches or not by values that the index does not have in full, such as long strings, and a page of its
  sort may read json_index.max_rejected_candidates (10000 on the coordinator) rows for them: add a selective condition
  that the index can decide`.

**The name of the setting is part of the contract too**: a client tells these causes apart by it, for example to sort
the rows itself only for `json_index.max_rejected_candidates`. Each reason has the name of its own setting, written
`json_index.<setting>`, and of no other; a cause added later comes with a setting of its own and names it in the same
way. A test pins it for each cause.

The first replica that says so (`INDEX_RESULT_TOO_LARGE`) ends the statement at any consistency level, unless the
answers already there are complete, or a count has reached its `max_count`. A statement that has failed before for
another reason, such as a range without a replica left or too many tombstones, keeps that one. The error counts as an
invalid request, not as a failure of the reads. No room, too many statements, an index that is not available and a
timeout are not such errors: they can pass without a change of the query.

Any other read that fails on a replica is a `ReadFailure`. **Version 4 of the native protocol carries the number of
failures and no codes**: only the text of the error and the warning of the response tell an index that is building from
one that is overloaded ([section 10.6](06-READ-PATH.md)). Version 5 carries a code for each replica:
`INDEX_NOT_AVAILABLE` 6, `INDEX_BUILD_IN_PROGRESS` 503, `INDEX_OVERLOADED` 505, `INDEX_RANGE_INCOMPLETE` 507; 506,
`INDEX_RESULT_TOO_LARGE`, is sent only between nodes. A read that runs or waits when its table is dropped fails with
`UNKNOWN_TABLE` 501, as one that comes after the drop, and with `INDEX_NOT_AVAILABLE` when only the index is dropped.

**Version gates.** DDL is gated on the minimum version of the cluster. `Gossiper.getMinVersion()` does not give it for a
minute counted from the first question; the oldest release of the nodes in gossip and in the ring is then used, and a
node whose release is unknown is a rejection that names it. A query is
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
| `LIMIT` | page or top-K size; required with `sort`, where `LIMIT + skip` is at most `search_max_limit`; with `$hybrid` at most the sum of the candidates |
| page size without `sort` | native paging. The paging state holds the last key and what is left of `LIMIT`, nothing of the index or of the coordinator: the next page can be asked of another node, with the same statement and values. A row that starts to match behind that key is not returned |
| page size with `sort` | the rows of a page, in rows only; the paging state of the driver continues after its last row ([section 10.4](06-READ-PATH.md)). Without one all `LIMIT` rows return in one page. BM25, vector and hybrid sorts have one page, whatever its size, and refuse a paging state |
| `PER PARTITION LIMIT` | no effect |
| `SELECT DISTINCT` | rejected with `expr` |
| `expr` under a CQL `OR`, at any depth and at every consistency level; CQL `ORDER BY` with `expr` | rejected: the index would select the rows of one branch only. `$or` in the filter is the way to write it |
| `SELECT count(*)` and every other aggregate, `GROUP BY`, user-defined aggregates | computed on the row path over at most `count_max_rows` (default 1000) matching rows, in the whole statement; for a paged `GROUP BY` without `OFFSET`, on each client page, so smaller pages get past the bound. The read asks for one more, and the query fails beyond it; the message points to `json_index_count` ([section 11](06-READ-PATH.md)) in place of `count(*)`, and to smaller pages for a `GROUP BY`. Rejected with `sort`. Point reads, the reads of the keys of `_id` included, are not bounded |
| `json_index_count(doc)`, `json_index_aggs(doc)` | [section 11](06-READ-PATH.md). Approximate; [section 10.5](06-READ-PATH.md) says how a count can differ. An exact count is `SELECT count(*)` with the expression: the rows are checked, at most `count_max_rows` of them. `"verify"` is not accepted with `json_index_count` yet. A user function `json_index_count(text)` of the keyspace is used in its place for a column; with a literal as argument the call is ambiguous |
| `json_index_similarity(doc)`, `json_index_score(doc)` | a `float` per row, beside any other selected column: the exact similarity of a vector sort, computed from the vector in the row, the score of a BM25 sort, both with `$hybrid` ([section 14](07-SEARCH.md)). An error with any other query, with `DISTINCT`, and on any column but the indexed one. `json_index_score` is built, `json_index_similarity` comes with the vectors in phase 6 |
| `json_index_lexical_rank(doc)`, `json_index_vector_rank(doc)` | an `int` per row: its place, from 1, in the list of that side of a sort with `$hybrid`, null when it is not in the list ([section 14.3](07-SEARCH.md)). An error with any other query, with `DISTINCT`, and on any column but the indexed one. Phase 6 |
| `json_project(doc, '<projection>')` | the part of the document that the client wants, a `text`, beside any other selected column, with or without `expr`: see below. Built |
| any projection | allowed: the expression adds the JSON column to the columns the replicas read |

**Why other columns are rejected above `ONE`.** The JSON that matches may be on replica A only and `other = 1` on
replica B only. The merged row matches, but A drops it for the other column, and B's index does not select the key:
the row would be missing without a sign. The replicas cannot disagree on the primary key of a row, so clustering columns
can be restricted at every level. The level is known at execution, so the check runs there.

**A part of the document**: `json_project(doc, '{"name": 1, "address.city": 1}')`. A scalar function like the others, on
any `text` value that holds a JSON object, in a table with or without the index; its second argument is a literal, a
bind marker or a column. **It runs on the coordinator**, on the rows that the replicas returned: it saves bytes between
the coordinator and the client, and the parsing there, but nothing between the replicas and the coordinator, nor the
read of the cell from disk (row 4.16 of the [plan](IMPLEMENTATION-PLAN.md)).

| Projection | Result |
| :--- | :--- |
| `{"a": 1, "b.c": 1}`, or `true`, or any number but 0, by its digits: `1e-400` includes | these paths only, and `_id` |
| `{"a": 0, "b": {"c": false}}` | everything but these paths, `$vector`, `$vectorize` and `$lexical` |
| `{"a": {"$slice": 2}}`; `-2`; `[1, 3]`; `[-3, 2]` | of the array at `a` the first 2 elements; the last 2; 3 after the first one; 2 from the third last. Another value is kept. It is neither an inclusion nor an exclusion: alone it keeps the other fields |
| `"_id": 0`, `"$vector": 1`, ... beside any of them | `_id` is left out, the reserved field included. They do not decide the kind either: `{"_id": 1}` alone is everything but the reserved fields |
| `{}` | everything but the reserved fields |
| `{"*": 1}`, `{"*": 0}`, alone | the whole document; `{}` |

- **Paths** are those of a filter, with the same escapes, and the same refusals: a segment that starts with `$`, a path
  below `_id` or a reserved field. A path goes through arrays to each of their elements. An all-digit segment is the name
  of a member only, never a position. An object on the way stays when nothing of it is wanted, as `{}`, and so does a
  scalar on the way. To the function an extended value such as `{"$date": 5}` is an object.
- **Errors**, all invalid requests that name the function: a projection that both includes and leaves out, a path given
  twice or with one above it, a null projection, one of more than 65,535 bytes; a document that is not valid JSON, or
  not an object, also when the fault is in a part that is left out. In a selection a literal projection is checked when
  the statement is prepared, a bound one at each execution, also without rows. A null or empty document gives null.
- **The copy** has no white space between the values and is otherwise what the document has: the order of the members,
  numbers (`1.0`, `1e400`), escapes, and both members of a name given twice, which are projected alike, so the last one
  still wins. It is made while the document is parsed, without a tree, by the parser of the index, with its bound of
  1,000 nested levels. A literal or bound projection is parsed when an execution or a page starts, not for each row;
  one from a column is parsed for each row.
- **A user function** `json_project(text, text)` of the keyspace makes `json_project(doc, '...')` and
  `json_project(doc, ?)` ambiguous, an error, also for a statement that used the user function before the upgrade. The
  name of the keyspace tells them apart: `ks.json_project(...)` or `system.json_project(...)`.
- **A masked column**, in a table without the index, gives the function the masked value. Without `UNMASK` the
  statement fails with "invalid document", unless the mask is null or a JSON object.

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
| `M(p, v)` | object at `p`, a **value path** (section 5.1), has a member with the value `v`, of any type | term of kind "member" in `_any`, exact at any length but for a collision of 128 bits ([section 4.7](02-DOCUMENT-MODEL.md)) | the same |
| `N(p, n)` | array at `p` has `n` elements | point query on `n:p` | term of kind "length" in `_any` |
| `X(p)` | path `p` exists | term `PT(p)` in `_exists` | the same |
| `R(p, op, v)`, number | value at `p` is a number in the range | range on `d:p`, by the table of [section 4.4](02-DOCUMENT-MODEL.md) | one interval of `_anyn`, the same bounds |
| `R(p, op, v)`, date | the same, a date | range on `t:p` | one interval of `_anyn` |
| `R(p, op, v)`, string | the same, a string | term range on `s:p` | term range on `_any` between the ends of (path, "value", tag `50`) |
| `R(p, op, v)`, boolean | the same, a boolean; false before true | the set of the at most two terms inside it, in `b:p` | the set of the at most two terms inside it, of kind "value", in `_any` |
| `RE(p, range)`, string | array at `p` has a string element in the range | term range on `c:p`, between `50 ‖` the bounds | term range on `_any` between `50 ‖` the bounds after (path, "element") |
| `RE(p, S)`, any type | array at `p` has an element in the set `S` of typed values | terms of `c:p`, section 5.8 | terms of kind "element" in `_any`, section 5.8 |
| `EM(p, F)` | array at `p` has an element that passes the filter `F` | section 5.8, on the catch-all fields | the same |
| `Cut(p)`, `Cut⁺(p)`, `CutX(n)` | content is incomplete | one set query on `_trunc` ([section 4.5](02-DOCUMENT-MODEL.md)) | the same |
| `U` | JSON is valid, or was too long to be parsed | term in `_doc` | the same |

- **Types do not mix**: `V` and `R` match only values of the operand's type. A path that holds a string in one row and
  a number in another needs nothing special. An unrepresentable number is in no block but `X`. A `$uuid` or an
  `$objectId`, in a document or as an operand, is a string for both: it equals the string of its text in lower case and
  is ordered as that string.
- **Two bounds on one path are one range.** The `$gt`, `$gte`, `$lt` and `$lte` of one conjunction on one path, with
  operands of one type, are one `R` on the intersection of their ranges, `_id` included: `{"a": {"$gte": 1, "$lt": 5}}`
  reads the values between 1 and 5, not two halves of the field to intersect, and is estimated at its matches. No match
  is lost: a document has one value at a path (of a name given twice the last one wins,
  [section 4.3](02-DOCUMENT-MODEL.md)), and an ordered operator compares that value and not the elements of an array
  (table below, section 5.8), so a document that the matcher accepts has a value inside every range. `[0, 10]` passes
  neither bound of the example. Bounds of two types stay two clauses, which no document satisfies; an empty
  intersection selects nothing. Ranges in a disjunction, in two groups or inside an `$elemMatch` are not joined here:
  section 5.8 joins those on one element in its own way.
- **Capped strings.** A literal **shorter** than `max_exact_bytes` equals a term only when the whole strings are equal,
  so `V`, `E` and exclusive range bounds are exact. A longer or equal literal is replaced by its prefix: `V` and `E`
  then give false candidates, and a range bound becomes inclusive. A count reads the rows of the documents that match
  or not by such a prefix ([section 11](06-READ-PATH.md)).
- **Catch-all numbers and dates in ranges.** `_anyn` names the path by 63 bits of its hash, so a range on a catch-all
  path can have false candidates: the numbers or dates of another path whose hash starts with the same 63 bits. Such a
  pair is found with about 10^10 hashes.
- **A known position on a catch-all path.** The terms of `_any` for a value below an array do not have its positions in
  their hash ([section 4.7](02-DOCUMENT-MODEL.md)). A segment of the path of an operator that can be a position is
  therefore looked up in two ways: `addr.3.city` is the term of `addr.*.city` with the position 3, or the term of a
  member named `3`. A document has at most one of the two. A path from the root with four such segments, the most that
  is accepted (section 5.2), has 16 readings; a block on `_any` is the OR of them, and a negation subtracts them all.
  For each segment of the shard and each kind, a reading is first tested with one seek at `H16(PA) ‖ kind`: when no term
  begins so, it is left out. Usually one reading remains, so a set of 1,000 values costs 1,000 lookups and not 16,000. A
  segment of 2,097,152 or more is a member name only.
  - Equality, `$in`, `$size` and booleans look up whole terms. A range of strings or a pattern reads the terms of
    **every** position and drops those of the others, so it costs up to the length of the array more. What it reports as
    cost and as row estimate adds up the terms of the wanted position alone, among the 256 that are counted, and is
    scaled by them: otherwise a worse clause could lead.
  - `{"tags": "a"}` names the array itself. Its element terms have no position unless the array is inside another one,
    and it costs what it did.
  - `_anyn`, `_exists`, `_null` and `_trunc` have one form, the path as written: `$exists`, null, ranges on numbers and
    dates, and the marks of `Cut` need no second lookup.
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
| `$gt` `$gte` `$lt` `$lte` | number, string, boolean, date | `R ∨ Cut` | a bound that is a capped string, a large `long` or 2^63 | the value has the type of the operand and compares as asked. Elements of an array are not looked at: `$elemMatch` does that |
| `$exists: true` | | `X ∨ Cut` | none | the path exists; `null` exists |
| `$size` | n | `N ∨ Cut` | none | the value is an array of `n` elements |
| `$elemMatch` (not built yet) | section 5.8 | `RE ∨ Cut⁺` or `EM ∨ Cut⁺` | as the operators inside; any row when the condition is left to the matcher (section 5.6) | the value is an array, and one of its elements passes the whole operand |
| `$hasValue` | any literal | `M ∨ Cut⁺` on a value path, `X ∨ Cut` on any other | none; on another path any row that has the path | the value is an object, and one of its members, at any name, has a value equal to the operand as a whole |
| `$match`, `$phrase`, `$word` | section 5.7 | sections 5.5, 5.7 | none; for `$word` any row when the condition is left to the matcher | sections 5.5, 5.7 |
| `$wildcard` | pattern | section 5.6 | capped string; any row when the condition is left to the matcher (section 5.6) | a string at the path, or a direct string element of an array there, matches the whole pattern |
| `$regexp`, `$fuzzy` | section 5.7 | as `$wildcard`, section 5.7 | as `$wildcard` | a string at the path, or a direct string element of an array there, passes the test |
| not `$wildcard`, `$regexp`, `$fuzzy` | pattern | `U −` the whole strings that match, section 5.6 | capped string; as above | not the operator |
| not `$match`, `$phrase`, `$word` | section 5.7 | `U −` the documents that match, section 5.7 | the analysis cut; as above for `$word` | not the operator |
| `$ne` | as `$eq` | `U − (V ∨ E)`, or `U − V` as in `$eq` | a capped string literal: `U` | not `$eq` |
| `$nin` | list | `U −` the OR of the `$in` row, capped strings left out | capped string | not `$in` |
| not `$all` | list | `U −` the AND of the `$all` row | with a capped string in the list: `U` | not `$all` |
| `$exists: false` | | `U − X` | none | the path does not exist |
| not `$size` | n | `U − N` | none | not an array of `n` elements |
| not `$elemMatch` | section 5.8 | `U −` the documents where an element passes for certain | the marks in `_trunc`, capped strings; any row when a condition inside has no certain form | not `$elemMatch` |
| not `$hasValue` | any literal | `U − M` on a value path, `U` on any other | none; on another path any row | not `$hasValue` |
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
- **An operator that can match nothing for another reason** is not simplified away: a `$match` or a `$phrase` without a
  token, an empty key, `$size` above `Integer.MAX_VALUE`, an extreme date. The parser does not look for them, so it runs
  no analyzer. The builder puts a query without documents in the place of the operator, which counts as one in the
  clause limits. The negation of such a `$size`, and `$ne` of an empty key, are `U`; the negation of a range is, as
  always, the opposite range.
- **Element terms cover the direct elements only.** An element at a known position is a value at its own path: `$eq`,
  ranges and the rest apply to `reviews.0.stars` on the catch-all fields. `{"a": [[1], 2]}` matches `{"a": {"$all":
  [[1]]}}`, and does not match `{"a": 1}`.
- **`$hasValue` looks at one level**: the values of the direct members of the object at `p`, whatever their names. It is
  the "contains value" of a CQL map. A member that is an array or an object is compared as a whole, as an element is by
  `$all`: `{"m": {"$hasValue": 1}}` does not match `{"m": {"k": [1]}}`.
  - It does not look at arrays, for which `$eq` and `$all` exist, nor deeper. "Any value at any depth" would need a term
    per value for each of its ancestors, up to `max_depth` times the terms. A map inside a map has a path of its own.
  - It is cheap on a **value path**, one listed in `value_paths` or in a path index with `values` (section 5.1), whose
    members have terms. On any other path the index only knows that the path exists, and the matcher decides on each
    such row, within `max_rejected_candidates`: a selective condition beside it makes it cheap.
  - Without a matcher the second way would count every row that has the path. So `json_index_count`, `json_index_aggs`
    and a query with `sort` refuse `$hasValue` on a path that is not a value path, with an error that names
    `value_paths`.
    The message is "$hasValue on the path 'm', with a sort or in json_index_count, needs the path in the option
    value_paths of the index". The coordinator checks it with the schema.
  - The terms of a path index with `values` are used **per shard**, only when the commit data of the shard name its
    nonce, tested after the reader is taken, as for a wildcard index (section 5.6). In any other shard the path counts
    as undeclared, and a query without a matcher fails there until the generation serves
    ([section 9.4](05-BUILDS-LIFECYCLE.md)).
- **The matcher resolves a path** segment by segment: in an object by member name, in an array by position in canonical
  form ([section 4.1](02-DOCUMENT-MODEL.md)), in anything else it is missing.

Examples:

| Filter | Matches | Does not match |
| :--- | :--- | :--- |
| `{"a": 5}` | `{"a": 5}`, `{"a": 5.0}`, `{"a": [1, 5]}` | `{"a": "5"}`, `{"a": [[5]]}` |
| `{"a.x": 5}` | `{"a": {"x": 5}}` | `{"a": [{"x": 5}]}`: `a.0.x`, or `$elemMatch` |
| `{"a": null}` | `{"a": null}` | `{}`, `{"a": [null]}` |
| `{"a": {"$in": [null]}}`, `{"a": {"$all": [null]}}` | `{"a": null}`, `{"a": [null]}` | `{}` |
| `{"a": {"x": 1}}` | `{"a": {"x": 1}}` | `{"a": [{"x": 1}]}`, `{"a": {"x": 1, "y": 2}}` |
| `{"a": []}` | `{"a": []}` | `{"a": [[]]}`, `{}` |
| `{"a": {"$size": 0}}` | `{"a": []}` | `{"a": {}}`, `{"a": ""}` |
| `{"a": {"$hasValue": 5}}` | `{"a": {"x": 5}}`, `{"a": {"x": 1, "y": 5.0}}` | `{"a": 5}`, `{"a": [5]}`, `{"a": {"x": {"y": 5}}}`, `{"a": {"x": [5]}}` |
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

**The rules above were checked with an executable model** of the walk, the fields, the queries and the matcher: 180
million (document, filter) pairs over 450,000 random documents, a quarter of them over a limit, in shards that merge
while they are written, gave no missed row, and no accepted document was cut. `$hasValue`, its rule for over-limit
members, `$elemMatch` and the patterns were not in that model. The property test of phase 1 does the same with the real
classes, and covers over-limit arrays, "both" paths, hashed paths, a sort path declared while a full shard of the old
generation is written, every operand type and every negation.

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
  with a key restriction is rejected: the score cannot be computed from a row. So is a sort with `$hybrid`.
- Other uses of `_id` (ranges, `$ne`, `$nin`, `_id` under `$or`) are index queries.
- Composite key: `_id` is not accepted in the expression; the key columns are restricted in CQL.
- **A tuple is one key column**: with `frozen<tuple<tinyint, text>>`, the key of the Data API, `$eq`, `$in`, `$ne` and
  `$nin` work, with the CQL literal in a string, `"(1, 'abc')"`; ranges and a sort are errors, unless the index has
  `id_format: 'data_api'` (below).
- **A member `_id` of the document is neither indexed nor compared with the key**: `_id` in an expression is always the
  key. The document may have one with any value that JSON and the limits accept, or none.

**Operators on `_id`:**

| Operator | Candidates |
| :--- | :--- |
| `$eq`, `$in` | `U ∧` the set of terms on `_pk`: a document whose JSON is not valid matches no filter |
| `$ne`, `$nin` | `U −` the set of terms |
| `$gt`, `$gte`, `$lt`, `$lte` | `R` on the typed fields `s:_id`, `d:_id` with `l:_id`, `b:_id`, `t:_id`, for the types below that have an order |
| `$exists` | constant: a row always has its key |
| a null operand, also inside a list, `$size`, `$all`, `$hasValue`, `$elemMatch`, `$match`, `$phrase`, `$word`, `$wildcard`, `$regexp`, `$fuzzy`, a path below `_id` | an error |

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
| `blob`, tuples, frozen collections and user-defined types | string with the CQL literal: `"0xcafe"`, `"(1, 'a')"`, `"[1, 2]"` | equality only; with `id_format`, a `tuple<tinyint, text>` has the order below |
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

**The keys of the Data API**, with `id_format: 'data_api'`. The literal is the same, the key in a string:

| Key | `_id` | Typed field |
| :--- | :--- | :--- |
| `(1, '<text>')` | a string; a `$uuid` or an `$objectId` is the string of its text, in lower case | `s:_id` |
| `(2, '<number>')` | the number that the text is in JSON, by [section 4.4](02-DOCUMENT-MODEL.md) | `d:_id`, with `l:_id` |
| `(3, 'true')`, `(3, 'false')` | a boolean | `b:_id` |
| `(4, 'null')` | null; the order ignores the text, equality does not | none |
| `(5, '<milliseconds>')` | a date | `t:_id` |

- **A range has the keys of the type of its bound only**, so two bounds of two types match nothing.
- **The text of a number** is that of the `BigDecimal` that the Data API reads, without zeros at the end of a fraction:
  `10` gives `(2, '10')`, `10.0` and `1e1` give `(2, '1E+1')`, `0.10` gives `(2, '0.1')`. It can be 4 characters longer
  than the JSON number, so the limit for a key is `max_number_length` + 4.
- **`$eq` and `$in` compare the key**: `(2, '10')` and `(2, '1E+1')` are two documents, and each literal finds its own.
  `$ne` and `$nin` compare a **number by its value**: `{"_id": {"$ne": "(2, '10')"}}` leaves out both. The other types
  have one text for a value. So `$ne` is not the complement of `$eq` for a number; under a `$not`, `$ne` is the `$eq`
  on the key, and `$eq` the `$ne` on the value. The Data API does the same with super shredding.
- **The value of a number is a `long` or a `double`** ([section 4.4](02-DOCUMENT-MODEL.md)), where the Data API compares
  decimals. Two ids nearer than a `double` can tell are one value for `$ne`, `$nin` and ranges: `$ne` on
  `123456789012345678901` leaves out the document `123456789012345678902` too, and `$gt` misses it. `$eq` and `$in` tell
  them apart.
- **Errors**, as a bound: a null, "null has no order: only equality is accepted"; a tuple that is none of the table; an
  unrepresentable number. They remain keys for `$eq`, `$ne`, `$in` and `$nin`, where an unrepresentable number is
  compared as a key only.
- **Sort**: null, numbers, strings, booleans, dates, the order of the values of a document
  ([section 10.4](06-READ-PATH.md)). A key that is none of the table is before them, as a missing value is, and outside
  every range.

### 5.5 Analyzers on paths

```sql
CREATE CUSTOM INDEX doc_title_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'title', 'index_analyzer': 'standard' };

-- every "text" of the elements of the array "comments", and every direct member of "labels"
CREATE CUSTOM INDEX doc_text_idx ON ks.t (doc) USING 'JsonIndex'
  WITH OPTIONS = { 'path': 'comments.*.text, labels.*', 'index_analyzer': 'english' };
```

**Options.** `index_analyzer` and `query_analyzer` have the form that SAI accepts: a built-in name in any case
(`standard`, `simple`, `whitespace`, `stop`, `lowercase`, `keyword`, or a language such as `english`) or a JSON object
with `tokenizer`, `filters`, `charFilters`, whose names are those of the factories of Lucene, in any case.
`query_analyzer` defaults to the index analyzer and is an error without `index_analyzer`.

**The names that a new index can use** are in four settings of the node, each a list with commas, compared in any case.
The defaults are the names of the documentation of the Data API for `lexical.analyzer`, and its examples:

| Setting | Default |
| :--- | :--- |
| `allowed_analyzers` | `standard`, `simple`, `whitespace`, `stop`, `lowercase`, `keyword`, `english` |
| `allowed_tokenizers` | `standard`, `whitespace`, `keyword` |
| `allowed_token_filters` | `lowercase`, `stop`, `porterstem`, `asciifolding` |
| `allowed_char_filters` | none |

The coordinator of `CREATE INDEX` reads its own; the error of a name that is not there names it and the setting. A chain
without a tokenizer has `keyword`. Nothing else reads them: an index whose analyzer leaves the lists keeps working, and
a replica with shorter lists builds and serves the index.

**The names that can be enabled** are the built-in analyzers, `thai` excepted, and the parts below. A setting can only
choose among them: with another name the node does not start, and `nodetool json_index set` refuses the change. More can
be added in later releases (plan row 8.2a). Each part is here because the number and the bytes of its tokens, the heap
that it holds and its time are bounded by the text and its arguments, and because it reads no file: `CREATE INDEX`
refuses every other one, and every argument that is not listed, with an error that names it, before anything of it is
created. An argument that Lucene takes for the name of a file, as `words` of `stop`, is the text itself.

| Kind | Parts |
| :--- | :--- |
| `tokenizer` | `standard`, `uax29UrlEmail` (`maxTokenLength` up to 255), `whitespace` (`rule`, `maxTokenLen` up to 8,192), `letter` (the same `maxTokenLen`), `keyword` (no argument), `nGram` (3 to 7 by default), `edgeNGram` |
| `charFilters` | `cjkWidth`, `persian` |
| `filters`, one token for one or none | `apostrophe`, `capitalization`, `cjkWidth`, `decimalDigit`, `elision`, `englishPossessive`, `keepWord`, `keywordMarker` (without `pattern`), `length`, `limitTokenCount`, `limitTokenPosition`, `lowercase`, `greekLowercase`, `irishLowercase`, `turkishLowercase`, `uppercase`, `removeDuplicates`, `reverseString`, `stop`, `trim`, `truncate`; `arabicNormalization`, and the same of `bengali`, `german`, `hindi`, `indic`, `norwegian`, `persian`, `scandinavian`, `serbian`, `sorani` and `telugu`; `scandinavianFolding` |
| `filters`, stemmers | `porterStem`, `kStem`, `snowballPorter`, `englishMinimalStem`, `arabicStem`, `bengaliStem`, `bulgarianStem`, `czechStem`, `finnishLightStem`, `frenchLightStem`, `frenchMinimalStem`, `galicianMinimalStem`, `galicianStem`, `germanLightStem`, `germanMinimalStem`, `greekStem`, `hindiStem`, `hungarianLightStem`, `indonesianStem`, `italianLightStem`, `latvianStem`, `norwegianLightStem`, `norwegianMinimalStem`, `persianStem`, `portugueseLightStem`, `portugueseMinimalStem`, `portugueseStem`, `russianLightStem`, `soraniStem`, `spanishLightStem`, `spanishMinimalStem`, `spanishPluralStem`, `swedishLightStem`, `swedishMinimalStem`, `teluguStem` |
| `filters`, several tokens for one | `asciiFolding`, `cjkBigram`, `commonGrams`, `commonGramsQuery`, `keywordRepeat`, `nGram` and `edgeNGram` (grams up to 256), `shingle` (up to 16 words), `wordDelimiter`, `wordDelimiterGraph`, `flattenGraph` |

- **Limits**: 16 `filters` and `charFilters` in a chain, and 64 MiB of heap that its filters may hold for the longest
  tokens, which only filters that multiply tokens before one that holds them reach.
- **A word of more than 255 characters is not stemmed**: each stemmer leaves it as it is, in the index, in the query and
  in the matcher. The tokenizers `keyword`, `whitespace` and `letter` can give words of up to 8,192 characters, and the
  time of `porterStem` for a character grows with the length of its word (7 µs at 6,000), as does the stack that it
  needs. A word that `standard` or a built-in analyzer gives is never longer.
- **`nGram` and `wordDelimiterGraph` copy the whole word for each token that they give**, so a sixteenth of its length
  counts with each one as characters of the analysis, whose limits are below. This changes no token, only where the
  text of a document is cut if a later filter leaves most of the tokens out. No other filter takes more for a character
  of a long word than for one of a short word.
- **`CREATE INDEX` from a saved schema**, as the output of `DESCRIBE` or the `schema.cql` of a snapshot, is a new index:
  the lists of its coordinator must have the names.
- **Refused among others**, and why: the parts with a regular expression (`pattern`, `patternReplace`,
  `patternCaptureGroup`, …), whose matcher can recurse for each character until the stack ends, or try for ever;
  `classic`, `htmlStrip`, `simplePattern` and `simplePatternSplit`, which can read the rest of the text again at each
  character, and `germanStem` and `brazilianStem`, which can do so inside a token (measured: 46 µs for each of 64,000
  characters with `classic`, 113 µs for each of 8,000 with `brazilianStem`); `synonym` and `synonymGraph`, whose tokens
  at one place only the list bounds (plan row 8.2a); `mapping`, `stemmerOverride`, `limitTokenOffset`, without a bound
  yet; `thai`, whose words come from the locale data of the JVM; `hyphenationCompoundWord`, `dictionaryCompoundWord` and
  `hunspellStem`, which read dictionaries; the filters that write payloads, types or frequencies, which are not indexed.
- **The behaviour** is that of version 9.8.0 of Lucene, given to each part, so that a later one gives the same tokens.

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
- **Positions** are read by `$phrase` (section 5.7). The gap keeps a phrase from crossing two values.
- **Tokens longer than 8,192 bytes are dropped** in the index, in the query and in the matcher: those of more
  characters after the part that gives them, so that no filter works on them, and those of more bytes at the end of the
  chain.
- **`max_analyzed_tokens`**: after that many tokens of a document, the index stops adding tokens, writes the analysis
  cut in `_trunc` ([section 4.5](02-DOCUMENT-MODEL.md)) and counts the document in a metric. **The matcher analyzes the
  whole text.**
- **An analysis always ends**, also when no token comes out of it. The characters read, and those that the parts of the
  chain give to each other, are counted: the index ends as with too many tokens after 1,024 for each of
  `max_analyzed_tokens`, a query text is an error after 1,048,576, and the matcher asks for its deadline every 4,096.
  The values of a document count together, each as one character more.
- **A text on which an analyzer fails**, which none on the list is known to do, costs only itself. The index writes the
  document with the analysis cut, so every other condition finds the row; a `$match` that reads the row fails instead of
  leaving it out, and a query text is an error. The log names the row and the path index, on the write and on the read,
  and the error of the read names the path index.
- **A pattern of which the document index has nothing** ([section 5.1](03-CQL.md), `indexed_paths` and
  `excluded_paths`) is refused as a path is; when it has a part, the client gets a warning.

**Queries.** `$match` on `q` is answered by the one path index that covers `q`; there is no `$match` without one. `q`
is read with the syntax of the `path` option, `*` included, and compared after normalization. This is why `$match`,
as `$phrase` and `$word` (section 5.7), is alone in its operand: for every other operator the same key is one path, in
which `,` and `*` are ordinary characters. `{"a,b": {"$match": "x", "$exists": true}}` is an error; an `$and` of two
conditions expresses it.


| `q` | Field | Meaning |
| :--- | :--- | :--- |
| the whole `path` option, single path or list | `x` | anywhere in the values the index covers |
| one of several listed entries | `xp`, prefixed | within the values that entry covers |

- **Candidates**: for each position of the analyzed query, the OR of its tokens; the AND of the positions;
  `∨ CutX(n)`. Negated: `U −` the same without `CutX(n)`, which is certain, since a token that is present is true.
- **Matcher**: the values that `q` covers are analyzed with the index analyzer, and each position of the query finds one
  of its tokens.
- The query string is analyzed with the **query analyzer**. Tokens at the same position (grams, parts of words) are
  alternatives. Multi-word synonyms at query time are not supported in the first version: when a word splitting filter
  gives a graph of tokens the query is an error (section 5.7).
- A query that analyzes to no token matches nothing, and its negation every valid document. More than 512 tokens are an
  error.
- A concrete path under a pattern, by member name or by position, is not a `$match` target: `labels.color` under
  `labels.*`, `comments.3.text` under `comments.*.text`.
- Tokens are a bag across the elements of an array and across the values of a pattern, as for a multi-valued text
  field in OpenSearch: `$match: "red shoes"` matches `["red hat", "blue shoes"]`.

**Ranking.** The unit of ranking is a **whole path index**: its field `x` has the frequencies and the lengths that BM25
needs. An index on several paths ranks them as **one text**, in which a word of a short title counts no more than one of
a long body. **To give paths their own weight, index each one apart**, one analyzer index per path. Since no value may
be analyzed twice, a path is ranked by itself or as a part of one text, not both. A pattern such as `reviews.*.text`,
alone in its index, is one ranked path.

The sort `$search` (section 5.2) ranks over several such indexes. It is designed and not built (phase 6); the format
keeps it possible, and it needs no build when the paths are indexed apart. With one analyzer index on each of `title`,
`brand`, `body` and `reviews.*.text`, all with the same analyzer:

```sql
-- the title counts three times as much as the body; the rows with any of the words
SELECT * FROM ks.t
 WHERE expr(doc_idx, '{"sort": {"$search": {"query": "trail shoes", "path": {"title": 3, "body": 1}}}}') LIMIT 10;

-- every word in one path or another, among the rows of a filter
SELECT * FROM ks.t
 WHERE expr(doc_idx, '{"filter": {"status": "active", "price": {"$lt": 100}},
                       "sort": {"$search": {"query": "acme trail shoes", "matchCriteria": "all",
                                            "path": {"title": 4, "brand": 2, "body": 1}}}}') LIMIT 24;

-- at least two of the words; a pattern of paths is one of the ranked paths
SELECT * FROM ks.t
 WHERE expr(doc_idx, '{"sort": {"$search": {"query": "light comfortable running", "matchCriteria": 2,
                                            "path": {"title": 2, "reviews.*.text": 1}}}}') LIMIT 10;
```

- **Beside the sort by the score of one path**: `{"sort": {"title": "trail shoes"}}` is the same as `$search` with that
  path alone, weight 1 and `"any"`. Both have one page, a `LIMIT`, no `after` and no `skip`, and give the score with
  `json_index_score(doc)`.
- **Beside `$match`**: `$match` is a filter. It asks for every word in one path index, gives no score, and can be
  negated and combined with a sort by path. It does not read several indexes: every word in one path or another, without
  a ranking, is an `$and` with one `$or` of `$match` for each word.
- **A path of `$search` that is one of several entries of an index, or has no analyzer, is an error**; for the first the
  message says to index the path apart.
- **A word is a position of the analyzed query**, as for `$match`; the tokens at one position are alternatives. With
  different query analyzers the positions can differ from path to path, so `"all"` and an integer are then an error.
  With `"any"` the tokens at the same position count as one word.
- **Limit**: 512 tokens over all the paths together, the limit that a `$match` has. A query that analyzes to no
  token matches nothing.
- **What `$search` does not have**: the beginning of the last word while a user types, typing mistakes, a tie breaker
  between paths, and BM25F, which adds frequencies and lengths of the paths before scoring. A `$word` in the filter
  (section 5.7) finds beginnings and typing mistakes, without a score.

**Other rules.** `sortable` needs a single path without `*`. A BM25 sort is possible on the whole `path` option of an
index, not on one of several entries; it scores a document over `max_analyzed_tokens` on the tokens that were indexed
([section 14.1](07-SEARCH.md)).

**Analyzer version.** Tokenizers and stemmers can change with the Lucene version, so the analyzer implementation is part
of a generation ([section 19](09-OPERATIONS.md)): the index and the queries of a generation use the same one. The
release that introduces the index has one version; once there is a second, the coordinator's matcher uses the one the
cluster agreed on ([section 19.4](09-OPERATIONS.md)). The tokens also depend on the version of Unicode of the JVM
([section 4.5](02-DOCUMENT-MODEL.md)).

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
  5.5). Regular expressions, and patterns on the words of an analyzed text, are in section 5.7. No option makes
  `$wildcard` ignore case.
- **What it matches**, as `$eq` does: a string at the path, or an array at the path with a direct string element that
  matches. `$uuid` and `$objectId` values are strings. Numbers, booleans, dates, null, objects never match.
- **Beside other operators**: `{"a": {"$wildcard": "x*", "$ne": "xy"}}` is a conjunction, as with any two operators.
- **Negation**: `{"$not": {"a": {"$wildcard": "x*"}}}` matches every row that the pattern does not, a row without `a`
  included.
- `_id` does not take it (section 5.4).

**Limits**, checked by the coordinator; a replica applies the maxima:

| Limit | Default | Counts |
| :--- | :--- | :--- |
| `max_pattern_bytes` | 256, at most 1,000 | UTF-8 bytes of one pattern as written |
| `max_filter_patterns` | 4, at most 16 | `$wildcard`, `$regexp` and `$fuzzy` operators in one filter; each also counts in `max_filter_properties` |

A third one, `max_pattern_terms`, bounds the work on a replica (below).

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
  of that path only, never the field; below an array those of every position. There the walk, the length that says
  whether a term is capped, and the operators of section 5.7 see the string alone, without its end and its positions,
  and an automaton takes the two bytes `00 FF` for U+0000 ([section 4.7](02-DOCUMENT-MODEL.md)).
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
    counted and asks the stop signal. **A seek counts as 10 terms**, here and for every pattern of section 5.7, in the
    budget below and in the comparison with the candidates of the lead: it was measured at 0.4 to 1.6 µs.
    `Terms.intersect` returns only the terms that the automaton accepts: one call can read millions of others (0.15 to
    0.43 s on 5 million terms, measured), which neither the budget nor the deadline would see. `intersect` was 4 to 11
    times faster than the plain enumeration on three of the four patterns tried (measured); the gain of the counted one
    is still to be measured.
  - The head has no `*`, so its automaton has no loop before its end and no choice to undo: at most a few states per
    byte. **No automaton is built of anything after a `*`**, where the number of states can double with each `?`.
- **Cost**: about 0.1 µs per term when the dictionary is in memory (measured: 56 to 214 ns on 5 million distinct strings
  of 31 bytes). With a literal start it reads the strings of the path that begin with it. Without one (`*son`, `???`) it
  reads every distinct string of the path in every segment searched: about **1 s per shard and request for 10 million
  distinct strings, 10 s for 100 million** (scaled, not measured at that size; the second is beyond the default budget,
  below), and a cold cache adds the read of the dictionary, about 16 bytes per term. The work is **repeated by each
  request**: each page, each continuation and each round. A frequent pattern on a dedicated path avoids it (below); for
  the others the answer is a selective condition beside the pattern, or a wildcard index.

**The budget of terms.** `max_pattern_terms` (default 10 million, from 1 million to 100 million, read by the replica at
each request) is the number of terms that one request may read for its patterns (`$wildcard`, and the `$regexp` and
`$fuzzy` of section 5.7) and for its `$elemMatch` (section 5.8, which says what counts), added up over the operators and
the segments.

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
  Each request then ends with a stop position after `max_pattern_terms` ÷ 23 values looked up in doc values, or after
  `max_rejected_candidates` candidates rejected, about 1 s of work, and is continued.
- **The read fails**, with `INDEX_RESULT_TOO_LARGE`, when there is no other way, or when such a request ends **without
  one accepted row** and its lead still has more than ten times that number to go in the shard: with the defaults, more
  than 100,000 candidates or about 4.3 million values, at least 10 s, the default timeout. So a page with matches always
  advances, and a hopeless read fails after a second or two in place of holding its thread until the timeout.
- **What the client sees** is the error of a query that is too expensive (section 5.2). The replica sends the reason 506.
  The coordinator does not try another replica, whose shards have about the same strings. The code carries no data, so
  the coordinator writes the message.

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
  in `max_docs_visited`, and not in `max_pattern_terms`. When a segment has looked up as many values as its terms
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
| an `$elemMatch`, a member of a conjunction | all of it, `Cut⁺` included, or a condition inside its operand as section 5.8 says |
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
8.2](04-WRITE-PATH.md)), the metric `PatternTermsRead` ([section 21.1](09-OPERATIONS.md)), the number in the trace of a
traced request, and a line of the index in the log for a request that lasts longer than `slow_query_log_timeout`: the
name of the index and the terms read, never the expression.

**The patterns as built first.** The operator, its limits, its candidates and its negations are those above. What is
simpler, until the rows of the plan for the rest of this section are built:

- **Every pattern but `*`, `lit*` and one without wildcards reads the terms of the range of `lit`**, on dedicated paths
  too: no doc values, no sample, no table of answers, no automaton for a head with a `?`. `*` alone reads the string
  terms on a catch-all path for every search, not `X`.
- **The budget is that of one search of a shard.** Beyond it the read fails: there are no bounded steps in its place.
- **A member is left to the matcher** only when the others have at most `max_pattern_terms` ÷ 1,000 documents in the
  segment, 10,000 by default, and once it has read 1,000 terms for each of them. The number of documents is the cost
  that these members report, an upper bound: an equality with a number on a dedicated path reports some hundreds.
  Behind more documents the terms are read, and the read fails if they do not fit.
- **A count reads the terms twice**, for the documents that the index decides and for those that it cannot (section 11
  of [the read path](06-READ-PATH.md)), and a third time to read the rows of the latter when there are some. **A sort
  reads them twice**, once or twice more in each request that continues another, for the documents that the index cannot
  decide on, and up to five times in all when some matches have no sort key. Each time has a whole budget, so below it a
  count can take three seconds in a shard and a sort five.
- **A string longer than its term is decided** when the pattern ends with `*` and matches the first bytes already,
  such as `*son*`; with any other pattern that can match, the row decides.
- **The estimate**: a filter with a pattern has none, on any path, so its read is one round.
- **The message** names `max_pattern_terms`, the only limit that ends such a read, and what to do. No path is in it.
- **What an operator sees** is the metric alone: the terms are not in the table of running queries, the trace or the log.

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
  - The index changes the cost of a query, never its result, so it is **not** one of the indexes that an expression uses
    ([section 10.1](06-READ-PATH.md)): its nonce is not in the fingerprint and no replica is excluded for its status.
    Each replica decides by its shards.
- **Cost** on disk: about the size of the strings of the path again (measured: 132 MB for 149 MB of distinct e-mails,
  beside 143 MB of `s:p`). Writes pay the grams of each new value: for a string of n code points, n − 1 terms beside the
  one of `s:p`.
- It is built and dropped as every path index ([section 9.4](05-BUILDS-LIFECYCLE.md)). `g:<n>:p` is part of format 1.0,
  as `x:<n>` is: until wildcard indexes are built the option is refused and nothing writes the field.

### 5.7 Phrases, words, fuzzy matches and regular expressions

```sql
-- adjacent words, and words within a distance, on a path with an analyzer
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"title": {"$phrase": "trail running"}}}');
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"title": {"$phrase": {"query": "trail shoes", "slop": 3}}}}');
-- one word of the text that begins with "run", or that is one change away from "runing"
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"title": {"$word": {"$wildcard": "run*"}}}}');
SELECT * FROM ks.t
 WHERE expr(doc_idx, '{"filter": {"title": {"$word": {"$fuzzy": {"value": "runing", "fuzziness": 1}}}}}');
-- the whole string, on any path
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"sku": {"$regexp": "AB-[0-9]{4}(-x)?"}}}');
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"brand": {"$fuzzy": "adidsa"}}}');
```

`$fuzzy` and `$regexp` on exact strings come at the end of phase 2, `$fuzzy` first. `$phrase` and `$word` are phase 3,
with the analyzers. Nothing here needs a change of the format: the words of an analyzed path are indexed with their
positions, and the strings of every path as they are.

| Operator | Tests | Paths |
| :--- | :--- | :--- |
| `$phrase` | the words of a text and their places | those of an index with an analyzer (section 5.5): only there are words indexed |
| `$word` | one word of a text, with the `$wildcard`, `$regexp` or `$fuzzy` inside it | the same |
| `$regexp`, `$fuzzy` | the whole string, as `$wildcard` does | every path, without a declaration |

- **One test, two places.** `$wildcard`, `$regexp` and `$fuzzy` mean the same directly on a path, where they look at the
  exact string, and inside `$word`, where they look at each word of the text. Never at both: the operator says which,
  not the options of an index, so creating an analyzer changes no result.
- **A word is a term that the analyzer wrote**: in lower case, stemmed, a synonym or an n-gram, as the chain makes it,
  not a word as it stands in the text. Under `english` a text with `running` has the word `run`, so
  `{"$word": {"$fuzzy": "running"}}` does **not** find it: `run` is 4 changes away. `runn*` does not either. For
  patterns use `standard`, or a chain without a stemmer.
- **`$phrase` and `$word` follow the rules of `$match`**: the key is read as a path list, whole or one of its entries;
  the operator is alone in its operand; the path index is one of those of the expression, with its nonce in the
  fingerprint. On a path without an analyzer they are errors.
- **None of these operators gives a score.** They choose the rows; a BM25 sort beside them, on one path or with
  `$search` (section 5.5), ranks those rows by the words of its own query.
- **Arrays**: `$regexp` and `$fuzzy` match a string at the path or a direct string element, as `$wildcard`. For
  `$phrase` and `$word` the values that the key covers are one text, with a gap between two values (section 5.5).
- **Missing paths and negation**: a positive operator matches no row without the path, and a negated one matches them
  all, as everywhere (section 5.3). All these operators can be negated through `$not`, and so can `$match`.

**Phrases.** The operand is a string, or an object:

| Member | Default | Meaning |
| :--- | :--- | :--- |
| `query` | required | the text, analyzed by the query analyzer; at most **64 places** and 512 tokens, constants |
| `slop` | 0, at most 50 | how far the words may be from their places in the phrase |
| `ordered` | | reserved for words that must keep their order: an error in this version |

- **What matches.** The analyzed query gives positions, each with its place in the phrase and one word, or several at
  one place (synonyms). Each takes a word of the text; two places never take the same position of the same word. Two
  different words at one position, synonyms that the index analyzer added, can serve two places. A word at position `t`
  that stands for place `o` has the shift `t − o`. The phrase matches when the largest shift minus the smallest is at
  most `slop`. This is the rule of the phrase query of Lucene and of OpenSearch's `match_phrase`.

| Text `light trail running shoes` | `slop` needed |
| :--- | :--- |
| `trail running` | 0 |
| `trail shoes` | 1: one word between them |
| `running trail` | 2: two adjacent words in the other order |

- **One function decides**, in the index and in the matcher, on the positions of the words. It goes through the windows
  of `slop + 1` shifts that begin at the shift of a word that is there; in each it goes through the places in order, and
  each takes the first position that is still free. Without synonyms this finds a match whenever there is one (compared
  with a search of all the choices: a million random cases, no difference). When synonyms put one word at several places
  of the phrase, a choice can be missed (3,096 of a million cases with words from an alphabet of three), always the same
  one in the index and in the matcher.
  - Lucene's own query for `slop` above 0 is not used: it does not promise to find every match when words repeat, and a
    candidate that the index leaves out is a lost row.
- **Two values do not make a phrase**: they are 101 positions apart, and the `slop` is at most 50. The exception is a
  query that itself has 50 or more removed words (stop words) in a row between two others; it is the same in the index
  and in the matcher, so no row is lost.
- A query of one word is a `$match` of that word. One that analyzes to no token matches nothing, and its negation every
  valid document.
- **Positions** are those that the analyzer gives, removed words counted: with the `english` analyzer `state of art`
  matches `state of the art` only with a `slop` of 1. The index does not store how many positions a token is long, and
  neither side uses it.
- **Graphs of tokens are errors**, for `$match` too. A synonym of several words (`usa` for `united states of america`)
  or a filter that splits words can give a token longer than one position: read as single places, `usa today` would ask
  for `states` after `usa`.
  - A query text is an error when its query analyzer has the filter `wordDelimiterGraph` and gives a token longer than
    one position. The error names the token and the path index, and says to set `query_analyzer` to a chain without the
    filter.
  - `CREATE INDEX` refuses a query analyzer with the older filter `wordDelimiter` when it keeps or joins words
    (`preserveOriginal`, `catenateWords`, `catenateNumbers`, `catenateAll`): it gives them the length of one position,
    so nothing would tell that the answer is wrong. An index analyzer may have it.
  - The length that other filters give (`shingle`, `commonGrams`, `cjkBigram`) is not a choice between paths and is
    ignored: their tokens are alternatives at the position where they start. So shingles work: `red trail` and `red` are
    both words at the place of `red`.
  - `CREATE INDEX` refuses an index analyzer with `wordDelimiterGraph` and no `flattenGraph` after it.
  - The filters of synonyms are not accepted in this release (section 5.5); when they are, `synonymGraph` follows
    `wordDelimiterGraph`, and `synonym`, which gives no length to a synonym of several words, stays out of the queries.
  - An answer by one query per path of the graph can come later, without a change of format.

**Fuzzy matches.** The operand is a string, or an object:

| Member | Default | Meaning |
| :--- | :--- | :--- |
| `value` | required | the string or the word, at most 64 characters (Unicode code points) and 128 bytes |
| `fuzziness` | `"auto"` | 0, 1 or 2 changes at most. `"auto"` is 0 for a value of up to 2 characters, 1 for 3 to 5, 2 from 6 on, as in OpenSearch. A 1 or a 2 that is not below the length of the value is an error: `ab` with 2 changes would match the empty string and every string of two characters |
| `prefix_length` | 0 | that many first characters must be equal. 1 or 2 is recommended: 27% and 50% fewer seeks (measured, distance 2) |

- A change is one character added, removed or replaced, or two adjacent ones exchanged: the distance of Lucene's
  `FuzzyQuery`. A pair that was exchanged is not changed again: `ca` and `abc` are 3 apart (optimal string alignment).
  `c:word~1` of DSE Search is `{"value": "word", "fuzziness": 1}`, and `c:word~` is `"fuzziness": 2`.
- **Every string or word within the distance counts: there is no cap on their number.** Lucene keeps the 50 nearest
  terms of the index that it searches, so its answer depends on what else is indexed, and can differ between two
  replicas. Here a filter gives no scores, so nothing asks for the nearest ones, and the work is bounded by the budget
  of terms, whose end is an error or a slower way, never a smaller answer. The rows come in token order, not the nearest
  first. `max_expansions` is an error that says so.
- 2 is the largest distance, as in Lucene.

**Regular expressions** have the syntax of the `RegExp` of Lucene 9.8, without three operators. It is that of
OpenSearch, and that of DSE Search but for the classes `\d \D \s \S \w \W`: there `\d` is the letter `d`.

| Syntax | |
| :--- | :--- |
| Accepted | `.` any character, `?` `*` `+` `{n}` `{n,}` `{n,m}`, `(…)`, alternatives with a vertical bar, `[abc]` `[a-z]` `[^a]`, `\d` `\D` `\s` `\S` `\w` `\W`, `"…"` literal text, `<n-m>` a number in an interval, `@` any string, `#` nothing, `\` before a character that is not a letter, for the character itself |
| Refused | `&` (both sides match), `~` (does not match), `<name>` (an automaton given by a program): errors outside `[…]` and `"…"`, where they are ordinary characters, unless a `\` is before them |
| Errors | `\` before a letter other than `d D s S w W`; `{n,m}` and `<n-m>` with n above m; an unclosed `[`, `(`, `"` or `<` |

- **The whole string must match**, as with `$wildcard`: "contains" is `.*abc.*`. `^` and `$` are ordinary characters.
  This is why the name is OpenSearch's `$regexp`: `$regex` in other document databases finds the expression anywhere in
  the string, and here it is an error that names `$regexp` and this difference.
- Case counts, and no flag changes it.
- **`@`, `#`, `<` and `"` are operators**, unlike in most dialects: `.*@example\.com` also matches `fooexample.com`. The
  character is written `\@`.
- **`&` and `~` are written outside**: an `$and` of two `$regexp`, and `$not`. On an array the two are not equal, since
  each condition may be met by another element; the same holds for two words of a text. They are refused because their
  automata multiply: no limit on one step bounds the sum (one pattern of about 100 characters with four `&` took 1.7 s
  to build, measured).

**What cannot explode, and what is refused.** Both tests become a deterministic automaton on bytes, which then costs
**one step per byte** of a string, whatever the pattern is; the matcher and the index use the same one. Only the
construction can explode. The coordinator refuses an expression before or while it is built, with an error that names
the path, the limit and the usual way out: fewer repetitions of wide classes.

| Limit of `$regexp`, a constant | Value | Why |
| :--- | :--- | :--- |
| nested groups | 32, counted on the text before Lucene's parser sees it | the parser is recursive: 100 nested groups, 200 characters, overflow a stack of 256 KB (measured) |
| length with the repetitions written out | 1,000, a class counting the ranges it holds and an open repetition its minimum plus one | `((a{99}){99}){99}` is 17 characters and would need a million states before any other limit is looked at |
| different characters and ranges | 64 in the expression | each step costs its states × these. With a class of 300 letters one refused expression allocated 254 MiB (measured) |
| states before a determinization | 2,000, computed **before** the step from the states of its operands and the repetitions | a repetition copies its body: `(.*b.{6}c.?[^a]?){22,79}`, 24 characters, makes 25,280 states and is refused only after 1.4 s without this limit (measured) |
| states × different ranges | 40,000 before a determinization, 20,000 after it | the work below counts states only: with wide classes an accepted expression took 217 ms without this limit (measured) |
| work of one determinization | 2,000 | Lucene's own limit is 10,000: `(.*a.{12})` passes it with 8,192 states, 106,496 once in bytes, 8 MiB and 0.4 s (measured) |
| states on characters | 1,000 after **each step**, 20,000 added up over all the steps | a limit on the end alone lets the steps before it cost 0.5 s at 256 bytes and 2.4 s at 1,000 (measured) |
| table on bytes: states × classes of bytes | 1 million entries, 4 MiB | what a request holds |

- **The construction is written in the index**, on the operations of Lucene's automata, node by node of the parsed
  expression, so that it checks the states between two steps. The determinization is written in the index too: it counts
  one unit for each state and range it looks at, and asks for the deadline of the statement every 65,536 units. It
  compiles the automaton without Lucene's simplification, which turns some automata into forms that the enumeration
  below refuses.
- `.*a.{8}` is accepted, with 512 states; `.*a.{10}` and `.{1000}` are refused. So is `[^@]{1,64}@[^@]{1,190}`, by the
  work of one determinization: `[^@]+@[^@]+` is the way out.
- **Measured** on one shared machine, with these limits and Lucene's determinization, by searches of 40 to 70 s over
  1,311 expressions, so the worst cases are lower bounds: the slowest accepted expression takes 39 ms, the slowest
  refused 0.2 s, and the largest automaton is 1.3 MiB. Five of six ordinary ones (dates, codes, addresses) take less
  than 1 ms.
- **The limits are part of the grammar, not settings**: every node must give the same answer. So they are confirmed or
  lowered, and a missing one added, before the release that brings `$regexp`, by a search for the slowest expression,
  accepted or refused, with wide classes and nested repetitions; the aim is 50 ms. A replica that refuses what its
  coordinator accepted fails as for an expression it cannot parse, and another one is asked.
- **The automaton of `$fuzzy` cannot explode**: its states grow with the length of the value. At distance 2, 64
  characters of 1 byte are 6,319 states, 1.3 MiB, 14 to 41 ms (measured). The limit of 128 bytes keeps the largest at up
  to 10,809 states and 4.3 MiB, about 27 ms (measured on one machine: 64 characters of 2 bytes, or a mix of 1 and 4). 64
  characters of 4 bytes would be 19,070 states and 6.4 MiB.
- **A cache of the node keeps the automata**: the text of an expression is often a bound value, so without it each
  execution, page, continuation and round would build them again, on the coordinator and on each replica. The key is the
  operator, its options and the bytes of the pattern; the cache is bounded by 16 MiB, a constant, and shared by the
  coordinator and the replica. An automaton never changes. An expression refused by a limit is remembered too, one
  stopped by a deadline is not. One thread builds an entry and the others with the same key wait for it, up to their
  deadline. At most a quarter of the processors, at least one, build at the same time. An entry weighs its key and its
  automata; a refusal weighs its key and its message.
- **Memory**: an automaton is at most about 5 MiB, its table and its transitions. On a replica those of a request count
  in `filter_read_space`, wherever they come from. Four of the largest `$fuzzy`, the default of `max_filter_patterns`,
  are 17 MiB, and sixteen, its maximum, 69 MiB. The first fits in the default of 64 MiB, but not in the 16 MiB of a heap
  of 4 GB; the second in neither. When they do not fit, the read fails as too expensive (section 5.2), with
  a text that names that setting: see C11 in [section 13](10-PROJECT.md).
- `max_pattern_bytes` bounds the bytes of each pattern or value, and `max_filter_patterns` the number of `$wildcard`,
  `$regexp` and `$fuzzy` of a filter together, those inside `$word` included.

**Candidates on exact strings.** `$regexp` and `$fuzzy` are `W ∨ Cut⁺`, and negated `U −` the whole strings that match:
section 5.6 holds with the automaton in place of the walk. The budget, the doc values and the sample, the table of
answers, the set kept per shard, the row estimate and what may be left to the matcher are the same, with one counter for
all the pattern operators of a request.

- `lit` is the longest beginning that all the matches share: `AB-` for the pattern above, nothing for `$fuzzy` with a
  `prefix_length` of 0. It gives the range whose cost is reported.
- **The terms are read by seeks.** Lucene's `AutomatonTermsEnum` runs over the counted, stoppable enumeration with the
  automaton in which **every** state that can still lead to a match accepts. It then stops at each term that is the
  *beginning* of a match, which capped terms cut anywhere need, and jumps over the rest. Below an array
  ([section 4.7](02-DOCUMENT-MODEL.md)) this automaton goes from every state, those in the middle of a code point
  included, on the byte `00` to a state that takes one byte below `80` and then any bytes: a capped term goes on there
  with its end and its positions, and would be jumped over. The true automaton decides on each: a whole term must be
  accepted, a capped one is a candidate.
- **A seek counts as 10 terms** in the budget and in the comparison with the candidates of the lead, as in section 5.6:
  0.4 to 1.6 µs against 0.08 to 0.14 µs for the next term (measured, warm cache; with a cold one a seek can be a read of
  the disk).
- **One rewrite**: an expression that accepts every string (`.*`, `@`) is `*` of section 5.6, which costs no budget.
  `abc` and `abc.*` are read by a seek as they are.

| On 4.9 million distinct words of 6 to 15 letters, one segment | Terms read and seeks | Time |
| :--- | :--- | :--- |
| `$fuzzy`, 6 letters, distance 1 | 393 | 1 ms |
| `$fuzzy`, 6 letters, distance 2 | 11,486 | 17 ms |
| `$fuzzy`, 10 letters, distance 2 | 12,921 | 19 ms |
| `$regexp` `.{2}toke` | 475 | 1 ms |
| `$regexp` `pa.*ke` | 51,417 | 9 ms |
| `$regexp` `.*toke.*` | all of them | 0.7 s |

Measured with a warm cache, on generated words. The seeks repeat in each segment, and grow slowly with its strings: 1.1
to 1.7 times for five times the words. So `$fuzzy` needs no declared path, and a `$regexp` that begins with `.*` costs
what `*son*` costs, 0.14 µs per term here, with the same budget and the same answer: a selective condition beside it. A
wildcard index does not help a `$regexp` in this version.

**Candidates on words.** The fields are `x:<n>`, or `xp:<n>` with the prefix of the entry. A word is never capped and
its terms are complete but for the analysis cut, so there are no false candidates but the documents with `CutX(n)`, and
what the index matches is certain:

| Operator | Candidates | Negated |
| :--- | :--- | :--- |
| `$match` | section 5.5 | `U −` the same without `CutX(n)` |
| `$phrase` | `Ph ∨ CutX(n)` | `U − Ph` |
| `$word` | `Wd ∨ CutX(n)` | `U − Wd` |

- **`Ph`** is a fourth query class of the index: the conjunction of the places of the phrase, each the OR of its words,
  led by the rarest. It reports the documents of the rarest place as its cost and as its row estimate, an upper bound.
  **Positions are read last**: when another member of the filter leads, only for its candidates, and always only for a
  document that has a word at every place. So a selective condition beside a phrase makes it cheap.
  - Its work is 0.2 to 1 µs per document that has all the words (estimated for short texts), whether the phrase is there
    or not. Two words that are both in 10 million documents of a shard cost 2 to 10 s without another condition. For
    `max_docs_visited` a document whose positions are read counts as 10, plus one for each 1,000 steps of the function,
    so a request ends with its stop position after about 1 s.
  - **The function counts its steps**, a position looked at or a place tried, and asks the stop signal every 65,536 of
    them, inside a document too, in the index and in the matcher. A text of 10,000 equal words with a phrase of 64
    places is about a million steps.
  - **Memory**: the positions are kept **once per distinct word**, whatever the number of its places; a place with
    several words reads their lists together. So a document costs at most 4 bytes per token: 40 KB at the default of
    `max_analyzed_tokens`, 4 MB at its maximum, counted in `filter_read_space`. In the matcher, which does not cut, it
    is 4 bytes for each token that is a word of the phrase, at most 2 bytes per byte of the text when a separator stands
    between two words: 8 MB for one of 4 MB. When the analyzer writes several tokens for one piece of text, as `nGram`
    does, it is more: the positions kept for one row are counted, and over 16 MB, a constant, the read fails as
    too expensive (section 5.2), with a text of its own: see C11 in [section 13](10-PROJECT.md).
- **`Wd`** is the class of section 5.6 on the words of the field: one term per distinct word, 0.1 µs each, with the
  seeks above for `$regexp` and `$fuzzy` and the range of `lit` for `$wildcard`. A vocabulary is usually far smaller
  than the number of texts: 1 million words cost 0.1 s without a literal start.
  - **`max_exact_bytes` plays no part here**: a word has up to 8,192 bytes and is stored whole, so `lit` is never cut
    and no term is a capped one. The other forms of a `$wildcard`: without `*` and `?`, the term; `*` alone, every term
    of the field, or of the prefix of the entry; `lit*`, the term range, which is not counted in the budget. All are
    exact, so a negation subtracts them all.
  - The terms count in `max_pattern_terms`. The fields have no doc values, so when a shard does not fit, the member is
    left to the matcher where section 5.6 allows it, as on a catch-all path; otherwise the read fails. There is no
    sample and no row estimate.
- **The pattern is not analyzed but normalized**: each literal run of a `$wildcard` and the `value` of a `$fuzzy` go
  through the character filters and the filters that change letters one by one (`lowercase`, the removal of accents), as
  `Analyzer.normalize` of Lucene does with the query analyzer. So `Run*` finds `running` under `standard`. A `$regexp`
  is taken as it is, since normalizing it could change its operators (`\D` and `\d`): it is written in the form of the
  words.
  - The limits of length, `"auto"` and `prefix_length` apply to the normalized value.
  - A run that normalizes to nothing disappears. A `$fuzzy` value that does is a query without a word: it matches
    nothing, and its negation every valid document.
  - An analyzer that cannot normalize a run, or gives several tokens for it, makes the query an error that names the
    path index.
- **Patterns that ignore case** follow without an operator: on a path whose analyzer is the `keyword` tokenizer with a
  `lowercase` filter the only word is the whole string, in lower case, and `{"$word": {"$wildcard": "*Son*"}}` ignores
  case. `$wildcard` itself does not, on any path, and has no option for it. A string whose lower-case form is longer
  than 8,192 bytes is not found this way: such a token is dropped (section 5.5).

**The matcher** repeats the analysis:

- It analyzes the values that the key covers with the index analyzer, **once per row and path index** whatever the
  number of operators, and gives them the positions that the index gives: entries as listed, values in document order,
  the gap of 100, the increment that the analyzer leaves at the end of a value. One class makes this stream for the
  index and for the matcher. The index stops at `max_analyzed_tokens`, the matcher does not.
- It keeps, for each distinct word of a `$phrase`, its positions, and calls the function; for a `$word` it runs the test
  on each token and stops at the first match. Nothing else is held.
- **Cost**: 0.1 to 0.5 µs per token (estimated), so up to 5 ms for a text of 10,000 words and a few tenths of a second
  for one of 4 MB; it asks for the deadline every 4,096 characters of the text and of the tokens. A `$regexp` or
  `$fuzzy` on an exact string is one step per byte, 4 MB in about 10 ms (estimated), and asks every 65,536 bytes.
- **A long text counts more than a short one.** In `max_rejected_candidates` a rejected candidate counts 1, plus 1 for
  each 500 tokens analyzed for it, for `$match` and `$phrase` on a document of `CutX(n)` too; otherwise 10,000
  candidates of 10,000 words would be 50 s, not 1 s. In the choice between reading the terms and leaving a `$word` out
  (section 5.6), a candidate is worth 1,000 terms plus 2 for each token of the average text, which is
  `getSumTotalTermFreq` ÷ `getDocCount` of the field. The figures 500 and 2 are estimated and will be measured.

**Counts, aggregations and sorts** have no matcher, and answer all of these operators from the index. The result differs
from a full scan by the documents in `_trunc` and, for `$regexp` and `$fuzzy` on exact strings, the capped ones, as in
section 5.6. `$phrase` is exact: the index calls the same function on the same positions. For `$word` the count is of
the documents with a matching **term**, a synonym or an n-gram included.

**Limits of this design.** A pattern inside a phrase (`"tra* running"`), a text with several fuzzy words in one operand,
and scores for these operators are not designed, nor are patterns on `_id`, words in a fixed order, a range on the words
of a text, and "at least so many of these words". Only a pattern on `_id` may need a change of the format. Several
`$word` in an `$and` test several words, at any distance.

### 5.8 Conditions on the elements of an array

```sql
-- one address is in Rome and has this zip code
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"addr": {"$elemMatch": {"city": "Rome", "zip": 100}}}}');
-- one number of the array is between 1 and 5
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"nums": {"$elemMatch": {"$gte": 1, "$lte": 5}}}}');
-- an address in Rome and an address in Paris
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"$and": [
  {"addr": {"$elemMatch": {"city": "Rome"}}}, {"addr": {"$elemMatch": {"city": "Paris"}}} ]}}');
-- no address in Rome
SELECT * FROM ks.t WHERE expr(doc_idx, '{"filter": {"$not": {"addr": {"$elemMatch": {"city": "Rome"}}}}}');
```

**`$elemMatch` is not built yet** (rows 7.17a to 7.17c of the [plan](IMPLEMENTATION-PLAN.md)): the parser refuses it. It
comes at the end of phase 2. It needs no option and no declared path: it works
on every array of every table. What it needs of the format is in format 1.0: the position of an element is at the end of
the terms of `_any` ([section 4.7](02-DOCUMENT-MODEL.md)).

**Without it, arrays are not traversed.** An array of objects has the paths `addr.0.city`, `addr.1.city`, and no value
at `addr.city`: a positive operator on `addr.city` matches no such row, and a negated one matches them all. Two
conditions on `addr.0.city` and `addr.0.zip` are on one element, but its position must be known. Nor do ranges look at
elements (section 5.3). None of this changes.

**Two forms.** The members of the operand decide:

| Operand of `$elemMatch` | Form | True for an element when |
| :--- | :--- | :--- |
| a filter: paths, `$and`, `$or`, `$not` | on the members of the element | the filter holds, its paths read from the element |
| operators: `$eq` `$ne` `$gt` `$gte` `$lt` `$lte` `$in` `$nin` `$wildcard` `$size` `$regexp` `$fuzzy`, or one `$elemMatch` alone | on the element itself | all of them hold for the element as a value |

- **The row matches when the value at the path is an array and at least one of its elements passes, alone, the whole
  operand.** Anything that is not an array does not match, nor does an empty array.
- **The filter form is defined by positions**: with `addr`, the operand `F` holds when there is a position `i` of the
  array for which `F`, with `addr.i.` put before each of its paths, matches the row. So every rule of section 5.3 holds
  inside, on equality with arrays, null, types and missing paths, and there is no second set of rules.
  - A negated condition is true for an element without the member, or that is no object: `{"city": {"$ne": "Rome"}}`
    matches `[{"zip": 1}]` and `[5]`. `{"city": {"$exists": true, "$ne": "Rome"}}` asks for the member. MongoDB skips
    the elements that are neither objects nor arrays.
  - `{}` is true for every element, so it asks for an array that is not empty.
  - `_id` is an ordinary member there, not the partition key.
  - `$match`, `$phrase` and `$word` are errors inside: an analyzer makes one text of all the elements ([section
    5.5](03-CQL.md)). A path that starts with `$` is an error too.
- **The operator form looks at the element as a whole, never inside it**: `{"a": {"$elemMatch": {"$eq": 1}}}` does not
  match `[[1]]`, as `{"a": 1}` does not. For an array of arrays, `{"$elemMatch": {"$elemMatch": {"$gt": 5}}}`.
  `{"$size": 2}` asks for an element that is an array of two. `$all`, `$exists` and `$hasValue` are errors there, with
  the message "not in this version"; `{"$elemMatch": {}}` is the way to ask that there is an element.
- **Nested arrays of objects** nest the operator:
  `{"orders": {"$elemMatch": {"id": 7, "lines": {"$elemMatch": {"sku": "A", "qty": {"$gt": 1}}}}}}` asks for one line of
  one order.
- **Limits.** Each operator inside counts in `max_filter_properties` and `max_filter_patterns`, and so does `$elemMatch`
  in the first; its operand counts as a filter object in the filter form, and each `$elemMatch` as a level in
  `max_filter_depth`. There is no new setting.

| Filter | Matches | Does not match |
| :--- | :--- | :--- |
| `{"a": {"$elemMatch": {"x": 1, "y": 2}}}` | `{"a": [{"y": 2, "x": 1, "z": 0}]}`, `{"a": [{"x": [1, 3], "y": 2}]}` | `{"a": [{"x": 1}, {"y": 2}]}`, `{"a": {"x": 1, "y": 2}}` |
| `{"a": {"$elemMatch": {"x": 1}}}` | `{"a": [{"x": 1}]}` | `{"a": {"0": {"x": 1}}}`: an object with a member named `0` |
| `{"a": {"$elemMatch": {"$size": 2}}}` | `{"a": [[1, 2]]}` | `{"a": [1, 2]}` |
| `{"a": {"$elemMatch": {"$gt": 1, "$lt": 5}}}` | `{"a": [0, 3]}` | `{"a": [0, 9]}`, `{"a": 3}`, `{"a": ["3"]}`, `{"a": [[3]]}` |
| `{"a": {"$elemMatch": {"$ne": 5}}}` | `{"a": [5, 6]}`, `{"a": [null]}` | `{"a": [5]}`, `{"a": []}`, `{}` |
| `{"$not": {"a": {"$elemMatch": {"$gt": 5}}}}` | `{"a": [1]}`, `{"a": []}`, `{"a": 9}`, `{}` | `{"a": [1, 9]}` |
| `{"a": {"$elemMatch": {"x": {"$exists": false}}}}` | `{"a": [{"x": 1}, {}]}` | `{"a": [{"x": 1}]}`, `{}` |

**What the usual questions become:**

| Question | Filter |
| :--- | :--- |
| conditions met by the same element | one `$elemMatch` |
| conditions met by any elements, the same or not | an `$and` of one `$elemMatch` for each |
| no element is in Rome | `$not` around the `$elemMatch`; rows without the array, without elements or with a value that is no array match too |
| one element is not in Rome | `{"addr": {"$elemMatch": {"city": {"$ne": "Rome"}}}}` |
| the member is missing in an element | `{"addr": {"$elemMatch": {"zip": {"$exists": false}}}}` |
| the member is missing in every element | `{"$not": {"addr": {"$elemMatch": {"zip": {"$exists": true}}}}}`; rows without the array, without elements or with a value that is no array match too |
| every element is in Rome | no element is not: `{"$not": {"addr": {"$elemMatch": {"city": {"$ne": "Rome"}}}}}`, beside `{"addr": {"$elemMatch": {}}}` to leave out the rows without elements |
| the array has elements | `{"addr": {"$elemMatch": {}}}` |
| more than 3 elements | `{"addr": {"$elemMatch": {}}, "addr.3": {"$exists": true}}`; the second alone also matches an object with a member named `3` |

"Every element" has no operator of its own. The rewrite with a range has a trap: "no element is at most 5" is also true
of an element that is a string, since ranges do not mix types. The number of the elements that match cannot be asked.

**Why ranges keep looking at the value alone.** `{"a": {"$gt": 5}}` does not match `{"a": [9]}`, although `{"a": 9}` as
an equality does.

- It is the rule of the Data API, whose operators this syntax takes ([section 15](03-CQL.md)). MongoDB and DSE Search
  look at the elements.
- On an array, two ranges beside each other would each be met by an element of its own: `{"$gt": 1, "$lt": 5}` would
  match `[0, 9]`. DSE Search does this. `$elemMatch` says which is meant.
- A negated range is the opposite range, and on an array both could hold.
- So no filter changes its result, and nothing is migrated. Who comes from DSE Search or MongoDB gets no error but an
  empty answer, and writes `$elemMatch`.

**Candidates of the operator form.** The element terms already hold every direct element with its type: `c:p` on a
dedicated path, `_any` of kind "element" on a catch-all one. All the conditions are on one element, that is on **one
term**, so they are tested together: `RE(p, S)` is the documents with an element term in the set `S` that satisfies them
all.

| Type of the bound | Terms of `S`, after the path and the kind on a catch-all path |
| :--- | :--- |
| string | between `50 ‖` the bounds; a capped bound becomes inclusive |
| number | two ranges: `30 ‖ SL` for the `long`s between the bounds, `31 ‖ SD` for the `double`s. Exact for every number, large `long`s included, since a canonical `double` is never an integer that a `long` holds |
| date | `40 ‖ SL` |
| boolean | the at most two terms |

- `$eq` and `$in` give single terms; `$ne`, `$nin` and the patterns beside them remove terms. A capped term is kept when
  the whole string may satisfy the conditions. A set that cannot hold a value (`{"$gt": 5, "$lt": 1}`, or bounds of two
  types) is a query without documents. A pattern reads its terms as in sections 5.6 and 5.7, on the element terms alone.
- Candidates: `RE(p, S) ∨ Cut⁺(p)`.
- **`$ne`, `$nin` and `$size`** that no other condition stands beside but one another use the positions, `EM` as below,
  with `V` in place of `V ∨ E`: a `$binary`, or a number that is unrepresentable, has no element term, and differs from
  every operand.
- **`$size` beside another operator**: beside `$eq` or `$in` it keeps the literals that are arrays of that length;
  beside a range or a pattern the set is empty. The hash of an array in an element term does not tell its length.
- A numeric range reads terms, not points. Each document that a range reads counts in the budget (below). On 300,000
  documents of 20 numbers, about 4.5 million distinct ones among 6 million: 0.8 ms for 61 documents, 4 to 6 ms for 1% of
  the values and 0.14 s for half of them, against 0.3, 1 and 7 ms with points (measured). Behind a selective clause, and
  for a page of frequent matches, a dedicated path reads the doc values of `c:p` instead. Points with doc values for the
  elements would add about 310 bytes to such a document, which has 290 for its element terms and doc values (measured).
  Counting half of the values of a billion such documents would take about 470 s of one thread without points, and 23 s
  with them (scaled). They are left out: they can come later as an option of a path index, with its generation, for the
  tables that ask for it.

**Candidates of the filter form: conditions joined on the position.** The members of an element are values at paths of
their own, `addr.3.city`, on the catch-all fields, so the index knows which element holds what. `EM(p, F)` is a **query
class of the index**:

`EM(p, F) = A(p) ∧ ∨ over i < K of ( X(p.i) ∧ F(p.i) )`, and the candidates are `EM(p, F) ∨ Cut⁺(p)`

- **`A(p)`**, the value at `p` is an array, is every document with a length at `p`: the documents that have the field
  `n:p`, or the union of the terms of kind "length" of the path, one for each different length and outer position, both
  on a "both" path. `_exists`, `_null` and `_anyn` have the same path for an element `3` and for a member named `3`, so
  without this test an object with a member named `0` would pass. It is asked at each level of a nested `$elemMatch`,
  for `EM` and for `$ne` and `$nin` alone, on the positive and on the subtracted side. `RE` does not need it: only
  arrays write element terms.
- **`F(p.i)`** is the filter translated by section 5.3 with `p.i.` before its paths, the marks of `Cut` included, for
  the paths of a vector index inside an element. A `$elemMatch` inside is an `EM` or an `RE` of its own. The terms of
  `_trunc` are read once per segment when they are at most 1,000; without one below `p` the marks are not looked up
  again. Otherwise **the documents with a mark that the `Cut` of a condition of `F` names, at any position, are
  candidates at once**. The condition has no term there, so its positions do not lead to them: rows with the mark
  `items.0.embedding`, left by a vector index that was dropped, would be lost. A mark whose path is hashed counts as one
  that is named; with more than 1,000 terms every document with a mark does.
- **`K`** is the greatest length of an array at `p` in the segment, and at most `max_indexed_values`, since no later
  element is indexed: the largest point of `n:p`, or the greatest term of kind "length" of the path in `_any`, both on a
  "both" path. That term is found by seeks at doubling lengths and then between the last two, about 2 × log2(`K`), or by
  reading the lengths when `A(p)` reads them. No match is beyond `K`: an array whose length was not indexed is marked in
  `_trunc`.

**Which positions are looked at:**

- **Conditions read from `_any` give their positions**: equalities, but with null, ranges on strings and booleans,
  `$size` and patterns. The terms of one path and value are next to each other, one for each position, so a condition is
  **one seek per segment**, whatever the length of the arrays and the number of levels around it, and the terms that
  follow. Two conditions are joined on equal positions, in a nested `$elemMatch` on the outer ones, and the documents of
  the two terms are intersected.
- **What the join keeps.** Two equalities at the same level are merged on the bytes of `Pos`, whose order is the same in
  both lists though it is not that of the numbers, so nothing is kept in memory. A condition with many values, a range
  of strings or a pattern, or one at another level, is read once, and each of its terms is intersected with the
  documents left at its position. Those are kept, position by position, and only shrink. They count in
  `filter_read_space`; when they do not fit, the operator is answered as over the budget (below).
- When such a condition is met by every match of `F`, the least frequent one leads: only its positions are looked at,
  and neither `K`, `X(p.i)` nor `A(p)` is read, because such a term is written below an array only.
- **The other conditions**, on null, `$exists`, ranges on numbers and dates and the negated ones, are looked up at each
  position that is left: `_exists`, `_null` and `_anyn` name the path with its position. When no condition gives
  positions, they are looked up at each of the `K`.
- **`{}`** is `A(p)` without the length 0, and no position is read.
- **An operand that is only negated** (`{"city": {"$ne": "Rome"}}`, `{"$ne": 5}`): an array that has elements and none
  with the value passes at once, without its positions: `A(p)` without the length 0, minus the documents that have the
  value at some position. Only the documents that have it are looked at position by position. On the subtracted side a
  capped string that may be the value counts as the value.

**How it is searched**: up to 32 positions stay open as clauses, and only advance to the candidates of another member
that leads. With more, or with a range on numbers or dates, which has no doc values on catch-all fields, the class goes
through the positions one at a time and keeps **one set of documents**, at most a bit per document of the segment, so
its memory does not grow with `K`. The set is kept while the request searches the shard and counts in
`filter_read_space`, as that of a pattern (section 5.6). The next page builds it again. That is cheap when a condition
gives the positions; a page whose operand has only ranges on numbers or negations costs what a count does.

**Cost.** On 400,000 documents in 5 segments (6 for the ranges alone), 99.9% with 20 objects of 4 members and 0.1% with
1,000, so that every segment has a long array; warm cache, one thread, one machine (measured). A page is one of 4 KiB
that the query reads, what a cold cache pays:

| Filter inside `$elemMatch` | Time | Pages |
| :--- | :--- | :--- |
| a city (1 in 1,000) and a zip code (1 in 1,000) | 1.3 ms | 42 |
| a city that no document has, and a zip code | 0.08 ms | 17 |
| a kind (1 in 5) and a zip code | 9.6 ms | 329 |
| **a city and a range that holds 10% of the numbers** | 27.9 ms | 2,855 |
| the same, the range from terms | 62.9 ms | 1,286 |
| that range alone, 20 positions looked at | 19 ms | not counted |
| the same, 1,000 positions | 133 ms | not counted |
| that range alone from terms, for the subtracted side, 20 positions | 49 ms | not counted |
| a city that is not X (1 in 1,000), by the rule on negated operands | 2.0 ms | 70 |
| a kind that is not X (1 in 5), by the same rule | 22.8 ms | 426 |
| a city that is not X, every position read, 20 and 1,000 of them | 27.3 and 37.7 ms | 347 and 2,416 |

A node with 12 shards of 50 segments ([section 18.1](08-SCALABILITY.md)) answers the first in about 0.16 s of one
thread, and in 0.5 s with a cold cache (scaled, 0.1 ms per page). For a billion documents the range alone takes about 48
s of one thread, and the city that is not X 5 s by the rule, 68 s without it (scaled).

**An equality does not make a range on numbers beside it cheap.** A common value is at every usual position, and at each
the range reads all the documents that it holds in the segment, whoever has the value: a city and the range cost more
than the range alone. With 20 reviews in each of the 83 million documents of a shard and 40% of the stars at 4 or more,
`{"author": "ann", "stars": {"$gte": 4}}` would read 660 million documents, which count as 66 million, over the default
budget, however rare the author is.

**So a condition inside the operand may be left to the matcher**, in a range read and on the positive side only, when it
is a member of a conjunction and another member of it gives the positions: as soon as its work at one position counts
for more than 1,000 × the documents that the others leave there, or the budget is spent. That only adds candidates:
here, the rows with a review by `ann`. Never inside a negated `$elemMatch` or a nested one that is subtracted, and never
in a count, an aggregation or a sort.

**What bounds it**: `max_pattern_terms` (section 5.6). These count, on both sides of a negation:

| Work | Counts as |
| :--- | :--- |
| a lookup of a term or of a range of points, at one position | a seek, 10 terms |
| a term read: positions, ranges of strings, patterns, ranges on numbers of the subtracted side | 1 |
| 10 documents read by a range, by `RE`, by `A(p)`, by `X(p.i)`, `$exists` or a null | 1 |

- 1,000 positions, two conditions looked up at each and 50 segments are 1 million, a tenth of the default.
- **When another member leads**, the operator is left to the matcher, where section 5.6 allows it, as soon as this count
  is over 1,000 × the documents of the lead in the segment, whatever it is made of. Beside a clause with one document,
  the range of 10% above took 2.7 ms, about 7 s for a billion documents (scaled): with this rule it stops at a count of
  1,000.
- **Over the budget** a range read leaves the whole operator, `EM ∨ Cut⁺`, to the matcher where section 5.6 allows it.
  Otherwise it fails with `INDEX_RESULT_TOO_LARGE`, the error of section 5.2. The way out is a
  selective condition, inside the operand or beside it.
- **A count, an aggregation or a sort leaves nothing out**, so when one shard needs more than the budget it fails with
  the same error. The limit is real: at the size above, a count with an equality and a wide range fails at the default.
  The ways out are a narrower range, a higher `max_pattern_terms`, at most 100 million, which the 66 million fit, and
  reading the rows with a filter query in place of counting them. This is the case for which points or ordinals in a
  path index can come later.
- **The deadline** is asked at each position, and inside one as in every enumeration of terms and points ([section
  10.3](06-READ-PATH.md)).

**Negated**: `$not` is not pushed into the operand; it asks that **no element** passes. The candidates are `U −` the
documents where one passes **for certain**. Two rules make the subtracted side certain:

1. A document with a mark that the positive form looks at, `Cut⁺(p)` or a `Cut` inside, is never subtracted.
2. Inside, each condition is replaced by one that holds for certain: a capped string that may differ is not a match of a
   positive condition, and is one of the values that a negated condition excludes; a range on numbers or dates reads the
   terms of `_any` between its bounds, by the table above with kind "value", all the positions in one pass, since
   `_anyn` can hold the point of another path. What has no certain form (`$hasValue`, a pattern over the budget) makes
   the whole operator subtract nothing: the candidates are `U`.

Outside `$elemMatch` the rule stays that `$not` never subtracts a range.

**Counts, aggregations and sorts** have no matcher. The index answers `$elemMatch` alone, same element included, so
nothing is refused but what is refused outside it, `$hasValue` on a path that is not a value path, which no path inside
an array is. The result differs from a full scan by the same documents as in section 5.3: those in `_trunc`, capped
strings, and in the filter form the approximate bounds of large `long`s and the points of another path. Sort keys and
aggregation values do not change: an array is one group in a sort, and an aggregation takes the values of **all** the
elements of a matching row, not only of the element that matched.

**The matcher** goes through the elements in order, applies the operand to each and stops at the first that passes: at
most the elements × the conditions, on a tree that is already parsed. It asks for the deadline every 1,024 elements. A
row estimate is the sum over the positions of the rarest condition of each.

**Why the position is at the end of the terms.** What was compared: bytes on documents with an array of 20 objects of 9
members, 2,758 bytes each with the position inside the hashed path, merged to one segment; the query for a city and a
zip code on the 400,000 documents above; the figures of the ordinal are from another run on the same data (measured,
Lucene 9.8, one shared machine):

| Structure | Bytes per document | Query | Same element decided by |
| :--- | :--- | :--- | :--- |
| The position inside the hashed path | none | 1.7 ms when the longest array has 20 elements; 22.5 ms and 2,272 pages at 1,000 | the index, every operator |
| **The position at the end of the term** | **+173 (6%)**; +3 with 4 members | **1.3 ms, 42 pages, whatever the length** | the index, every operator |
| The first, and the ordinal of the element as the position of a term without it | +1,304 (47%) | 0.9 ms, 47 pages | the index; ranges read every term between the bounds with its positions |
| The first, and terms of the member without the position | +1,018 (37%) | not timed | the matcher: counts, aggregations, sorts and negations could not be answered |
| The first, and a term per pair of members | +11,665 (4.2 times more) | not timed: one term | the index, for two equalities only |
| A Lucene document per element (block join) | −167 | not timed | the index |

- **With the position inside the hashed path** each position is somewhere else in the dictionary, and each is a lookup
  per condition and segment, up to the longest array of the segment: a segment of millions of documents has one near
  `max_array_length`. For 600 segments and 1,000 positions that is about 2.7 s of one thread, and 27 s with a cold cache
  (scaled), over the timeout of 10 s, for a filter that two rare values make selective.
- **At the end of the term** the positions of a value are neighbours. Only paths below an array pay, a few bytes for
  each term. Indexing the member terms of the 9 members took from nothing to a third more CPU in several runs on a busy
  machine, those of 4 members about the same. It is measured again before the freeze.
- **A document per element breaks the rest of the index**, which has one Lucene document per row: 21 documents for a row
  here, and Lucene allows 2^31 in a shard. Upserts by `_pk`, soft deletes, the live-document counts, `_token` as index
  sort, placeholders, expiration and the merge policy all count or replace documents one at a time; a vector or a sort
  key would be on the parent and the filter on the children. One nested array inside another needs one more level of
  children.
- **The ordinal as the position of a term** is as fast, for eight times the bytes and a second field to keep right. If
  ranges ever need it, it can come as a path index, with its generation, for the tables that ask for it; nothing is
  reserved for it.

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
| `_id`: `$eq`, `$in` | partition key; a point read (section 5.4) |
| `_id`: `$ne`, `$nin`, `$gt`, `$gte`, `$lt`, `$lte`, `$exists`, sort | the key too, by the value it holds, with the option `id_format` (section 5.4) |
| sort on several paths, `skip`, limit, `findOne` with sort | [section 10.4](06-READ-PATH.md), on declared sort paths |
| `countDocuments` with `upperBound` | `json_index_count` with `"max_count"` one above the bound, approximate; or `SELECT count(*)`, bounded by `count_max_rows`: it fails past the bound. The answer of the Data API, 1,000 with `moreData`, is obtained with a `SELECT` of the key and `LIMIT 1001`: with 1,001 rows the count is 1,000 and there is more |
| `estimatedDocumentCount` | `json_index_count` without a filter ([section 11](06-READ-PATH.md)); later read from per-segment statistics |
| `$lexical`, `$match`, `$vector` with `$binary` | [section 14](07-SEARCH.md) |
| `findAndRerank` (hybrid search) | the sort `$hybrid`, with `hybridLimits` as `candidates` and their sum as `LIMIT` ([section 14.3](07-SEARCH.md)), phase 6: the rows of both sides with their ranks. The reranker stays outside |
| `includeSimilarity`, `includeScores`, `includeSortVector` | `json_index_similarity(doc)`, `json_index_score(doc)`, and for the ranks `json_index_lexical_rank(doc)`, `json_index_vector_rank(doc)` (section 5.2), phase 6; the sort vector is the one the client sent |
| document limits | rejected at validation ([section 4.5](02-DOCUMENT-MODEL.md)), with the definitions and the defaults of the Data API but for the size of a document, in bytes, and the limits that only the index has; differences below |
| projection | `json_project(doc, '<projection>')` (section 5.2), on the coordinator; differences below. `$similarity` is not part of the document: the client adds it from `json_index_similarity(doc)` |
| external rerankers, update operators, `findOneAnd*`, `$vectorize` | not index features: coordinator or client |

Differences from the Data API:

- **Visibility**
  - writes are visible to index queries after the indexing and refresh delay, except point reads and `_id`
    equality; `"refresh": "wait_for"` covers unsorted filters ([section 6.4](04-WRITE-PATH.md));
  - sorted queries, counts and vector search find rows through one replica per range ([section
    3.2](01-ARCHITECTURE.md)). A sorted find at `LOCAL_QUORUM` can thus miss a row acknowledged at `LOCAL_QUORUM` until
    the searched replica has it indexed, and `"refresh": "wait_for"` with a sort gives read-your-writes only on one
    node. With `sort_searches_quorum`, off by default, a sort searches as many replicas as the level reads: only
    the refresh delay is left, and `"wait_for"` avoids it.
- **Filters**
  - `{"a": {}}` is equality with the empty object; the Data API adds no condition for it;
  - `{"a": [1, 2]}`, an array as an implicit `$eq`, is accepted; the Data API asks for `$eq`;
  - `$match` works on any path that has an analyzer and in any position, negated too; the Data API has it on `$lexical`
    only;
  - `$wildcard` (section 5.6), `$regexp`, `$fuzzy`, `$phrase`, `$word` (section 5.7) and `$hasValue` (section 5.3) are
    additions: the Data API has no operator for patterns, phrases, or the values of a map. They answer the text patterns
    of DSE Search ([COMPARISON-DSE-SEARCH.md](COMPARISON-DSE-SEARCH.md));
  - `$elemMatch` (section 5.8), with MongoDB's name, is an addition: the Data API has no condition on one element of an
    array. Ranges look at the value alone, as in the Data API; those of MongoDB look at the elements too;
  - `_id` is accepted under `$or` and several times;
  - `$ne` and `$nin` on `_id` accept every type; the Data API accepts them for strings and numbers;
  - ranges on an `_id` that is a `$uuid` or an `$objectId` are those of its string; the Data API has none that work;
  - an empty `$in` under `$or` matches nothing; the Data API drops the clause;
  - `{"$or": []}` and `{"$not": {}}` match nothing; the Data API drops them, so alone they match every document;
  - an empty `$in` beside an `$in` with values, in one conjunction, matches nothing; the Data API drops the empty one.
    A layer that wants the behaviour of the Data API drops the empty clauses before it sends the filter;
  - `$uuid` elements of an array are typed strings; the Data API hashes them as objects;
  - ranges on strings match strings only; the Data API keeps the hashes of arrays and objects in the same column, so
    its ranges can match those too;
  - `$exists` is accepted on `$lexical`; the Data API has only `$match` there, which it refuses under `$not`;
  - a value that has an operator and another member, `{"a": {"$gt": 1, "b": 2}}`, is an error; the Data API can take
    it for the operator and an equality with the whole object;
  - a path below `_id` is an error, and an empty string on `_id` matches nothing; in the Data API the first matches
    nothing and the second is an error.
- **Sort**
  - sort and aggregations work only on declared sort paths; the Data API sorts on any path in memory, up to 10,000
    matching documents;
  - sorted queries have a cursor and no limit of 10,000 sorted documents; one page returns at most
    `search_max_limit` rows. A sorted query of the Data API fails when 10,000 documents or more match, and returns at
    most 50 documents, after `skip`, without a page state to read on from;
  - `sort` can also be an array of single-member objects;
  - a sort by `_id` needs a key with an order (section 5.4): the collections of the Data API have it with `id_format`;
  - objects and arrays are groups of their own, unordered inside; the Data API orders them by their content. Strings
    sort by UTF-8 bytes of their first 256 bytes; those of the Data API by all their UTF-16 units, which puts the
    characters above U+FFFF before those from U+E000 on. Ties are broken by token and key; those of the Data API by
    `_id`;
  - BM25 scores use the statistics of the node that is searched;
  - a table can have several vector indexes, on any paths, each with its own dimension, similarity and options, and a
    vector or hybrid sort names the one it uses; the Data API has one vector per document, `$vector`. A hybrid sort
    takes any analyzed path too.
- **Projection** (`json_project`, section 5.2)
  - a path with a segment that starts with `$` after the first one, `a.$b`, or a path below `_id` or a reserved field,
    `{"$lexical": {"x": 1}}`, is an error; the Data API accepts the first, and the others when nothing else names the
    field;
  - an empty segment, as in `a.`, is the name of a member, as in a filter; the Data API refuses it;
  - the numbers of a `$slice` can be written `2.0`, as the integers of a filter, and one beyond an `int` counts as
    the nearest `int`; the Data API refuses the first and wraps the second. One of more than 100 characters is an error;
  - a projection has at most 65,535 bytes;
  - a missing projection is the one of the Data API for `{}`, which its layer sends: null is an error here.
- **Values**
  - `_id` is the partition key with its CQL type;
  - numbers are `long` or `double`; the Data API compares exact decimals. Two decimals that differ beyond the
    precision of a `double` are equal here, and a large decimal with a fraction is rounded, so it can compare below an
    integer that it exceeds ([section 4.4](02-DOCUMENT-MODEL.md)). A number of a filter beyond the range of a `double`,
    such as `1e400`, is an error; the Data API accepts it;
  - `$date` accepts an integer written with a fraction of zero, `5.0`; the Data API does not;
  - several vector indexes per table, on any path, up to 8,192 dimensions by default; the Data API has one, on
    `$vector`, up to 4,096.
- **Limits**
  - `$all` has at most `max_in_values` values, `$and`, `$or` and `$not` are nested at most `max_filter_depth` times,
    and a filter has at most `max_filter_objects` filter objects (section 5.2); the Data API limits the values of
    `$in` and `$nin` and the number of conditions only;
  - strings longer than 1024 bytes are indexed by prefix and checked by the matcher; the Data API rejects strings
    over 8,000 bytes;
  - `max_document_bytes` counts bytes; the Data API counts characters;
  - `max_properties` counts the members of the whole document that are indexed, as the Data API does; its additional
    limit of 1,000 per object is not applied;
  - `max_indexed_values` (10,000, array elements included) is an additional limit: the Data API bounds properties
    and array lengths only;
  - `max_parsed_values` (100,000, the content of `_id`, reserved fields and vectors included) is another: it bounds the
    memory of a parsed document;
  - a text with more tokens than `max_analyzed_tokens` is accepted (section 5.5).
- **`indexing` allow and deny** are the options `indexed_paths` and `excluded_paths` (section 5.1), with the same
  answers: equality and `$in` on a sub-document compare its indexed members, and an array of any length is accepted where
  it is not indexed. Five differences are left:
  - a path with a position is refused when one of its readings is denied, `a.0.b` with `a.b` denied, `a.0.1` with `a.1`
    denied. Super shredding accepts the filter: on `a.0.b` it finds nothing, on `a.0.1` it finds the elements;
  - the Data API counts the depth, the length of the paths and the names that start with `$` in the whole document, the
    index only where it is indexed. The Data API checks a document first, so its clients see no difference;
  - with `a.b` allowed, the Data API bounds the length of an array at `a`, of which the index has nothing;
  - with `a.0` allowed, the Data API accepts a filter on `a.0.b`, but removes the members of the objects in an array
    at `a` before it indexes them, dates included, so that `{"a": [{"b": 1}]}` is not found. The index finds it.
    This was confirmed on a collection with super shredding: it is a defect of the Data API, not copied here;
  - with `a.$date` denied, the Data API removes that member before it indexes the date at `a`, which is then not found.
    For the index the entry changes nothing: a date is one value, without members.

### 15.1 How the Data API uses the index

A collection is a table with the key `frozen<tuple<tinyint, text>>`, a `timeuuid` for the conditional writes and the
document as one JSON column, with one document index, created with the option `'id_format': 'data_api'`.

- **`_id`.** Every operator takes the key as the CQL literal in a string, with the quotes of the text doubled:
  `{"_id": {"$gt": "(2, '9')"}}`, `{"_id": "(1, 'it''s')"}`. The types are those of the key: 1 string, `$uuid` and
  `$objectId`, 2 number, 3 boolean, 4 null, 5 date in milliseconds. A range on null is refused by the Data API itself.
- **Sort paths.** `createCollection` takes an optional list `options.sort.paths`, which becomes the option `sort_paths`.
  A sort whose every path is in the list goes to the index, at `LOCAL_QUORUM`, the level of the Data API. A sort on
  another path is always done in memory by the Data API, over the rows of the filter, as with super shredding. The list
  cannot change after the creation. The text of the expression must be the same on every page of the
  driver: a paging state is refused with another text, one that only formats the JSON differently included.
- **`options.indexing`** of `createCollection` is passed as it is: the paths of `allow`, separated by commas, are the
  option `indexed_paths`, those of `deny` are `excluded_paths`, `["*"]` is `*`. An empty `allow` or
  `deny` means every path there: the option is omitted. The paths of the Data API are already
  escaped for `.` and `&`; a comma, a `*` in a name, and a space at the start or the end of a name need the `&` of
  section 5.1. `CREATE INDEX` accepts every list that the Data API does. With `sort.paths`, a path that the list leaves
  out is an error of `CREATE INDEX` (section 5.1). The Data API refuses the paths that are not indexed itself, before
  the index does; `_id` with `$eq` or `$in` is accepted by both also when it is not in the list.
- **`countDocuments`** with a limit of n reads the keys of the filter with `LIMIT n + 1`: a row more than n means that
  there is more.
- **`findAndRerank`** (phase 6) becomes one statement in place of two: `{"$hybrid": {"$lexical": <text>, "$vector":
  <vector>}}` at `LOCAL_QUORUM`, with the filter, `hybridLimits` as `candidates`, and their sum as `LIMIT`. It gets the
  documents of the union, the rank on each side and the similarity, then calls the reranker, breaks its ties by the
  ranks, projects and cuts. A collection without a lexical index, or a command without a text, is a plain vector sort.
- **Errors.** It recognises a refused document, a refused filter and a query that is too expensive by the beginnings of
  section 5.2. The last one is an error of its client, and it does not send the query again. It tells the causes apart
  by the name of the setting, a contract as well, and sorts the rows itself only for
  `json_index.max_rejected_candidates`. It speaks version 4 of the native protocol, so it does not see the reason of a
  failed read.

### 15.2 Coverage

The state on 26 December 2026, from 43 suites of integration tests of the Data API run with collections on this index:

| Tests | Number |
| :--- | :--- |
| run | 786 |
| passed | 558 |
| skipped | 61 |
| failed | 167 |

| Cause of the failures | Number |
| :--- | :--- |
| a feature that the index does not have: vector, `$vectorize`, reranking, `$lexical`, ranges on `_id` (added since) | 146 |
| the environment of the run | 18 |
| `indexing` allow and deny, before the index had the lists | 3 |

None is a wrong answer of the index.
