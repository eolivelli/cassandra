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

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds section 4; section numbers are shared by all the documents.

## 4. Lucene document model

One document per partition.

### 4.1 Field names

No user input can produce the name of another field:

- system fields start with `_`;
- every other field is `<tag>:<rest>`, with the tags of section 4.6. In the fields derived from a JSON path, `<rest>`
  is the **escaped path**: a literal `.` in a member name is `&.`, a literal `&` is `&&`, as in the Data API;
- fields that belong to **one index declaration** carry the creation nonce `<n>` of that index, as 32 lower-case
  hexadecimal digits ([section 9.3](05-BUILDS-LIFECYCLE.md)): `x:<n>` and `xp:<n>` of an analyzer
  ([section 5.5](03-CQL.md)), `_vord:<n>` and `_vvh:<n>` of a vector index, and `o:<n>:<path>`, `an:<n>:<path>`,
  `at:<n>:<path>`, `as:<n>:<path>` of a sort path, where `<n>` is the nonce of the index that declares it, and
  `g:<n>:<path>` of a wildcard index ([section 5.6](03-CQL.md)). The documents write `o:p`, `an:p`, `at:p`, `as:p` for
  short.

**Dropping** an analyzer, a sort path or a wildcard index therefore only stops the writing of its fields: no other field
changes, no rebuild is needed, and an index created later on the same path, or with the same name, has other field names
and never reads the old terms. The typed fields of a dropped sort path go on: its path stays dedicated (section 4.5).

Each field name has one fixed Lucene schema (section 4.6). Lucene rejects a field whose schema changes between
documents, so a path that holds a string in one row and a number in another uses two fields.

**Paths.** The path of a value is the list of member names and array positions that lead to it from the root,
joined by `.`.

- An empty member name is an empty segment: `a.`, `.a`, `a..b`. The empty path is the root. A root member whose name
  is empty has the same path, so its own value is not indexed and cannot be filtered; its members can (`.x`).
- A segment addresses an **array position** only when it is the canonical decimal form of the position: `0`, or ASCII
  digits that do not start with `0`, at most 2,147,483,647. `a.00` is a member name and never matches an array.
- An **all-digit segment** is one or more ASCII digits, canonical or not.

### 4.2 System fields

| Field | Use |
| :--- | :--- |
| `_pk` | partition key: lookup, upsert, key retrieval, equality on `_id`. The term holds the serialized key, or its hash when it is longer than 1024 bytes; the binary doc value always holds the full key |
| `_token` | token-range restriction, index sort. Every document, tombstones included, carries exactly one |
| `_ver` | one binary doc value holding the version: timestamp, local deletion time, TTL, purge base, value hash. One read per lookup. Absent only on a placeholder that keeps no version |
| `_ldt` | local deletion time: expiration of a TTL cell, deletion time of a tombstone, else `Long.MAX_VALUE`. `_ldt` and `_pb` are the values inside `_ver`, except on a placeholder; so the version of a legacy cell with an invalid deletion time says that it never expires: both are `Long.MAX_VALUE` there, and the TTL is that of the cell |
| `_pb` | purge base: the later of the time the deletion was written (`_ldt` of a tombstone, `_ldt - ttl` of an expiring cell) and the cell's timestamp in seconds; `Long.MAX_VALUE` for a value that does not expire ([section 7](04-WRITE-PATH.md)) |
| `_epoch` | epoch of the memtable that holds the version; 0 when an sstable holds it, and on a placeholder ([section 6.5](04-WRITE-PATH.md)) |
| `_dead` | Lucene soft-deletes field: tombstone documents ([section 7](04-WRITE-PATH.md)) |
| `_doc` | present on every document whose JSON is valid (section 4.3), and on one that was not parsed because its text is over `max_document_bytes` or has more than `max_parsed_values` values: whether it is valid is not known. The positive side of negations |
| `_recheck` | document that every query must treat as a candidate: placeholders, rejected documents ([section 6.6](04-WRITE-PATH.md)), legacy cells with an invalid deletion time ([section 7](04-WRITE-PATH.md)) |
| `_reindex` | placeholder: a document to index again from the base row, version ties included ([sections 6.2, 6.5](04-WRITE-PATH.md)) |
| `_late` | document admitted over a missing or purgeable version, with an old timestamp or one not above that of the version it replaced, or over a document that is itself `_late`, with an old timestamp ([section 7](04-WRITE-PATH.md)) |
| `_trunc` | what was not indexed, by path (section 4.5) |
| `_analyzed` | the nonce of each index with an analyzer that looked for text in the document, with or without a token. A document of valid JSON that lacks that of an index was written before it, and the build of the index makes it again |
| `_exists`, `_null` | paths present, paths holding `null` |
| `_any`, `_anyn` | catch-all terms, catch-all numbers and dates (section 4.5) |
| `s:_id`, `d:_id`, `l:_id`, `b:_id`, `t:_id`, `o:_id` | partition key column, single-column keys only ([section 5.4](03-CQL.md)). With the option `id_format`, the typed field is that of the value in the key, which changes from document to document. No JSON path can have these names: a top-level `_id` is not indexed |
| `_vord:<n>`, `_vvh:<n>` | vector id and vector hash, written with the document. **Every** document written while the vector index exists has `_vord`, whatever its kind; without a vector it is −1. The one exception is a placeholder during the backfill (below). A document without the field was written before the vector index ([section 14.2](07-SEARCH.md)) |

Which fields a document has:

| Document | Fields |
| :--- | :--- |
| valid JSON, live or expiring | `_pk`, `_token`, `_ver`, `_ldt`, `_pb`, `_epoch`, `_doc`, the fields of the JSON (section 4.3), the `_id` fields, `_vord` per vector index, with `_vvh` when there is a vector; `_analyzed`, `_trunc`, `_recheck`, `_late` when they apply |
| text over `max_document_bytes` or `max_parsed_values`, valid or not | the same without the fields of the JSON, `_vord` −1: `_trunc` says "cut at the root", and each sort path has the "missing" key (section 4.5). The matcher rejects the row when its JSON is not valid |
| not valid (section 4.3) | `_pk`, `_token`, `_ver`, `_ldt`, `_pb`, `_epoch`, `_vord` −1; `_late` when it applies. It matches no filter, so it has no `_recheck`, a legacy cell included |
| tombstone | `_pk`, `_token`, `_ver`, `_ldt`, `_pb`, `_epoch`, `_dead`, `_vord` −1; `_late` when it applies |
| rejected document | [section 6.6](04-WRITE-PATH.md): system fields with `_recheck`, no `_doc`, `_vord` −1; `_late` when it applies, because the next write over it is judged by that mark |
| placeholder | [section 6.5](04-WRITE-PATH.md): system fields with `_recheck`, no `_doc`; `_vord` and `_vvh` as below |

A **placeholder** keeps `_vord` and `_vvh` of the document it replaces; for a key that had no document, `_vord` is −1.
When the document it replaces predates the vector index, both come from the backfill file
([section 14.2](07-SEARCH.md)); without a valid entry there, `_vord` is −1 when the backfill is complete, and absent
while it runs, because the scan may not have reached the key.

**Hashes** are SHA-256 truncated: the first 16 bytes for `_pk` of long keys, the value hash in `_ver`, `h:p`, the
array and object hashes in `c:p` and `_any`, the path hash of `_any` and that of long paths in `_exists`, `_null` and
`_trunc`; 8 bytes for the path prefix of `_anyn` and for `_vvh`. A 128-bit collision cannot be crafted in practice. A
64-bit one can, with about 10^10 hashes (2^32 attempts in theory): in `_anyn` it only adds candidates, and in `_vvh` it lets the author of a
row leave that row's own vector behind. Hashes are still not treated as proof on destructive operations: the full key
in the doc value is compared before a document is replaced.

Each shard is **sorted by `_token`**, and the shards follow the ring order.

### 4.3 JSON values: the Data API model

**Parsing.** `Index.validate`, the indexer, the matcher and the parser of query expressions use **one parser with
one configuration**:

- the input is **characters**: the stored bytes are decoded as UTF-8 and the parser gets a `Reader` or a `char[]`, never
  bytes. From bytes, Jackson guesses the encoding and skips a byte-order mark: `00 7B 00 7D` would be `{}`. From
  characters both are errors. Bytes that are not well-formed UTF-8 are not valid JSON. The type `text` accepts some (an
  encoded surrogate, `C0 80`): such a row matches no filter, and `Index.validate` rejects it;
- RFC 8259 and nothing more: no comment, no `NaN`, no leading zero. The parser reads up to the end of the input, so
  that text after the root value is an error;
- nesting up to 1,000 levels; Jackson's limits on the length of numbers, names and strings are lifted, since the
  limits of section 4.5 replace them. Deeper text is not valid. No limit of section 4.5 on the depth holds inside a
  vector, a reserved field or a document that bypassed validation, so code that goes through a whole tree is never
  recursive: 1,000 levels are too many for the stack of a Cassandra thread;
- the parser counts the values as it reads them and stops at `max_parsed_values` (section 4.5), so a hopeless document
  ends early. The matcher does not apply it: a row over the limit that bypassed validation is still valid JSON, and is
  found. Neither does the parser of query expressions, whose size is limited;
- the Jackson factory is the index's own: `CANONICALIZE_FIELD_NAMES` and `INTERN_FIELD_NAMES` off, since member names
  are user data and the shared table of names can fail on what the node parsed before; every `JsonReadFeature` off;
  `STRICT_DUPLICATE_DETECTION` off, duplicates being handled below; `INCLUDE_SOURCE_IN_LOCATION` off; in
  `StreamReadConstraints`, nesting 1,000 and every other limit at its maximum;
- a lone surrogate in a member name, escaped or not, makes the text not valid. A lone surrogate in a string is rejected
  by `Index.validate` and in a query expression ([section 5.2](03-CQL.md)). In a document that bypassed validation it is
  replaced by U+FFFD while parsing, so every later step sees well-formed text and one UTF-8 form;
- **errors do not quote the document**. Parse errors give the line and the column. The others name the escaped path, cut
  at 200 characters, with control characters escaped, and never a value.

A document is **valid** when it parses and its root is an object. A row that bypassed validation with anything else
matches no filter, in the index and in the matcher. The root is never read as an extended value: `{"$date": 5}` as a
document has a member with a `$` name, so `Index.validate` rejects it, and in a document that bypassed validation it
is an ordinary member.

The indexer builds a parsed tree, at most `max_document_bytes` of text: duplicate members, the order of section 4.5,
the hashes and the analyzers need the whole document. Nothing is emitted while parsing. The content of a top-level
`_id` is parsed and checked, but it is not in the tree. The size of a tree is in [section 6.3](04-WRITE-PATH.md).

**Paths that are not indexed** ([section 5.1](03-CQL.md), `indexed_paths` and `excluded_paths`) are left out of the tree
too, while the text is parsed: the validation, the walk of section 4.5, the hashes, the sort keys, the path indexes and
the matcher all use that tree, so they agree without a rule of their own, and an excluded value costs its parsing only.
What is parsed is checked as a whole: JSON syntax, 1,000 nested levels, duplicate members, lone surrogates and the
number of values.

- An excluded member of an object is not in it, also when the object is in an array. The elements of an array keep their
  positions.
- With `indexed_paths`, an object on the way to an indexed path is in the tree with the members that lead there, and has
  no term and no dedicated field, since no query can name it; it counts for the limits. A scalar on the way is not in
  the tree. Neither is an array, unless an entry goes on with a position, `tags.0` or `tags.0.name`: then the array at
  `tags` is in it as a whole, so that a filter on the position compares all that is there.
- Whether an object is an extended value is decided on the object as it is written, with its excluded members.

**Model.** Arrays are **not** traversed implicitly: an object inside an array has the path `a.0.b`, never `a.b`.
Ranges and sort apply to the value at the exact path. A condition on some element of an array is `$elemMatch`
([section 5.8](03-CQL.md)), which uses these paths. For the value at path `p`:

| Value | Dedicated path | Catch-all path (section 4.5) |
| :--- | :--- | :--- |
| any | term `p` in `_exists` | the same |
| null | term `p` in `_null` | the same |
| string | `s:p`: its first `max_exact_bytes` bytes (default 1024) | `_any`, kind "value"; capped in the same way |
| number | `d:p`, and `l:p` for an integer of magnitude 2^53 or more (section 4.4) | `_any`, kind "value"; `_anyn` |
| boolean | `b:p` | `_any`, kind "value" |
| date, `{"$date": n}` | `t:p` | `_any`, kind "value"; `_anyn` |
| `{"$uuid": ..}`, `{"$objectId": ..}` | as the string of their text in lower case | the same |
| array | `h:p`: hash of the array; `n:p`: length; `c:p`: one term per element | `_any`: the hash as kind "value", the length, one term of kind "element" per element |
| object | `h:p`: hash | `_any`, kind "value" |
| element `i` of an array | also a value of its own at `p.i`, always catch-all | |
| member `m` of an object | a value of its own at `p.m` | |
| on a sort path | also `o:p`, `an:p`, `at:p`, `as:p` ([sections 10.4, 11](06-READ-PATH.md)) | a sort path is never catch-all |

Empty containers follow the same rows: `[]` has a hash and the length 0, `{}` has a hash.

- **Element terms** (`c:p`) hold the direct elements only: the typed value of a scalar, `null` included, or the hash of
  a nested array or object. Equality on a scalar therefore queries the typed field **or** the element terms
  ([section 5.3](03-CQL.md)).
- **Hashes and lengths are computed on the whole value**, even when a limit stops the indexing of its members. The
  hash covers member order, strings in full, numbers in canonical form, and the value stored at the path of a vector
  index as plain JSON, whatever indexes exist (section 4.7).
- **Strings** are compared and indexed as their UTF-8 bytes. The cap cuts at a byte, not at a character. So a term
  shorter than `max_exact_bytes` is always a whole string, and a longer or equal literal is only ever a candidate:
  no field records which strings were cut.
- **Duplicate member names** in one object are rejected by `Index.validate`. In a document that bypassed validation
  the last one wins, at the position of the last one, in the indexer and in the matcher. Duplicates are resolved first,
  then the object is tested for an extended value.
- **Extended values.** An object with a single member is an extended value when it is one of these:

  | Form | Condition |
  | :--- | :--- |
  | `{"$date": n}` | the canonical value of `n` is a `long` (`5`, `5.0`, `-1`) |
  | `{"$uuid": "s"}` | `s` is a string as written, not an extended value, and has the form 8-4-4-4-12 in hexadecimal digits |
  | `{"$objectId": "s"}` | `s` is 24 hexadecimal digits |
  | `{"$binary": "s"}` | `s` is base64 of the standard alphabet, without line breaks, with its padding or without any: what `Base64.getDecoder()` accepts. The empty string is accepted |

  An extended value is **one scalar** everywhere: in the limits of section 4.5 it is no container, its member is not a
  property, and `$date` is not a segment of a path.
  `$uuid` and `$objectId` are equal to the plain string of their text in lower case, as in the Data API.
- **A vector is written in one of two forms.** **`$binary` is recommended, for production and for benchmarks.** An array
  of numbers is supported too, for demonstrations and quick tests, in documents and in queries. `$binary` holds the
  components in order, each a `float32` of 4 bytes, the **most significant byte first** (big-endian), in base64 of the
  standard alphabet (`+` and `/`), without line breaks, with its padding complete or absent: 1,536 dimensions are 6,144
  bytes and 8,192 characters. This is the only binary form, in all documents, queries and clients.

  The form is a cost of the table and of each vector search, since the index keeps no full vector and reads that of the
  row. Measured for the value of one vector of 384 dimensions:

  | Form | Bytes | After LZ4 | After Zstd |
  | :--- | :--- | :--- | :--- |
  | `$binary` | 2,050 | 2,050 | 1,529 |
  | numbers, shortest form of a `float` | 4,690 | 3,304 | 1,978 |
  | numbers, as `double` | 8,037 | 6,187 | 3,699 |

  Decoding `$binary` is one pass over a block of bytes; an array is a parse of each number. The CPU of the two is not
  measured.
- **`$binary`** is accepted at any path, so that a path can get a vector index later, and dropping one
  does not make rows impossible to update. It is a leaf with only its `_exists` term, no element term, and the sort key
  of an object: no filter operand can name such a value, so only `$exists: true` and negations match it. Containers hash
  it as the object it is written as.
- **`$` names.** `Index.validate` rejects an extended value that does not meet its condition, and any other member name
  that starts with `$` except the reserved fields at the top level. In a document that bypassed validation these are
  ordinary objects and members. These checks, that of unrepresentable numbers (section 4.4) and those of extended values
  are not made inside a top-level `_id` nor inside a reserved field; duplicates and lone surrogates are rejected there
  too. The checks apply to the value of the root member with an empty name, although it is never visited.
- **Reserved top-level fields.** `$vector`, `$vectorize` and `$lexical` have only their `_exists` term, and what a path
  index makes of them.
- **The path of a vector index**, `$vector` excepted, has only its `_exists` term and a "cut at `p`" term in `_trunc`
  (section 4.5), and, when its parent is an object at a value path, its member term, the hash of the array, so that
  `$hasValue` finds the row; a `$binary` has none, as no operand can name it; nothing below it is indexed. Filters on it
  are rejected while the index exists ([section 5.2](03-CQL.md)). After the index is dropped, those documents are
  candidates of every filter on the path and the matcher decides.
- **A top-level `_id`** is not indexed, nor anything below it: `_id` always means the partition key
  ([section 5.4](03-CQL.md)).

### 4.4 Numbers

Numbers are `long` or `double`, as in Lucene and OpenSearch, not the Data API's `BigDecimal`.

**One classifier**, shared by the indexer, the matcher, query literals, hashes, sort keys and aggregation keys, turns
the text of a number into a **canonical value**:

1. more than `max_number_length` characters (default 100, as the Data API): **unrepresentable**. The text is not
   parsed: exact decimal parsing is quadratic in the digits;
2. `d` = the nearest `double` (`Double.parseDouble`, which accepts any exponent). Infinite: **unrepresentable**. Zero:
   the `long` 0, which covers `-0.0`, `0e99999999999` and every underflow;
3. `1 ≤ |d| ≤ 2^63` and the exact decimal is an integer that fits a `long` (`5.0`, `1e2`): that `long`. The exponent
   is small here, so `BigDecimal` is safe; it throws on the exponents of step 2;
4. `d` is integral and in `[-2^63, 2^63)`: the `long` `d`. Otherwise the `double` `d`.

So a canonical `double` is never an integer within the `long` range. Compared with exact decimal arithmetic on 2
million numbers around every boundary, the four steps gave no difference.

**Equality is "same class and same value"; order is the exact mathematical order of the canonical values**, also
between a `long` and a `double`. Both are total and transitive, which hashes, element terms, `$in` and aggregation
keys need. They are not the order of the numbers as written: `1152921504606847076.5` (2^60 + 100.5) is rounded to
2^60 and compares below the integer 2^60 + 50. A literal is rounded in the same way before it is compared, so
`$gt 1152921504606847076.5` matches 2^60 + 50. Two decimals that differ beyond the precision of a `double` are equal
here; the Data API compares them exactly. Decimals down to -2^63 - 1024 are rounded to -2^63 and equal it; 2^63 stays a
`double`, above `Long.MAX_VALUE`.

**An unrepresentable number** is rejected by `Index.validate` (except in `_id` and in the reserved fields), and is an
error as a query literal. In a document that bypassed validation it exists, equals nothing, is outside every range,
satisfies the negated operators (`$ne`, `$nin`, not `$all`, `$exists: false`, not `$size`) but not a range under
`$not`, which is the opposite range, and sorts after all numbers. It has no typed field and no element term, so the index and the
matcher agree without a mark in `_trunc`. Inside a container it is hashed as its text. No literal can hold
one, so that hash is never searched.

**Fields.** `d:p` holds the `double` nearest to every number. For an integer of magnitude 2^53 or more, a **large
`long`**, that is an approximation, and `l:p` holds the exact value as well.

| Literal | Equality | Range |
| :--- | :--- | :--- |
| `long` of magnitude below 2^53; `double` other than 2^63 | `d:p` equal: exact | `d:p`, bound inclusive or exclusive as written: exact |
| large `long` L | `l:p` equal: exact | `d:p` with the **inclusive** bound `double(L)`, minus the documents with an `l:p` that has the nearest `double` of L and is outside the range: exact. An L rounded to 2^63 is an upper bound as 2^63 is |
| `double` 2^63 | `d:p` = 2^63, minus the documents that have a large positive `l:p`: exact | `$gt`, `$lte`: `d:p`, bound as written. `$gte`: `d:p` from 2^63, minus the documents with an `l:p` rounded to it. `$lt`: `d:p` below 2^63, or an `l:p` rounded to it. All exact |

- The inclusive bound loses nothing, because rounding to the nearest `double` keeps the order: a value above L is
  stored at `double(L)` or above. The `long`s with one nearest `double` follow each other, up to 257 of them near
  2^60 and at most about 1,000, so those outside are one short range of `l:p`. 2^63 is apart: the 512
  largest `long`s are rounded to it, and it is not a `long`.
- On a catch-all path, equality uses the canonical value in `_any`, exact for every number, and ranges use `_anyn`,
  which holds the `double`, by the same table. The ranges of `l:p` are ranges of the terms of `_any`, where the
  `long`s of a path are in order.
- `NOT` never subtracts a range: a negated range is the opposite range ([section 5.2](03-CQL.md)).
- The tests include ±2^53, ±(2^53+1), ±2^63, `Long.MAX_VALUE`, `9223372036854775807.5`, `1e19`, `±1e-400`, `1e400`,
  `1e-99999999999`, `-0`, `5.0`, `9007199254740993.0`.

### 4.5 Path limits and the catch-all field

Lucene handles thousands of distinct fields poorly. A path is **dedicated** (its own fields) or **catch-all**:

- **declared paths**, which are the sort paths ([section 5.1](03-CQL.md)), those listed in `dedicated_paths` and those
  of the wildcard indexes ([section 5.6](03-CQL.md)), are always dedicated: they are in the set of every shard from its
  creation;
- other named paths become dedicated in order of arrival, up to `max_paths` (default 200) per shard. A path that
  arrives when the shard is **full** stays catch-all there. The order of arrival differs between replicas and shards:
  that changes the cost of a filter, never its result. A deterministic choice would need the same view of the data on
  every replica, which they do not have. A path that matters for range queries should be declared. A path arrives with
  the first value that writes one of its dedicated fields: `null`, `$binary`, an unrepresentable number, a reserved
  field and the path of a vector index write none, and take no place in the set;
- a path with an **all-digit segment** (`p.0`, `p.1.child`) is always catch-all, whether the segment is an array
  position or an object member named `"0"`.

**What a shard records** is its set of dedicated paths, each with two marks, "declared" and "both", and nothing else:
the names in a document are user data, and a path without a record is catch-all. The set is part of every Lucene
commit ([section 9.3](05-BUILDS-LIFECYCLE.md)), so it covers the documents of that commit.

- **"Declared"** is set only when the shard is created, on the declared paths of the definition of its **generation**
  ([section 9.3](05-BUILDS-LIFECYCLE.md)). It is never taken from the schema again: not when a sort path or a
  wildcard index is created, which the next generation has, and not when one is dropped.
  So the path of a sort path index added in place ([section 9.4](05-BUILDS-LIFECYCLE.md)) is an ordinary path, or a
  catch-all one, until the shard is created again: only the cost of a filter on it depends on that. Its sort key is
  read from the whole document, as that of a declared path.
- A shard is **full** when it has `max_paths` paths or more without the mark "declared". The set never shrinks and that
  mark never changes, so a full shard stays full. Otherwise a new path would become dedicated in a shard that
  already holds it in the catch-all fields, and queries would miss those documents.
- A path is added to the set **before** the first document that uses it goes to Lucene. A query takes its reader
  first and reads the set **afterwards**: the set then covers every document the reader shows.
- Looking a path up, testing whether the shard is full and adding the path are **one atomic step** per shard, and the
  document uses the answer of that step, dedicated or catch-all. A path that is not in the set is catch-all only if the
  shard was full in that same step. Otherwise, of two threads that meet a new path as the shard becomes full, one could
  make it dedicated while the other writes it in the catch-all fields, where no query would look for it.
- A split copies the set.
- A **merge** of two shards takes the union. A path that only one of them has is marked **"both"** when the other one
  is full, because it may hold documents with that path in the catch-all fields. When the other one is not full, it
  never saw the path and no mark is needed. "Both" marks are kept. The union may exceed `max_paths`: the shard is then
  full.
- On a "both" path new documents use the dedicated fields, queries OR the two forms and negations subtract the two. A
  rebuild of the shard returns the path to one form.

A dedicated path uses up to eight Lucene fields (`s d l b t c h n`), twelve on a sort path (`o an at as`), and one more
on the path of a wildcard index (`g`). The number of
declared paths is limited too ([section 5.1](03-CQL.md)).

**Catch-all fields:**

- `_any` holds one term per value, per array element, per member of an object at a value path and per array length: the
  128-bit path hash, a kind, and the value (section 4.7). It holds strings (capped as above), booleans, **every number**
  in canonical form, **dates**, and the hashes of arrays and objects. A null value is in `_null` only; a null
  **element** is a term of kind "element", so `{"a": null}` and `{"a": [null]}` differ. The terms of kind "member" hold
  the path of the object and the value, not the name; only `$hasValue` reads them, whether the object is on a dedicated
  path or not. **Below an array** the hash is that of the path without its array positions, and they are at the end of
  the term: the terms of one value at every position are neighbours. Equality, `$in`, `$all`, `$size`, negations, and
  ranges on strings and booleans use it: the order inside one path and tag is that of the values. Numbers have two tags,
  `long` and `double`, so their ranges use `_anyn`;
- `_anyn` serves **ranges on numbers and dates only**: one point per number or date, **one dimension of 16 bytes**, a
  64-bit prefix for path and type followed by the 8-byte sortable value. A range is one interval query. A collision of
  two prefixes only adds candidates. One dimension is merged by merge sort and measured about twice as fast as a
  two-dimensional point.

`_any` and `_anyn` have no doc values: a range or a large `$in` on a catch-all path builds its set over the segment
at every page ([section 10.3](06-READ-PATH.md)). Their size is about 40 bytes plus the value per indexed value; a member
term, which is hashed when it is long, adds 6 to 8 bytes (measured, merged).

**Limits.** `Index.validate` rejects, on the coordinator, a document that exceeds one of these. They are frozen in
the index options at creation, with the Data API's definitions and defaults where it has one:

| Limit | Default | Range | Counts |
| :--- | :--- | :--- | :--- |
| `max_document_bytes` | 4,000,000 | 1,000 – 16,000,000 | bytes of the stored text; tested before parsing |
| `max_depth` | 16 | 1 – 100 | nested containers, empty ones included; the root is 1 |
| `max_properties` | 2,000 | 1 – 100,000 | object members in the whole document |
| `max_array_length` | 1,000 | 1 – 250,000 | elements of one array |
| `max_path_length` | 1,000 | 1 – 4,000 | characters of the member names on a path, plus one dot between two names whatever positions are between them: `a.0.b` counts 3, `a.0` counts 1. Escapes are not counted |
| `max_number_length` | 100 | 25 – 1,000 | characters of one number |
| `max_indexed_values` | 10,000 | 100 – 250,000 | the values the walk below visits: scalars and containers, array elements included |
| `max_parsed_values` | 100,000 | 1,000 – 250,000 | the values of the whole text below the root, as they are written: those of `_id`, of the reserved fields and of vectors included, two for an extended value, each duplicate; tested while parsing. A vector of *d* dimensions written as an array counts *d* values, and one for the array |

- **One counting function**, on the parsed tree, serves `Index.validate` and the walk, so an accepted document is never
  cut by one of these limits. A *character* is a UTF-16 unit, as in `String.length()`.
- The value at the path of a vector index and that of a reserved field are each one property and one scalar; nothing
  inside them is counted. `Index.validate` and the walk therefore need the list of vector paths of the table: the
  paths of all the path indexes with `dimension` in the schema, but for one that lost to a sort path (below)
  ([section 14.2](07-SEARCH.md)). Without them a vector of more than `max_array_length` components would be
  rejected as a long array. `$vector` is always reserved.
- **A path is not both a sort path and the path of a vector index**: `CREATE INDEX` rejects the second of the two
  ([section 5.1](03-CQL.md)). Each component of the vector would be an aggregation value. Of two created at once, the
  losing index counts for neither list: when it is the vector index, a vector of more than `max_array_length` components
  at its path is rejected as a long array. A sort path below the path of a vector index is accepted: its sort key is
  read from the parsed tree.
- **`max_parsed_values`** bounds the memory of a parsed tree, which the other limits do not: they are tested on the
  tree, and do not count what is inside `_id`, a reserved field or a vector. The parser stops when it has read
  the token of the value that is one too many: all of a number, `true`, `false` or `null`, but only the start of a
  string, an array or an object. The token takes a letter or a digit right after `true`, `false` or `null`, and a digit
  after a leading zero, so `truex`, `true1` and `01` are errors in it, but a letter after a number is not (`1x`,
  `0e999b`). An error in the token makes the document not valid. One that comes later is not found, and the document is
  cut at the root. The matcher parses the whole text and rejects the row in both cases. Indexed values
  and array elements are parsed values too, so `CREATE INDEX` refuses a `max_indexed_values` or a `max_array_length`
  above `max_parsed_values`, defaults included.
- **The limits do not apply inside a vector value** (`max_parsed_values` and `max_number_length` excepted); the rules on
  `$` names, extended values and unrepresentable numbers do, except under `$vector`, which is reserved.
- `max_path_length` applies to every member but those under `_id`, reserved and vector paths included. An empty name
  counts 0, its dot counts 1. For a member of the root the term of rule 1 below is "cut below" the root.
- A top-level `_id` is not counted at all, nor anything inside it, except in `max_parsed_values`. A value that is not
  indexed is not either, nor is it checked: only `max_document_bytes` and `max_parsed_values` see it.
- With these ranges and those of [section 5.1](03-CQL.md) no term can reach Lucene's limit of 32,766 bytes: the longest
  is a capped string, 8,192 bytes plus 18, and below arrays, when it is all U+0000, 16,384 plus 19 and at most 3 for
  each level of `max_depth`. Paths over 64 bytes are hashed in terms (section 4.7). Analyzed tokens are limited in the
  token stream ([section 5.5](03-CQL.md)).
- `max_analyzed_tokens` (default 10,000, range 100 – 1,000,000) is frozen with them and counts the tokens of one
  document in one path index. It is **not validated**: the document is accepted and its first tokens are indexed
  ([section 5.5](03-CQL.md)). Validating it would run every analyzer on the coordinator for each write, and creating an
  analyzer would make existing rows impossible to update.
- **The tokens depend on the JVM.** Its version of Unicode says which characters are letters, and their cases: the
  tokenizer `letter`, the analyzers `simple` and `stop`, `wordDelimiter` and every filter that changes the case follow
  it, for characters newer than that version. Java 11 has Unicode 10, Java 17 has 13, Java 21 has 15. Nodes with
  different major versions of Java can then give different tokens to such characters, and an index must be built again
  after a change of version for them to be found ([section 19](09-OPERATIONS.md)). The golden file of the tokens has
  letters of versions 11 to 17, and is that of Java 21.

**Documents over a limit.** Some reach the indexer: rows that existed before the index, hints and streams from before
it, and rows written with validation switched off (`skip_validation`, [section 8.2](04-WRITE-PATH.md)). They are never
a failed write; what is not indexed is recorded in `_trunc`.

| Limit exceeded | Effect on the indexer |
| :--- | :--- |
| `max_document_bytes`, `max_parsed_values` | the text is not parsed, or not to its end; "cut at" the root |
| `max_depth` | a container deeper than the limit is indexed, its content is not |
| `max_path_length` | the member is not indexed, nor anything below it |
| `max_indexed_values` | the walk below stops emitting |
| `max_number_length` | the number is unrepresentable (section 4.4) |
| `max_properties`, `max_array_length` | none: only `max_indexed_values` bounds the work |

`_trunc` has three kinds of terms:

| Kind | Meaning |
| :--- | :--- |
| **cut at** `q` | the value at `q` and everything below it may be missing from the index. With the root as `q`: the whole document |
| **cut below** `q` | the container at `q` is indexed (existence, hash, length), but some of its members or elements, or something below them, are not. Element terms, or member terms, are missing |
| **analysis cut** `<n>` | the tokens of the path index with nonce `n` were cut short, by a limit or by a failure of its analyzer |

**The walk.** A value is *visited* when its own fields are emitted, with its element term if its parent is an array, or
its member term if its parent is an object at a **value path** ([section 5.1](03-CQL.md)). A value already visited is
not visited again. **Two values are never visited**: the root, and the value of a root member with an empty name, whose
path is that of the root. They have no term, no element or member terms and no dedicated path, do not count in
`max_indexed_values`, and rule 4 adds no "cut at" for them; the member is still one property. Their members and elements
are visited (`.x`, `.0`).

1. **Length and depth come first**, before every rule below. A member over `max_path_length` is not visited and nothing
   below it is: add "cut below" its parent. The members and elements of a container over `max_depth` are not visited:
   add "cut below" that container, unless it is empty. When there is an array around the named container, or it is
   an array itself, the term names the **outermost** one instead.
2. For each declared path of the shard: visit the objects on the way, the value, and the elements of the value when it
   is an array. The objects on the way are visited also when the value is missing; an array on the way ends it.
3. Visit the rest in document order, depth first.
4. When `max_indexed_values` values are visited, go on without emitting. A value not visited, inside an array: add "cut
   below" the **outermost** array that contains it. Otherwise add "cut at" its path, also when rule 1 gave it a "cut
   below"; for a member of an object at a value path add "cut below" that object in its place, since its member term is
   missing too. Do not descend into it. Containers already visited are descended into.
5. More than 100 terms of rules 1 to 4: all the terms are replaced by "cut at the root". The terms of vector paths and
   the analysis cuts do not count: the schema bounds them, and a document within the limits is never cut at the root.
   The replaced terms include those of vector paths and of aggregation values (below); the analysis cuts stay.

Sort keys, aggregation values and analyzers read the parsed tree, not the walk: the indexed-value limit does not
touch them. A sort key is thus missing its real value only on a document that was not parsed to its end. Aggregation
values of one path stop at `max_indexed_values`, with "cut below" that path. Only the values that are written count:
not `null`, an object, a `$binary` or an unrepresentable number.

**Which queries look at `_trunc`.** Only positive operators ([section 5.3](03-CQL.md)):

| Set | Terms | Used by |
| :--- | :--- | :--- |
| `Cut(p)` | cut at `p`; cut at, and cut below, every proper ancestor of `p`, the root included | every positive operator on `p` |
| `Cut⁺(p)` | `Cut(p)` and cut below `p` | the operators that read **element terms**: `$eq` with a scalar, `$in`, `$all`, `$wildcard`, `$regexp`, `$fuzzy`, `$elemMatch`; and the one that reads **member terms**, `$hasValue` |
| `CutX(n)` | analysis cut `n`; cut at the root | `$match`, `$phrase` and `$word` on index `n` |

No mark names a path of more than `max_depth` segments, so `Cut(p)` has no term of a longer path.

Hash, length, null and existence of the value at `p` are complete when `p` was visited, so whole-value equality,
`$eq null`, `$size`, `$exists` and ranges use `Cut(p)`. **A negation needs none of them**: it subtracts documents by a
term that is present, and what is present is true; a missing term subtracts nothing.

### 4.6 Lucene schema of each field

Fixed for a generation, and part of format 1.0 for the later phases too. Encodings are in section 4.7. "Terms" means
indexed with `IndexOptions.DOCS`, not tokenized, no norms, no term vectors. Nothing is stored.

| Field | Lucene type | Values per document | Used by |
| :--- | :--- | :--- | :--- |
| `_pk` | terms + binary doc value, memory-mapped: the terms in the index's own postings format, with a bloom filter per segment; the doc value in the doc values files of the lookup, with `_ver` | 1 | lookup; `$eq`, `$ne`, `$in`, `$nin` on `_id` |
| `_token` | `LongPoint` + `NumericDocValuesField` under the same name (required by the index-sort range query): two field instances | 1 | token ranges, index sort, last sort criterion |
| `_ver` | binary doc value, in doc values files of their own: fields of type version share the files of `_pk`'s doc values | 0–1 | [section 6.2](04-WRITE-PATH.md) |
| `_ldt`, `_pb`, `_epoch` | `LongPoint` + `NumericDocValuesField` | 1 | expiration, purge, startup |
| `_vord:<n>`, `_vvh:<n>` | `NumericDocValuesField` | 0–1 | vector search |
| `_dead` | `NumericDocValuesField`, the writer's soft-deletes field | 0–1 | deletions |
| `_doc`, `_recheck`, `_reindex`, `_late` | terms: the single term `01` | 0–1 | all filters; negations |
| `_exists`, `_null` | terms | 0–many | `$exists`; `null` operands |
| `_trunc` | terms | 0–100, plus one per path index | positive operators, `$match` |
| `_analyzed` | terms | one per path index with an analyzer | the builds of path indexes |
| `_any` | terms | 0–many | every operator but number and date ranges, catch-all paths; `$hasValue`, value paths |
| `_anyn` | `BinaryPoint`, 1 dimension of 16 bytes | 0–many | number and date ranges, catch-all paths |
| `s:p` | `KeywordField`: terms + `SORTED_SET` doc values | 0–1 | equality and ranges on strings |
| `d:p` | `DoubleField`: point + `SORTED_NUMERIC` doc values | 0–1 | equality and ranges on numbers |
| `l:p` | `LongField`: point + `SORTED_NUMERIC` doc values | 0–1 | equality on large `long`s |
| `t:p` | `LongField` | 0–1 | equality and ranges on dates |
| `b:p` | terms + `NumericDocValuesField`: two field instances | 0–1 | equality and ranges on booleans |
| `c:p` | `KeywordField` | 0–many | equality on array elements; `$elemMatch` on the elements themselves |
| `h:p` | terms | 0–1 | whole-value equality on arrays and objects |
| `n:p` | `IntField`: point + `SORTED_NUMERIC` doc values | 0–1 | `$size`; the longest array of a segment, for `$elemMatch` |
| `o:p` | terms + `SortedDocValuesField`: two field instances | 1 when `_doc` is present | sort ([section 10.4](06-READ-PATH.md)) |
| `an:p`, `at:p` | `SortedNumericDocValuesField` | 0–many | numeric and date aggregations ([section 11](06-READ-PATH.md)) |
| `as:p` | `SortedSetDocValuesField` | 0–many | terms and cardinality aggregations: **every** scalar but null, typed, so that large integers keep distinct keys |
| `s:_id` `d:_id` `l:_id` `b:_id` `t:_id` `o:_id` | as `s d l b t o` | 0–1 | ranges and sort on `_id`, for the key types of [section 5.4](03-CQL.md) |
| `x:<n>` | analyzed text: `DOCS_AND_FREQS_AND_POSITIONS`, norms | 0–many | `$match`, `$phrase`, `$word`, BM25; a ranked path of `$search` ([section 5.5](03-CQL.md)) |
| `xp:<n>` | analyzed text: `DOCS_AND_FREQS_AND_POSITIONS`, no norms; only for an index that lists two or more paths | 0–many | `$match`, `$phrase` and `$word` on one path of the list |
| `g:<n>:p` | terms; only on a path of a wildcard index ([section 5.6](03-CQL.md)) | 0–many | `$wildcard` with a run of three or more literal characters, or two at its end |

- **The aggregation values** of a sort path are every scalar reachable at `p` with arrays traversed at any level.
- **Every document with `_doc` has an `o:p`** for each sort path, a "missing" key included. A document that has the "cut
  at the root" term is excluded from the sort by that term, and its row is read ([section 10.4](06-READ-PATH.md)); no
  other term of `_trunc` affects a sort key.
- **Every dedicated field that a range or a large `$in` reads has doc values**, so it is verified per candidate
  (`IndexOrDocValuesQuery`) instead of building a set over the whole segment. Disk is not a concern.
- **Several vectors per document** in one vector index, an array of them at one path, is a later feature: today
  `_vord:<n>` and `_vvh:<n>` keep one value each. No format is frozen until the whole feature is ready for production,
  so until then these two fields can still change in place. After the freeze the feature would get fields with names of
  their own, only in the indexes that use it: a minor change of the format ([sections 14.2](07-SEARCH.md),
  [19.4](09-OPERATIONS.md)).
- **Hashes in terms are SHA-256** (sections 4.2 and 4.7), not a faster function such as XXH3 or Murmur3, whose
  collisions are easy to craft, also with a fixed seed. A negation subtracts a term as certain, so a crafted collision
  of two paths or containers would hide a row from it, and one of two cell values in `_ver` would make the index skip a
  write. A secret key would have to be frozen with the index and shared by all the replicas, and those functions are
  not designed to resist collisions even with one.
- **The unit of ranking is a whole path index with an analyzer**, that is one field `x:<n>`: it has the frequencies and,
  in its norms, the length of the text, one byte per document. Paths that are to be ranked with a weight each are
  therefore indexed apart, one analyzer index per path, and each has document frequencies and an average length of its
  own ([section 5.5](03-CQL.md)). `xp:<n>` has no norms: all the entries of a list share that field, so its length would
  be that of all of them together, which `x:<n>` already has. Ranking over several paths is designed and not built; the
  format keeps it possible, with no field to add.
- One similarity, BM25. No stored fields (Lucene still writes their empty files).
- **No compound files.** Lucene's compound format swallows every file of a segment, per-field formats included,
  so the key and version files could not stay separate. Small segments are instead bounded by the refresh policy
  ([section 6.4](04-WRITE-PATH.md)) and merged first. The postings format of `_pk` gives its terms their own files,
  and a second instance of Lucene's doc values format, which Lucene groups apart because it groups fields by format
  instance, gives the doc values of `_pk` and `_ver` theirs, under the stock name: they are what must stay in memory
  ([section 18.3](08-SCALABILITY.md)).
- **Bloom filter**: 2 bytes per key, about 0.08% false positives: with 50 segments a lookup of an absent key costs
  about 0.04 seeks. A merge rebuilds the filter from the merged terms that still have a document, off the heap
  ([section 6.7](04-WRITE-PATH.md)). Only an exact term seek asks it, as the lookup does: Lucene resolves term
  deletes with a sorted ceiling seek per segment, without the filter ([section 6.3](04-WRITE-PATH.md)). The postings
  format of `_pk`, `JsonIndexKey1`, is the index's only format of its own: it is registered by SPI under that name and
  is part of the format version ([section 19](09-OPERATIONS.md)). The codec is Lucene's `Lucene95`; every other format
  is Lucene's own, chosen by class.
- **The filter file** `<segment>_JsonIndexKey1_<n>.pkb`, one per segment and format suffix:
  - Lucene's index header, big-endian as Lucene writes it: codec `JsonIndexKeyBloom`, version 0, the segment id, the
    format suffix `JsonIndexKey1_<n>`.
  - The number of fields (vint).
  - For each field: its number in the field infos (vint); the number of hashes k (a byte, 1 to 10; 10 is written);
    the number of blocks (vlong; written as max(1, ⌈maxDoc × 16 / 512⌉), one block per 32 documents of the segment,
    but read from the file); zero bytes up to the next multiple of 64 bytes in the file; the blocks, 64 bytes each,
    as 8 little-endian longs. Bit p of a block (0 to 511) is bit p mod 64 of its long p / 64, that is bit p mod 8 of
    its byte p / 8. The filters of the fields follow each other and the last one ends at the footer.
  - Lucene's footer, big-endian.

  A term is hashed as its stored bytes by Cassandra's `MurmurHash.hash3_x64_128` with seed 0, the variant that the
  partitioner's tokens and the sstables' bloom filters already freeze. It is not the reference MurmurHash3: the bytes
  of the tail are sign-extended. It gives h1 (the first long of the result) and h2. The block is
  ((h1 >>> 32) × blocks) >>> 32, an unsigned 64-bit product shifted without sign. Position i, for i < k, is bits 9i to
  9i + 8 of h1 for i < 3, and bits 9(i − 3) to 9(i − 3) + 8 of h2 otherwise, counted from bit 0. The key may be
  present when all k bits are set; a collision only costs a seek. The whole file is checksummed when a segment is
  opened: a cleared bit would hide a key.

  The number of blocks and the number of hashes are read from the file, so bits per key and k (1 to 10) may change
  without a new version. The block size, the hash, its seed, the derivation of the block and of the positions, the
  alignment and the end at the footer are fixed by the file version. A writer that changed one of them without a new
  version would make older readers report the shard corrupt, not unsupported.

### 4.7 Encodings

All of it is part of format 1.0. Numbers are big-endian (the filter file of section 4.6 excepted). `‖` is
concatenation; bytes are in hexadecimal.

- `SL(v)`: 8 bytes, the `long` with its sign bit flipped (`NumericUtils.longToSortableBytes`).
- `SD(d)`: 8 bytes, `SL(NumericUtils.doubleToSortableLong(d))`.
- `I4(i)`: 4 bytes, an unsigned count or length.
- `cap(s)`: the first `max_exact_bytes` bytes of the UTF-8 form of `s`.
- `H16(b)`, `H8(b)`: the first 16 or 8 bytes of SHA-256 of `b`.
- `P(p)`: the UTF-8 bytes of the escaped path `p`; nothing for the root.
- `PT(p)`, the path as a term: `P(p)` when it has at most 64 bytes, else `FF` ‖ `H16(P(p))`. `FF` never occurs in
  UTF-8, so the two forms cannot be equal. Without the hash, 9 long names over arrays of 1,000 numbers (45 KB of JSON,
  inside every default limit) took 30 MB of indexing buffer, and 0.6 MB with it (measured).

**Typed values.** `TV(v)` is a tag and a payload. `IT(v)`, used inside hashes, is the same except where stated.
Numbers have two tags, and the order of the bytes is that of the values within one tag only: 5 comes before -0.1.

| Value | `TV(v)` | `IT(v)` |
| :--- | :--- | :--- |
| null | `10` | the same |
| boolean | `20` ‖ `00` false, `01` true | the same |
| canonical `long` | `30` ‖ `SL` | the same |
| canonical `double` | `31` ‖ `SD` | the same |
| unrepresentable number | none | `3F` ‖ `I4`(length) ‖ its text |
| date | `40` ‖ `SL` | the same |
| string, `$uuid`, `$objectId` | `50` ‖ `cap(s)` | `50` ‖ `I4`(byte length) ‖ all its bytes |
| array | `60` ‖ `HA` | the same |
| object | `61` ‖ `HO` | the same |
| `$binary` | none | `61` ‖ `HO` of the object with its text as written: `QQ==` and `QQ` differ |

- `HA` = `H16`(`60` ‖ `I4`(number of elements) ‖ `IT` of each element).
- `HO` = `H16`(`61` ‖ `I4`(number of members) ‖ for each member in order: `I4`(byte length of the name) ‖ name ‖
  `IT`(value)). Names are not escaped.

A nested container enters as its own hash, so the hashes of all the containers of a document cost one pass, bottom up.

**Terms and points:**

| Field | Bytes |
| :--- | :--- |
| `_pk` | `00` ‖ serialized key, up to 1024 bytes; else `01` ‖ `H16`(serialized key) |
| `_ver` | timestamp (8) ‖ local deletion time (8) ‖ TTL (4) ‖ purge base (8) ‖ `H16`(bytes of the cell value) (16): 44 bytes, plain two's complement. The TTL is 0 for a cell without one and for a deletion; a legacy cell with an invalid deletion time keeps its TTL. Without a value (a deletion) the hash is zero; an empty value has the hash of no bytes |
| `_epoch` | the 64-bit epoch of [section 6.5](04-WRITE-PATH.md), as a `long` |
| `_dead` | 1 |
| `_exists`, `_null` | `PT(p)` |
| `_trunc` | `01` ‖ `PT(q)` cut at; `02` ‖ `PT(q)` cut below; `03` ‖ the 16 bytes of the nonce, analysis cut |
| `_analyzed` | the 16 bytes of the nonce |
| `_any` | `H16(P(p))` ‖ kind ‖ payload; below an array `H16(PA(p))` ‖ kind ‖ payload ‖ `Pos(p)`, below. Kind `01`, value: `TV(v)`. Kind `02`, element: `TV(e)`. Kind `03`, array length: `I4`. Kind `04`, member, with the path of the object, which is never below an array: `TV(v)` of the value of the member when it has at most 17 bytes, else `51` ‖ `H16`(all the UTF-8 bytes of the string, not capped). As for the hashes of containers, two values with the same 128 bits would be taken for equal, in a count too, which has no matcher; none is expected by chance, and to make one on purpose takes about 2^64 attempts |
| `_anyn` | `H8(P(p))` with its last bit set to 0 for a number and to 1 for a date ‖ `SD` of the number, or `SL` of the date |
| `s:p` | `cap(s)` |
| `b:p` | term `00` or `01`; doc value 0 or 1 |
| `d:p`, `an:p` | the nearest `double`, as `DoubleField` encodes it (`doubleToSortableLong`) |
| `l:p`, `t:p`, `at:p` | the `long` |
| `c:p` | `TV(e)` |
| `h:p` | `TV(v)` |
| `n:p` | the length |
| `as:p` | `TV(v)` |
| `o:p` | the sort key, below |
| `x:<n>` | the token |
| `xp:<n>` | the position of the path in the `path` option, from 0, 2 bytes, ‖ the token. The position is fixed because the option is frozen, and unlike a path it cannot run into the token |
| `g:<n>:p` | the UTF-8 bytes of three consecutive code points of the whole string, of the value or of a direct string element, its end counting as a last code point `FE`; `FF` when grams of one of these strings are missing. How many are written is not part of the format ([section 5.6](03-CQL.md)) |
| `_vord:<n>`, `_vvh:<n>` | the vector id as a `long` (boot counter in the high 24 bits, sequence in the other 40), or -1 for "no vector": about 3 to 3.5 bytes per document in a segment, calculated, and 6 when it also has -1 or ids of two boot counters (prototype 7.12); `H8` of the 4-byte `float` bits of each component in order, as a `long` ([section 14.2](07-SEARCH.md)) |

**Terms of `_any` below an array.** The positions are not in the hash but at the end of the term, so that the terms of
one value at every position are neighbours in the dictionary: a condition on some element of an array is one seek per
segment, not one for each position ([section 5.8](03-CQL.md)).

- `PA(p)`: `P(p)` with the segment `*` in place of each **array position**. A member name that is exactly `*` is written
  `&*` in `PA`, and only there. An all-digit **member name** stays as it is. A path without an array position and
  without such a member has `PA(p)` = `P(p)`, so its terms are the plain ones.
- `Pos(p)`: the array positions of `p`, from the outermost to the innermost. A position below 128 is one byte; any other
  is three bytes of 7 bits, the highest first, the last one with its high bit set. So the positions are read from the
  end of the term, and their number is that of the segments `*` in `PA(p)`. Three bytes hold 2,097,151; no element after
  the first 250,000 is indexed.
- **The end of a string**: when `Pos(p)` is not empty, `cap(s)` in the payload has each byte `00` written as `00 FF`,
  and ends with `00`. The cap is applied before. The other payloads have a fixed length for their tag and need no end.
- **Which terms have positions**: those of kind "value" of every value inside an array, its elements themselves
  included; those of kind "element" and "length" of an array that is inside another one. The elements of an array that
  is in no other are at the path of the array: `{"tags": ["a"]}` gives the element term of `tags` without a position,
  which `{"tags": "a"}` looks up, and the value `"a"` of `tags.*` with the position 0. No other term without a position
  is written for a value below an array. A value path is never below an array, so kind "member" has no positions.
- **Order and bounds.** For one path, kind and tag, the terms are in the order of the values, then of their positions,
  which need not be that of the numbers. The first byte of `Pos` is below `80`. So the terms of a payload `x`, with its
  end, are those from `x`, included, to `x ‖ 80`, excluded, and a range starts at its lower bound `x`, or at `x ‖ 80`
  without it, and ends before `y ‖ 80`, or before `y` without it. The strings that begin with `s` start at `s` without
  its end, and end before `s` with its last byte plus one. Every bound is written with `00 FF` for `00`, and the plus
  one comes before that: for an `s` that ends with U+0000, `00` becomes `01`.
- `_anyn`, `_exists`, `_null` and `_trunc` hold the path with its positions, as `P(p)`: there an element `3` and a
  member named `3` are the same path.

**Sort key**, in the order of [section 10.4](06-READ-PATH.md):

| Value | Key |
| :--- | :--- |
| missing | `10` |
| null | `18` |
| number | `20` ‖ `SD(f)`, `f` being the largest `double` not above the number; for a large `long`, then ‖ `SL` of the number |
| unrepresentable number | `20` ‖ `FF` × 8 |
| string | `28` ‖ its first `sort_key_bytes` bytes |
| object | `30` |
| array | `38` |
| boolean | `40` ‖ `00` or `01` |
| date | `48` ‖ `SL` |

`f` is rounded down, not to the nearest: 2^63 and `Long.MAX_VALUE` would otherwise share their first 8 bytes and
compare in the wrong order. Compared pairwise on 4,000 numbers, the byte order is the order of section 4.4.

**Test vectors**, `max_exact_bytes` at its default:

| Input | Bytes |
| :--- | :--- |
| `TV(5.0)` | `308000000000000005` |
| `TV(0.1)` | `31bfb999999999999a` |
| `TV(-1)` | `307fffffffffffffff` |
| `TV(-0.1)` | `314046666666666665` |
| `TV(9223372036854775808)` | `31c3e0000000000000` |
| `TV({"$date": 5})` | `408000000000000005` |
| `HA([])` | `48bfe6d7a4da65ee726ac13429cac11a` |
| `HO({})` | `8de8cd75798aab2cec56bcc45f463021` |
| `HA([1])` | `70903b08d343e7dc1d11eeb3fa0fe67f` |
| `HO({"a":"x"})` | `fbcb1e14387813c733c15e6169d80f15` |
| `HA([1,["x"],{}])` | `f410c41a08677480c10808ab08c0434e` |
| `HA([1e400])` | `1c8bfe03e8e787af46126e86fa356046` |
| `HA([null,true,{"$date":5},0.1,"€"])` | `8f69b07698db278990746394717c929a` |
| `HO({"a.b":-1})` | `15bb701853107e3c0a55978498c117b9` |
| `HA([{"$binary":"QQ=="}])` | `187441891e2c8129b694534db1024d74` |
| `_any`, `"status": "active"` | `073c1634c496cdb649d1afe0a312bbb4` `01` `50616374697665` |
| `_any`, `status`, element null | `073c1634c496cdb649d1afe0a312bbb4` `02` `10` |
| `_any`, `status`, length 3 | `073c1634c496cdb649d1afe0a312bbb4` `03` `00000003` |
| `_any`, `addr.0.city`, `[{"city": "Rome"}]` | `733ba33f4ae224b54a70400d65410c88` `01` `50526f6d6500` `00` |
| `_any`, the same at position 300 | `733ba33f4ae224b54a70400d65410c88` `01` `50526f6d6500` `0002ac` |
| `_any`, `addr.3.city`, `3` being a member name | `5bed142322d75d4d67dbbd61c69ed3df` `01` `50526f6d65` |
| `_any`, `addr.3.tags`, the array inside the element 3, element `"a"` | `85a7a1ddb1e48d726c6c0e65640e8f15` `02` `506100` `03` |
| `_any`, the same array, length 2 | `85a7a1ddb1e48d726c6c0e65640e8f15` `03` `00000002` `03` |
| `_any`, `orders.2.lines.130.sku`, both positions, `"A\u0000"` | `b8e5c854a93f716f97b701f2426c39fd` `01` `504100ff00` `02` `000182` |
| `_any`, `{"*": 1}` | `28dea304ff96287d25fa580d8c928a44` `01` `308000000000000001` |
| `_any`, `addr.3.tags`, the same array, element null | `85a7a1ddb1e48d726c6c0e65640e8f15` `02` `10` `03` |
| `_any`, `addr.0.city`, a capped string: 1,023 times `a`, then `é` and more | `733ba33f4ae224b54a70400d65410c88` `01` `50` ‖ `61` × 1,023 ‖ `c300` `00` |
| `_pk`, 1,025 zero bytes | `01c55b90509b8cb9bac53fbdddfc93d4e5` |
| `_ver` 1, 2, 3, 4, value `{}` | `0000000000000001` `0000000000000002` `00000003` `0000000000000004` `44136fa355b3678a1146ad16f7e8649e` |
| `_ver` of a cell that never expires, timestamp 1, value `{}` | `0000000000000001` `7fffffffffffffff` `00000000` `7fffffffffffffff` `44136fa355b3678a1146ad16f7e8649e` |
| `_ver` 1, 2, 3, 4, empty value | `0000000000000001` `0000000000000002` `00000003` `0000000000000004` `e3b0c44298fc1c149afbf4c8996fb924` |
| `xp`, position 0, token `cat` | `0000` `636174` |
| `xp`, position 1, token `cat` | `0001` `636174` |
| `_vvh` of `[1.0, -0.5]` | `83dd752cc4341589` |
| `g`, string `Edson` | `456473` `64736f` `736f6e` `6f6efe` |
| `g`, string `it` | `6974fe` |
| `g`, string `a€` | `61e282acfe` |
| `_any` kind `04`, payload for `red` | `50726564` |
| `_any` kind `04`, payload for 17 times `a` | `51` ‖ `H16`(`61` × 17) = `51b860666ee2966dd8f903be44ee605c6e` |
| `PT(p)`, `p` = 64 times `a` | `61` × 64 |
| `PT(p)`, `p` = 65 times `a` | `ff635361c48bb9eab14198e76ea8ab7f1a` |
| `PT(p)`, `p` = 22 times U+20AC (66 bytes) | `ff74a8bf7b466fc00cf247cc7331de32bb` |
| `_trunc`, cut at the root | `01` |
| `_trunc`, cut below 65 times `a` | `02ff635361c48bb9eab14198e76ea8ab7f1a` |
| `_anyn`, `"status": 5` | `073c1634c496cdb6` `c014000000000000` |
| `_anyn`, `"status": {"$date": 5}` | `073c1634c496cdb7` `8000000000000005` |
| sort key of 5 | `20c014000000000000` |
| sort key of 9223372036854775807 | `20c3dfffffffffffffffffffffffffffff` |
| sort key of 9223372036854775808 | `20c3e0000000000000` |
| sort key of -5 | `203febffffffffffff` |
| sort key of -9007199254740993 | `203cbffffffffffffe7fdfffffffffffff` |
| sort key of -9223372036854775808 | `203c1fffffffffffff0000000000000000` |
