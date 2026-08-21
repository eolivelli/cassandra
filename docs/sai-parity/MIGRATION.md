# Migrating applications from OpenSearch to Cassandra + SAI

This guide shows how to move an application from OpenSearch to this enhanced Cassandra (the `opensearch-catchup`
branch): for each OpenSearch feature it gives the equivalent Cassandra schema (table + SAI indexes) and the
equivalent CQL query, with the **actual results of both engines shown side by side**. Every case in this document
is backed by a runnable parity test that loads the exact documented corpus into a **real OpenSearch**
(`opensearchproject/opensearch:3.6.0`, via Docker/Testcontainers) and into **Cassandra with SAI** (in-JVM), runs
both documented queries, and asserts both engines return exactly the documented ids. If a documented query,
result or rejection stopped being true, its test would fail; the few prose side notes not asserted by the parity
suites themselves link the pre-existing test that pins them.

## Running the parity tests

Requirements: a local Docker daemon and the pinned image (`docker pull opensearchproject/opensearch:3.6.0` once).
Without an available Docker daemon the parity suites are skipped (JUnit assumption), not failed, so they are safe
to leave in the default unit-test sweep.
The Testcontainers stack is declared in `.build/cassandra-build-deps-template.xml` and resolved automatically by
the ant build. Note: docker-java 3.4.0 speaks Docker API 1.32 by default, which Docker Engine ≥ 29 rejects;
`OpenSearchFixture` pins the `api.version` system property to 1.44 (override with `-Dapi.version=...` or
`DOCKER_API_VERSION` if your daemon needs a different one).

```bash
# classpath smoke test (no Docker needed)
ant test -Dtest.name=TestcontainersClasspathSmokeTest
# parity suites (each starts one shared OpenSearch container, ~10 s) — run one at a time
ant test -Dtest.name=OpenSearchTextQueryParityTest
ant test -Dtest.name=OpenSearchNestedParityTest
ant test -Dtest.name=OpenSearchAggregationParityTest
ant test -Dtest.name=OpenSearchGapShowcaseTest
```

The full suite-to-section map is in the [Test index](#test-index) at the end of this guide.

Test infrastructure (reusable by further parity suites):

- [`OpenSearchFixture`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchFixture.java) — the
  singleton OpenSearch container (started once per JVM, plain HTTP on 9200, security plugin disabled) plus a
  minimal REST helper (create index, index doc / bulk with `?refresh=true`, `_search`, delete index) returning
  Jackson `JsonNode`.
- [`OpenSearchParityTester`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchParityTester.java)
  — base class extending `SAITester`, wiring the fixture and the
  `assertParity(documentedIds, osHits, cqlRows, idColumn)` assertion used throughout.

## The translation model

| OpenSearch concept | Cassandra concept |
|---|---|
| index + mapping | table + SAI indexes (`CREATE CUSTOM INDEX ... USING 'StorageAttachedIndex'`) |
| document `_id` | primary key |
| JSON document | row (one column per top-level field) |
| query DSL (`term`, `match`, ...) | CQL `WHERE` clauses: comparison operators, `LIKE`, and the `:` match operator with pseudo-functions (`any`, `all`, `phrase`, `fuzzy`, `wildcard`, `regexp`) |
| `_search` hit list (top-10 by `_score`) | result rows (all matches unless `LIMIT`; unordered filter — for relevance ranking use SAI BM25 `ORDER BY col : 'terms' LIMIT n`, not covered here) |
| index-time `analyzer` | SAI `index_analyzer` option |
| `?refresh=true` visibility | writes are immediately queryable (memtable index) |

All CQL queries in this guide are served by SAI — no `ALLOW FILTERING` anywhere.

### Field-type mapping

| OpenSearch mapping | Cassandra column + SAI index options | Notes |
|---|---|---|
| `keyword` | `text` column + plain SAI (no options) | whole value is the term: supports `=`, lexicographic ranges, `LIKE`, `fuzzy`/`wildcard`/`regexp` functions |
| `text` (standard analyzer) | `text` + `{'index_analyzer': 'standard'}` | tokenized terms: `:` / `any()` / `all()`; add `'index_positions': 'true'` for `phrase()` |
| `match_only_text` | `text` + `{'index_analyzer': ..., 'enable_term_frequencies': 'false'}` | docs-only postings, smaller index, no BM25 — see [MatchOnlyTextTest](../../test/unit/org/apache/cassandra/index/sai/cql/MatchOnlyTextTest.java) |
| `keyword` with `ignore_above: N` | SAI option `max_term_size` | oversized values are unindexed, not rejected — see [IndexOptionsTest](../../test/unit/org/apache/cassandra/index/sai/cql/IndexOptionsTest.java) |
| `similarity: {k1, b}` (BM25 params) | SAI options `bm25_k1` / `bm25_b` | see [IndexOptionsTest](../../test/unit/org/apache/cassandra/index/sai/cql/IndexOptionsTest.java) |
| `integer` / `long` / `double` | `int` / `bigint` / `double` + plain SAI | numeric BKD index: `=`, `<`, `<=`, `>`, `>=` |
| `date` | `timestamp` + plain SAI | store as epoch-based timestamps; formats are an ingestion concern |

## Text queries

All cases below use one of three shared corpora. Document `_id` in OpenSearch always equals the `id` primary-key
column in Cassandra. OpenSearch indexes are created with `"settings": {"number_of_shards": 1}` and documents are
indexed with `?refresh=true`.

### Corpus A — `products` (keyword)

```jsonc
// PUT /products
{ "settings": { "number_of_shards": 1 },
  "mappings": { "properties": { "sku": { "type": "keyword" } } } }
```

```sql
CREATE TABLE products (id int PRIMARY KEY, sku text);
CREATE CUSTOM INDEX ON products(sku) USING 'StorageAttachedIndex';
```

| id | sku | | id | sku |
|---|---|---|---|---|
| 1 | `alpha-100` | | 5 | `gamma-end` |
| 2 | `alpha-200` | | 6 | `alpha-end` |
| 3 | `beta-100` | | 7 | `delta-300` |
| 4 | `beta-midrange-100` | | | |

### Corpus B — `quotes` (analyzed text)

```jsonc
// PUT /quotes
{ "settings": { "number_of_shards": 1 },
  "mappings": { "properties": { "body": { "type": "text", "analyzer": "standard" } } } }
```

```sql
CREATE TABLE quotes (id int PRIMARY KEY, body text);
CREATE CUSTOM INDEX ON quotes(body) USING 'StorageAttachedIndex'
    WITH OPTIONS = { 'index_analyzer': 'standard' };
-- for phrase queries additionally: 'index_positions': 'true'
```

| id | body |
|---|---|
| 1 | `the quick brown fox jumps over the lazy dog` |
| 2 | `quick brown foxes leap over lazy dogs` |
| 3 | `the brown bear sleeps` |
| 4 | `a quick red fox` |
| 5 | `lazy dogs bark loudly` |
| 6 | `brown quick fox` |
| 7 | `the quiet fox naps` |

### Corpus C — `words` (keyword, single terms)

Same shapes as Corpus A with a `word` keyword field / `word text` column + plain SAI index.

| id | word | | id | word |
|---|---|---|---|---|
| 1 | `quick` | | 5 | `brick` |
| 2 | `quack` | | 6 | `quicken` |
| 3 | `quirk` | | 7 | `track` |
| 4 | `quiet` | | | |

---

### Exact match and lexicographic ranges on keywords

Corpus A. Test: [`OpenSearchTextQueryParityTest#testKeywordExactAndRange`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

| | OpenSearch (`products`) | Cassandra |
|---|---|---|
| schema | `"sku": {"type": "keyword"}` | `sku text` + plain SAI index |
| data | docs 1–7 (Corpus A) | rows 1–7 (Corpus A) |
| exact query | `{"query": {"term": {"sku": "beta-100"}}}` | `SELECT id FROM products WHERE sku = 'beta-100'` |
| exact result | hits `_id`: **3** (`beta-100`) | rows `id`: **3** |
| range query | `{"query": {"range": {"sku": {"gte": "alpha-100", "lt": "beta"}}}}` | `SELECT id FROM products WHERE sku >= 'alpha-100' AND sku < 'beta'` |
| range result | hits `_id`: **1, 2, 6** (`alpha-100`, `alpha-200`, `alpha-end`) | rows `id`: **1, 2, 6** |

Lexicographic (unsigned-byte order) string ranges on a non-analyzed SAI index behave exactly like OpenSearch
`range` on a `keyword` field.

### Prefix queries

Corpus A. Test: [`OpenSearchTextQueryParityTest#testPrefix`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

| | OpenSearch (`products`) | Cassandra |
|---|---|---|
| schema | `"sku": {"type": "keyword"}` | `sku text` + plain SAI index |
| data | docs 1–7 (Corpus A) | rows 1–7 (Corpus A) |
| query | `{"query": {"prefix": {"sku": "alpha"}}}` | `SELECT id FROM products WHERE sku LIKE 'alpha%'` |
| result | hits `_id`: **1, 2, 6** | rows `id`: **1, 2, 6** |

### Wildcard queries as LIKE

Corpus A. Test: [`OpenSearchTextQueryParityTest#testWildcardLike`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

OpenSearch `wildcard` patterns using only `*` map 1:1 onto CQL `LIKE` (`*` ↔ `%`). Both match the **whole** value.

| | OpenSearch (`products`) | Cassandra | result (`_id` / `id`) |
|---|---|---|---|
| contains | `{"query": {"wildcard": {"sku": {"value": "*mid*"}}}}` | `WHERE sku LIKE '%mid%'` | **4** (`beta-midrange-100`) |
| suffix | `{"query": {"wildcard": {"sku": {"value": "*end"}}}}` | `WHERE sku LIKE '%end'` | **5, 6** (`gamma-end`, `alpha-end`) |
| infix gap | `{"query": {"wildcard": {"sku": {"value": "alpha*100"}}}}` | `WHERE sku LIKE 'alpha%100'` | **1** (`alpha-100`) |

Caveats: OpenSearch `?` (single character) has no `LIKE` equivalent — use the `wildcard()` function
([below](#wildcard-queries-with-single-character-)). In Cassandra `LIKE`, `_` is a **literal** underscore, not a
single-character wildcard, and there are no escapes — pinned by
[`AutomatonQueriesTest#likeUnderscoreAndRegexpMetacharsAreLiterals`](../../test/unit/org/apache/cassandra/index/sai/utils/AutomatonQueriesTest.java).

### Full-text match: OR vs AND

Corpus B. Test: [`OpenSearchTextQueryParityTest#testMatchAnyAll`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

**Semantics difference to know:** OpenSearch `match` defaults to **OR** of the analyzed terms; the Cassandra `:`
operator on an analyzed index means **AND** of the analyzed terms. Translate a default `match` to `any(...)`, and
a `match` with `"operator": "and"` to plain `:` (or its explicit alias `all(...)`).

| | OpenSearch (`quotes`) | Cassandra | result (`_id` / `id`) |
|---|---|---|---|
| schema | `"body": {"type": "text", "analyzer": "standard"}` | `body text` + SAI `{'index_analyzer': 'standard'}` | |
| data | docs 1–7 (Corpus B) | rows 1–7 (Corpus B) | |
| match (default OR) | `{"query": {"match": {"body": "quick brown"}}}` | `SELECT id FROM quotes WHERE body : any('quick brown')` | **1, 2, 3, 4, 6** |
| match, `"operator": "and"` | `{"query": {"match": {"body": {"query": "quick brown", "operator": "and"}}}}` | `... WHERE body : 'quick brown'` | **1, 2, 6** |
| same, explicit alias | (same as above) | `... WHERE body : all('quick brown')` | **1, 2, 6** |

### Phrase queries

Corpus B with positions. Test: [`OpenSearchTextQueryParityTest#testMatchPhrase`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

The SAI index needs token positions: `'index_positions': 'true'`. Positions are written into sstable index
segments (fully realized after flush + compaction); before that, `phrase()` transparently falls back to token
intersection + re-analysis post-filtering — same results, the test asserts memtable, flushed and compacted states.

| | OpenSearch (`quotes`) | Cassandra | result (`_id` / `id`) |
|---|---|---|---|
| schema | `"body": {"type": "text", "analyzer": "standard"}` | SAI `{'index_analyzer': 'standard', 'index_positions': 'true'}` | |
| data | docs 1–7 (Corpus B) | rows 1–7 (Corpus B) | |
| phrase | `{"query": {"match_phrase": {"body": "quick brown fox"}}}` | `SELECT id FROM quotes WHERE body : phrase('quick brown fox')` | **1** |
| phrase | `{"query": {"match_phrase": {"body": "lazy dog"}}}` | `... WHERE body : phrase('lazy dog')` | **1** |

Why only doc 1: the standard analyzer does not stem, so `foxes` (doc 2) and `dogs` (doc 5) don't match, and
doc 6 (`brown quick fox`) has the right terms in the wrong order.

### Fuzzy queries

Corpus C. Test: [`OpenSearchTextQueryParityTest#testFuzzy`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

Both sides use Lucene Levenshtein automata over the indexed terms — identical semantics at the **same** edit
distance. **The defaults differ**: OpenSearch defaults to `fuzziness: AUTO` (0 for terms of length 1–2, 1 for
3–5, 2 for 6+), while Cassandra `fuzzy(term)` without a distance means **distance 2**. When migrating, pin the
distance explicitly on both sides.

| | OpenSearch (`words`) | Cassandra | result (`_id` / `id`) |
|---|---|---|---|
| schema | `"word": {"type": "keyword"}` | `word text` + plain SAI index | |
| data | docs 1–7 (Corpus C) | rows 1–7 (Corpus C) | |
| distance 1 | `{"query": {"fuzzy": {"word": {"value": "quik", "fuzziness": 1}}}}` | `SELECT id FROM words WHERE word : fuzzy('quik', 1)` | **1, 3** (`quick`, `quirk`) |
| distance 2 | `{"query": {"fuzzy": {"word": {"value": "quik", "fuzziness": 2}}}}` | `... WHERE word : fuzzy('quik', 2)` | **1, 2, 3, 4** (+`quack`, `quiet`) |
| defaults (differ!) | `{"query": {"fuzzy": {"word": "quik"}}}` → AUTO = 1 for 4 chars: **1, 3** | `... WHERE word : fuzzy('quik')` → distance 2: **1, 2, 3, 4** | |

### Regexp queries

Corpus C. Test: [`OpenSearchTextQueryParityTest#testRegexp`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

Both sides compile the pattern with **Lucene's regexp dialect** (`org.apache.lucene.util.automaton.RegExp`):
anchored to the whole term, `.` `*` `+` `?` `|` `()` `[]` `{}` as in Lucene — not Java/PCRE (no `^`/`$`, no
lookaround, no predefined classes like `\d`). The parity test pins the core operators; OpenSearch's optional
`flags` parameter (`&` intersection, `<>` intervals, `~` complement) is not covered here.

| | OpenSearch (`words`) | Cassandra | result (`_id` / `id`) |
|---|---|---|---|
| schema | `"word": {"type": "keyword"}` | `word text` + plain SAI index | |
| data | docs 1–7 (Corpus C) | rows 1–7 (Corpus C) | |
| query | `{"query": {"regexp": {"word": {"value": "qu.ck.*"}}}}` | `SELECT id FROM words WHERE word : regexp('qu.ck.*')` | **1, 2, 6** (`quick`, `quack`, `quicken`) |

### Wildcard queries with single-character `?`

Corpus C. Test: [`OpenSearchTextQueryParityTest#testWildcardFunction`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java)

For patterns using `?`, translate to the `wildcard()` pseudo-function, which implements full Lucene wildcard
semantics (`*` any string, `?` exactly one character) — same automaton on both sides.

| | OpenSearch (`words`) | Cassandra | result (`_id` / `id`) |
|---|---|---|---|
| schema | `"word": {"type": "keyword"}` | `word text` + plain SAI index | |
| data | docs 1–7 (Corpus C) | rows 1–7 (Corpus C) | |
| query | `{"query": {"wildcard": {"word": {"value": "qu?ck*"}}}}` | `SELECT id FROM words WHERE word : wildcard('qu?ck*')` | **1, 2, 6** (`quick`, `quack`, `quicken`) |

---

## Known semantics differences (text queries)

Honest list of differences discovered while building the parity tests — each is called out in its section above:

1. **`match` OR vs `:` AND** — OpenSearch `match` defaults to OR; Cassandra `:` is AND. Use `any()` for OR,
   `:`/`all()` for `"operator": "and"`.
2. **Fuzzy default distance** — OpenSearch `AUTO` (length-dependent 0/1/2) vs Cassandra fixed 2. Pin explicitly.
3. **Scoring** — OpenSearch returns the top-10 hits ranked by `_score`; a CQL `WHERE` is an unordered,
   unbounded filter. These tests compare complete id sets; for ranked retrieval use SAI's BM25
   `ORDER BY col : '...' LIMIT n`.
4. **`LIKE` metacharacters** — only `%`; `_` is literal, no escape syntax (pinned by
   [`AutomatonQueriesTest#likeUnderscoreAndRegexpMetacharsAreLiterals`](../../test/unit/org/apache/cassandra/index/sai/utils/AutomatonQueriesTest.java)).
   Use `wildcard()` for `?` patterns.
5. **Term-level functions and analyzers** — in OpenSearch, `fuzzy`/`wildcard`/`regexp`/`prefix` on a `text`
   field run against individual analyzed tokens (and are usually recommended on `keyword` fields instead). The
   parity cases here pin the `keyword` ↔ non-analyzed-SAI translation, where terms are whole values on both
   sides.
6. **Result window** — OpenSearch `_search` returns 10 hits unless `size` is set; CQL returns all matching rows
   unless `LIMIT` is set. The documented corpora are small enough that this never truncates results.

## Nested data

OpenSearch has two ways to map sub-documents, with famously different semantics:

| OpenSearch mapping | Semantics | Cassandra concept |
|---|---|---|
| `object` (the default `properties` mapping) | sub-fields are **flattened** into dotted paths; with arrays, values from *different* elements mix | a UDT column, SAI **field-path indexes** (`CREATE CUSTOM INDEX ... ON t(addr.city)`), dotted paths in `WHERE` |
| `nested` | each array element is matched **as a unit**: a `nested` query only matches if *one* element satisfies the whole inner query | `list/set/map<frozen<udt>>` column, `values(col).field` SAI indexes, `WHERE col CONTAINS ELEMENT (a = ... AND b > ...)` |

### Corpus D — `contacts` (single object per document)

```jsonc
// PUT /contacts
{ "settings": { "number_of_shards": 1 },
  "mappings": { "properties": { "address": { "properties": {
    "city": { "type": "keyword" }, "zip": { "type": "keyword" },
    "geo": { "properties": { "lat": { "type": "double" } } } } } } } }
```

```sql
CREATE TYPE geo (lat double, lon double);
CREATE TYPE address (city text, zip text, geo frozen<geo>);
CREATE TABLE contacts (id int PRIMARY KEY, addr address);        -- non-frozen UDT column
CREATE CUSTOM INDEX ON contacts(addr.city)    USING 'StorageAttachedIndex';
CREATE CUSTOM INDEX ON contacts(addr.geo.lat) USING 'StorageAttachedIndex';
```

| id | city | zip | geo.lat |
|---|---|---|---|
| 1 | `Paris` | `75001` | 48.85 |
| 2 | `Paris` | `75002` | 48.87 |
| 3 | `London` | `SW1A` | 51.5 |
| 4 | `Lyon` | `69001` | 45.76 |

### Corpus E — `families` (a LIST of sub-documents per document)

```jsonc
// PUT /families — the same values are mapped twice, so the nested-vs-object contrast runs on identical data
{ "settings": { "number_of_shards": 1 },
  "mappings": { "properties": {
    "people":     { "type": "nested", "properties": {
      "city": { "type": "keyword" }, "zip": { "type": "keyword" }, "age": { "type": "integer" } } },
    "people_obj": { "properties": {
      "city": { "type": "keyword" }, "zip": { "type": "keyword" }, "age": { "type": "integer" } } } } } }
```

```sql
CREATE TYPE person (city text, zip text, age int);
CREATE TABLE families (id int PRIMARY KEY, people list<frozen<person>>);
CREATE CUSTOM INDEX ON families(values(people).city) USING 'StorageAttachedIndex';
CREATE CUSTOM INDEX ON families(values(people).zip)  USING 'StorageAttachedIndex';
CREATE CUSTOM INDEX ON families(values(people).age)  USING 'StorageAttachedIndex';
```

| id | people |
|---|---|
| 1 | `[{city: Paris, zip: 75001, age: 30}]` |
| 2 | `[{city: Paris, zip: 11111, age: 25}, {city: Lyon, zip: 75001, age: 40}]` — **the cross-element trap** |
| 3 | `[{city: Paris, zip: 75002, age: 35}, {city: London, zip: SW1A, age: 20}]` |

---

### Object fields as UDT field paths

Corpus D. Test: [`OpenSearchNestedParityTest#testObjectFieldQueries`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchNestedParityTest.java)

An OpenSearch `object` field is a naming convention over flattened dotted paths; the Cassandra translation is a
UDT column with one SAI index per queried field path — the dotted path appears verbatim in DDL and `WHERE`.

| | OpenSearch (`contacts`) | Cassandra | result (`_id` / `id`) |
|---|---|---|---|
| term on a path | `{"query": {"term": {"address.city": "Paris"}}}` | `SELECT id FROM contacts WHERE addr.city = 'Paris'` | **1, 2** |
| range on a nested path | `{"query": {"range": {"address.geo.lat": {"gte": 48}}}}` | `... WHERE addr.geo.lat >= 48.0` | **1, 2, 3** |
| prefix on a path | `{"query": {"prefix": {"address.city": "P"}}}` | `... WHERE addr.city LIKE 'P%'` | **1, 2** |

The UDT column may be frozen or non-frozen (non-frozen shown; per-field `UPDATE ... SET addr.city = ...` keeps
the indexes consistent — see [UdtPathQueryTest](../../test/unit/org/apache/cassandra/index/sai/cql/UdtPathQueryTest.java)).

### Nested fields: same-element matching (and the object-mapping trap)

Corpus E. Test: [`OpenSearchNestedParityTest#testNestedSameElement`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchNestedParityTest.java)

The flagship translation: OpenSearch `nested` queries and Cassandra `CONTAINS ELEMENT (...)` groups both mean
*"ONE element satisfies ALL of these predicates"*. Document 2 is the classic trap — it has `Paris` and `75001`
in **different** elements:

| | OpenSearch (`families`) | Cassandra | result |
|---|---|---|---|
| same-element AND | `{"query": {"nested": {"path": "people", "query": {"bool": {"must": [{"term": {"people.city": "Paris"}}, {"term": {"people.zip": "75001"}}]}}}}}` | `SELECT id FROM families WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')` | **1** only — the trap doc 2 is correctly rejected on both engines |
| the trap doc's real elements | same query with `zip = '11111'` (or `city = 'Lyon'`, `zip = '75001'`) | `... CONTAINS ELEMENT (city = 'Paris' AND zip = '11111')` | **2** |

**The contrast** — the same data under an `object` mapping (`people_obj`) flattens all elements into two
multi-valued dotted fields, so the naive bool-must matches the trap document too:

| | OpenSearch (`families`) | Cassandra | result |
|---|---|---|---|
| flattened AND (the pitfall) | `{"query": {"bool": {"must": [{"term": {"people_obj.city": "Paris"}}, {"term": {"people_obj.zip": "75001"}}]}}}` | `SELECT id FROM families WHERE people CONTAINS ELEMENT (city = 'Paris') AND people CONTAINS ELEMENT (zip = '75001')` | **1, 2** — cross-element match on both engines |

So both cross-element behaviours are *expressible* in Cassandra, explicitly: one `CONTAINS ELEMENT (...)` group
per element-level condition set. When migrating an OpenSearch query on `object`-mapped array fields, decide which
semantics the application actually wanted — most bug reports about OpenSearch "wrong matches" on arrays are this
exact flattening, and the `nested`-equivalent single group is usually the intent.

### Nested fields: numeric per-element ranges

Corpus E. Test: [`OpenSearchNestedParityTest#testNestedNumericRange`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchNestedParityTest.java)

Range sub-predicates work inside the element group exactly like `range` clauses inside a `nested` query:

| | OpenSearch (`families`) | Cassandra | result |
|---|---|---|---|
| term + range | `nested` + `bool must [term city=Paris, range age gte 30]` | `... WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30)` | **1, 3** |
| cross-element numeric trap | same with `age gte 40` (doc 2: Paris is age 25, age 40 is Lyon) | `... CONTAINS ELEMENT (city = 'Paris' AND age >= 40)` | **∅** on both engines |
| range only | `nested` + `range age gte 40` | `... CONTAINS ELEMENT (age >= 40)` | **2** |

Implementation note (accepted design, invisible in results): Cassandra intersects **string** sub-predicates
per-element index-side (element-ordinal postings, GA format); **numeric** sub-predicates intersect row-level
index-side and the per-element check is restored by the row post-filter — exactness is guaranteed either way,
only the candidate set width differs. See
[NestedElementQueryTest](../../test/unit/org/apache/cassandra/index/sai/cql/NestedElementQueryTest.java) for the
full CQL-side semantics matrix (sets, maps, partial indexes, `ALLOW FILTERING` ground truth).

## Aggregations

OpenSearch aggregations (`"size": 0` + `aggs`) translate to two CQL shapes on this branch:

| OpenSearch | Cassandra |
|---|---|
| `terms` agg **with metric sub-aggs** (`sum`/`avg`/`min`/`max`) | `SELECT <key>, count(*), sum(x), ... FROM t GROUP BY <indexed col>` — optionally index-pushed via `WITH aggregation_options = {'mode':'index', 'staleness':'exact'}` |
| `terms` agg, **count only** (facet navigation) | `SELECT count(*) FROM t FACET <name> AS terms(<col>, N) AGGREGATE (count(*))` |
| `histogram` agg | `FACET <name> AS histogram(<col>, <interval>)` |
| `range` agg | `FACET <name> AS range(<col>, b0, b1, ...)` |

### Corpus F — `sales`

```jsonc
// PUT /sales
{ "settings": { "number_of_shards": 1 },
  "mappings": { "properties": { "category": { "type": "keyword" },
    "brand": { "type": "keyword" }, "price": { "type": "double" } } } }
```

```sql
CREATE TABLE sales (id int PRIMARY KEY, category text, brand text, price double);
CREATE CUSTOM INDEX ON sales(category) USING 'StorageAttachedIndex';
CREATE CUSTOM INDEX ON sales(brand)    USING 'StorageAttachedIndex';
CREATE CUSTOM INDEX ON sales(price)    USING 'StorageAttachedIndex';
```

| id | category | brand | price | | id | category | brand | price |
|---|---|---|---|---|---|---|---|---|
| 1 | `books` | `acme` | 10.0 | | 6 | `games` | `initech` | 60.0 |
| 2 | `books` | `acme` | 15.0 | | 7 | `games` | `globex` | 45.0 |
| 3 | `books` | `globex` | 20.0 | | 8 | `music` | `acme` | 5.0 |
| 4 | `games` | `acme` | 50.0 | | 9 | `music` | `globex` | 350.0 |
| 5 | `games` | `initech` | 55.0 | | 10 | `music` | `initech` | 8.0 |

All prices are exactly-representable doubles, so sums and averages are bit-identical across engines.

---

### Terms aggregation with metric sub-aggregations ↔ GROUP BY

Corpus F. Test: [`OpenSearchAggregationParityTest#testGroupByTermsAgg`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchAggregationParityTest.java)

```jsonc
// POST /sales/_search
{ "size": 0, "aggs": { "by_category": { "terms": { "field": "category", "size": 10 },
  "aggs": { "total":    { "sum": { "field": "price" } },
            "average":  { "avg": { "field": "price" } },
            "cheapest": { "min": { "field": "price" } },
            "priciest": { "max": { "field": "price" } } } } } }
```

```sql
SELECT category, count(*), sum(price), avg(price), min(price), max(price)
FROM sales GROUP BY category;                                            -- mode 'rows' (default, always exact)
-- same query, index-pushed partial aggregation (Mode P), verified exact:
... GROUP BY category WITH aggregation_options = {'mode':'index', 'staleness':'exact'};
```

Both engines return exactly (the parity test asserts both CQL modes against the same values):

| category | count | sum | avg | min | max |
|---|---|---|---|---|---|
| `books` | 3 | 45.0 | 15.0 | 10.0 | 20.0 |
| `games` | 4 | 210.0 | 52.5 | 45.0 | 60.0 |
| `music` | 3 | 363.0 | 121.0 | 5.0 | 350.0 |

Notes:

- **Bucket order**: OpenSearch `terms` buckets are ordered by descending `doc_count` with ascending key on ties
  (`games`, `books`, `music` here — pinned by the test); CQL `GROUP BY` rows are ordered by the grouped key
  (`books`, `games`, `music` — pinned by the test in both modes). Compare by key, or re-sort client-side.
- **avg type semantics**: OpenSearch `avg` always returns a double, even over an `integer` field. CQL `avg(col)`
  returns the column's type — over an `int` column it **truncates** (integer division, e.g. `avg(10, 25) = 17`).
  Use a `double` price column (as here) for OpenSearch-identical averages, or expect truncation.
- **mode 'index' restrictions**: grouped column must be a non-analyzed text SAI index; metric columns must be
  fixed-width numeric SAI-indexed columns; requires the GA index format (`COLUMN_VALUES`), CL
  `ONE`/`LOCAL_ONE`/`NODE_LOCAL`, no aliases and no WHERE besides token ranges. `mode 'rows'` (the default) has
  none of these restrictions.

### Count-only terms aggregation ↔ FACET terms

Corpus F. Test: [`OpenSearchAggregationParityTest#testFacetTerms`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchAggregationParityTest.java)

```jsonc
// POST /sales/_search
{ "size": 0, "aggs": { "brands": { "terms":
  { "field": "brand", "size": 10, "order": { "_count": "desc" } } } } }
```

```sql
SELECT count(*) FROM sales FACET brands AS terms(brand, 10) AGGREGATE (count(*));
```

| OpenSearch buckets (in order) | Cassandra rows (`facet, key, count`, in order) |
|---|---|
| — | `'', null, 10` (the implicit root facet row: the plain selection over the whole scan) |
| `acme: 4` | `'brands', 'acme', 4` |
| `globex: 3` | `'brands', 'globex', 3` |
| `initech: 3` | `'brands', 'initech', 3` |

Ordering conventions **match**: both sides rank by descending count with ascending key as the tie-break (pinned
by the `globex`/`initech` tie). `terms(brand, 10)` is OpenSearch's `"size": 10` (top-N with the same
`shard_size` over-fetch approach and a `doc_count_error_upper_bound` analog — see
[FacetQueryTest](../../test/unit/org/apache/cassandra/index/sai/cql/FacetQueryTest.java)).

### Histogram and range aggregations ↔ FACET histogram/range

Corpus F. Test: [`OpenSearchAggregationParityTest#testFacetHistogramRange`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchAggregationParityTest.java)

```jsonc
// POST /sales/_search — NOTE min_doc_count (see below)
{ "size": 0, "aggs": { "price_h": { "histogram":
  { "field": "price", "interval": 100, "min_doc_count": 1 } } } }
{ "size": 0, "aggs": { "tiers": { "range": { "field": "price", "ranges":
  [ { "from": 0, "to": 100 }, { "from": 100, "to": 500 }, { "from": 500 } ] } } } }
```

```sql
SELECT count(*) FROM sales FACET price_h AS histogram(price, 100) AGGREGATE (count(*));
SELECT count(*) FROM sales FACET tiers   AS range(price, 0, 100, 500) AGGREGATE (count(*));
```

| | OpenSearch buckets | Cassandra rows |
|---|---|---|
| histogram | `0.0: 9`, `300.0: 1` | `'', null, 10` then `'price_h', '0.0', 9` · `'price_h', '300.0', 1` |
| range | `0.0: 9`, `100.0: 1`, `500.0: 0` | `'', null, 10` then `'tiers', '0.0', 9` · `'tiers', '100.0', 1` |

Semantic deltas (each pinned by an assertion in the test):

1. **Empty histogram buckets** — OpenSearch `histogram` defaults to `min_doc_count: 0`, padding the whole key
   range with empty buckets (`100.0: 0`, `200.0: 0` here). Cassandra renders **non-empty buckets only**. Set
   `"min_doc_count": 1` on the OpenSearch side when comparing — that is the migration-note flag.
2. **Empty range buckets** — an OpenSearch `range` agg returns *every requested bucket* including zero-count ones
   (`500.0: 0` here); Cassandra omits zero-count buckets.
3. **Bound conventions match**: histogram buckets are `[floor(v/interval)*interval, +interval)` (true floor for
   negatives) and range buckets are `[from, to)` with the last bound opening an unbounded `[bn, ∞)` bucket —
   identical on both sides. Values below the first range bound land in no bucket (but do count in the root row's
   scan total).
4. **Key rendering** — Cassandra facet keys are *text* lower bounds: `Double.toString` for float/double columns
   (`'0.0'`, matching OpenSearch's numeric `0.0` keys), plain integers for int/bigint columns (`'0'` — OpenSearch
   renders `0.0` even for integer fields), epoch millis for timestamps.
5. Histogram/range facets currently support `count(*)`/`count(col)` metrics only (no metric sub-aggregations —
   the GROUP BY translation above covers that shape when the bucket key is a category).

Facet queries run at CL `ONE`/`LOCAL_ONE`/`NODE_LOCAL`; `WITH aggregation_options = {'staleness':'exact'}` adds per-key
conflict-verified exactness — see [NumericFacetQueryTest](../../test/unit/org/apache/cassandra/index/sai/cql/NumericFacetQueryTest.java)
for the full lifecycle and edge-case matrix.

## What does NOT translate (yet)

Honest inventory. Every "works" claim in the OpenSearch column is executed live by
[`OpenSearchGapShowcaseTest`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchGapShowcaseTest.java);
where a plausible CQL syntax exists but is rejected, the test asserts the clean error message.

| OpenSearch feature | OS example (verified live) | Cassandra status | Workaround / alternative |
|---|---|---|---|
| `cardinality` agg | `{"cardinality": {"field": "brand"}}` → 3 | no facet function: `FACET n AS cardinality(brand)` → `Unknown facet function 'cardinality' ...; supported ... terms/histogram/range` | app-side distinct count; exact `count(*)` over `GROUP BY col` subquery is not expressible; HLL facet function is spec'd (W1 Stage 2 remainder) |
| `percentiles` agg | `{"percentiles": {"field": "price", "percents": [50, 95]}}` → 45.0 / 350.0 | no facet function: same clean rejection | app-side; t-digest facet function is spec'd |
| `date_histogram`, calendar units | `{"calendar_interval": "month"}` → month buckets snapped to the 1st | calendar units unsupported | **fixed intervals translate exactly**: OpenSearch `fixed_interval` buckets are epoch-anchored `floor(ts/interval)*interval`, the same rule as `FACET x AS histogram(ts_col, <ms>)` — the test proves `"fixed_interval": "30d"` ≡ `histogram(ts, 2592000000)` with identical epoch-millis keys |
| `match_phrase_prefix` | `"quick bro"` → docs starting a phrase with it | no phrase-prefix syntax | `body : phrase(...)` for the exact-phrase part; W3 roadmap item |
| `match_phrase` with `slop` | `{"query": "quick fox", "slop": 1}` | `body : phrase('quick fox', 1)` → `Sloppy phrase matching is not supported yet ...` (slop 0 works and matches) | reformulate as `:`/`all()` term AND when order doesn't matter; W3 roadmap item |
| `minimum_should_match` (N-of-M) | `{"match": {"body": {"query": "...", "minimum_should_match": 2}}}` | `body : any('...', 2)` → `minimum_should_match > 1 is not supported yet ...` (`any(text)` / `any(text, 1)` = OR works) | OR of pairwise ANDs (blows up combinatorially); W3 roadmap item |
| sub-aggregations / `top_hits` | `terms` + nested `terms` + `top_hits` per bucket | `FACET` has no sub-facets or top_hits: `FACET a AS terms(x,5) / terms(y,5)` → `mismatched input '/' expecting K_AGGREGATE` | one sibling `FACET` per level (no cross-product), then per-bucket follow-up `SELECT ... WHERE key = ... LIMIT n` for top_hits |
| `exists` query | `{"exists": {"field": "note"}}` → docs with the field | CQL has no `IS (NOT) NULL` row predicate (deliberately deferred — see [text-queries.md](text-queries.md) Area 5) | model presence explicitly (boolean flag column, indexed) |
| `join` field, `has_child`/`has_parent`, `inner_hits` | parent/child docs, `has_child` returns parents with answers inlined | no equivalent | denormalize (embed children as a `list<frozen<udt>>`, query with `CONTAINS ELEMENT`) or join application-side |
| `intervals` / span queries | proximity/ordering DSL | not planned on this branch | `phrase()` covers the adjacency subset |
| `function_score` / scripted scoring | custom relevance | no custom scoring; SAI BM25 `ORDER BY col : '...' LIMIT n` covers text relevance | pre-compute scoring signals into columns, filter/sort on them |
| `query_string` / `simple_query_string` | user-facing query syntax | no mini-language; CQL is the language | translate in the application to `WHERE` clauses (this guide is the mapping table) |
| `search_as_you_type` / completion suggester | auto-generated edge-ngram subfields, suggest API | no analog | `LIKE 'prefix%'` on a non-analyzed SAI index covers plain prefix-typing; no ngram analyzers |
| multi-fields (`fields`) / `copy_to` | one JSON field indexed several ways (`body` + `body.raw`) | no automatic multi-indexing of one column | **create several SAI indexes on the same column** with different options (analyzed + non-analyzed, etc.) — the manual equivalent; see [MultipleColumnIndexTest](../../test/unit/org/apache/cassandra/index/sai/cql/MultipleColumnIndexTest.java) |
| k-NN vector search | needs the `k-NN` plugin + HNSW index in OpenSearch | **Cassandra advantage**: native ANN, `CREATE CUSTOM INDEX` on a `vector<float, n>` column + `ORDER BY vec ANN OF [q1, ...] LIMIT n` — no plugin | (nothing to work around) |

## Test index

Every case above is backed by a test method; the four suites, one `ant` fork each (each fork starts or reuses
its own singleton OpenSearch container and stops it on JVM exit):

| Suite | Covers | Run |
|---|---|---|
| [`OpenSearchTextQueryParityTest`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchTextQueryParityTest.java) | § Text queries (8 cases) | `ant test -Dtest.name=OpenSearchTextQueryParityTest` |
| [`OpenSearchNestedParityTest`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchNestedParityTest.java) | § Nested data (3 cases) | `ant test -Dtest.name=OpenSearchNestedParityTest` |
| [`OpenSearchAggregationParityTest`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchAggregationParityTest.java) | § Aggregations (3 cases) | `ant test -Dtest.name=OpenSearchAggregationParityTest` |
| [`OpenSearchGapShowcaseTest`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchGapShowcaseTest.java) | § What does NOT translate (8 cases) | `ant test -Dtest.name=OpenSearchGapShowcaseTest` |

Tests were validated under JDK 22 (JDK 17 also has full test-JVM support in `build.xml`) and need a local Docker daemon
with the pinned `opensearchproject/opensearch:3.6.0` image present.
