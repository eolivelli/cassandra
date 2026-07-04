# Migrating applications from OpenSearch to Cassandra + SAI

This guide shows how to move an application from OpenSearch to this enhanced Cassandra (the `opensearch-catchup`
branch): for each OpenSearch feature it gives the equivalent Cassandra schema (table + SAI indexes) and the
equivalent CQL query, with the **actual results of both engines shown side by side**. Every case in this document
is backed by a runnable parity test that loads the exact documented corpus into a **real OpenSearch**
(`opensearchproject/opensearch:3.6.0`, via Docker/Testcontainers) and into **Cassandra with SAI** (in-JVM), runs
both documented queries, and asserts both engines return exactly the documented ids. If a claim in this document
stopped being true, its test would fail.

## Running the parity tests

Requirements: a local Docker daemon and the pinned image (`docker pull opensearchproject/opensearch:3.6.0` once).
The Testcontainers stack is declared in `.build/cassandra-build-deps-template.xml` and resolved automatically by
the ant build. Note: docker-java 3.4.0 speaks Docker API 1.32 by default, which Docker Engine ≥ 29 rejects;
`OpenSearchFixture` pins the `api.version` system property to 1.44 (override with `-Dapi.version=...` or
`DOCKER_API_VERSION` if your daemon needs a different one).

```bash
# classpath smoke test (no Docker needed)
ant test -Dtest.name=TestcontainersClasspathSmokeTest
# text-query parity suite (starts one shared OpenSearch container, ~10 s)
ant test -Dtest.name=OpenSearchTextQueryParityTest
```

Test infrastructure (reusable by further parity suites):

- [`OpenSearchFixture`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchFixture.java) — the
  singleton OpenSearch container (started once per JVM, plain HTTP on 9200, security plugin disabled) plus a
  minimal REST helper (create index, index doc / bulk with `?refresh=true`, `_search`, delete index) returning
  Jackson `JsonNode`.
- [`OpenSearchParityTester`](../../test/unit/org/apache/cassandra/index/sai/migration/OpenSearchParityTester.java)
  — base class extending `SAITester`, wiring the fixture and the `assertParity(documentedIds, osHits, cqlRows)`
  assertion used throughout.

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
single-character wildcard, and there are no escapes.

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
4. **`LIKE` metacharacters** — only `%`; `_` is literal, no escape syntax. Use `wildcard()` for `?` patterns.
5. **Term-level functions and analyzers** — in OpenSearch, `fuzzy`/`wildcard`/`regexp`/`prefix` on a `text`
   field run against individual analyzed tokens (and are usually recommended on `keyword` fields instead). The
   parity cases here pin the `keyword` ↔ non-analyzed-SAI translation, where terms are whole values on both
   sides.
6. **Result window** — OpenSearch `_search` returns 10 hits unless `size` is set; CQL returns all matching rows
   unless `LIMIT` is set. The documented corpora are small enough that this never truncates results.

## Nested data

*Placeholder — covered by part 2 of this guide (per-element matching with `CONTAINS ELEMENT`, UDT field paths,
`values(col).field` indexes vs OpenSearch `object`/`nested` mappings).*

## Aggregations

*Placeholder — covered by part 2 of this guide (OpenSearch aggs vs SAI-pushed `count/min/max/sum/avg`,
`GROUP BY` on indexed columns, and the `FACET` engine: `terms`, `histogram`, `range`).*

## Feature gaps

*Placeholder — part 2 will list OpenSearch features with no current CQL translation on this branch.*
