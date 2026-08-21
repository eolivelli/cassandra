# SAI + Analyzers → OpenSearch parity: roadmap

Local-only POC on branch `opensearch-catchup` (off `main-5.0`). **Never push to any remote.**

## Context

This repo is a fork of Apache Cassandra 5 (DataStax HCD/CNDB lineage) whose SAI implementation already goes well
beyond OSS Cassandra: Lucene 9.8.0 analyzers, `:`/MATCH operator, BM25 relevance ordering, JVector-based ANN with
hybrid search, and a cost-based query planner (`src/java/org/apache/cassandra/index/sai/plan/Plan.java`). The goal
of this effort is for SAI+Analyzers to catch up with OpenSearch (v3.8.0 on Lucene 10.5.0) in three areas:
(note: the parity tests and benchmarks in this tree were validated against the pinned OpenSearch **3.6.0**
image — 3.8.0 is the roadmap target, not the version the claims were verified on)
**per-column indexing**, **nested data structures**, and **aggregation queries**.

Decisions:
- All three areas proceed **in parallel** as independent workstreams (multiple agents, git worktrees).
- Aggregations are **staged**: Stage 1 index-assisted CQL aggregations, Stage 2 a facet/bucket engine on the same primitives.
- Nested data targets **full nested semantics** (OpenSearch `nested`-style per-element matching), staged via
  object-style path indexing first, with the index format designed for the end state.
- The fork is **free to extend CQL** syntax/semantics.
- Every task ships with its unit + integration tests; a task is not mergeable without passing tests.

## Gap analysis

### Where the fork stood at branch point (SAI gap analysis — see STATUS.md for what has since landed)
- **Index kinds per column** (`index/sai/`): trie inverted index for literals (`disk/v1/trie/`), BKD kd-tree for
  numerics (`disk/v1/kdtree/`), JVector DiskANN graph for vectors (`disk/vector/`). Versioned on-disk format
  `disk/format/Version.java` (AA…FA; V7 `EC` added term frequencies + `DOC_LENGTHS` → BM25; V6 `EB` added metadata
  histograms). Memtable-level indexes (`memory/TrieMemtableIndex`, `VectorMemtableIndex`).
- **Analyzers** (`index/sai/analyzer/`): Lucene used directly; `index_analyzer`/`query_analyzer` options accept a
  built-in analyzer name (~40, incl. languages) or custom JSON `{tokenizer, filters, charFilters}`
  (`JSONAnalyzerParser` → Lucene `CustomAnalyzer`). `case_sensitive`/`normalize`/`ascii` lightweight path.
  `equals_behaviour_when_analyzed` (`AnalyzerEqOperatorSupport`).
- **Operators** (`IndexContext.supports`, ~line 730): EQ, numeric ranges, IN, CONTAINS/CONTAINS KEY (+NOT), `:`
  MATCH, ANN/BOUNDED_ANN, BM25 ordering, ORDER_BY_ASC/DESC. **Not supported**: LIKE (all variants), string ranges,
  phrase, fuzzy, wildcard, regexp.
- **Collections**: non-frozen map KEYS/VALUES/ENTRIES targets; list/set VALUES; frozen collections/UDTs only as
  opaque `FULL` blobs (EQ only, no analyzers).
- **Aggregations**: none in SAI. CQL offers count/min/max/sum/avg + UDAs (`cql3/functions/AggregateFcts.java`),
  GROUP BY only on PK-prefix (+ `floor()` on last clustering column) via `AggregationSpecification`/`GroupMaker`,
  executed as a coordinator-side streaming fold; SAI TopK (ANN/BM25 ORDER BY) **forbids** aggregation
  (`SelectStatement` ~549).

### OpenSearch capabilities to catch up with
1. **Per-field indexing**: declarative mapper parameter framework (`ParametrizedFieldMapper`); multi-fields
   (`"fields"`) & `copy_to`; per-field `analyzer`/`search_analyzer`/`search_quote_analyzer`, keyword `normalizer`;
   field types with distinct index structures (text w/ positions & `index_prefixes`/`index_phrases`,
   `match_only_text` docs-only, keyword w/ doc_values + `ignore_above`, wildcard field trigram index, completion
   FST, `derived` runtime fields, `flat_object`); query surface: match/phrase/prefix/wildcard/regexp/fuzzy/
   intervals/span/query_string, lexicographic ranges on keyword.
2. **Nested data**: `object` vs `nested` (`ObjectMapper`), nested elements as separate Lucene docs (block join,
   `_nested_path`, `OpenSearchToParentBlockJoinQuery`, inner_hits), `flat_object` flattening, parent-join;
   mapping limits as guardrails.
3. **Aggregations**: full framework (`search/aggregations`) — `Aggregator`/`ValuesSource` over doc_values with
   global ordinals, shard-level partial results + coordinator reduce (`InternalAggregation.ReduceContext`), bucket
   aggs (terms, histogram/date_histogram, range, filters, composite w/ pagination, significant/rare terms, sampler,
   nested/reverse_nested), metrics (min/max/sum/avg/stats, cardinality HLL++, percentiles t-digest/HDR, top_hits),
   pipeline aggs, memory safety (`search.max_buckets` + circuit breakers), BKD filter-rewrite optimization,
   star-tree pre-aggregation index.

### Headline gaps
| Area | Gap |
|---|---|
| Text queries | No LIKE/prefix/wildcard/regexp/fuzzy/phrase; no string ranges; no positions in postings |
| Index options | No multi-field ergonomics, ignore_above/null_value analogs, per-index similarity params, docs-only cheap text mode |
| Nested | No UDT field-path indexing; no per-element (block-join) semantics for collections of UDTs |
| Aggregations | No GROUP BY on indexed columns; no index-side aggregation/pushdown; no facets/buckets; no HLL/percentiles; TopK excludes aggregation |

## Workstreams

Full designs (verified file/line detail, task tables, correctness arguments):
- **W1 Aggregations** — [aggregations.md](aggregations.md)
- **W2 Nested data** — [nested-data.md](nested-data.md)
- **W3 Per-column indexing & text queries** — [text-queries.md](text-queries.md)

## Cross-workstream coordination

**1. One shared on-disk version bump, not three.** W1 (`COLUMN_VALUES` forward index), W2 (ordinal postings), and
W3 (`POSITIONS`) each need a new format version. Do it **once**: a shared foundation task creates `Version.GA` +
`disk/v9/V9OnDiskFormat` + the new `IndexComponentType` entries (`COLUMN_VALUES`, `POSITIONS`, ordinal-bearing
postings flag in segment metadata) with per-index-config conditional writing, plus the earliest-version constants
(`AGGREGATION_EARLIEST`, `PHRASE_EARLIEST`, `NESTED_EARLIEST` — all `GA`). Version letters must be coordinated with
the CNDB fork lineage (the `DB` comment in `Version.java` warns about collisions). Each workstream then only adds
its writer/reader.

**2. Hub files owned serially.** Files touched by 2–3 workstreams, where parallel worktrees will conflict:
`src/antlr/Parser.g`/`Lexer.g` (W1 GROUP BY/FACET, W2 paths/`CONTAINS ELEMENT`/`[*]`, W3 pseudo-function
relations), `index/sai/IndexContext.java` (supports() gates, path field, options), `index/sai/plan/Operation.java`
+ `Expression.java` (W2 re-keys analyzeGroup to (column,path); W3 rewrites the literal branch + adds ops),
`plan/Plan.java` (W1 aggregation nodes, W2 nested leaf, W3 cost entries), `disk/format/Version.java`/
`IndexComponentType.java` (foundation task), `StorageAttachedIndex.java` (VALID_OPTIONS from W2/W3),
`db/guardrails/Guardrails.java` (all). Rule: grammar changes and `analyzeGroup`-region changes land **serially**
(short-lived worktrees, rebase before merge); everything else parallelizes freely.

**3. Shared machinery built once.**
- W3's pseudo-function relation grammar (`col : fn(args)`) is the syntax vehicle for
  `phrase/fuzzy/regexp/wildcard/any/all` — build as one task, other features hang off it.
- W1's `StalenessDetector`/`ConflictSetResolver` "prove-clean view" analysis (non-overlapping key ranges,
  tombstone-free segments) is reusable by W1 Stage 2/3 — keep it in `index/sai/aggregation/` with no facet deps.
- New `Operator` ids allocated centrally (current max 104; W3 gets 105–109; W1/W2 reserve 110+).

**4. Execution model** (local-only POC)
- Integration branch **`opensearch-catchup`**; each task = one worktree branched from it; merge back locally after
  review + SAI test suite (`test/unit/org/apache/cassandra/index/sai/`).
- **NEVER push to GitHub or any remote.** No `git push`, no PR creation, no `gh` usage.
- **Every task delivers its tests in the same worktree/commit**: unit tests (segment/format/expression level under
  `test/unit/.../sai/`), CQL integration tests (`test/unit/.../sai/cql/`, memtable/flushed/compacted matrix), and
  in-JVM dtests under `test/distributed/` where distribution/consistency is touched (W1 CL gating, RFP-relevant
  `isSatisfiedBy` in W2/W3).

### Waves
- **Wave 0 (foundation, serial-ish)**: shared `Version.GA`/V9 scaffolding + Operator-id reservations; W3-T1 literal
  range/prefix gate removal (small, high-value, de-risks hub files early).
- **Wave 1 (wide parallel)**: W1-T1 grammar/spec kinds, W1-T3 COLUMN_VALUES writer/reader, W2-T1/T2
  target+FieldPathExpression, W3-T2 match_only_text, W3-T3 options, W3-T6 automaton engine (read side), W3-T7
  POSITIONS write path, test harness scaffolding.
- **Wave 2**: W1-T2 Mode R + W1-T4 pushdown, W2-T3/T4 restrictions+IndexContext paths, W3-T5 pseudo-function
  grammar (serial on Parser.g after W1-T1, W2-T3).
- **Wave 3**: W1-T5 staleness + T6 sum/avg + T7 consistency, W2-T7/T8 nested semantics (N3a), W3 phrase +
  fuzzy/regexp CQL.
- **Wave 4**: W1 Stage 2 FACET engine, W2 N3b ordinal intersection, polish/guardrails/virtual tables/docs.

## Migration guide

**[MIGRATION.md](MIGRATION.md)** — the OpenSearch → Cassandra application-migration guide: per-query-case
translations (mapping ↔ schema, query DSL ↔ CQL) where every documented case is backed by a runnable parity test
against a real OpenSearch container (`OpenSearchTextQueryParityTest` et al. in
`test/unit/org/apache/cassandra/index/sai/migration/`).

## Verification

- **Ground-truth equivalence is the master test pattern** (established in `index/sai/cql` suites): randomized
  workloads with interleaved inserts/overwrites/deletes/TTL/flush/compaction, asserting index-served results ≡
  `ALLOW FILTERING` brute force. Mandatory for: W1 `mode:'index'` ≡ `mode:'rows'`, W2 nested matrices
  (same-element true/false, cross-element rejection), W3 each new operator.
- Per-feature CQL tests (memtable-only / flushed / compacted matrix in every query test); format round-trips in
  `sai/disk/`; mixed-version degradation tests (pre-GA segments in a GA query); distributed tests for CL gating,
  RFP correctness of every new `isSatisfiedBy`, mixed-version messaging rejection.
- Build/test runner: ant-based (`ant test -Dtest.name=...`); microbench for group-scan vs row-fed and automaton
  expansion caps.
