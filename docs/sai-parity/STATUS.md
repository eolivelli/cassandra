# opensearch-catchup POC — implementation status

Local-only POC branch `opensearch-catchup` (off `main-5.0`). Never pushed. Every feature landed with unit +
CQL-integration tests, validated after merge (JDK 22, `ant testclasslist`).

## Landed (in merge order)

| Feature | Workstream / task | Commit |
|---|---|---|
| Design docs (roadmap + 3 workstream specs) | Step 0 | `25ba279e9c` |
| Shared `Version.GA` + `V9OnDiskFormat` scaffolding, `COLUMN_VALUES`/`POSITIONS` component types, Operator-id reservations | W0 foundation | `580996f1ff` |
| Literal (string) range queries + `LIKE 'prefix%'` on non-analyzed SAI indexes | W3-T1 | `4530a0c490` |
| `COLUMN_VALUES` forward index (rowId→value, numeric, doc_values analog) at GA | W1-T3 | `e61dfd60f1` |
| `GROUP BY` on SAI-indexed non-PK column, Mode R (index-ordered rows, exact at any CL) | W1-T1/T2 | `4ef37b7555` |
| UDT field-path index DDL (`ON tab(addr.city)`) + `RowFilter.FieldPathExpression` | W2-T1/T2 | `7f1a7f1b11` |
| `match_only_text` analog (`enable_term_frequencies:false`), per-index `max_term_size`, `bm25_k1`/`bm25_b`; frequency-presence made metadata-derived (`HAS_TERM_FREQUENCIES`) | W3-T2/T3 | `6066067002` |
| End-to-end UDT path queries (`WHERE addr.geo.lat >= 48.0`), frozen + non-frozen, (column,path) planning | W2-T3/T4 | `1ada68f317` |
| Mode P aggregate pushdown: count/min/max from postings, synthetic-row transport, CL gate, `assume_immutable` + tripwires | W1-T4 | `ac14432505` |
| Automaton engine: `TermsReader.intersect(CompiledAutomaton)`, memtable analog, wildcard/regexp/fuzzy factories | W3-T6 | `9d5ab355e6` |
| `CONTAINS ELEMENT (a='x' AND b>1)` same-element semantics + `values(col).field` per-element indexing | W2-T7/T8 (N3a+N2) | `d4b93d0cba` |
| `StalenessDetector` + `staleness:'exact'` pushdown (per-PK bloom-filter conflict resolution, fuzz-verified) | W1-T5 | `76a3dcdf68` |
| `POSITIONS` component (`index_positions` option): write path + sequential reader | W3-T7 | `9faa1352f9` |
| Pseudo-function relation grammar (`col : fn(...)`) + `any('…')`/`all('…')` (`MATCH_ANY`) | W3-T5 | `95c7768b77` |
| Full `LIKE` (`%x%`, `%x`, `a%b`) + `col : fuzzy/regexp/wildcard(...)` over the automaton engine, expansion guardrail | W3-T8 | `d0ec7ee75d` |
| Phrase queries `col : phrase('…')` — positions-verified intersection, per-segment fallback + re-analysis post-filter, Lucene match_phrase semantics | W3-phrase | `ed6c93d3fd` |
| FACET engine slice 1: `FACET name AS terms(col, N) AGGREGATE (count/min/max)` + implicit root facet row, per-facet term-merge scans over the Stage-1 machinery, `shard_size = N*1.5+10` over-fetch, synthetic-row transport, coordinator top-N reduce with `doc_count_error_upper_bound` analog, `staleness:'exact'` via `StalenessDetector`, `max_buckets` budget, CL ONE/LOCAL_ONE gate | W1 Stage 2 (slice 1) | `6bb223d703` |
| Mode P metric aggregates: `sum/avg/min/max/count(col)` over a numeric SAI-indexed column via the `COLUMN_VALUES` forward index (per-segment rowId join through the metric column's own IndexContext/QueryView), memtable + conflicted postings resolved row-fed (exactness under metric-only overwrites), native sum/avg semantics mirrored (exact integer sums with wrap-at-render, Kahan double sums, truncating integer avg), `+:!group_metrics_<i>` blob transport, pre-GA segment marker error | W1-T6 | (this commit) |

## In progress
- FACET engine core: `FACET name AS terms(col,N) AGGREGATE (…)` — FacetSpec, segment aggregator on the Stage-1 scan, top-N over-fetch + coordinator reduce.

## Remaining (per docs/sai-parity/ specs)
- **W1 Stage 2** (terms slice landed): histogram/date_histogram/range/cardinality(HLL++)/percentiles(t-digest) facet functions; nested sub-facets; metrics over non-bucket columns (sum/avg via `COLUMN_VALUES`, min/max of other indexed columns); WHERE-filtered facets (index intersection); dedicated `SAI_FACET_REQ/RSP` verb pair (spec 2.2) replacing the synthetic-row transport; `NamedMemoryLimiter` byte accounting for variable-size partials; star-tree sketch (Stage 3).
- **W1**: digest-compare consistency for CL>ONE; Mode P for numeric (BKD) grouped columns; paging for pushdown; cost-model auto mode; metric aggregates in Mode P with non-token WHERE clauses.
- **W2 N3b**: element-ordinal postings (`(rowId, ordinal)` interleave) + `NestedIntersectionIterator` precision layer; KD-tree ordinals; `[*]` query sugar; guardrails/virtual-table columns.
- **W3**: slop/intervals, `match_phrase_prefix`, N-of-M `minimum_should_match`, relation-level index hints, memtable/flush positions (currently compaction-only).
- Cross-cutting: messaging-version gating for the new RowFilter kinds/spec kinds (all flagged local-only POC), in-JVM dtests for RFP/CL paths, `docs/sai-parity` sync as features land.

## Known caveats (all flagged in code/commits)
- New `RowFilter.Expression` kinds (FIELD_PATH, NESTED) and `AggregationSpecification` kinds serialize without messaging-version gates — mixed-version clusters unsupported (POC).
- Mode P pushdown: literal (trie) grouped columns only; no WHERE besides token ranges; single page; CL ONE/LOCAL_ONE.
- Mode P metric aggregates: metric types limited to `COLUMN_VALUES`-eligible fixed-width numerics (`int`/`bigint`/`float`/`double`/`timestamp`-family; tinyint/smallint have no fixed value length and decimal/varint have lossy encodings, all excluded). Memtable postings are always resolved row-fed (memtables have no `COLUMN_VALUES`), bounded by `max_conflict_rows` (default under `assume_immutable`). `assume_immutable` metric sums inherit the documented over-count caveat and use per-sstable (possibly stale) values. Float/double sum/avg mirror the native Kahan fold but the coordinator merges per-scan partial sums, so last-ULP differences vs a single native stream are possible for non-exactly-representable data, and `FloatAvgAggregate`'s overflow-to-BigDecimal fallback is not reproduced.
- Flush-produced segments carry no POSITIONS (compaction/rebuild adds them); phrase relies on post-filter fallback there.
- FACET slice 1: partials ride the Stage-1 synthetic-row transport instead of the spec's dedicated verb pair (transport already proven; verb deferred to a later slice). Root `count(*)` is computed from the first facet's index scan, so rows with a null value in that column are not counted (no index entry). WHERE limited to token ranges; bucket columns limited to non-analyzed text/ascii SAI-indexed columns; CL ONE/LOCAL_ONE only; facet result metadata replaces the selection's metadata for the prepared statement.
- Tests must run under JDK 22 (fork's build.xml lacks JDK 17 test-JVM args).
