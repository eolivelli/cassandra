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
| Full `LIKE` (`%x%`, `%x`, `a%b`) + `col : fuzzy/regexp/wildcard(...)` over the automaton engine, expansion guardrail (`sai_max_automaton_expansions` is a per-QUERY budget shared across all sstable segments and memtable shards via `QueryContext#automatonExpansionsBudget`, per the spec; engine-level `TermsReader#intersect`/`TrieMemoryIndex#automatonMatch` int-cap overloads remain per-call) | W3-T8 | `d0ec7ee75d` |
| Phrase queries `col : phrase('…')` — positions-verified intersection, per-segment fallback + re-analysis post-filter, Lucene match_phrase semantics | W3-phrase | `ed6c93d3fd` |
| FACET engine slice 1: `FACET name AS terms(col, N) AGGREGATE (count/min/max)` + implicit root facet row, per-facet term-merge scans over the Stage-1 machinery, `shard_size = N*1.5+10` over-fetch, synthetic-row transport, coordinator top-N reduce with `doc_count_error_upper_bound` analog, `staleness:'exact'` via `StalenessDetector`, `max_buckets` budget, CL ONE/LOCAL_ONE gate | W1 Stage 2 (slice 1) | `6bb223d703` |
| Mode P metric aggregates: `sum/avg/min/max/count(col)` over a numeric SAI-indexed column via the `COLUMN_VALUES` forward index (per-segment rowId join through the metric column's own IndexContext/QueryView), memtable + conflicted postings resolved row-fed (exactness under metric-only overwrites), native sum/avg semantics mirrored (exact integer sums with wrap-at-render, Kahan double sums, truncating integer avg), `+:!group_metrics_<i>` blob transport, pre-GA segment marker error | W1-T6 | `8ef36a1e33` |
| FACET engine slice 2: `histogram(col, interval)` / `range(col, b0..bn)` facets over kd-tree (numeric) SAI indexes (int/bigint/timestamp/float/double) — filter-rewrite BKD traversal (`BKDReader.countBuckets`: fully-contained cells contribute leaf-header cardinalities, only boundary-crossing leaves read values), memtable trie encoded-term bucketing, exact staleness via per-point conflict diversion + reconciled re-bucketing, `max_buckets` span pre-validation from segment/memtable min/max metadata, buckets rendered key-asc (lower bound as text) | W1 Stage 2 (slice 2) | `a83c0243f6` |
| Element-ordinal postings (`[delta][ordinal]` interleave, `HAS_ORDINALS`, CellPath-hash ordinal identity) + per-sstable `(rowId, ordinal)` nested intersection for `CONTAINS ELEMENT` groups, per-sstable row-level fallback for pre-GA builds, memtable/flush/compaction ordinal plumbing | W2-N3b (N3.2) | `a97b9607eb` |
| Migration guide part 1 ([docs/sai-parity/MIGRATION.md](MIGRATION.md)): translation model + text-query cases, each backed by OpenSearch-vs-CQL parity tests against a real `opensearch:3.6.0` container (`sai/migration/` + Testcontainers via the ant resolver) | MIGRATION-1 | `45ff895065` |
| Migration guide part 2: nested-data section (`object`↔UDT paths, `nested`↔`CONTAINS ELEMENT` incl. the object-flattening trap contrast), aggregations section (terms+metrics↔`GROUP BY` both modes, terms/histogram/range↔`FACET` with the `min_doc_count`/zero-bucket/avg-truncation deltas pinned), gap showcase ("What does NOT translate (yet)" — live OS examples + clean-rejection assertions), test index; `OpenSearchNestedParityTest` + `OpenSearchAggregationParityTest` + `OpenSearchGapShowcaseTest` | MIGRATION-2 | (this commit) |

## Review campaign (2026-07-03/04)

All 19 feature commits were reviewed by the `patch-reviewer` agent (focus: consistency, concurrency, resource
allocation; findings only counted if still present at the tip), with a fixer agent addressing findings and up to
3 review iterations per patch. **Outcome: 19/19 approved, 0 aborted.** 8 patches approved on first pass; 11
required fixes. Review-fix commits (in order): `b4e3b6fcac` (COLUMN_VALUES build-buffer limiter accounting +
reader ctor leak), `2330264506` (`sai_group_by_rows` guardrail bounding Mode R materialization + bounded-limits
guard), `a4aa5b6b74` (inverted-range estimator guard + PREFIX plain-mode with successor-term exclusion),
`d88f48f6da` (SSTableImporter path-root fix, FIELD_PATH deserialize analyzer, ambiguous-target guards),
`c9ad2c9ab4` (UDT-path LIKE analyzer), `4de6fba2e4` (PK-column field-path rejection + symmetric restriction
merging), `a2516b64e7` (PrimaryKeyMap/TermsScanner ctor leaks, strict marker-bit masks, marker-channel
conversions), `0d80dc734c` (per-query automaton expansions budget, two-open leak sweep, lock-free compile cache),
`593a580390` (CONTAINS ELEMENT PK-column rejection), `6bd7cc9a7a` (seqlock post-validation closing the
analyze-vs-scan race in exact pushdown), `5dbb046a48` (skiplist memtable epoch-aware LDT fold), `11cabfe586`
(pattern-function bind validation, coordinator LIKE compile, NONE/SINGLE automaton estimates), `4c2c542f88`
(UDT-path LIKE eager compile), `d2fd4799eb` (numeric-facet bucket columns in the ColumnFilter, predicate-based
facet index resolution, duplicate root aggregates), `b6aad71551` (metric-view coverage divert + queryability-aware
metric index resolution), `d101d07dca` (non-finite histogram endpoints, sign-set NaN monotonicity, numeric
conflict-overflow short-circuit, multi-leaf BKD fast-path test), `36ac79c847` (nested cross-view skew
mismatch-degrade with deterministic e2e repro, iterator-assembly leak cleanup, ordinal accounting no-ops).

## Remaining (per docs/sai-parity/ specs)
- **W1 Stage 2** (terms + histogram/range slices landed): date_histogram (calendar units)/cardinality(HLL++)/percentiles(t-digest) facet functions; nested sub-facets; metrics over non-bucket columns in facets (sum/avg/min/max — numeric facets currently support count only; the Mode P GROUP BY metric machinery from W1-T6 is the building block); WHERE-filtered facets (index intersection); dedicated `SAI_FACET_REQ/RSP` verb pair (spec 2.2) replacing the synthetic-row transport; `NamedMemoryLimiter` byte accounting for variable-size partials; star-tree sketch (Stage 3).
- **W1**: digest-compare consistency for CL>ONE; Mode P for numeric (BKD) grouped columns; paging for pushdown; cost-model auto mode; metric aggregates in Mode P with non-token WHERE clauses.
- **W2 N3b remainder** (ordinal postings + trie intersection landed): KD-tree (numeric sub-field) ordinals — numeric range sub-predicates stay row-level; ordinal-aware memtable query path (memtable stays row-level by design, post-filter corrects); `IndexFeatureSet` per-view ordinal advertisement (per-segment fallback covers it); `[*]` query sugar; guardrails/virtual-table columns; `ALTER TYPE … RENAME` field guard for path-index targets (only `ALTER TABLE RENAME` is covered by the ambiguity check today).
- **W3**: slop/intervals, `match_phrase_prefix`, N-of-M `minimum_should_match`, relation-level index hints, memtable/flush positions (currently compaction/rebuild-only).
- Cross-cutting: in-JVM dtests for RFP/CL paths, `docs/sai-parity` sync as features land.

## Known caveats (all flagged in code/commits)
- New `RowFilter.Expression` kinds (`FIELD_PATH` 101, `NESTED` 102) and pattern operators (PHRASE/FUZZY/REGEXP/WILDCARD/MATCH_ANY), and the new `AggregationSpecification` kinds (`AGGREGATE_BY_INDEXED_COLUMN`, `FACETS`), are serialization-gated on `MessagingService.VERSION_DS_20`: the coordinator refuses upfront with a clear "cluster not fully upgraded" error when any peer negotiates an older version — mixed-version clusters reject these queries cleanly instead of failing opaquely.
- Mode R GROUP BY (indexed non-PK column): every matching row is materialized in memory on each replica (`TopKProcessor#filter`) and on the coordinator (`TopKProcessor#reorder`) — even with `LIMIT 1`, since the LIMIT counts groups at the coordinator fold. The only bound is the `sai_group_by_rows` guardrail (warn 100k / fail 1M rows by default, JMX-settable): a replica breach fails the query with `SAI_GROUP_BY_ROWS_EXCEEDED`, a coordinator breach with an invalid-request error, and the coordinator emits the client warning (replica-side warnings would need MessageParams/WarningContext plumbing, not added). Bounded top-k (ANN/BM25/ORDER BY … LIMIT) is exempt. The guardrail applies to every unlimited SAI aggregation plan — Mode R rows, and also the synthetic partial rows of Mode P pushdown and FACET queries (per-replica partials ≈ groups/buckets × ranges), which are exactly the same unbounded coordinator materialization.
- Mode P pushdown: literal (trie) grouped columns only; no WHERE besides token ranges (validated over the whole expression tree, parenthesized sub-trees included); single page; CL ONE/LOCAL_ONE/NODE_LOCAL; `SELECT *`/`SELECT JSON` and masked (dynamic-data-masking) grouped/metric columns rejected; metric columns must be regular with a queryable supporting index.
- Mode P `staleness:'exact'` vs writes racing the scan: the group scan uses the memtable emptiness captured by the staleness analysis (never a live re-check) and validates a per-memtable fingerprint (operation count, min local deletion time, index insertion/update/removal counters, min/max keys, index emptiness) after the merge; on any delta the pass's result is discarded and the scan retried with a freshly captured analysis (`exactValidationReruns` counter — see the retry semantics below). Residual window: memtables publish trie content just before their stats/counters (`TrieMemtable.MemtableShard#put` merges them in a finally right after `data.apply`), so a writer descheduled in that instruction-wide window for the whole scan duration could evade the validation; closing it would require a write-path sequence bump before and after the trie mutation. FACET scans apply the same seqlock post-validation per facet pass (review round 2, n7): a pass whose scanned memtables changed is discarded and the facet re-scanned with a fresh analysis, falling back to a guaranteed-exact divert-all pass after the retry budget — identical mechanism and bounds to the group pushdown scan above. The post-validation retry (review round 2, m32) re-analyzes freshly on each failed validation (up to 3 validated passes, plus the final unvalidated divert-all pass), so a racing write is seen by the retry's per-key verdicts and only the genuinely conflicted postings are diverted; only sustained racing on the scanned ranges reaches the final guaranteed-exact divert-all pass, which on tables larger than `max_conflict_rows` fails loudly with `MAX_CONFLICT_ROWS_EXCEEDED` (results are never wrong).
- Mode P metric aggregates: metric types limited to `COLUMN_VALUES`-eligible fixed-width numerics (`int`/`bigint`/`float`/`double`/`timestamp`-family; tinyint/smallint have no fixed value length and decimal/varint have lossy encodings, all excluded). Memtable postings are always resolved row-fed (memtables have no `COLUMN_VALUES`), bounded by `max_conflict_rows` (settable for any mode `'index'` staleness on GROUP BY pushdown; FACET accepts the option only with staleness `'exact'`). `assume_immutable` metric sums inherit the documented over-count caveat and use per-sstable (possibly stale) values. Float/double sum/avg mirror the native Kahan fold but the coordinator merges per-scan partial sums, so last-ULP differences vs a single native stream are possible for non-exactly-representable data, and `FloatAvgAggregate`'s overflow-to-BigDecimal fallback is not reproduced.
- Flush-produced segments carry no POSITIONS (compaction/rebuild adds them); phrase relies on post-filter fallback there.
- FACET slice 1: partials ride the Stage-1 synthetic-row transport instead of the spec's dedicated verb pair (transport already proven; verb deferred to a later slice). Root `count(*)` is computed from the first facet's index scan, so rows with a null value in that column are not counted (no index entry). WHERE limited to token ranges (whole-tree validation); terms bucket columns limited to non-analyzed text/ascii SAI-indexed columns (queryable — a mid-build index fails with a clear marker error); CL ONE/LOCAL_ONE/NODE_LOCAL; `SELECT *` and masked bucket columns rejected; facet result metadata replaces the selection's metadata for the prepared statement.
- FACET slice 2 (histogram/range): numeric bucket columns limited to int/bigint/timestamp/float/double (varint/decimal excluded: lossy index encodings); only `count(*)`/`count(col)` metrics; histogram `max_buckets` pre-validation is a conservative worst-case *span* check from min/max metadata (sparse data over a wide range is rejected even if its non-empty bucket count would fit); range bounds/intervals are numeric literals only (no timestamp literals — use epoch millis); bucket keys render as text lower bounds (`Double.toString` for float/double, epoch millis for timestamps).
- Tests on this branch were validated under JDK 22 (`ant testclasslist`); JDK 17 also has full test-JVM support in build.xml.

## Performance benchmark
- `PERF-1` (d9c5185eb8 + review-fix 363574b832): `tools/perf-parity` harness — single-node Cassandra
  (this branch) vs OpenSearch 3.6.0 (Docker), rate-limited mixed workloads (writes / point reads /
  branch search shapes), HdrHistogram latencies, human + JSON reports, built-in state reset.
- `PERF-2`: 10M-row benchmark executed across the text / aggregation / nested workloads —
  results, aggregation-failure post-mortem, and analysis in **[PERF-10M-REPORT.md](PERF-10M-REPORT.md)**.
- `PERF-FU0` (eb87e47c87): follow-ups document **[PERF-FOLLOWUPS.md](PERF-FOLLOWUPS.md)** (FU-1/FU-2
  in scope, FU-3/FU-4 future).
- `PERF-FU1` (c154308165, review: APPROVED iter 1): automaton-guided seek-skipping in the trie terms
  dictionary — `AutomatonSeeker` (Lucene 9.8 `AutomatonTermsEnum` port) + guided walk in
  `TermsReader.intersect`; memtable walk is AutomatonSeeker-driven too since the round-2 review fixes (subtrie re-derivation per skip; budget outcomes flush-independent). Also fixes a
  latent signed-byte comparison bug in `io/tries/ValueIterator.skipTo` (reachable via `ceiling()`)
  exposed by the new multi-byte tests. Expansion budget still bounds *visited* terms.
- `PERF-FU2` (dbfa1b471f, review: APPROVED iter 1): batched sequential COLUMN_VALUES scan for metric
  pushdown — `ColumnValuesReader.cursor()` (cached bitmap words, block-caching value view) driven in
  1024-rowId chunks from `GroupScanExecutor`; byte-identical results (fold order, Kahan, nulls,
  diversion untouched). JMH: 2.28× dense / 1.46× selective vs per-rowid fold. Benchmark re-run deferred.
- 10M validation of FU-1/FU-2 on b20e682e68 (history `tools/perf-parity/history/20260704-*`): FU-2
  confirmed (group-by-metrics p50 −13%, p99 −17.5%); FU-1 does not move leading-`%` patterns (linear
  automaton mode ≡ full scan) → FU-5/FU-6 specced in PERF-FOLLOWUPS.md (d1a4b47bca).
- `PERF-FU5` (a48f63be3c + fix 308fb54976, review: APPROVED iter 2): primitive-space metric fold —
  `GroupMetrics.Partial.addEncoded(long)` (exact primitive min/max matching the type comparator incl.
  IEEE edge cases, same Kahan/overflow algebra), per-batch segment-run hoisting in `GroupScanExecutor`;
  diversion/row-fed paths keep `addRaw`. JMH end-to-end fold: 4.16× dense / 2.83× selective.
- `PERF-FU6` (a4c9893158 + fixes d118379def, 2bcbe38005; review: APPROVED iter 3): ngram-sibling
  infix acceleration — `plan/NgramSiblingRewrite` turns infix LIKE/wildcard into an AND of sibling
  gram postings (candidate generation only; row post-filter unchanged). Eligibility fail-closed:
  non-analyzed primary, pure ngram tokenizer + whitelisted filters (lowercase/asciifolding),
  overflow-proof `max_term_size` headroom bound (4 × primaryCap × Σ grams); ineligible → FU-1
  automaton path. Anchored shapes keep the (prunable) automaton seek path too: fully literal LIKE,
  LIKE_MATCHES with a leading literal of MIN_AUTOMATON_PRUNING_PREFIX_CHARS (4) or more, and
  wildcard() without a leading wildcard are never rewritten. Fixed en route: JSONAnalyzerParser
  handing Lucene its only copy of analyzer args (drained maps broke config introspection).
  LIKE_SUFFIX + fuzzy/regexp stay on the automaton path.
- `PERF-FU6b` (68718b2c7a + fix c90f75b545, review: APPROVED iter 2): perf-parity text workload gains
  the ngram sibling on `sku` (OS mapping unchanged — disclosed asymmetry incl. load write/storage
  cost); `setupSchema` now waits for `system."IndexInfo"` build completion of every workload index
  before benchmarking (closes silent automaton-fallback measurement on pre-existing corpora).
