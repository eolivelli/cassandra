# W1 — SAI Aggregations (Stage 1: index-assisted CQL aggregations; Stage 2: facet/bucket engine)

## 0. Verified baseline (what exists today, with exact locations)

| Fact | Location |
|---|---|
| GROUP BY only on PK prefix; function (e.g. `floor`) only on last clustering column | `SelectStatement.Raw.getAggregationSpecFactory`, `src/java/org/apache/cassandra/cql3/statements/SelectStatement.java:1757-1819` (checks at 1790-1797) |
| 3 aggregation kinds, serialized to replicas inside `DataLimits.CQLGroupByLimits` | `src/java/org/apache/cassandra/db/aggregation/AggregationSpecification.java` (Kind enum line 66, Serializer line 229); `src/java/org/apache/cassandra/db/filter/DataLimits.java:829+` |
| Group detection is *boundary-based over sorted rows* (streaming) | `src/java/org/apache/cassandra/db/aggregation/GroupMaker.java` (`isNewGroup`, `PkPrefixGroupMaker`, `SelectorGroupMaker`) |
| GroupingState survives paging; internal paging forced for aggregates | `GroupingState.java`, `DataLimits.forGroupByInternalPaging` (line 234), `src/java/org/apache/cassandra/service/pager/AggregationQueryPager.java` |
| TopK (ANN/BM25) forbids aggregation | `SelectStatement.java:174` (`TOPK_AGGREGATION_ERROR`), enforced at line 549 |
| Aggregate fold is coordinator-side | `cql3/selection/ResultSetBuilder.java`, `SelectStatement.process(...)` line ~1239 (`aggregationSpec.newGroupMaker()`) |
| SAI trie term dictionary supports **full ordered term enumeration with postings** | `TermsReader.allTerms(boolean ascending)` at `src/java/org/apache/cassandra/index/sai/disk/v1/TermsReader.java:132-137`; `TermsIterator` interface (`postings()`, `getMinTerm/getMaxTerm`) at `disk/TermsIterator.java` |
| `PostingList.size()` gives per-term per-segment row counts for free | `src/java/org/apache/cassandra/index/sai/disk/PostingList.java:53` |
| Segment metadata already carries `numRows`, `minTerm`, `maxTerm`, `minKey`, `maxKey`, and (v6+) `TermsDistribution` histograms | `disk/v1/SegmentMetadata.java:79-101`, `disk/v6/TermsDistribution.java` |
| SAI versions AA→FA, `LATEST=FA` (V8OnDiskFormat); adding components requires a new version letter | `disk/format/Version.java:59-90`, `IndexComponentType.java` (last added: `DOC_LENGTHS` for BM25) |
| Synthetic-column precedent for shipping index-computed values replica→coordinator | `ColumnMetadata.syntheticScoreColumn` used at `SelectStatement.java:1565-1567` and `plan/TopKProcessor.java:113` |
| SAI already has a cost model + per-index selectivity estimation | `plan/Plan.java` (2560 lines), `plan/QueryController.java` (`estimateMatchingRowsCount`, lines 725, 1008) |
| Query-level options hook already exists (`SELECT ... WITH properties`) | `src/antlr/Parser.g:277` (`K_WITH properties[options]` → `SelectOptions`), precedent: `db/filter/ANNOptions.java` |
| Guardrail precedents | `db/guardrails/Guardrails.java:193` (`groupByEnabled`), `:584` (`saiSSTableIndexesPerQuery`); SAI memory limiter: `index/sai/utils/NamedMemoryLimiter` |
| HLL++ already a bundled dependency | `com.clearspring.analytics.stream.cardinality.HyperLogLogPlus` used in `io/sstable/metadata/MetadataCollector.java:149`; `lib/stream-2.5.2.jar` |
| Memtable literal index is an in-memory trie (term-ordered iteration feasible) | `index/sai/memory/TrieMemoryIndex.java`, `TrieMemtableIndex.java`, flush via `RowMapping` |
| Replica-side SAI entry point / result plumbing | `plan/StorageAttachedIndexSearcher.java` (implements `Index.Searcher`, `search()` at line 151, `ResultRetriever` line 259, `ScoreOrderedResultRetriever` line 576); count instrumentation transformations `CountFetchedTransformation`/`CountReturnedTransformation` |

Key structural insight: **SAI already contains every primitive needed for OpenSearch-style aggregation** — ordered
term enumeration (trie ≈ global ordinals), postings with counts, BKD tree for numeric ranges, per-segment
min/max/histogram metadata — *except* (a) a forward index (doc-values analog) for computing metrics over a
*different* column than the grouped one, and (b) any notion of multi-version row shadowing, which Lucene solves
with per-segment liveDocs and Cassandra does not have.

---

## Stage 1 — Index-assisted CQL aggregations

### 1.1 New CQL surface

**S1-a. GROUP BY on a SAI-indexed non-PK column**

```sql
SELECT category, count(*), min(price), max(price), sum(price), avg(price)
FROM products
WHERE vendor = 'acme'          -- optional, any SAI-supported restriction
GROUP BY category;             -- category: SAI literal (trie) index
```

**S1-b. Numeric/time bucketing on an indexed column** (histogram):

```sql
SELECT floor(price, 100) AS bucket, count(*) FROM products GROUP BY floor(price, 100);
SELECT floor(ts, 1h) AS hour, avg(latency) FROM events GROUP BY floor(ts, 1h);
```

Grammar impact is minimal: `groupByClause` (`Parser.g:481`) already accepts arbitrary `Selectable.Raw`; the
restriction to PK columns is pure validation in `getAggregationSpecFactory`. Changes:

1. `SelectStatement.Raw.getAggregationSpecFactory` (`SelectStatement.java:1757`): when a GROUP BY element is a
   non-PK column (or `floor(col, ...)` over a non-PK column), instead of failing at line 1797/1791, verify:
   - column has a SAI index whose type supports grouping (literal trie index, or numeric BKD for the `floor`
     form); check via `IndexRegistry`/`StorageAttachedIndexQueryPlan` the same way ORDER-BY-on-indexed-column is
     validated in `verifyOrderingIsAllowed` (line 1699-1721, which already has the `hasNonClusteredOrdering`
     escape);
   - exactly **one** grouping column in Stage 1 (multi-column GROUP BY composes in Stage 2);
   - selection aggregates are limited to `count/min/max/sum/avg` on (a) nothing (`count(*)`), (b) the grouped
     column, or (c) a *numeric* SAI-indexed column with the new column-values component (see 1.3) — otherwise fall
     back to row-fed mode (still allowed, just slower).
2. New kinds in `AggregationSpecification.Kind`: `AGGREGATE_BY_INDEXED_COLUMN` and
   `AGGREGATE_BY_INDEXED_COLUMN_WITH_SELECTOR` (for `floor`), each carrying the `ColumnMetadata` and optional
   bucket `Selector.Factory`. Extend `AggregationSpecification.Serializer` (line 229); the fork controls its own
   `MessagingService` version so add a gated serialization branch (mixed-mode: coordinator must not send new kinds
   to old-version replicas).
3. New `GroupMaker` subclasses in `GroupMaker.java`:
   - `IndexedColumnGroupMaker` — boundary-based like `PkPrefixGroupMaker` but compares the *value of the grouped
     column* (rows must arrive in group-key order — the index-driven path guarantees this, see 1.2);
   - `HashGroupMaker` is deliberately **not** introduced; we keep Cassandra's streaming boundary model by making
     the index deliver rows/partials in term order. This preserves the paging model (1.6).
4. Query-level control via existing `SELECT ... WITH` (`SelectOptions`), mirroring `ANNOptions`:

```sql
... GROUP BY category WITH aggregation_options = {'mode':'index'|'rows'|'auto', 'staleness':'exact'|'assume_immutable'};
```

Default `mode:'auto'` (planner decides), `staleness:'exact'`.

### 1.2 Where grouping executes — execution model

Two execution modes behind one syntax; the SAI cost model chooses (`Plan.java` gets new node types so the decision
is costed, not hard-coded):

**Mode R (row-fed, correctness baseline — built first).** The replica executes today's SAI search but *ordered by
the grouped column's terms* instead of PK order. This reuses the existing term-ordered machinery built for ORDER BY
on indexed columns (`plan/Orderer.java`, `ScoreOrderedResultRetriever` at `StorageAttachedIndexSearcher.java:576`,
`PrimaryKeyWithByteComparable`, `utils/SegmentOrdering`), *without* the TopK limit: a new
`GroupOrderedResultRetriever` streams whole-term batches (term → merged postings across segments → materialize +
post-filter rows → emit rows). Because every replica emits rows sorted by (groupTerm, PK), coordinator-side merge
remains a sorted merge, and the existing coordinator fold (`ResultSetBuilder` + new `IndexedColumnGroupMaker`)
works unchanged, *including reconciliation and read repair* — rows are still real rows. This mode is exact at any
CL and with any update/delete workload. It is "index-assisted" (index provides grouping order and pre-filtering)
but not "pushdown".
- Replica-side row order is no longer PK order, which the reconciliation stack tolerates already for TopK; unlike
  TopK we need the group-ordered analog of `processPartitions`. The cleanest route: mark these commands
  `isTopK()==false` but add a parallel `ReadCommand.isGroupOrdered()` flag consulted by `DataResolver`/short-read
  protection; SRP per group-term batch = re-query with a `GroupingState`-style resume key (last (term, PK)).
- Sub-case: rows are wide — materialization cost dominated by fetch; this is exactly what Mode P removes.

**Mode P (partial-aggregate pushdown).** Replica computes `(groupKey, partialAggregate)` pairs directly from index
structures + (only when needed) targeted row reads:

- New class `index/sai/aggregation/GroupScanExecutor` invoked from `StorageAttachedIndexSearcher.search()` when the
  command carries an `AGGREGATE_BY_INDEXED_COLUMN` spec and the plan selected pushdown.
- Per SSTable segment: `TermsReader.allTerms(true)` (literal) or a BKD bucket traversal (numeric `floor`) produces
  `(term, PostingList)` streams; a k-way merge across segments + memtable (see 1.6) aligned on `ByteComparable`
  term order produces per-term merged posting sets.
- Partial aggregate per group = `{count, min, max, sum, sumsq(optional), seenNull}` per requested metric column,
  computed as described in 1.3 and corrected per 1.4.
- **Transport**: partials are encoded as synthetic rows — one row per group, clustered by the group key, with
  synthetic columns (`ColumnMetadata.syntheticColumn` — generalize the existing `syntheticScoreColumn` mechanism
  from `SelectStatement.java:1565`) for each partial metric (`count` is a long even for `avg`; `avg` ships as
  `(sum,count)`). They flow through the existing `ReadResponse`/range-scan plumbing with **no new verb**. A new
  coordinator-side `GroupAggregateReducer` (in `cql3/selection` or `service/reads`) merges partials from multiple
  ranges/replicas by group key (min of mins, sum of sums, etc.) before `ResultSetBuilder` renders the final values.
  Aggregation of partials is **not** row reconciliation — see 1.5 for the consistency regime.

Planner: add `Plan.GroupAggregate` node in `Plan.java` with cost = Σ per-segment (terms visited × postings advance
cost) vs Mode R cost = rows materialized × row fetch cost — inputs already available (`SegmentMetadata.numRows`,
`TermsDistribution`).

### 1.3 Aggregate pushdown from index structures

| Aggregate | Source | Cost |
|---|---|---|
| `count(*)` per group | Σ over segments of `PostingList.size()` for the term (trie) or BKD leaf/inner-node cardinality for fully-covered nodes (filter-rewrite trick from OpenSearch `bucket/filterrewrite/`) — minus staleness correction (1.4) | O(#terms) when clean |
| `min/max(groupedCol)` | the term itself | free |
| `min/max(otherIndexedNumericCol)` global (no GROUP BY) | `SegmentMetadata.minTerm/maxTerm` per segment, but only valid if segment has no shadowed rows for that column — else BKD sweep from the edge with liveness check on first hits | near-free when clean |
| `sum/avg(col)` per group | requires per-row value of `col` for every posting → **new forward-index component** (below) | O(#matching rows) sequential columnar reads — no row materialization |
| `count(col)` (non-null) | forward index null bitmap, or postings size of `col`'s own index intersected per group | cheap |

**New on-disk component: columnar per-row values (doc-values analog).**
- `IndexComponentType.COLUMN_VALUES("ColumnValues")` (+ optionally `COLUMN_VALUES_META`): a rowId→value store per
  indexed column, written at index build in `disk/v1/SSTableIndexWriter`/`SegmentBuilder` next to
  KD_TREE/TERMS_DATA. Numeric: fixed-width block-packed longs (reuse `disk/v1/bitpack` —
  `NumericValuesWriter`/`LongArray` already exist for exactly this pattern, used by TOKEN_VALUES); literal: not
  needed in Stage 1.
- New reader `disk/v1/ColumnValuesReader` (mirrors `DocLengthsReader`, the BM25 precedent).
- **Version bump: `Version.GA` backed by new `V9OnDiskFormat`** (follow the EC/V7 BM25 precedent exactly: new
  version constant in `Version.java:80`, `ALL` list, `V9OnDiskFormat` extending `V8OnDiskFormat` overriding
  `perIndexComponentTypes()`); define `Version.AGGREGATION_EARLIEST = GA`. Pushdown of `sum/avg` requires all
  query-relevant segments ≥ GA; otherwise planner degrades that metric to Mode R (per-segment mixed-mode
  degradation, same as BM25 does for pre-EC segments).
- Note: `avg` decomposes as `(sum, count)`; expose partial as both.

### 1.4 THE hard problem: over-counting under multi-version rows and tombstones

Why postings over-count: SAI postings are per-sstable-segment and immutable. If PK `k` was written with
`category='a'` (sstable 1), then updated to `category='b'` (sstable 2), the term `'a'` still lists `k` in
segment 1. Deletes (row/range/partition tombstones, TTL) never touch postings. SAI's normal query path is only
correct because every candidate row is **materialized and post-filtered** (`FilterTree`,
`FilteringPartitionIterator` at `StorageAttachedIndexSearcher.java:902`). Pure index-side counting removes that
safety net. There is no per-segment liveDocs in Cassandra.

**Layered correction strategy (implement all three; planner picks per token-range per segment-set):**

**(1) Prove-clean fast path (zero row reads).** A `StalenessDetector` (new,
`index/sai/aggregation/StalenessDetector.java`) computes, for the query's `QueryView` (sstable index set +
memtables), whether pushdown-without-verification is provably exact:
- Single segment source for a token range and no memtable data and no tombstones ⇒ clean.
- Multiple sources: clean iff their **primary-key ranges do not overlap** (`SegmentMetadata.minKey/maxKey`, sstable
  first/last keys — typical for LCS levels and time-series TWCS) AND no source contains tombstones affecting the
  table (sstable `StatsMetadata`; memtable: per-memtable-index insert-vs-update-vs-delete counters — add
  write-path counters to `TrieMemtableIndex.index()`, which can distinguish these because updates pass the old
  value for index maintenance).
- Result is per-(token-range, group scan), not global — a mostly-clean LCS table gets pushdown for most ranges.

**(2) Exact mode with conflict-set verification (default, `staleness:'exact'`).** For ranges not provably clean:
- Build per-term merged postings as PK streams (existing machinery: `PrimaryKeyMap` rowId→PK,
  `KeyRangeTermIterator`, `KeyRangeUnionIterator`).
- A PK is **conflicted** if it (a) appears in ≥2 sources for *any* term of the grouped column, or (b) falls inside
  any source's key range whose bloom filter says "maybe contains" while that source is *newer* than the source that
  produced the posting (newness by sstable `maxTimestamp` / memtable), or (c) is covered by a possible tombstone
  (treat any source with tombstones as conflicting for its whole key span; refine later with
  `minLocalDeletionTime` ranges).
- Non-conflicted postings are aggregated straight from the index/forward-values. Conflicted PKs go through
  **targeted row materialization** (single-partition reads via the existing `ResultRetriever.queryStorageAndFilter`
  path) and are aggregated from the reconciled row (correct term, correct liveness). Dedup alone is *insufficient*
  (an update `'a'→'b'` leaves a stale posting under `'a'` in an older segment that no dedup within `'a'` can
  detect — only newness + row check can).
- Worst case (uniform overwrites everywhere) degenerates to Mode R cost; planner should predict this via overlap
  estimation and choose Mode R upfront.

**(3) Assert-immutable mode (`staleness:'assume_immutable'`, plus index option `WITH OPTIONS =
{'immutable': true}`).** User asserts append-only, no updates/deletes/TTL on indexed data. Pushdown skips
verification entirely; cheap runtime tripwires still apply (tombstone metadata seen ⇒ warn via guardrail / client
warning, optionally fail). Right default for time-series/log workloads. Document clearly that violating the
assertion yields over-counts.

*(Deferred: sampling validation — materialize a random sample of postings per range, measure stale fraction,
auto-fallback above a threshold. Longer-term structural fix, Stage 3 candidate: per-segment shadowed-rowIds journal
written by compaction/flush — a liveDocs analog.)*

### 1.5 Consistency: partial aggregates vs replica reconciliation

Baseline: today `count(*)` is computed at the coordinator over **reconciled** rows. Partial-aggregate responses
cannot be row-reconciled. Proposal, in shipping order:

1. **CL gate (ship first):** Mode P allowed only when each token range is served by exactly one replica — CL
   `ONE`/`LOCAL_ONE` (and node-local reads). Coordinator merges per-range partials with `GroupAggregateReducer`
   (ranges are disjoint, so merging is pure aggregation-algebra, always sound). At higher CLs the statement
   silently uses Mode R (exact at any CL) unless `mode:'index'` is forced — then reject with
   `AGGREGATION_PUSHDOWN_CL_ERROR` (mirror the `TOPK_AGGREGATION_ERROR` style).
2. **Digest-style two-phase for CL > ONE (second iteration):** send the group-scan command to CL replicas per
   range; partial payloads are canonical (sorted group keys, deterministic encodings) — coordinator compares them
   byte-for-byte. All-equal ⇒ accept. Mismatch ⇒ fall back to Mode R for that range only. No read repair is
   attempted from aggregates.
3. Semantics documentation: like today's GROUP BY paging, results are not a point-in-time snapshot across
   pages/ranges.

Short-read protection: does not apply to Mode P responses (each range's partials are complete by construction);
group-limit (`DataLimits.groupByLimits`) is enforced at the coordinator reducer. Mode R needs SRP-with-resume as
noted in 1.2.

### 1.6 Memtable story

- Literal: `TrieMemoryIndex` is a sorted in-memory trie — add `MemtableIndex.termsIterator(ascending)` returning
  term→PrimaryKeys in `ByteComparable` order, merged into the same k-way term merge as sstable segments. Stage 1
  choice: **memtable contribution is always computed row-fed** (iterate its PKs per term, read from memtable,
  aggregate) — it's in-memory and small, and it removes the memtable from the staleness analysis *as a stale
  source* (it can still shadow sstable postings; the `StalenessDetector` treats it as a conflicting newer source).
- Numeric memtable index: same, via the in-memory structure's range iteration.

### 1.7 Paging

Groups are emitted in term (group-key) order in both modes ⇒ paging state = last fully-emitted group key +
intra-group `GroupingState` for Mode R. Extend `GroupingState` (it already serializes a clustering + partition key;
add an optional group-key `ByteBuffer`) and `AggregationQueryPager` to resume Mode P scans with a `termLowerBound`
(trie and BKD both support seek). Guardrail caps group count per page regardless.

### 1.8 Guardrails & observability

In `GuardrailsConfig`/`Guardrails.java`:
- `sai_aggregation_pushdown_enabled` (EnableFlag, default on),
- `sai_group_by_groups_warn/fail_threshold` (MaxThreshold, e.g. 5 000 / 50 000) — the `max_buckets` analog,
  enforced in the replica group scan *and* the coordinator reducer,
- `sai_aggregation_conflict_rows_warn/fail_threshold` (bounds targeted row reads in exact mode).
Metrics: extend `index/sai/metrics` (`TableQueryMetrics`) — groups emitted, postings aggregated, conflicted PKs
materialized, pushdown/fallback counts. Wire into `QueryContext` like `CountFetchedTransformation` does.

### 1.9 Stage 1 file inventory

Modify:
- `src/java/org/apache/cassandra/cql3/statements/SelectStatement.java` (validation ~1757-1819, reducer wiring, `SelectOptions` aggregation options)
- `src/java/org/apache/cassandra/db/aggregation/AggregationSpecification.java`, `GroupMaker.java`, `GroupingState.java`
- `src/java/org/apache/cassandra/db/filter/DataLimits.java` (group-by limits with new kinds)
- `src/java/org/apache/cassandra/index/sai/plan/StorageAttachedIndexSearcher.java`, `QueryController.java`, `Plan.java`, `StorageAttachedIndexQueryPlan.java`
- `src/java/org/apache/cassandra/index/sai/disk/format/IndexComponentType.java`, `Version.java` (+ new `disk/v9/V9OnDiskFormat.java`)
- `src/java/org/apache/cassandra/index/sai/disk/v1/SSTableIndexWriter.java`, `SegmentBuilder.java`, `MemtableIndexWriter.java` (write COLUMN_VALUES)
- `src/java/org/apache/cassandra/index/sai/memory/TrieMemtableIndex.java`, `MemtableIndex.java` (terms iteration + update/delete counters)
- `src/java/org/apache/cassandra/service/pager/AggregationQueryPager.java`
- `src/java/org/apache/cassandra/db/guardrails/Guardrails.java`, `GuardrailsConfig.java`
- `src/antlr/Parser.g` (only if `aggregation_options` needs lexer keys; likely reuses `properties`)

Create (`src/java/org/apache/cassandra/index/sai/aggregation/`):
- `GroupScanExecutor.java`, `TermMergeIterator.java` (k-way segment/memtable term merge), `PartialAggregate.java`
  (+ serializers), `StalenessDetector.java`, `ConflictSetResolver.java`, `AggregationPushdownPlan.java`
- `src/java/org/apache/cassandra/index/sai/disk/v1/ColumnValuesWriter.java` / `ColumnValuesReader.java`
- Coordinator: `src/java/org/apache/cassandra/cql3/selection/GroupAggregateReducer.java`

---

## Stage 2 — Facet/bucket + metric aggregation engine

### 2.1 CQL syntax

```sql
SELECT count(*) FROM products WHERE color = 'red'
  FACET brands   AS terms(brand, 10)                AGGREGATE (count(*), sum(price) AS revenue, avg(rating))
  FACET price_h  AS histogram(price, 100.0)         AGGREGATE (count(*))
  FACET daily    AS date_histogram(ts, '1d')        AGGREGATE (percentiles(latency, 0.5, 0.99), cardinality(user_id))
  FACET tiers    AS range(price, [0,10), [10,100), [100,])  AGGREGATE (count(*))
  WITH aggregation_options = {'mode':'auto'};
```

- Nesting (one level in first cut): `FACET brand_daily AS terms(brand, 5) / date_histogram(ts, '1d') AGGREGATE
  (count(*))` — `/` composes buckets, producing one row per (parent bucket, child bucket).
- **Result encoding:** a facet-bearing statement returns **only** the facet rows, one block per facet, with a
  `facet` discriminator column (single result set, JSON-friendly). The un-faceted selection is allowed only as
  plain aggregates (they become the implicit "root" facet row). Drivers unmodified.
- Grammar: new `K_FACET`, `K_AGGREGATE` tokens in `Lexer.g`; `facetClause` in `Parser.g` producing a
  `FacetSpec.Raw` tree stored on `SelectStatement.Parameters`; prepared into `FacetSpec` (new,
  `cql3/facets/FacetSpec.java`) validated against SAI indexes (every bucket source and metric column must be
  SAI-indexed, metrics need COLUMN_VALUES ≥ GA).

### 2.2 Engine architecture (`org.apache.cassandra.index.sai.aggregation`, extended)

Mirror OpenSearch's three-layer split (`Aggregator` / `InternalAggregation` / `ReduceContext`):

- `ValuesSource` — per-segment value access abstraction: `PostingsValuesSource` (term+postings, trie),
  `PointsValuesSource` (BKD traversal), `ColumnValuesSource` (forward index from Stage 1), `RowValuesSource`
  (materialized-row fallback — the correctness escape hatch reused from Stage 1 conflict resolution).
- `SegmentAggregator` (abstract; ≈ `AggregatorBase`): lifecycle `prepare(segment) → collect(...) → PartialResult
  buildPartial()`; sub-aggregator tree like `AggregatorFactories`.
- `PartialResult` hierarchy (≈ `InternalAggregation`): `PartialTerms`, `PartialHistogram`, `PartialRange`,
  `PartialStats`, `PartialCardinality` (HLL++ bytes — reuse clearspring `HyperLogLogPlus`, already in
  `lib/stream-2.5.2.jar`, mergeable), `PartialPercentiles` (t-digest — add `com.tdunning:t-digest` dependency,
  small, ASL2). Each has `merge(other)`, `serialize/deserialize`, `estimatedMemory()`.
- `ReduceContext` analog: `AggregationReducer` with `partialReduce` (replica: across segments+memtable) and
  `finalReduce` (coordinator: across ranges/replicas; resolves top-N terms with per-replica error bounds like
  OpenSearch `doc_count_error_upper_bound` — replica returns top `shard_size = N * 1.5 + 10` buckets).
- Staleness handling: identical machinery as Stage 1 (`StalenessDetector`/`ConflictSetResolver`) sits *under*
  `ValuesSource` — conflicted PKs route to `RowValuesSource`, so all Stage 2 aggregators inherit exactness for
  free.

**Distribution:** dedicated payload rather than synthetic rows: `FacetReadCommand` wrapping a
`PartitionRangeReadCommand` + serialized `FacetSpec`, new verb pair `SAI_FACET_REQ/RSP` (`net/Verb.java`),
response = serialized `PartialResult` tree. Coordinator: `service/reads/FacetQueryCoordinator` fans out per range
(same replica-plan code path as range reads), applies the CL regime from Stage 1.5.

### 2.3 Aggregation implementation order

1. Metrics on root (no buckets): `count/min/max/sum/avg` — reuses Stage 1 partials end-to-end (validates verb +
   reducer). *(Partially landed with slice 1: root `count(*)` and `min`/`max` of terms-faceted columns come from
   the implicit root facet row; root `sum`/`avg` not landed.)*
2. `terms(col, N)` — trie term enumeration + top-N heap per replica (our trie terms *are* the global ordinals
   within a segment; k-way merge handles cross-segment). *(Landed, slice 1: `FACET name AS terms(col, N)
   AGGREGATE (count/min/max)`, shard_size over-fetch, coordinator top-N reduce with the doc_count_error_upper_bound
   analog — see STATUS.md.)*
3. `histogram(col, interval)` / `date_histogram(col, unit)` — BKD traversal with OpenSearch filter-rewrite
   optimization (`bucket/filterrewrite/`): tree nodes fully inside a bucket contribute cardinality without visiting
   postings; only edge leaves iterate.
   *(Landed, slice 2: `histogram(col, interval)` over int/bigint/timestamp — integer interval — and float/double —
   decimal interval; buckets `floor(v/interval)*interval` (true floor for negatives), empty buckets omitted,
   ascending-key order, keys rendered as the text lower bound (timestamps as epoch millis). `date_histogram`
   calendar units deferred. Filter rewrite implemented as `BKDReader.countBuckets`: single in-order traversal,
   fully-contained cells contribute leaf-header point counts without reading values or postings. Histogram bucket
   budget pre-validated replica-side from segment/memtable min/max metadata — a conservative worst-case span
   check — and enforced while scanning.)*
4. `range(col, ...)` — same BKD machinery, arbitrary bounds.
   *(Landed, slice 2, with the flat-bounds syntax fitting the slice-1 facet grammar — `range(col, b0, b1, ..., bn)`
   instead of the bracketed-interval sketch above: n+1 half-open buckets `[b0,b1) ... [bn,+inf)` including an
   unbounded last bucket keyed by its lower bound; bounds strictly increasing, at least two; values below `b0`
   fall in no bucket; empty buckets omitted, unlike OpenSearch's zero-count range buckets.)*
5. `cardinality(col)` — exact via merged term walk when segments ≤ threshold, HLL over terms for large.
6. `percentiles(col, q...)` — t-digest fed from `ColumnValuesSource`.
7. Nested sub-facets (one level), then N levels.
8. Pipeline aggs (bucket_script etc.): out of scope; Stage 3.

### 2.4 Memory safety

- `sai_facet_buckets_warn/fail_threshold` guardrail (default fail 65 536 — matches OpenSearch
  `search.max_buckets`), enforced by a `BucketBudget` threaded through `SegmentAggregator.collect`
  (≈ `MultiBucketConsumerService`) on the replica and again in `finalReduce`.
- Byte accounting via existing `NamedMemoryLimiter` with a new "aggregation" limiter;
  `PartialResult.estimatedMemory()` charged on build, released on response flush. Reject with a documented
  exception type (mirror `QueryMaterializesTooManyPrimaryKeysException`).

### 2.5 Star-tree pre-aggregation (feasibility sketch only — Stage 3)

Feasible: SAI already builds heavyweight per-segment structures at flush/compaction (vector `CompactionGraph` in
`disk/vector/`). A star-tree analog = at `SSTableIndexWriter` time, for a declared dimension set `(d1..dk)` +
metrics, write a sorted trie over concatenated dim tuples with pre-summed metric columns (new components
`STAR_TREE` + `STAR_TREE_META`, next version letter). Query rewriting: `FacetSpec` whose buckets are a prefix of
the dimension order and whose metrics ⊆ pre-aggregated set reads the cube instead of postings. Correctness inherits
the same staleness model — pre-aggregates are valid only for non-conflicted PKs, so `ConflictSetResolver` computes
a *delta* from conflicted rows and the reducer adjusts. Best for TWCS/append-only. Do not build before Stage 2
stabilizes the partial/reduce contracts.

---

## Testing strategy

- **Unit (segment level)** — `test/unit/org/apache/cassandra/index/sai/aggregation/`: term-merge iterator across
  synthetic segments; `ColumnValuesWriter/Reader` round-trip; `StalenessDetector` truth tables
  (overlap/tombstone/memtable matrices); each `SegmentAggregator` vs brute force; `PartialResult` serialization +
  merge associativity/commutativity property tests.
- **CQL correctness (single node)** — `test/unit/org/apache/cassandra/index/sai/cql/GroupByIndexedColumnTest.java`,
  `AggregationPushdownCorrectnessTest.java`: randomized workloads (inserts + overwrites + deletes + TTL + flushes +
  compactions interleaved), assert `mode:'index'` ≡ `mode:'rows'` ≡ `ALLOW FILTERING` ground truth. This fuzz test
  is the primary defense for 1.4.
- **Version/mixed-format** — pre-GA segments + GA segments in one query ⇒ correct degradation.
- **Distributed** — `test/distributed/org/apache/cassandra/distributed/test/sai/AggregationDistributedTest.java`
  (model on `BM25DistributedTest`, `ANNOptionsDistributedTest`): CL gating, digest-compare fallback under
  concurrent writes, paging across groups, guardrail enforcement, mixed-version rejection.
- **Perf** — `test/microbench`: group scan vs row-fed on 10M-row segments; conflict-ratio sweep 0→100%.

## Task decomposition (git-worktree parallelizable)

| ID | Task | Depends on |
|---|---|---|
| T1 | CQL: grammar/validation, new `AggregationSpecification` kinds + serializers, `SelectOptions` aggregation options, new GroupMakers | — |
| T2 | Mode R: `GroupOrderedResultRetriever` (term-ordered full scan via Orderer machinery), coordinator boundary fold, SRP/paging resume | T1 |
| T3 | `COLUMN_VALUES` component: writer/reader, `Version.GA`/`V9OnDiskFormat`, memtable flush path | — (independent) |
| T4 | `GroupScanExecutor` + `TermMergeIterator` + `PartialAggregate` + synthetic-row transport + `GroupAggregateReducer` (count/min/max only, assume-clean) | T1 |
| T5 | `StalenessDetector` + `ConflictSetResolver` (exact mode), memtable update/delete counters | T4 |
| T6 | sum/avg pushdown via `ColumnValuesReader` | T3, T4 |
| T7 | Consistency: CL gating, then digest-compare fallback | T4 |
| T8 | Guardrails + metrics + `Plan.java` cost node | T4 (stub-able earlier) |
| T9 | Paging for Mode P (`GroupingState` extension, `AggregationQueryPager`) | T4 |
| T10 | Stage 2 syntax (`FACET`), `FacetSpec` model + validation | T1 |
| T11 | Aggregator framework (`ValuesSource`/`SegmentAggregator`/`PartialResult`/reducers) | T4, T5 |
| T12 | `SAI_FACET_REQ/RSP` verb + `FacetQueryCoordinator` | T10, T11 |
| T13 | Bucket aggs: terms, histogram/date_histogram/range (filter-rewrite) | T11 |
| T14 | cardinality (HLL++) + percentiles (t-digest dep) | T11 |
| T15 | Fuzz/distributed test harnesses | T2 (then continuous) |

Critical path: T1 → T4 → T5 → T11 → T13. T2, T3, T8, T10 run fully in parallel with it.
