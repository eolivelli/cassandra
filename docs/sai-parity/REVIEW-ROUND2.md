# Post-rebase review round 2 — findings ledger (2026-08-20)

Per-commit review of the full `opensearch-catchup` branch (77 commits) after rebase onto
`main-5.0` @ `783791f984`. Dimensions: concurrency, consistency, backward compatibility,
performance, memory allocations/copies, locking. Every finding below must end in state
**FIXED**, **ACCEPTED** (explicit sign-off), or **FOLLOW-UP** (tracked, deliberate deferral).

## Critical

| # | Where | Finding | State |
|---|-------|---------|-------|
| C1 | W3-T1; `IndexContext.supportsRangeAndPrefixQueries`, `Expression#add` | Literal RANGE on a `DESC` (reversed) clustering column returns wrong rows: bounds are swapped for `isReversedType()` but the literal trie stores raw un-reversed bytes. Reproduced end-to-end. Fix: exclude reversed validators from `supportsRangeAndPrefixQueries` (restores ALLOW FILTERING path); add DESC-clustering test. | FIXED (`review-fix(round2 C1)`) |

## Major

| # | Where | Finding | State |
|---|-------|---------|-------|
| M1 | W2-T1/T2; `RowFilter` kinds `FIELD_PATH(5)`/`NESTED(6)` | Serialized to replicas with no messaging-version gate → rolling-upgrade reads fail opaquely; also squat on upstream ordinal range (fork convention is 100+). Fix: renumber to 101/102 + version-gate serialize with clean error (pattern of the `VERSION_DS_10` disjunction guard). Also covers unversioned FUZZY/REGEXP/WILDCARD/MATCH_ANY operator ids and `AggregationSpecification` kinds (documented POC caveat — gate serialize with clean error). | FIXED — kinds renumbered to 101/102; serialize/serializedSize gated on VERSION_DS_20 for FIELD_PATH/NESTED, PHRASE/FUZZY/REGEXP/WILDCARD/MATCH_ANY operators, and the AGGREGATE_BY_INDEXED_COLUMN/FACETS kinds; also fixed a rebase fallout where FieldPathExpression/NestedExpression overrode the removed toCQLString(boolean), leaving toString() empty (`review-fix(round2 M1)`) |
| M2 | W2-T1/T2 + f924c15dce; `AlterTableStatement.RenameColumns` | `ALTER TABLE … RENAME` can create a column whose name collides with a stored field-path index target → index silently rebinds on restart (wrong results). Fix: hoist `validateIndexTargetsUnambiguous` into `RenameColumns.apply` + RENAME test. | FIXED (`review-fix(round2 M2)`) |
| M3 | W1-T1/T2 Mode R; `SinglePartitionReadQuery.Group.executeInternal` | Internal-path partition-restricted Mode R GROUP BY skips `postReconciliationProcessing` → rows folded in PK order → split groups / wrong counts. Fix: mirror `StorageProxy.readRegular`; guard `executeWithReadQuery`; add `WHERE pk = ?` Mode R test. | FIXED (`review-fix(round2 M3)`) |
| M4 | W1-T4 Mode P + FACET; `SelectStatement` WHERE gates | "Token-restrictions-only" validation walks only root-level `relations()`; parenthesized sub-trees bypass it → restrictions silently ignored (wrong results) or opaque replica error. One deep-walk helper for both gates + tests. Root cause was `ContainerElement.exists` testing only direct children — fixed to recurse, which also hardens `containsCustomExpressions`/`isCompound` at depth ≥ 2. | FIXED (`review-fix(round2 M4-M6)`) |
| M5 | W1-T4; pushdown render path | Dynamic data masking bypassed: pushdown renders raw grouped-column values for users without UNMASK. Fix: reject mode `'index'` on masked grouped columns. | FIXED — masked grouped, metric and facet bucket columns all rejected (`review-fix(round2 M4-M6)`) |
| M6 | W1-T4; `prepareAggregationPushdown` | `SELECT *` accepted with zero outputs → `IndexOutOfBoundsException` at encode. Fix: reject empty selectables. | FIXED (`review-fix(round2 M4-M6)`) |
| M7 | W1-T5; `TrieMemtableStage1` | Never tracks `minLocalDeletionTime` → exact staleness blind to memtable tombstones/TTL under `trie_stage1` (over-counts). Fix: override folding shard stats (like `TrieMemtable`) + treat untracked impls conservatively in `StalenessDetector` + `trie_stage1` test. | FIXED (`review-fix(round2 M7)`) |
| M8 | W1-T5; `StalenessDetector.Source` (memtable) | No per-key containment for memtables → any live memtable diverts every overlapping sstable posting → guardrail overflow; mode `'index'` fails out-of-the-box on large table + non-empty memtable. Fix: per-key `memtable.getPartition(key) != null` check (seqlock post-validation covers the race). | FIXED (`review-fix(round2 M8)`) |
| M9 | W3-T7; `PositionsWriter` | Per-segment term index (two `LongArrayList`s) not charged to `NamedMemoryLimiter` → unaccounted heap on high-cardinality segments. Fix: charge deltas like `ColumnValuesWriter`. | FIXED (`review-fix(round2 M9)`) |
| M10 | W3-T7; `ByteLimitedMaterializer.materializeTokens` | Delegation to the positions variant adds per-token `Integer` boxing + per-row garbage to every literal index compaction (positions discarded). Fix: allocation-free non-positions path. | FIXED — plus primitive int[] growth in the positions variant (`review-fix(round2 M10)`) |
| M11 | W3-T2/T3; `max_term_size` enforcement | Memtable enforces per-token, sstable path per-raw-value + cumulative → same query changes answers after compaction. Fix: per-token on sstable path for analyzed indexes; keep large cumulative guard; `compact()` test. | FIXED (`review-fix(round2 M11)`) |
| M12 | W2-T7/T8; `StorageAttachedIndexQueryPlan.selectedIndexes` + `Operation.NestedNode` | Nested sub-predicate indexes not registered in the plan → queryability gate bypassed; building index silently drops rows. Fix: register every serving index + skip non-queryable contexts in `NestedNode.analyze`. | FIXED (`review-fix(round2 M12)`) |
| M13 | W2-T3/T4; `IndexContext.supports` | Vector rules gated on `column.type` not `validator` → vector field-path index accepted, EQ query accepted w/o ALLOW FILTERING, then replica-side crash. Fix: gate on validator + reject vector terminal types at DDL. | FIXED — note: CREATE INDEX already rejected vector terminals (reviewer premise partly wrong); supports() now gates on the validator and validateOptions gained a belt-and-braces rejection (`review-fix(round2 M13)`) |
| M14 | W3-T5; `Parser.g` pseudo-function predicate | Captures every unqualified `identifier(` after `:` → breaks `v : blobastext(...)`/UDFs; UDF named `any`/`all` silently changes meaning. USER DECISION: fix — restrict predicate to registered pseudo-function names. | FIXED — gated semantic predicate over the raw lookahead tokens; unknown/unregistered `identifier(` keeps function-call-term meaning; registered names still take pseudo-function meaning unqualified (call such UDFs qualified/quoted) (`review-fix(round2 M14)`) |
| M15 | FACET-1 + 474bb1c1da; `FacetScanExecutor` | Facet index resolution predicates omit `isIndexQueryable` → mid-build index silently undercounts. Fix: add to predicates (like metric join) + mid-build test. | FIXED — resolution failures also ship as marker rows instead of opaque replica throws (`review-fix(round2 M15)`) |
| M16 | MIGRATION-1; parity suites | No Docker-availability guard → suites error (not skip) in Dockerless `ant test`. Fix: `Assume` on `DockerClientFactory.isDockerAvailable()`. | FIXED (`review-fix(round2 M16)`) |
| M17 | review-fix(PERF-1); harness timeout parity | Server-side `cassandra.yaml` timeouts (2s/5s/10s) censor Cassandra's latency tail as errors while OpenSearch records successes → biased comparison. Fix: patch read/range/write/aggregation timeouts to the 60s client budget in `generateConf` + README disclosure. | FIXED (`review-fix(round2 M17)`) |
| M18 | PERF-FU6; `NgramSiblingRewrite` | `LIKE_MATCHES` (never `%`-leading) always rewritten to gram intersection → selective-prefix/exact LIKE regress vs FU-1 seek-skipping; comment factually wrong. Fix: gate like WILDCARD (leading-literal pruning check) + test. | FIXED — fully literal patterns never rewritten; leading literal >= 4 chars keeps the automaton path (heuristic, cost model as follow-up) (`review-fix(round2 M18)`) |

## Minor

| # | Where | Finding | State |
|---|-------|---------|-------|
| m1 | W0; `V9OnDiskFormat.java` | DataStax header on new file (explicitly forbidden). Part of header sweep (m2). | FIXED (`review-fix(round2 m1-m2)`) |
| m2 | branch-wide | New files carry ASF headers; project rule = IBM header. USER DECISION: sweep all new-branch files to IBM. Exception under review: `AutomatonSeeker.java` is a near-verbatim Lucene port — ASF header may be legally required there (flagged to user). | FIXED — 99 files swept to IBM; `AutomatonSeeker.java` deliberately keeps the ASF header as a Lucene derivative (correct attribution for ASF-licensed source); flagged to the user (`review-fix(round2 m1-m2)`) |
| m3 | W3-T1; `TermsReader.RangeQuery` | Exact-term descent for exclusion offset performed before `hasNext` → wasted descent per empty segment. Defer until first match. | FIXED (`review-fix(round2 m3-m4)`) |
| m4 | W3-T1; `RowFilter` analyzed slice/LIKE post-filter | Per-row `Stream` allocation; replace with plain loop. | FIXED (`review-fix(round2 m3-m4)`) |
| m5 | W2-T1/T2; `RowFilter.walkFieldPath` | `TupleType.split` allocates full component array per hop per row (write + filter paths); also throws on stale-UDT extra components. Fix: forward-scan `readField` helper (slice once, lenient on trailing fields). | FIXED (`review-fix(round2 m5-m6-m9)`) |
| m6 | W2-T3/T4; `IndexContext.getValueOf` | Walks path from `column.type` instead of `fieldPathRoot` (latent CCE). Use `fieldPathRoot`. | FIXED (`review-fix(round2 m5-m6-m9)`) |
| m7 | W3-T2/T3; `IndexWriterConfig` | `max_term_size` accepted on fixed-width types → tiny cap silently empties index. Reject/validate vs `fixedSizeOf`. | FIXED (`review-fix(round2 m7)`) |
| m8 | W2-T7/T8; `FilterTree`/nested | Nested groups invisible to `sai_sstable_indexes_per_query` guardrail (count = 0). Count nested index expressions. | FIXED (`review-fix(round2 m8)`) |
| m9 | W2-T7/T8; `RowFilter.isSatisfiedByElement` | Re-splits element per sub-predicate. Split once, share components (with m5 helper). | FIXED — subsumed by m5: each sub-predicate walk is now a forward offset scan with a single slice, no component array at all (`review-fix(round2 m5-m6-m9)`) |
| m10 | W1-T5; options | `assume_immutable`+metrics can hit MAX_CONFLICT_ROWS error advising an option the parser rejects. Allow `max_conflict_rows` for any mode `'index'` staleness + reword. | FIXED (`review-fix(round2 m10)`) |
| m11 | W1-T5 perf notes | `GroupScanExecutor` clone-before-get on group key; `Analysis.sourceFor` linear scan → identity map; comment the memtable update-order invariant. | FIXED (`review-fix(round2 m11)`) |
| m12 | W3-T6/T8; `AutomatonQueries.accepts` | `getArray` copy per candidate row in post-filter. `ByteBuffer` overload + scratch `BytesRef`. | FIXED — offset/length variant runs array-backed buffers in place (`review-fix(round2 m12-m14)`) |
| m13 | W3-T6; `TrieMemoryIndex` automaton scan | Memtable scan consumes shared expansions budget without seek-skipping → guardrail outcome flush-dependent. Drive memtable walk with `AutomatonSeeker`-style subtrie skips (or separate budget) + same-outcome-before/after-flush test. | FIXED — memtable walk now AutomatonSeeker-driven with subtrie re-derivation per skip (`review-fix(round2 m13)`) |
| m14 | W3-T6/T8; compile cache | `maximumSize(128)` unweighted; worst-case ~4MB/entry. Add weigher/maximumWeight. | FIXED — 32MB budget, state-count weigher (`review-fix(round2 m12-m14)`) |
| m15 | W3-T7; `InvertedIndexWriter` ctor | 4th throwing acquisition leaks 3 open outputs on failure. Close partial set. | FIXED (`review-fix(round2 m15-m16-m18)`) |
| m16 | W3-T7; `PositionsReader.TermPositions` | Unbounded `nextPositions` over-consumption reads next term's data silently. Record count/end + throw. | FIXED — end offset from the next term-index entry; over-consumption throws EOFException (`review-fix(round2 m15-m16-m18)`) |
| m17 | W3-phrase; `PhraseQueries.matches` | Boxed maps over all doc tokens per row (also paid for verified rows). Filter to query tokens + primitive growth. | FIXED (`review-fix(round2 m17-m19)`) |
| m18 | W3-phrase; `PhrasePostingList` | Catch-up postings materialize discarded `int[]`s. Add `skipPositions()`. | FIXED — leapfrog catch-up skips position decode below the current bound (`review-fix(round2 m15-m16-m18)`) |
| m19 | W3-phrase; `MAX_PHRASE_TOKENS` | Static-final capture vs "read at query time" javadoc; heterogeneous configs → replica read failure. Fix javadoc + uniform-cluster note (or clamp). | FIXED — javadocs corrected on both the constant and the property (`review-fix(round2 m17-m19)`) |
| m20 | W3-T5; grammar | `v.field : any('x')` yields misleading "unknown function" error. Explicit rejection/support on field-path alternative. | FIXED with M14 (clear "not supported on UDT field paths" error) |
| m21 | FACET-1; `FacetReducer` | No bounds check on replica-supplied facet ordinal; null key cell → NPE. Range-check + non-null key (style of `rejectUnknownMarkerBits`). | FIXED (`review-fix(round2 facet minors)`) |
| m22 | FACET-2; `NumericFacetScan.spannedHistogramBuckets` | Consults live memtable instead of `analysis.shouldScanMemtable` → transient spurious `max_buckets` error. Gate on analysis. | FIXED (`review-fix(round2 facet minors)`) |
| m23 | FACET-2; tests | No `float` column coverage (width-4 branches untested). Add. | FIXED (`review-fix(round2 facet minors)`) |
| m24 | W2-N3b; `NestedIntersectionIterator` | No timeout checkpoint between emissions → zero-match scans unabortable. Checkpoint in loop. | FIXED (`review-fix(round2 m24+m28)`) |
| m25 | W2-N3b; estimates | Key counts use expanded (rowId, ordinal) pairs → row estimates inflated by element multiplicity. Track/derive distinct-row counts for costing. | FIXED — user-approved posting-format change (pre-GA): ordinal-bearing posting summaries record the exact distinct-row count, exposed via PostingListWithOrdinals#distinctRowCount and used by the nested-intersection row estimate; the indexed-row-count cap stays as a belt (`review-fix(round2 m25)` + `review-fix(round2 m25-format)`)— reviewed and APPROVED, review note (randomized distinct-count assertion) applied |
| m26 | MIGRATION-2 + docs; `MIGRATION.md`/`STATUS.md` | False "build.xml lacks JDK 17 test-JVM args" claim. Reword. | FIXED (`review-fix(round2 docs)`) |
| m27 | PERF-1; `OpenSearchLauncher.exec` | stdout-then-stderr drain can deadlock on docker pull. `redirectErrorStream(true)`. | FIXED (`review-fix(round2 perf-harness minors)`) |
| m28 | PERF-FU1; `TrieTermsDictionaryReader.skipTo` | Equal-key call re-yields the term, contradicting javadoc. Make equal-key a real no-op + test. | FIXED — contract documented as non-idempotent (matching ceiling(); a generic ValueIterator change would risk other trie users), behavior pinned by test, sole caller proven strictly-increasing. | (`review-fix(round2 m24+m28)`) |
| m29 | 07c1659d8c; `TextWorkload` | `max_term_size` raise inert via `IF NOT EXISTS` on pre-existing sibling. Detect option drift and drop/recreate. | FIXED — setupSchema fails fast on drift with a drop-and-rerun instruction (`review-fix(round2 perf-harness minors)`) |
| m30 | 07c1659d8c; `CassandraClient.awaitIndexesBuilt` | Node-local `IndexInfo` polled via load-balanced session → multi-node gap. Document single-node contract (rig is single-node). | FIXED (`review-fix(round2 perf-harness minors)`) |
| m31 | 3de937a917; `sai_group_by_rows` scope | Guardrail also applies to FACETS/Mode P partials but message/docs say Mode R. Generalize message + document scope. | FIXED (`review-fix(round2 m31)`) |
| m32 | f9fa78048f; rerun cliff | All-or-nothing `divertAll` rerun → racing write on large table = persistent MAX_CONFLICT_ROWS failure. Scope diversion to changed memtables' key ranges, or document the cliff. | FIXED — user-approved rework: bounded fresh-analysis validation retries (up to 3 validated passes) before the guaranteed-exact divert-all fallback; a single racing write now converges via re-analysis instead of overflowing max_conflict_rows. Reviewed and APPROVED; review minors (doc drift, fallback-branch test) fixed in the follow-up commit (`review-fix(round2 m32)` + `review-fix(round2 m32-review)`) |
| m33 | docs; `PERF-10M-REPORT.md` | Broken cross-ref §6.3 → §5.3. | FIXED (`review-fix(round2 docs)`) |
| m34 | docs; perf-history `RUN.md` | Committed `/home/<user>` paths. Scrub to relative. | FIXED (`review-fix(round2 docs)`) |
| m35 | docs; `README.md` | Target 3.8.0 vs validated 3.6.0 — add reconciling note. | FIXED (`review-fix(round2 docs)`) |

## Note-level fixes (small, still required)

| # | Where | Fix | State |
|---|-------|-----|-------|
| n1 | `SelectStatement` facet comment | "plus two synthetic columns" stale (up to three). | FIXED (`review-fix(round2 notes-a)`) |
| n2 | `Columns.deserialize` dropped-column fallback | Uses synthetic name instead of `sourceColumnName` (pre-existing `+:!score` quirk). 1-line fix. | FIXED (`review-fix(round2 notes-a)`) |
| n3 | `FacetScanExecutor` marker constants | Document shared bit value 16 across channels (don't-move-bits invariant). | FIXED (`review-fix(round2 notes-a)`) |
| n4 | `GroupMetrics.Partial` | Javadoc: merge/serialize/render mutate (flush); not thread-safe. | FIXED (`review-fix(round2 notes-a)`) |
| n5 | `GroupScanExecutor` batched scan | Comment the overflow-discard invariant near `endOfData()` returns. | FIXED (`review-fix(round2 notes-a)`) |
| n6 | `NgramSiblingRewrite` | Reuse one analyzer per rewrite; (optional) cross-pattern gram dedup. | FIXED (analyzer reuse); cross-pattern dedup proposed ACCEPTED — rare shape, correctness already handled by the duplicate-expression key iterators (`review-fix(round2 notes-b)`) |
| n7 | facet scans | Facet paths lack the post-validation half of the memtable race fix — implement or document explicitly in STATUS.md. | FIXED — user-approved: facet passes are seqlock-validated and retried with a fresh analysis, divert-all fallback after the retry budget, mirroring the group scan. Reviewed and APPROVED; review minors (raced-pass spurious-marker retry, allMemtablesKnown belt, comment nit) fixed in the follow-up commit (`review-fix(round2 n7)` + `review-fix(round2 n7-review)`) |
| n8 | `TrieMemoryIndex.updateWithOrdinals` | Comment the stale-ordinal false-positive-only behavior. | FIXED (`review-fix(round2 notes-a)`) |
| n9 | `SSTableIndexWriter`/`RAMStringIndexer` ordinals | Primitive `IntArrayList` end-to-end (avoid boxing + copies). | FIXED (`review-fix(round2 notes-b)`) |
| n10 | `VersionTest.testGaOrdering` | Assert against `ALL.get(0)` so future versions don't break it. | FIXED — asserts only against versions preceding GA in ALL (`review-fix(round2 notes-a)`) |
| n11 | `SelectStatement` Mode R index-missing error | Message misleading while index is building — mention both cases. | FIXED (`review-fix(round2 notes-a)`) |
| n12 | FilterTree FILTER_ONLY guardrail count | Add regression test (threshold == sibling's sstable count → not aborted). | FIXED (`review-fix(round2 notes-b)`) |

## Campaign state (CLOSED, 2026-08-21)

Every finding — including the follow-up queue — is resolved. The user signed off on the queue; m32, n7
and m25 were then implemented one at a time, each commit reviewed by a dedicated reviewer pass
(all three APPROVED) with the review minors applied in follow-up commits; n6-optional is ACCEPTED.
Nothing remains OPEN or deferred.

## (superseded) Campaign state (fix phase complete, 2026-08-21)

- All 77 branch commits reviewed; **every finding above is resolved**: C1 + M1–M18 FIXED, m1–m35 FIXED
  (m25 partially, with the exact per-term distinct-row metadata tracked below), n1–n12 FIXED, except the
  two FOLLOW-UP rows (m32 scoped rerun, n7 facet post-validation) and the follow-up halves listed below,
  The user signed off on the queue (2026-08-21): m32, n7 and m25 are approved for implementation (m25 including the posting-metadata format change, allowed pre-GA); n6-optional is ACCEPTED as-is.
- Follow-up queue (deliberate deferrals, each documented in code/STATUS.md where it applies):
  1. **m32**: scope the exact-mode validation rerun's diversion to the changed memtables' key ranges
     (today: all-or-nothing `divertAll`; persistent MAX_CONFLICT_ROWS failures under steady writes on
     large tables — loud, never wrong).
  2. **n7**: implement the post-validation/rerun half of the memtable race fix for the per-facet scans
     (today: captured-emptiness only; racing writes can skew facet counts, quiesced data exact).
  3. **m25**: exact distinct-row counts for ordinal-bearing postings (posting metadata format change;
     today the estimate is capped at the smallest involved index's indexed-row count).
  4. **n6 (optional half)**: cross-pattern gram dedup — **ACCEPTED by the user (2026-08-21)**: rare shape,
     correctness already handled by the duplicate-expression key iterators.
  5. **LIKE_SUFFIX sibling acceleration** (pre-existing PERF-FOLLOWUPS item, unchanged).
- Grammar decision executed (M14): the pseudo-function predicate only captures registered names; a UDF
  literally named `any`/`all` must still be called keyspace-qualified or quoted — by design.
- Header sweep executed (m1/m2): all 99 branch-added files carry the IBM header; `AutomatonSeeker.java`
  deliberately keeps the ASF header as a near-verbatim Lucene derivative (attribution).
- Build/test recipe: `JAVA_HOME=~/.sdkman/candidates/java/17.0.19-tem`, `ant jar`, targeted
  `ant testsome -Dtest.name=<class>`; full SAI sweep via
  `ant testclasslist -Dtest.classlistfile=<file>`.
