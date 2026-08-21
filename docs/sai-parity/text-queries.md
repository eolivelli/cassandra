# W3 — Richer Per-Column Indexing & Text Query Surface for SAI

## 0. Verified baseline (findings from code exploration)

> **Snapshot disclaimer**: the findings in this section describe the tree BEFORE the implementation work — they
> were the exploration baseline. Several statements below are no longer current (LIKE/RANGE gates opened, positions
> exist, per-index term-size caps landed); see `STATUS.md` for what has landed since.

1. **Literal RANGE already works below the `supports()` gate.** `InvertedIndexSearcher.searchPosting`
   (`src/java/org/apache/cassandra/index/sai/disk/v1/InvertedIndexSearcher.java:156-161`) already handles
   `Expression.Op.RANGE` via `TermsReader.rangeMatch(...)` with version-encoded bounds; `filterRangeResults` exists
   only to post-filter pre-`DB` sstables (Version `DB` comment, `disk/format/Version.java:66-68`: "Encode trie
   entries using their AbstractType to ensure trie entries are sorted for range queries and are prefix free"). The
   memtable side also already handles range: `TrieMemoryIndex.search` (`memory/TrieMemoryIndex.java:309-322`)
   dispatches `case RANGE: return rangeMatch(...)`. The only blockers are the gates in `IndexContext.supports`
   (`IndexContext.java:732` rejects all LIKE; `:783` rejects `RANGE` when `TypeUtil.isLiteral`) and the
   literal-specific branch in `plan/Operation.java:170-207` that routes literal bounds through the analyzer instead
   of building a range Expression.
2. **`Expression.Op.PREFIX` already exists** (`plan/Expression.java:60`, mapped from `Operator.LIKE_PREFIX` at
   `:93-94`, post-filter at `:481`), and CQL already parses `LIKE` (`Parser.g:1821`), with
   `SingleColumnRestriction.LikeRestriction` (`cql3/restrictions/SingleColumnRestriction.java:1054-1080`) deriving
   `LIKE_PREFIX/SUFFIX/CONTAINS/MATCHES` from `%` placement. Nothing serves `Op.PREFIX` in SAI searchers today
   (`InvertedIndexSearcher` throws; `TrieMemoryIndex` throws).
3. **The trie dictionary is seekable/intersectable**: `TrieTermsDictionaryReader` extends `io.tries.ValueIterator`,
   exposing `exactMatch`, `ceiling(key)`, `floor(key)`, ordered `next()` iteration, and range-constrained
   construction (`disk/v1/trie/TrieTermsDictionaryReader.java:98-160`). Exactly the primitive needed for
   Lucene-style automaton intersection (seek-to-`ceiling`, check, compute automaton's next valid string, seek
   again).
4. **`:` multi-token semantics are AND**: `Operation.analyzeGroup` splits an `ANALYZER_MATCHES` value into one
   `Expression` per token (`plan/Operation.java:94-145`) and intersects them; in OR context it deliberately wraps
   the split tokens in an `AndNode` (`Operation.java:323-332`). BM25 `ORDER BY` is the ranked-union path.
5. **Multiple SAI indexes on the same column with different options are allowed**:
   `CreateIndexStatement.java:252-253` only rejects an index equal-in-all-but-name. Selection among candidates is
   `SecondaryIndexManager.getBestIndexFor` → `IndexHints.getBestIndexFor` (`db/filter/IndexHints.java`):
   excluded/included filtering, prefer non-analyzed for CONTAINS, then best selectivity.
   **`SELECT ... WITH included_indexes = {...}` already exists** (`Parser.g:277` `K_WITH properties`,
   `cql3/statements/SelectOptions.java:43`). EQ ambiguity across analyzed/non-analyzed indexes throws
   `EQ_AMBIGUOUS_ERROR` (`cql3/SingleColumnRelation.java:219`).
6. **Frequencies are already conditional**: `PostingsWriter(components, boolean writeFrequencies)` and
   `RAMStringIndexer(boolean writeFrequencies)`; the decision is `SegmentBuilder.writeFrequencies()` =
   `!(analyzer instanceof NoOpAnalyzer) && version >= Version.BM25_EARLIEST` (`disk/v1/SegmentBuilder.java:207-210`).
   `DOC_LENGTHS` added per `V7OnDiskFormat`. A `match_only_text` analog is a small config plumb, not a format
   change. Missing-DOC_LENGTHS is already handled at query time via `FeatureNeedsIndexRebuildException`
   (`InvertedIndexSearcher.java:~192`).
7. **BM25 parameters are hardcoded**: `K1 = 1.2f`, `B = 0.75f` in `utils/BM25Utils.java:41-42`.
8. **Term-size guardrails exist globally, not per index**:
   `IndexContext.MAX_STRING_TERM_SIZE / MAX_FROZEN_TERM_SIZE / MAX_ANALYZED_SIZE` (`IndexContext.java:112-115,
   225-226`) enforced by `ByteLimitedMaterializer` (warn+skip). This is the `ignore_above` analog.
9. **Positions do not exist anywhere** (postings are `(rowId[, freq])`; `IndexComponentType` has no POSITIONS).
   Phrase queries genuinely need a format version bump (shared `GA` + `V9OnDiskFormat`, following the `EC`/`V7`
   precedent for DOC_LENGTHS).
10. **Cost model**: `plan/Plan.java` `IndexScan` leaves use per-expression selectivity; literal histograms exist
    since `EB` (`disk/v6/TermsDistribution.java`, wired through `SegmentMetadata`), so range-over-literal
    selectivity estimation is already computable.
11. Grammar lives in `src/antlr/{Cql.g,Parser.g,Lexer.g}`; `relationType` at `Parser.g:1809` (`':'` →
    `ANALYZER_MATCHES` at `:1816`). Highest `Operator` ids in use: 100–104; new operators start at 105.

---

## Area 1 — Literal range + prefix queries (`>`, `<`, `LIKE 'foo%'`)

**Feasibility: confirmed.** Both the on-disk trie (since Version `DB`) and `TrieMemoryIndex` already execute
`Op.RANGE` over literals; only the CQL/planner gates block it.

- `IndexContext.supports` (`IndexContext.java:~782`): allow `Op.RANGE` for plain string (UTF8/ascii) types
  **iff the column is non-analyzed** (`!isAnalyzed`) **and its validator is not reversed** — a DESC clustering
  column swaps the range bounds (`Expression#add`) while literal trie terms are stored as raw un-reversed bytes,
  so reversed columns keep the filtering path (the round-2 C1 wrong-rows fix) — and gate on all sstable index
  versions being ≥ `DB` (or accept post-filtered results via `filterRangeResults`, which already exists). Enable
  `op.isLike()` for `LIKE_PREFIX` only (non-analyzed literal indexes).
- `plan/Operation.java:170-207`: for non-analyzed literal indexes with GT/GTE/LT/LTE, build a range `Expression`
  exactly as the numeric path does (`range.add(e.operator(), value)`). Verify literal upper/lower encoding via
  `Expression.getEncodedLower/UpperBoundByteComparable`.
- **Prefix serving, sstable**: add a `PREFIX` branch to `InvertedIndexSearcher.searchPosting` implementing it as a
  bounded range over the trie: `[enc(prefix), enc(nextPrefix))` computed on the *unterminated* byte-comparable
  (terminators sort below all extensions — mind the `DB` "prefix free" terminator byte). Add a
  `TermsReader.prefixMatch(...)` beside `rangeMatch` (`disk/v1/TermsReader.java:154`).
- **Prefix serving, memtable**: `TrieMemoryIndex.search` add `case PREFIX:` via the same bounded-range technique.
- **CQL layer**: `StorageAttachedIndex.supportsExpression`/`IndexContext.supports` accept `Operator.LIKE_PREFIX`;
  `SingleColumnRestriction.LikeRestriction` already produces it. Reject `LIKE '%x'`/`'%x%'`/`'a%b'` on plain
  indexes with a clear message pointing at Area 3 (until those land).
- **Planner**: literal `RANGE`/`PREFIX` selectivity via `TermsDistribution`; conservative default for `PREFIX`.
- **Guardrails**: optional minimum prefix length (`sai_min_prefix_query_length`, default 0).

**Tests**: `test/unit/org/apache/cassandra/index/sai/cql/LiteralRangeQueryTest.java`, `LikePrefixTest.java` —
randomized comparison vs `ALLOW FILTERING`; mixed-version test for pre-`DB` segments; memtable/flushed/compacted
matrix; collections excluded. **Size: M**

## Area 2 — Phrase matching (positions)

### On-disk format
- New `IndexComponentType.POSITIONS`, shared `Version GA` + `V9OnDiskFormat`, `Version.PHRASE_EARLIEST = GA`.
  Coordinate version letters with the CNDB fork lineage.
- Write path: `AbstractAnalyzer` currently yields only term bytes. Extend `LuceneAnalyzer` to expose
  `PositionIncrementAttribute` (add `int getPositionIncrement()` default 1 on `AbstractAnalyzer`). Thread positions
  through `SegmentBuilder.RAMStringSegmentBuilder` → `RAMStringIndexer`/`RAMPostingSlices` (per-(term,doc) position
  lists) → `PostingsWriter` (write into POSITIONS file, postings hold an offset; POSTING_LISTS layout unchanged
  apart from footer metadata) and through the memtable flush path (extend `PrimaryKeysWithFrequency` storage;
  measure memory cost, fall back to flush-time re-analysis of values if too costly).
- Opt-in: index option `'index_positions': true` (in `StorageAttachedIndex.VALID_OPTIONS` + `IndexWriterConfig`),
  default false to avoid a universal space regression.

### Query surface — LANDED (opensearch-catchup W3-phrase)
- CQL: `col : phrase('quick brown fox'[, slop])` via the generic pseudo-function relation grammar of W3-T5
  (`AnalyzerFunctionRelation`, no `Parser.g` change needed), mapping to `Operator.PHRASE(105)`. Slop is parsed
  and validated but only `slop = 0` (exact adjacency, the default) is implemented; other values are rejected
  with a clear message (`SLOP_NOT_SUPPORTED_ERROR`) — sloppy matching remains phase-2.
- Pipeline (as designed): `Operator.PHRASE` is **not** token-split in `Operation.analyzeGroup`; one `Expression`
  with `Op.PHRASE` carries the ordered query-analyzed tokens plus their positions (increments preserved, so
  stopword-style filters leave gaps that phrase matching respects — Lucene `match_phrase` parity, pinned by
  `PhraseQueryTest#testStopwordPositionGaps`). SSTable execution: `PhrasePostingList` leapfrog-intersects the
  distinct terms' posting lists driven exclusively by `nextPosting()` so each term's sequential
  `PositionsReader.TermPositions` cursor is consumed exactly once per posting in posting order, and verifies
  adjacency (`PhraseQueries.adjacencyExists`) at every common rowId. Memtable: per-token exact-match
  intersection (`KeyRangeIntersectionIterator`) + row post-filter.
- Post-filtering / replica-filtering-protection: position-aware (token lists alone can't respect stopword
  gaps), via the new `Index.Analyzer#phraseMatches` entry point (routed from `RowFilter.Expression#isSatisfiedBy`)
  and `Expression#isSatisfiedBy` (`FilterTree`), both re-analyzing the stored value with the index analyzer and
  evaluating the same `PhraseQueries` adjacency predicate as the index path.
- Position-less segments (memtable flushes of a positions-enabled index, pre-GA versions, option-off builds) do
  **not** fail the query: each segment gracefully falls back to the plain token intersection, corrected by the
  row post-filter (decided in favour of the fallback over the `FeatureNeedsIndexRebuildException` BM25
  precedent because the fallback is exact thanks to the post-filter and keeps freshly-flushed data queryable).
- POSITIONS format header reserves an offsets flag (future intervals/spans, match_phrase_prefix).

**Planner**: `Op.PHRASE` estimated as the smallest per-token exact-match cardinality (upper bound of the
intersection) in `SegmentMetadata#estimateNumRowsMatching` / `TrieMemoryIndex#estimateMatchingRowsCount`; a
dedicated position-verification cost coefficient remains future work. **Guardrails**: max phrase tokens
(`cassandra.sai.max_phrase_tokens`, default 64) and empty-phrase rejection, enforced at the coordinator
(`PhraseRestriction#addToRowFilter`) and again at `Expression#phrase`; positions only for
`isLiteral && isAnalyzed && !collection`; positions list length not tied to the freq cap (255 in
`PostingsWriter.java:101`).

**Tests**: `PhraseQueryTest` in `sai/cql/` (adjacency matrix, randomized equivalence vs a client-side checker
over the memtable/flushed(position-less)/compacted(positions)/mixed matrix, stopword gaps, unicode, validation,
AND/OR); format round-trip in `PositionsTest`/`PositionsComponentTest` (W3-T7). Pre-GA indexes serve phrase via
the fallback rather than rejecting (no upgrade-from-`FA` rejection). RFP distributed test remains open. **Size: L**

## Area 3 — Wildcard / regexp / fuzzy

Primary engine: **(a) Lucene `CompiledAutomaton` intersection with the trie dictionary** — no format change; serves
wildcard, regexp, and fuzzy (`LevenshteinAutomata`) with bundled Lucene 9.8. Implement classic seek-driven
intersection over `TrieTermsDictionaryReader.ceiling()`; union the accepted terms' posting lists
(`KeyRangeUnionIterator`, as `IN` does).

- New `TermsReader.intersect(CompiledAutomaton, ...)` + `TrieTermsDictionaryReader` support; memtable analog
  iterating the in-memory trie.
- Careful: trie terms are `encodeForTrie`d byte-comparables of the *decoded* values; automata run over raw string
  bytes. Implement a decode-or-encode-aware bridge in `TypeUtil` (if the encoding is escape-encoded, run the
  automaton on decoded terms during ordered iteration, seeking only with common prefixes — still correct, less
  optimal).
- CQL surface: enable existing `LIKE` semantics on non-analyzed literal SAI indexes: `LIKE '%x%'` →
  `Operator.LIKE_CONTAINS`, `LIKE '%x'` → `LIKE_SUFFIX`, `LIKE 'a%b'` → `LIKE_MATCHES` (all automaton-served). Add
  `col : fuzzy('quik')` / `fuzzy('quik', 2)`, `col : regexp('qu.ck')`, `col : wildcard('qu*ck')` pseudo-functions
  (new `Operator.FUZZY(106)`, `REGEXP(107)`, `WILDCARD(108)`). New `Expression.Op.AUTOMATON` carrying the compiled
  automaton kind + pattern.
- **(b) ngram side-index recipe**: already expressible today — second index with `NGramTokenizerFactory`
  `index_analyzer` + `:` gives OpenSearch-`wildcard`-field-like acceleration for `%x%`. Document the recipe and the
  gaps (post-filter needed for false positives). Optional phase-2: planner prefers an ngram index to accelerate
  `LIKE '%x%'` with post-filter.
- Guardrails: cap automaton-visited terms per query (`sai_max_automaton_expansions`, default 1024–8192, fail or
  degrade to post-filter); fuzzy max edit distance 2 (Lucene limit); regexp complexity via
  `Operations.DEFAULT_DETERMINIZE_WORK_LIMIT`.
- Post-filter: `Operator.LIKE_*` already implement `isSatisfiedBy`; add FUZZY/REGEXP.

**Size: L**

## Area 4 — Multi-field ergonomics

Multiple differently-configured SAI indexes on one column are already legal, and
`SELECT ... WITH included_indexes = {idx}` already forces selection. Genuine gaps:

- **Deterministic selection for `:` with two analyzed indexes**: audit `IndexHints.getBestIndexFor` for analyzed
  candidates; make ambiguity explicit with a `MATCH_AMBIGUOUS_ERROR` (mirror `EQ_AMBIGUOUS_ERROR`) telling users to
  use `included_indexes`. (Small.)
- **Per-relation hint sugar (optional, phase-2)**: `col : token('foo') USING idx_ngram` — grammar suffix on the
  relation, per-expression hint in `RowFilter.Expression` consumed in `QueryController.getBestIndexFor`
  (`plan/QueryController.java:828-831`). Wire-format impact → messaging version guard. Defer unless demanded.
- **Docs**: "multi-field recipe" (keyword index + text index + ngram index on one column, with
  `equals_behaviour_when_analyzed: UNSUPPORTED` on the analyzed ones so `=` routes to the keyword index).

**Size: S** (validation + docs) / M with relation-level hints.

## Area 5 — Keyword-field parity options

- **`ignore_above` analog** (S): per-index option `'max_term_size'` (bytes) overriding global defaults. Touch:
  `IndexContext.maxTermSize` init (`IndexContext.java:223-226`), `StorageAttachedIndex.VALID_OPTIONS` + validation.
  [As landed: the cap is enforced PER TOKEN on both the memtable and sstable paths (an oversized token is skipped
  with a warning, the value's other tokens stay indexed; the positions variant leaves a gap like a stopword),
  with a separate global cumulative guard; the option is rejected at DDL time on vector and fixed-encoding types
  (int/timestamp/varint/decimal/inet), where a small cap would silently empty the index.] Document
  skip-not-truncate semantics.
- **Per-index BM25 similarity** (S): options `'bm25_k1'`, `'bm25_b'` → `IndexWriterConfig`/`IndexContext`; plumb
  into `BM25Utils` scoring call sites (make K1/B parameters of the score function; callers:
  `InvertedIndexSearcher.orderBy`, memtable BM25 path). Query-time only — no format impact.
- **`null_value` / IS NULL — defer.** CQL has no `IS NULL` in WHERE (grammar only has `IS NOT NULL` for MVs);
  SAI never sees absent columns (unset ≠ explicit null tombstone; tombstoned cells produce no index entry).
  Cross-cutting XL project with modest payoff; out of scope.
- **Eager loading / global-ordinals analog**: no action; note in docs.

## Area 6 — `match_only_text` analog

- New option `'enable_term_frequencies': false`:
  - Write: `SegmentBuilder.writeFrequencies()` (`disk/v1/SegmentBuilder.java:207`) adds
    `&& indexContext.termFrequenciesEnabled()`; skip `DOC_LENGTHS` writing in the V7+ flush/compaction paths;
    memtable: skip frequency accounting in `TrieMemoryIndex` (`addAndIncrementFrequency`, `:421-427`).
  - Query: `IndexContext.supports(BM25)` returns false when disabled; BM25 `ORDER BY` on such an index → clear
    `InvalidRequestException`; `docLengthsMeta == null` path already yields `FeatureNeedsIndexRebuildException` as
    backstop. `:` matching, EQ, phrase (if positions independently enabled) unaffected.
  - No Version bump: readers already tolerate absent freq/DOC_LENGTHS (pre-EC compatibility) — verify the reader
    discovers per-segment "has frequencies" from metadata (`PostingsWriter` encodes `entries*2` vs `entries`,
    `:300`), not version alone.
- Guardrail: mixed segments after recreate → BM25 support evaluated per-view (existing version-gating machinery).

**Size: M**

## Area 7 — Boolean / multi-term control (`any` / `all`, minimum_should_match)

Today `col : 'quick brown'` = **ALL tokens** (intersection). Gap: no OR-of-tokens single-relation form.

- CQL (consistent with Area 2/3 pseudo-functions): `col : all('quick brown')` (alias of today's behavior),
  `col : any('quick brown')`, `col : any('quick brown fox', 2)` for minimum_should_match.
- Implementation: new `Operator.MATCH_ANY(109)` (`all` = sugar for `ANALYZER_MATCHES`); in `Operation.analyzeGroup`,
  `MATCH_ANY` splits tokens into an `OrNode`; min_should_match generalizes to N-of-M (phase-2; initially N=1).
  Post-filter: `Operator.MATCH_ANY.isSatisfiedByAnalyzed` = any-token-overlap. **Verify** whether
  `ANALYZER_MATCHES.isSatisfiedByAnalyzed` is ANY today — index-time AND vs post-filter ANY would be a latent RFP
  inconsistency worth a test+fix in this task.
- Grammar: extend the `:` relation rule (shared with Areas 2/3 — build the pseudo-function infrastructure once).

**Size: M**

---

## Phasing

**Phase 1 — no format changes, high value (parallel-friendly):**
1. Literal range + `LIKE 'prefix%'` (Area 1) — M
2. `match_only_text` option (Area 6) — M
3. `max_term_size` + BM25 k1/b options (Area 5) — S+S
4. Multi-field ambiguity validation + docs/recipes incl. ngram wildcard recipe (Areas 4, 3b) — S

**Phase 2 — query-surface expansion, still no format change:**
5. Pseudo-function relation grammar (`col : fn(...)`) foundation + `any`/`all` (Area 7) — M
6. Automaton engine over trie + full `LIKE` + `fuzzy`/`regexp`/`wildcard` (Area 3a) — L (engine independent of 5;
   CQL surface depends on 5)

**Phase 3 — format change:**
7. POSITIONS component + shared Version `GA` + phrase queries (Area 2) — L (grammar depends on 5; engine
   independent of 6)
8. Later: slop, `match_phrase_prefix`, intervals/spans, N-of-M minimum_should_match, relation-level index hints.

## Parallel task decomposition (worktree-friendly)

| Task | Depends on | Shared-file merge risk |
|---|---|---|
| T1 Area 1 range/prefix | — | `IndexContext.supports`, `Operation.java`, `Expression.java` (HIGH — hub files) |
| T2 Area 6 match_only_text | — | `SegmentBuilder`, `TrieMemoryIndex`, `VALID_OPTIONS` (low overlap w/ T1) |
| T3 Area 5 options (max_term_size, k1/b) | — | `VALID_OPTIONS`, `IndexContext` ctor, `IndexWriterConfig` (MEDIUM w/ T2 — trivial conflicts) |
| T4 Area 4 ambiguity + docs + ngram recipe tests | — | `SingleColumnRelation`, `IndexHints` (independent of T1–T3) |
| T5 Grammar foundation: pseudo-function relations + `any`/`all` + new Operator ids | — | `Parser.g`, `Lexer.g`, `cql3/Operator.java`, `Operation.java` (HIGH w/ T1 on `Operation.java` — sequence after T1) |
| T6 Automaton engine (TermsReader/TrieTermsDictionaryReader intersect + memtable) | — (engine); T5 (CQL) | `TermsReader`, trie readers — disjoint from T1–T5 except `InvertedIndexSearcher` (LOW w/ T1) |
| T7 POSITIONS write path + Version GA (no query surface) | — | `PostingsWriter`, `RAMStringIndexer`, `SegmentBuilder`, `IndexComponentType`, `Version` (MEDIUM w/ T2 on SegmentBuilder) |
| T8 Phrase query execution | T5, T7 | `InvertedIndexSearcher`, `Expression`, `Operation` |

Sequencing: **wave 1** = T1, T2∥T3, T4, T6-engine, T7 (five/six parallel worktrees); **wave 2** = T5 (after T1
lands — both rewrite `Operation.analyzeGroup` regions); **wave 3** = T6-CQL ∥ T8.

**Testing strategy across all tasks**: per-feature CQL tests in `test/unit/org/apache/cassandra/index/sai/cql/`
using randomized comparison against `ALLOW FILTERING` ground truth (pattern in `LuceneAnalyzerTest`/`BM25Test`);
version-compat tests in `test/unit/.../sai/disk/format`; memtable/flushed/compacted matrix in every query test;
distributed RFP tests for each new Operator's `isSatisfiedBy`; upgrade tests for the `GA` format.
