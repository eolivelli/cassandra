# Performance follow-ups from the 10M-row benchmark

> **Status**: FU-1 implemented in `c154308165`, FU-2 in `dbfa1b471f` — both patch-reviewer APPROVED
> on iteration 1 (details in [STATUS.md](STATUS.md)). FU-3/FU-4 remain future work.
>
> **Validated at 10M rows on `b20e682e68`** (history entries `tools/perf-parity/history/20260704-b20e682e68-10m-{text,agg-index}/`):
> - **FU-2 confirmed**: group-by-metrics p50 2 109 → 1 838 ms (−13%), p99 −17.5%, achieved rate +15%.
>   Remaining gap vs OS (170 ms) is the per-rowid fold itself → needs columnar/vectorized folding (next candidate).
> - **FU-1 does not move `like-contains`** (7.0 s, unchanged; text run still saturated ~75/300 ops/s):
>   a leading-`%` pattern compiles to a leading-`.*` automaton that never rejects a prefix, so the
>   seeker runs in linear mode ≡ full scan — the data-dependence acknowledged in FU-1's design. Shapes
>   with rejecting prefixes benefit (fuzzy p50 −12%, indicative under saturation). Closing the infix
>   gap needs cheaper per-term visits (e.g. n-gram/trigram acceleration à la OS `wildcard` field, or
>   FU-4 admission control), not more seeking.

Engineering work items derived from **[PERF-10M-REPORT.md](PERF-10M-REPORT.md)**. FU-1 and FU-2 are
in scope for implementation now; FU-3 and FU-4 are documented for later. Same methodology as every
task on this branch: unit + integration tests in the same commit, patch-reviewer review with up to
3 fix iterations, local-only (never pushed).

## FU-1 — Automaton-guided seek-skipping in the trie terms dictionary

**Evidence**: `LIKE '%c042-%'` p50 **6 750 ms vs OpenSearch 212 ms** (report §4) — the single
largest loss in the benchmark; it also saturated the workers and dragged the whole Cassandra text
run to 78/300 ops/s. The default expansion budget (8 192) would have *rejected* the query; the
benchmark raised it to 50M to force execution.

**Root cause**: the automaton engine
(`TermsReader.intersect(CompiledAutomaton, …)`, `disk/v1/TermsReader.java:270` —
`AutomatonIntersection` at `:307`) is a *bounded scan*: it walks every dictionary term in the
restricted range and runs the automaton on each. Lucene instead seek-skips: on a rejected term,
`AutomatonTermsEnum` uses the automaton's transition table to compute the next string that could
possibly match and *seeks* the terms dictionary there (`seekCeil`), skipping arbitrarily large
swaths of terms. For an infix pattern over 10M rows / ~200-SKU-category vocabulary the scan visits
millions of terms where Lucene visits thousands.

**Approach**: port the `AutomatonTermsEnum` seek-ceil pattern onto our trie readers.
- `TrieTermsDictionaryReader` already exposes the required primitive: `ceiling(ByteComparable)`
  (`disk/v1/trie/TrieTermsDictionaryReader.java:117`; note the documented non-idempotence) plus
  ordered iteration.
- Implement a `run/step`-driven walk: accept-state check per visited term; on mismatch compute the
  next candidate via the compiled automaton (Lucene's `ByteRunAutomaton` + transition sorting, as in
  `org.apache.lucene.index.AutomatonTermsEnum.nextString()`), then `ceiling()` to it instead of
  `next()`. Terms are stored byte-comparable-encoded — the automaton must run over the same byte
  space the trie is sorted by (the existing bounded scan already solved the encode/decode question;
  reuse its convention).
- Apply the same strategy to the memtable analog (`memory/TrieMemoryIndex`) if its trie exposes a
  ceiling/tail-iterator primitive; otherwise leave memtable as bounded scan (memtables are small)
  and state so.
- The `ExpansionsBudget` must now count *visited* terms (post-skip), preserving its role as a
  correctness/DoS guardrail while no longer being the effective performance ceiling; `CommonName`
  linear-scan fallback stays for automatons Lucene classifies as non-skippable (e.g. leading-`%`
  patterns still skip poorly in the worst case — the win is data-dependent and that is fine).

**Acceptance**:
- Ground-truth equivalence (existing master pattern): every automaton shape (full LIKE variants,
  `fuzzy`, `regexp`, `wildcard`) ≡ `ALLOW FILTERING` across the memtable/flushed/compacted matrix,
  randomized corpus with overwrites/deletes.
- A unit test asserting *visited-term counts* drop: for a seekable pattern over a synthetic
  dictionary, the seek-skipping intersection must visit strictly (and materially) fewer terms than
  the term-range size — this pins the optimization, not just correctness.
- Expansion-budget semantics tests updated (budget exhaustion still throws, per-query sharing kept).

## FU-2 — Batched sequential COLUMN_VALUES scan for metric pushdown

**Evidence**: `GROUP BY category` + `count/sum/avg/min/max(price)` in `mode:'index'` p50
**2 109 ms vs OpenSearch 170 ms** (report §5.2) on a fully-compacted, provably-clean 10M-row view —
so the entire cost is the metric join, not staleness handling.

**Root cause**: the metric join in `aggregation/GroupScanExecutor` resolves each group posting
individually against `ColumnValuesReader` (`disk/v1/ColumnValuesReader.java`): `hasValue(rowId)`
performs a *file seek + 8-byte read* into the presence bitmap per row (`:125`), and `get(rowId)`
is a random-access `BlockPackedReader` lookup that re-decodes block state per call. For 10M rows ×
(1 presence probe + 1 value read) × merged-postings ordering, per-call overhead dominates. OpenSearch
reads Lucene doc-values as sequential block-decoded columns.

**Approach**: exploit that postings deliver segment row ids in **ascending order** per segment.
- Add a batched/streaming access path to `ColumnValuesReader`: a cursor that, given an ascending
  rowId stream, reads the presence bitmap in cached 64-bit words (one `readLong` per 64 rows, or a
  block of words at a time) and decodes packed-value blocks once per block, serving all rowIds that
  fall inside the current block from the decoded buffer. No per-call `seek` when the target is in
  the already-buffered range.
- Restructure the executor's metric fold to drive that cursor per (segment × metric column) in
  posting order, batching rowIds (e.g. `int[1024]` chunks) instead of per-posting virtual calls.
- Keep the existing random-access `get`/`hasValue` untouched for the conflict-diversion paths;
  the cursor is an additive fast path. Semantics (staleness diversion, fingerprint validation,
  Kahan folds, null handling via presence bitmap) must be byte-identical in results.

**Acceptance**:
- Ground-truth equivalence: `mode:'index'` ≡ `mode:'rows'` ≡ `ALLOW FILTERING` for all metric
  aggregates, including null-bearing columns (presence bitmap), across memtable/flushed/compacted,
  with overwrites/deletes forcing the diversion paths.
- A unit test on the cursor itself: ascending-access over synthetic data ≡ random-access `get()`
  results, plus an assertion that sequential access performs ≤ 1 bitmap word read per 64 rowIds
  (instrumentable via a counting wrapper on the input), pinning the I/O reduction.
- Microbench (JMH under `test/microbench`, consistent with existing SAI benches) comparing
  per-rowid vs batched fold on a large segment — numbers recorded in the commit message.

## FU-3 — Candidate-materialization overhead for prefix / string-range (future)

`like-prefix` 77 ms and `string-range` 105 ms vs OpenSearch ~8.4 ms (report §4) despite the trie
serving both ranges natively. The cost is per-candidate row materialization + post-filtering for a
`SELECT id` query. Ideas (not scheduled): index-only execution when the selection needs only the
primary key and the staleness analysis proves the view clean (reuse FU/W1 `StalenessDetector`
machinery for *search*, not just aggregation); batched primary-key resolution. Deliberately not in
scope now — it changes the correctness backbone (post-filtering) rather than an isolated hot path.

## FU-4 — Planner costing / admission control for automaton scans (future)

One 7-second wildcard starved all 16 workers in the mixed text run (report §7.2). After FU-1 the
worst case shrinks but remains data-dependent. Ideas (not scheduled): cost automaton leaves in
`plan/Plan.java` using dictionary size × skippability class instead of a flat estimate; a per-query
"expected visited terms" admission check against the budget *before* execution; concurrency
isolation for scan-class queries. Revisit after FU-1 numbers are in.

## Execution

- One implementation agent plans and implements **FU-1 then FU-2**, one commit each
  (`opensearch-catchup PERF-FU1: …`, `opensearch-catchup PERF-FU2: …`), tests in the same commit,
  suites run one at a time under JDK 22.
- Each commit is reviewed by the patch-reviewer agent; findings fixed and re-reviewed, up to
  3 iterations per patch (`review-fix(<sha>): …` commits), aborting to the user if still not
  approved after the third round.
- Performance re-run of the 10M benchmark is explicitly deferred (will be a later step).
