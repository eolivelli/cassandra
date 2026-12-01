# What reviewers look for

What the reviewers of this codebase push back on, beyond "it has tests and compiles". Every point
was raised in review threads of merged PRs (2024-12 to 2026-12); PR numbers (datastax/cassandra) are examples
to read when in doubt. Sections are roughly ordered by how often the point blocked a merge.
Area-specific expectations are in [subsystems.md](subsystems.md).

## 1. Semantics before mechanics

- **Indexes and implementation choices must not change query results.** Adding, dropping or picking
  a different index, or an index option (analyzer, normalization), may make a query rejected or
  slower, never change which rows come back. Restrict a feature to the cases where that holds; the
  general case needs its own design (#2746, #2616). The legacy analyzer on `=` is not a precedent.
- **Keep each layer to its job.** The CQL layer describes *what* the query means; it must not know
  *how* an index serves it. Index-specific validation goes through the `Index` API, not into
  `cql3` (#2746, #2616). The same holds for core classes (CFS, `IndexMetadata`, `SSTableReader`):
  per-index behaviour is a method on `Index` that each implementation answers, not an `instanceof`
  or "is vector" check (#1724, #1539, #1644, #1710).
- **Results and scores must not depend on where the data sits** (memtable vs sstables, one vs many
  sstables, an extra restriction) nor on non-deterministic index choice (#1776, #1802, #1718).
- **Handle a situation once, at the right place.** Validate user input on the coordinator and
  return the error to the client; do not also handle it on replicas, and never log user errors at
  WARN there (#2616, #2719). Exception: version and feature checks stay on replicas too, since a
  replica can run a different version than the coordinator (#2243, #2459).
- **A state reachable in production gets a proper error, not an `assert`**: assertions are off in
  production and in CNDB. Use a user error (`InvalidRequestException`) for user-triggerable states,
  `Preconditions` where a violation means corruption ("crashing on null is way better than corrupting
  the data") (#1423, #1751).
- **Do not make results depend on node-local settings that can change** (a max term size, a
  property that differs between nodes or restarts) (#2616).
- **Match the previous product line** (the older maintained branch users upgrade from: timeouts,
  defaults, error behaviour, metrics), unless the PR says why it differs (#2832, #2801, #2649).
- **Ship user-visible syntax complete.** Do not release half a syntax (e.g. LIKE without ESCAPE)
  whose later completion would change released semantics (#2616).

## 2. Fix causes, in one place, in the shared code

- **Fix the root cause, not the symptom.** A clamp, a retry or a variant method that works around
  inconsistent shared code is rejected: it changes behaviour in ways that are hard to detect. Fix
  the shared code, and bring in its maintainer (#2801: clamped negative latencies, fixed by using
  the precise clock; #2616: a trie byte-comparison bug worked around with new methods, fixed by the
  maintainer in two lines).
- **No near-copy of an existing method with slightly different behaviour.** Fix or extend the
  original; the old one stays callable and is now wrong (#2746).
- **A fix to one implementation goes to all siblings**, preferably in the shared base class (all
  memtable variants, all stages) (#2520, #2540).
- **When merging duplicated copies or moving code, list every behaviour change it causes** in the
  description, and decide each one deliberately ("which copy was kept" is not a decision) (#2308).
- **New code must not repeat known flaws of the code it copies.** Fixing the old copies can be a
  separate issue; the new code must be right at merge (#2122).
- **Do not bolt special cases onto an abstraction**: put the case where similar ones are handled,
  not in a side field. Reviewers count special cases; "X is treated differently from everything
  else" is the outcome they resist most (#2746).
- **Follow the convention of the subsystem**, not just the nearest file (an enum the base class
  uses rather than a boolean; the encoding other types use). If a new approach is better, move the
  old paths to it (#2746).
- **Reuse what exists**: a top-K selector, `Duration`, hashers, flush/compact test helpers,
  versioned test bases, iteration-checking helpers. Hand-rolled duplicates are a red flag.
- **No hidden coupling.** Do not leave a check half done in one method and rely on another to
  compensate; do not keep a "default" global once the value became scoped (e.g. per-keyspace SAI
  version) (#2066, #2041). A reliance on distant ordering is stated in a comment where it is used
  (#1700).
- **Fewer fields, fewer knobs.** Reuse an existing field or plan. Do not add a property, limit or
  checkpoint when an existing mechanism (the query timeout, the lifecycle) already bounds the work
  (#2616, #2718, #2779). Two settings that behave the same are one setting too many (#2225). A cheap
  `-D` to tune a new heuristic is acceptable; new yaml/`Config` options are not (#1883). Properties
  kept for an unproven need default to disabled/unbounded (#2373). Do not add an MBean just to toggle
  a property (#2044). Remove dead options rather than `@Deprecated` them (#2153).
- **Boolean parameters become enums** when unreadable at the call site (`toString(true)` →
  `Privacy.REDACT`), and a new safety check gets a mode enum (NONE/WARN/ABORT) (#2448, #2008, #1993).
- **No `default` methods on internal interfaces just because most implementations share them**: a
  default lets the next implementation skip thinking about it (#2667).
- **Complexity must pay for itself**, even with numbers: reviewers revert optimizations whose gain
  does not justify the code (#2695, #2667).

## 3. Scope

- **One logical change per PR.** Bug fix and optimization in separate PRs; an optimization the
  feature does not need goes to its own ticket (#2746, #2719 as a "future note"). Touch only the
  files the change concerns (#2747). No unrelated rewording or cleanups (git history noise).
- **Closely related regressions found in review** may be fixed in the same PR, with a test, after
  agreeing with the reviewer (#2832); otherwise open an issue.
- **Upstream (Apache) code stays as upstream has it.** No restyling or Sonar fixes in ported code;
  every later merge would need manual work (#2810). Code meant to go upstream follows Apache rules
  (no `Stream` and no `var` in production code).
- **Code adapted from other OSS projects is credited** (source link, "modified" note) (#1592). Generic
  fixes to shared utilities also get an Apache JIRA (#2373).
- **Ports are checked for fidelity**: link the original change; include its tests, the later fixes
  to the ported code, and nodetool/config parts; do not silently revert branch-specific code; keep
  divergence minimal (no method extractions in ported code) (#2573, #2567, #2122). When the target
  branch already has a better fix, adopt it everywhere and keep branches identical (#2506/#2535).
- **Separable parts in separate commits** during review (API change, rename, behaviour change).

## 4. Performance and resources

- **Hot paths:** no per-row or per-term work that can be done once: an array comparison per term,
  a capturing lambda per call, a merge over all shards for a point lookup. Encode bounds and
  precompute up front (#2746, #2848, #2493).
- **No `java.util.stream` in production code** (Apache rule the fork follows); fine in tests
  (#2506, #2527, #2841).
- **Memory is bounded by what the query asks for** (LIMIT, page size), not by data size; several
  segments may be open in parallel. Unbounded memory per query is a blocker (#2746).
- **Long loops honour the query deadline**, also loops that produce no rows (skipping deleted
  data); measured from the coordinator's request time (#2846, #2693, #2832).
- **Production memory model:** tight max-direct-memory, so caches allocate native memory (#2805).
  Avoid fragmentation of direct buffers; do not pool mutable on-heap objects: "retention is a bigger
  problem for garbage collectors than churn" (#2308).
- **Performance claims need numbers**: JMH before/after, or an end-to-end A/B run on realistic data
  (#2767). Numbers do not excuse complexity (§2).

### Benchmarks are reviewed like production code

- Realistic sizes (about 1M rows, LIMIT around the 5000 page size), varied term cardinality.
- They must reproduce the ticket's scenario (hold a read open, block barriers); base and patch
  looking the same proves nothing (#2804).
- Assert what they claim to measure (no unexpected flush, data in exactly one sstable); run with
  assertions on (`tools/bin/jmh` does) (#2746, #2804).

## 5. Correctness details that get checked

- Inclusive/exclusive and `null` bounds (state `@Nullable`), reversed types, empty inputs, symmetric
  helpers, unsigned byte comparison.
- **A rejected or cancelled task carries an exception**: observers (CNDB's compactor) treat a `null`
  error as success (#2266, #2416, #1342).
- **Do not keep a memtable reachable** from scheduled tasks or callbacks; do not put per-operation
  temporary state into shared index structures (#1724, #1200).
- **Comparisons must not depend on lazy-load state** (token vs full key), or ordering breaks
  transitivity (#2157). When dropping thread safety, enforce confinement with an assert and say
  `@NotThreadSafe` (#2153). Unbounded retry loops get a cap and logging (#1700).
- **Release resources and state on every exit path**: latches, locks (`unlock` in its own
  `finally` when the work can throw), transactions, ref-counted off-heap objects (#2714, #2656,
  #2308, #2562). Futures always complete; propagate the original cause (#2814).
- **Exceptions:** catch the whole family the call can throw (write timeout *and* write failure),
  `Exception` vs `Throwable` deliberately with a comment, `JVMStabilityInspector` before swallowing
  (#2525, #2814). An allocation failure must never surface as sstable corruption (#2629, #2662).
- **Asserts vs fallbacks:** assert internal invariants; `Preconditions` on public methods; a
  fallback hides bugs, so assert in tests and fall back only in production. Environment failures
  (an optional native library) are the exception: fall back, log, and offer a switch (#2225, #2434).
- **Concurrency idioms:** register on a wait queue before checking; no listener calls inside
  `ConcurrentHashMap.compute`; `volatile` for fields read without the lock; expensive work before
  taking a shard lock; off-heap data valid only under its `OpOrder` group; static caches keyed by
  schema objects use weak keys (#2662, #2628, #2308).
- **Do not silently turn off a safety or security mechanism** to work around a platform issue
  (SecurityManager on JDK 22): fail, or make the feature itself disableable (#2452). A feature must
  not skip itself under a production-default setting (early open is always on outside CNDB) (#2008).
- **Config edge values:** 0, negative, contradictory combinations; validate once, fail with a clear
  message; warn when a setting silently disables a feature (#2656, #2662, #2671).
- **Version checks:** DS messaging versions are numbered above Apache ones, so `>=` checks are
  wrong; the minimum cluster version is `NULL_VERSION`, not `null`, while unknown (#2697, #2696).
- **Metrics measure exactly what their name says**, once, where the operation runs, with the
  precise clock (#2649, #2801). Regression-prone metrics get tests for 0, 1 and N (#2539).
- **Know what a value measures** before using it (per data directory vs per node) (#2720).
- When you depend on a library's private constant or behaviour, add a test that fails if it changes
  (#2767).

## 6. Compatibility, upgrades and operations

- **On-disk and wire changes survive a rolling upgrade**, and the PR says how: gate the new
  behaviour behind a flag (default off, enabled after the upgrade), make receivers tolerate unknown
  components, state which release combinations can run together (#2434, #2368). New opt-in on-disk
  behaviour gets a new format version, not a changed one (#2527, #2529).
- Formats already written (sstable header type strings, on-disk layouts) are frozen; document the
  contract on both writer and parser (#2506).
- **New behaviour gets a production escape hatch**, and its defaults are safe alone; the default
  keeps the old behaviour (#2434, #2225). New safety checks default off in CC; CNDB enables them per
  service (#2008). A default change that hits every CNDB tenant at once gets reverted (#2449).
- **New validation must not break existing schema objects**: apply new limits only to new,
  non-internal creations; where existing objects may exceed them, log instead of failing (#1633,
  #1539, #1623, #1576).
- **Machine-read formats are an interface**: compaction-log JSON fields, nodetool output (#2252).
- **CNDB extends and overrides this code**: second instances of "singletons" (a second chunk cache),
  subclasses of handlers and tasks, calls to methods you may want to narrow. Check its usage before
  narrowing visibility, adding statics or asserting lifecycle invariants (#1495, #1342, #1295). Public
  code with no caller here says it is API for CNDB (#1914, #1995). CNDB-only concepts (shallow
  sstables) are fixed in CNDB (#1700).
- **Plugin/SPI hooks** (interceptors, mutators, decommission hooks) need a written failure contract
  and bounded side effects when the plugin keeps failing (retries, hints, map growth), plus an
  operator way out (#2518, blocked until fixed).
- Configuration: system properties in `CassandraRelevantProperties` (grouped, alphabetical), named
  `cassandra.…` after what they do (not `dse.…`, not an algorithm nickname), aligned with newer Apache
  names, never raw `System.getProperty` (#1724, #1612, #2172); guardrails use the ASF
  `_fail_threshold` suffix (#1562); operational knobs are changeable at runtime (JMX for HCD, a setter
  for CNDB) (#1724); say whether a property is dynamic; new `Config` fields get javadoc and a
  `cassandra.yaml` entry; renamed keys use `@Replaces` with a converter (#2225, #2649, #2671, #2707).
  Changed defaults get a comment saying why (#2837) and are flagged to downstream teams (#2514).
- `NEWS.txt` and docs describe the change **relative to the base branch**, short. A new class
  reachable from config goes in `DatabaseDescriptorRefTest.validClasses` (#2640); a new JMX
  interface must pass `JMXStandardsTest` (#2699); a CQL grammar change includes cqlsh completion
  (#2595).
- New metrics, properties and log changes get release/operability notes in the CNDB issue: how to use
  them, surprising semantics, log-size impact (#2132, #2172, #2153).
- Log redaction: user values are redacted in logs (slow-query logger, warnings), not in tracing or
  test messages (#2038, #2114, #2448).
- Think about downstream consumers (CNDB, HCD) with the same pattern or a profile depending on a
  default, and about behaviour right after an upgrade (#2720, #2514).

## 7. Tests

- **A cheaply testable fix comes with a test reproducing the original problem**; bug-fix PRs often
  start with the failing test as the first commit (#2156, #1799, #1751).
- **Do not change production code to make an unrealistic test pass**; make the test mimic the real
  state. No test-only code in production classes unless Java leaves no choice (#1816, #2445).
- **A test must fail without the fix and exercise the path it claims.** Checking that an option is
  *set*, or that results are right, proves nothing for optimizer options; use counters or Byteman
  (#2671, #2657, #2705). No fixed sleeps: wait on a condition with a deadline (#2705, #2656).
- New query features go through the **randomized full-lifecycle suites**; cover memtable, flushed
  and compacted states, and on-disk index versions with the versioned bases where behaviour depends
  on the version (LATEST alone is a moving target) (#2746, #2617, #2638). Include static columns
  in SAI tests (#2559, #2579).
- Cover combinations: aggregates, inequality, `ORDER BY`/ANN/BM25, empty results, index hints
  (distributed test).
- Randomized tests: data large enough for multi-block/segment paths; generators that cannot produce
  cases the test did not intend; comments and names that say what varies (#2435).
- A "found a bug once" test either shrinks to the minimal regression or becomes a real randomized
  test with an oracle (e.g. the same query without indexes, using `ALLOW FILTERING`); data comes from a
  seeded `Random` / `SaiRandomizedTest`, not hand-rolled mixers or the clock (#2287, #2045).
- Test code prefers plain duplication over abstract test hierarchies with `@Test` in a base class
  (#2444). Restore global state (partitioner, `QUERY_OPT_LEVEL`, properties) after tests (#1944,
  #2115, #1612). Tests that toggle a cached hot-path property are split per value, not hacked with
  reflection (#1482).
- Run SAI tests through the coordinator path (`CQLTester`), not `executeInternal`, unless checking a
  replica-side exception (#1564, #1638).
- Assert outcome *and* cause, exact counts (`hasSize(1)`, not `isNotEmpty`) (#2814, #2525).
  Assertion messages carry the offending value (#2157, blocked).
- CI hygiene: tolerate all legitimate outcomes under contention; keep a class under the 480 s fork
  timeout (split by version); set system properties in `static {}` or before
  `daemonInitialization()`; truncate between tests sharing a table (#2832, #2583, #2656, #2717).
- Put tests in the class whose topic they match; write them like their neighbours.

## 8. Readability

- **Names that cannot be read backwards** (`REJECT_ALL`, not `ALL`); same concept, same name; rename
  names that became false. Reuse the class name inside a version package rather than inventing
  "Optimized…" (#2719, #2746, #2122). Rename sprees on old, widely used methods are not required.
- No `null` meaning "matches nothing": use a sentinel.
- **Interfaces document their contract**: statefulness, thread safety, what may be retained, bounds
  inclusiveness, out-of-range behaviour (#2122). Javadoc explains rather than restating the name,
  and is updated when the code changes (broken links, stale `@param`) (#2505, #2435).
- Design docs next to the code (`*.md` for tries, memtables, UCS) are reviewed against the constants
  and must cover new features (#2308, #2493).
- Comments make sense to a reader of the final code: no references to previous versions or absent
  alternatives, no line numbers, no ticket context the reader lacks, no questions to reviewers. A
  TODO links an issue. Explain why an obvious optimization was not done (#2196, #1669, #1873).
- Exceptions carry the resource (sstable, index id), not only log lines (#2122). Derive counts
  from their source instead of magic numbers (#2122, #1539).
- Project code style: Allman braces, 120 columns, no column alignment, no one-line builder methods;
  check the diff on GitHub, not only in the IDE (#2527). In existing files follow their javadoc
  style (`///` and `/** */` are both accepted).
- Smallest visibility, `@VisibleForTesting`, no unused imports or fields, no nested ternaries.
- Logging: lines identify the resource; NoSpamLogger for frequent WARN/INFO, but a level-guarded
  plain logger for debug/trace on hot paths (NoSpamLogger is costly); debug logs in hot code become
  trace; a debug stack trace needs a reason (#2601, #2575, #2837).
- Base-class and API names get more scrutiny than private code: `estimate…` vs `get…` says whether a
  value is exact; `DEFAULT` for a default implementation; one throwing validation entry point rather
  than several boolean `isValidX` (#1520, #1802, #1443, #1605).
- New files carry the IBM license header (older PRs asked for a DataStax one: outdated); code copied or extracted from Apache/OSS files keeps the
  ASF header (#2531, #2579). `CHANGES.txt` is for Apache tickets only.
