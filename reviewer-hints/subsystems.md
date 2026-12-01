# Area-specific expectations

Facts and expectations that reviewers stated for specific areas. Check the code before relying on a
detail: these reflect review threads up to December 2026. Changes to tries, memtables and other
shared low-level structures wait for that area's maintainer.

## SAI

- Literal ranges and LIKE are served only by indexes without an analyzer; `=` keeps its legacy
  analyzer behaviour, configurably (#2746, #2616).
- `PrimaryKey` may stand for a set of rows (partition-aware keys, static clustering, token-only).
  Iterators may return false positives (post-filtering follows) but never false negatives; an
  anti-join turns right-side false positives into false negatives, so never skip a whole partition
  on an imprecise key. `STATIC_CLUSTERING` ≠ `EMPTY`; deferred keys can become static when loaded,
  so call `clustering()` (#2435).
- Static-vs-wide key ordering bugs recur: include static columns in tests (#2559, #2579).
- Do not rely on a cached `IndexDescriptor` during a build (concurrent unload) (#2531).
- Validate components against the intended version, not the default (#2566).
- Opt-in behaviour gets a new on-disk version (e.g. FB) rather than changing an existing one;
  features that avoid a new version or messaging change say so in NEWS (#2529, #2746).
- Abort checks use the coordinator's global time; the slow-query logger records aborted queries;
  `toCQLString` includes optimizer options (#2693, #2799).
- Fork SAI metric/JMX names differ from upstream; timers report in microseconds; changing trace
  formats breaks `TraceTest` (#2698, #2713).
- Error messages for SAI-only limitations name SAI (#2627).
- Mixed SAI versions coexist with no time bound: semantics must hold for old segments (use
  `IndexFeatureSet`); all per-sstable components stay in one version; filter test versions by feature
  (`indexFeatureSet().isRowAware()`), not by literal (#1802, #2243, #2249). The non-row-aware AA format
  is still in production: test queries mixing AA and row-aware indexes (#2066).
- `SegmentMetadata` row ids cover only indexed rows: NOT/complement logic at segment level misses rows
  (#2112). Do not mutate per-query state from per-segment code (#1802).
- Failure-injection and metric tests set `QUERY_OPT_LEVEL = 0` (the optimizer may drop the index)
  (#1784, #1778). `SAITester` enables term stats, unlike production (#2427).
- Test collections and analyzed indexes, not only scalars (#1695, blocked until a compaction bug was
  found). Analyzers reset on a duplicate of the caller's buffer (#1548).
- Index names are bounded by the file-name length (#1539, #1633). "Fake" index contexts of filtering
  queries must not register metrics (#1484).
- BM25: readers are per query; document lengths use persisted total term counts; scores identical
  across memtable/sstables (#1622, #1686, #1776).

## Vector / ANN

- Recall thresholds must not encode version assumptions (FA is excluded from test versions; FusedPQ
  needs hierarchy and parallel graph writing) (#2583, #2617, #2732).
- Recall regressions are reproduced on realistic data (millions of vectors, hundreds of dimensions)
  (#2638). Flush and compaction PQ paths must agree (#2603).
- Do not depend silently on JVector internals (#2767). Disk-usage regression tests across JVector
  versions, with bounds as tight as possible and failing when a new version is added (#2527, #2045).
- The jvector on-disk format is tied to the SAI version; bumping a written format is two-phase
  (readers one release before writers) (#1760, #1737). Vector features follow the index version, not
  system flags (#2440).
- Random vectors are not valid for recall assertions; use real datasets (#2030, #2144). A feature on
  by default needs a smoke test proving it does something; experimental features stay off (#2042).
- Copy reused `VectorFloat` objects before storing them; `copy()` of a stateful reader is independent
  (#1586, #2030). `ramBytesUsed` counts PQ and compressed vectors (#2222).

## Tries and memtables

- `skipTo` is forward-only; bytes compare unsigned (#2616). Mapper contracts are documented; expose
  `Trie`, not `Cursor`, outside the package (#2717).
- Recycled cells are freed only after `completeMutation` and the barrier; sparse-node children are
  never deleted in place (#2308). Compare markers read back with `equals`, not identity (#2768).
  Tie-break equal deletion times by deletion kind (#2811).
- Point lookups go to the owning shard (#2848). No blocking allocation under a shard lock (#2520).
- A fix covers all memtable variants; the trie memtable must stay mergeable upstream without the
  stage classes (#2520, #2308). Heap accounting must not drift negative (#2586).
- Always pass the `ByteComparable.Version` explicitly (#1504). Upsert transformers never return null
  (#1751).
- Benchmarks of recycling must hold a read open (#2804). `TRIE_DEBUG` is set before
  `daemonInitialization()` (#2717). Design `.md` files are updated with the code.

## Compaction (UCS)

- `flushSizeOnDisk` is per data directory; distinguish shard-set and local-space coverage; CNDB has
  parallel code (#2720, #2723).
- New options are documented in `UnifiedCompactionStrategy.md` (#1873). CNDB shows progress only
  through `ActiveOperations`: composite compactions report one entry with the total size (#1526).
  Parallel tasks share one transaction (no early open) (#1342).
- Time buckets must not strand sstables; parse syntax stays readable; use the existing `Duration`
  (#2493).

## Streaming, sstable components, repair

- New components and zero-copy streaming need mixed-version safety; prefer one generic versioned
  component over one per algorithm (#2434).
- Scrub uses the configured checksum (#2442).
- `internode_streaming_tcp_user_timeout` must cover at least two keep-alive periods; changed
  defaults trip `LoadOldYAMLBackwardCompatibilityTest` (#2837).

## Chunk cache, buffers, encryption

- Allocation failure must not become corruption; overflow headroom configurable (#2629, #2662).
- Encrypted/holed files: pad after encrypting, prove stale data cannot be read, seeking past EOF
  errors, a chunk's key matches its header (#2667, #2547, #2688).
- Do not assume sstable names are unique (restore, rebuild, generation-based names); invalidate the
  chunk cache on file reuse without defeating early open (#1495).
- Temporary files go through `tmpFileFor`, so CNDB does not load them remotely (#2133).
- `CompressionMetadata` is ref-counted with off-heap memory: every open has a close (#2562).

## Commit log, hints, batchlog, Paxos

- Hooks CNDB overrides must not stop replay futures from completing (#2814). Synchronize discard
  against interrupts; shut the segment allocator down gracefully (#2683, #2523).
- Keep the log when hints are dropped for unknown tables; bounds-check raw buffer parsing (#2622).
- Batchlog replays run on two replicas; truncate drops mutations; hook state does not survive a
  restart (#2518).
- Paxos commit paths catch timeout, failure and interrupted; Paxos v1 and v2 stay at parity, tests
  parameterized by version (#2525, #2649).

## Messaging and topology

- Store the agreed messaging version, not the local one; `EndpointMessagingVersions` is shared between
  inbound and outbound (#1621). A messaging bump needs CNDB updates (#1562).
- The messaging layer drops by design; retries live higher up (#1507).
- A single-node cluster must not report "upgrading" forever (#1458).

## Timeouts and aggregation

- Aggregation sub-pages get a fresh request time; the native-transport timeout must not apply deep
  into aggregations; `GROUP BY` with `OFFSET` creates several pagers (#2832).

## Metrics and sensors

- CNDB uses Micrometer only; histograms are costly there (#2225, #2577). Histograms with
  DSE-compatible boundaries reject negative values (#2801).
- New caches expose hit rate and resize; new metrics ship with dashboard changes (#2225, #2706).
- Define what counts (frozen UDT = 1 cell, non-frozen = one per field) (#2564).
- Non-`ReadCallback` callbacks must still be tracked by sensors (#2815). Sensors come from
  `SensorsFactory`, cover every request type (#1295).
- Query-kind metric categories are disjoint so they stack; per-table counters on by default, per-query
  histograms off; no double counting against existing dashboards (#2015, #1969, #1983).
- New SAI metrics get tests for drop-index cleanup and flush vs compaction states (#2222, #2220).
- Take a read-ordering group before iterating a memtable for a metric; prefer estimates (#1604).

## Compaction errors

- Corruption and OOM go through `JVMStabilityInspector` (C* does not kill on OOM, CNDB does); catch
  `FSError` separately where a filesystem failure is non-fatal (#1856, #1901, #1576).

## Configuration, guardrails, build

- A new guardrail is added to CNDB's `GuardrailSchemaGeneratorTest` and tested with `GuardrailTester`
  (#1562).
- main-4.0 builds and runs on JDK 11: no newer JDK APIs there (#1497). Do not turn `AbstractType`'s
  anonymous comparators into lambdas (JAMM breaks on JDK 22) (#2131).

- Compression defaults go through the pluggable selector, resolved per keyspace (#2505).
- Guardrail `MaxThreshold`: 0 and -1 mean unlimited; changing `enforceDefault` alters HCD profile
  defaults (#2514).
- Shared dependencies match CNDB's version and scope; build changes are checked by someone who knows
  `build.xml`; keep the three `cassandra.in.sh` copies and the JDK option lists consistent (#2442,
  #2747).
