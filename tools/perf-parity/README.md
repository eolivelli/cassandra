# perf-parity — Cassandra (this branch) vs OpenSearch benchmark harness

`perf-parity` benchmarks **(a)** a single-node Cassandra launched from this checkout's build (the
`opensearch-catchup` branch, with its SAI text/nested/aggregation query extensions) against **(b)** a
single-node OpenSearch (`opensearchproject/opensearch:3.6.0`) in Docker, and reports latency histograms
(HdrHistogram) and throughput in both human-readable and JSON form. The **load** phase writes an
identical seeded corpus into both engines; the **mixed** phase runs identically *distributed* operation
streams — the op mix, id distributions and search-shape rotation match statistically, but thread
interleaving (a shared append-id counter, round-robin shape index) makes the exact op sequences
non-deterministic, so per-engine runs are comparable in aggregate, not byte-identical.

The paired query shapes are exactly the ones documented and parity-tested in
[docs/sai-parity/MIGRATION.md](../../docs/sai-parity/MIGRATION.md).

## Prerequisites

- `ant jar` has been run on this branch (the Cassandra server runs **from this checkout's build**:
  `build/dse-db-*.jar` + `build/lib/jars`). `ant perf-parity-build` builds the tool itself.
- A JDK able to run this branch's classes — **JDK 22** (the branch is built and tested with 22; the
  `bin/cassandra` scripts accept 11/17/22+, but the compiled classes require the build JDK). By default
  the server reuses the JVM that runs the tool; override with `--java-home`.
- Docker, with the pinned image pulled once: `docker pull opensearchproject/opensearch:3.6.0`.

## Quick start

```bash
export JAVA_HOME=/path/to/jdk22
ant jar perf-parity-build

# 1. engines up
tools/bin/perf-parity cassandra start            # generated isolated conf under build/perf-parity, 127.0.0.1:9042
tools/bin/perf-parity opensearch start           # docker container perf-parity-os on 127.0.0.1:9200

# 2. identical corpus into both engines (same seed → same rows)
tools/bin/perf-parity load --engine cassandra  --workload text --rows 100000 --rate 500
tools/bin/perf-parity load --engine opensearch --workload text --rows 100000 --rate 500

# 3. mixed phase against each engine
tools/bin/perf-parity run --engine cassandra  --workload text --rows 100000 \
    --mix writes=20,reads=40,searches=40 --rate 200 --duration 120 --warmup 15 --report reports
tools/bin/perf-parity run --engine opensearch --workload text --rows 100000 \
    --mix writes=20,reads=40,searches=40 --rate 200 --duration 120 --warmup 15 --report reports

# 4. compare reports/report-*.json (and the per-op .hgrm percentile files)

# 5. tear everything down (Cassandra workdir deleted, container removed)
tools/bin/perf-parity cassandra reset
tools/bin/perf-parity opensearch reset
```

## Commands

```
perf-parity cassandra start [--dir D] [--cassandra-home H] [--heap 4G] [--java-home J] [--wait-seconds 180]
perf-parity cassandra stop|reset [--dir D]
perf-parity opensearch start [--name perf-parity-os] [--image opensearchproject/opensearch:3.6.0]
                             [--port 9200] [--heap 1g] [--wait-seconds 180]
perf-parity opensearch stop|reset [--name N] [--port P]
perf-parity load --engine cassandra|opensearch --workload text|nested|aggregation --rows N
                 [--rate 500] [--threads 4] [--seed 42] [--report DIR]
                 [--host 127.0.0.1] [--port 9042] [--os-url http://127.0.0.1:9200] [--keep-data true]
perf-parity run  --engine ... --workload ... --rows N [--mix writes=20,reads=40,searches=40]
                 [--rate 200] [--threads 4] [--duration 60 | --ops N] [--warmup 10] [--seed 42]
                 [--report DIR] [--host ...] [--port ...] [--os-url ...]
                 [--cassandra-aggregation-mode rows|index]
```

- **cassandra start** generates an isolated config under the workdir (default `build/perf-parity`):
  a copy of `conf/` with `num_tokens: 1` and its own data/commitlog/hints/saved-caches dirs (via
  `cassandra.storagedir`), then launches `bin/cassandra` daemonized with a pidfile and waits for the CQL
  port. `stop` kills via the pidfile (SIGTERM, then SIGKILL after 60 s); `reset` = stop + delete the
  workdir. `--cassandra-home` may point at an extracted `ant artifacts` tarball instead of the checkout
  (its `lib/*.jar` layout is picked up automatically). Only one instance at a time (default ports/JMX).
- **opensearch start** runs the container with the same env toggles as the migration parity tests'
  `OpenSearchFixture` (`discovery.type=single-node`, demo config + security plugin disabled → plain HTTP).
  `stop` = `docker stop`; `reset` = `docker rm -f -v`.
- **load** truncates (unless `--keep-data true`) and writes rows `0..N-1`. Both engines get identical rows
  from the seeded generator (row id = sequential long; small vocabularies so searches stay selective at
  ~0.1–1% of rows). Reports write throughput + latency histogram; the throughput window closes before the
  final OpenSearch `_refresh`, so its one-off cost does not dilute ops/s. 25 consecutive write failures
  (engine down/unreachable) abort the load instead of grinding through the remaining rows.
- **run** is the mixed phase: writes (50% overwrite a random existing id, 50% append a new id), point
  reads by random id (Cassandra `SELECT id ... WHERE id = ?` vs OpenSearch
  `GET /<index>/_doc/<id>?_source=false`), and searches drawn round-robin from the workload's query set.
  `--rows N` must match the loaded id space; a corpus sanity check runs first and fails loudly if the
  engine was not loaded (Cassandra: point reads of sampled ids including `rows-1` — a full `COUNT(*)`
  would be slow at 10M+ rows; OpenSearch: `GET /<index>/_count >= rows` — more documents than `--rows`
  are tolerated because earlier mixed runs append ids beyond the loaded corpus).

## Workloads and their query sets

All searches are bounded (CQL `LIMIT 100` / OS `"size": 100`; aggregations return bounded bucket sets).

| workload | Cassandra search set | OpenSearch twin |
|---|---|---|
| `text` | `LIKE 'p%'`, `LIKE '%mid%'`, `: any(...)` (OR), `: '...'` (AND), `: phrase(...)`, `: fuzzy(t, 1)`, string range | `prefix`, `wildcard`, `match` (OR), `match` operator=and, `match_phrase`, `fuzzy` fuzziness=1, `range` on keyword |
| | *the Cassandra `text` schema also carries a trigram (`ngram` 3..3) sibling SAI index on `sku`, so `like-contains` runs through the FU-6 gram-intersection rewrite instead of a linear terms-dictionary scan — an **asymmetry**: OpenSearch keeps its plain `keyword` field + `wildcard` query with no extra index; switching OS to its `wildcard` field type (its own ngram-accelerated equivalent) is a fairness follow-up for the benchmark, not done here. The asymmetry cuts both ways: the sibling also adds write/storage cost to the Cassandra `text` load (per-row trigram postings on `sku` that OpenSearch does not maintain), so Cassandra-vs-OpenSearch load-throughput and data-size comparisons for `text` are deliberately skewed against Cassandra — and `text` load reports produced before the sibling existed (pre-FU6b) are not comparable with post-FU6b ones* | |
| `nested` | UDT path `addr.city = ...`, UDT path `addr.lat` range, `people CONTAINS ELEMENT (city = ... AND age >= ...)` | `term`/`range` on dotted object paths, `nested` + bool-must (same-element semantics) |
| `aggregation` | `GROUP BY category` with count/sum/avg/min/max, `FACET terms(brand, 10)`, `FACET histogram(price, 50)`, `FACET range(price, 0, 100, 250)` | `terms` agg + metric sub-aggs, count-only `terms` agg, `histogram` agg (`min_doc_count: 1`), `range` agg |

The `GROUP BY` runs in aggregation mode **'rows'** by default: it is always exact and has no
restrictions. Mode `'index'` (index-pushed partial aggregation) additionally requires CL
`ONE`/`LOCAL_ONE`/`NODE_LOCAL`, the GA index format, non-analyzed grouped column and fixed-width numeric
metric columns (see MIGRATION.md), so it is opt-in: `--cassandra-aggregation-mode index`.

## Output

Every phase prints a 10-second interval progress line, then a final aligned table (per op type: count,
achieved ops/s, errors, p50/p90/p99/p99.9/max ms; mixed runs additionally break the `search` row down
into one `search/<shape>` row per query shape — the aggregate SEARCH histogram mixes shapes with very
different cost profiles and is multimodal, so compare engines per shape) and writes to `--report`
(default `perf-parity-reports/`):

- `report-<phase>-<engine>-<workload>-<timestamp-millis>.json` — config echo + per-op stats + percentile
  list (p50/p75/p90/p95/p99/p99.9/p99.99/max); mixed runs carry the same stats per search shape under
  `ops.search.shapes.<shape>`. A name collision appends `-1`/`-2`/... instead of overwriting.
- `report-...-<op>.hgrm` — the raw HdrHistogram percentile distribution per op type (milliseconds), plus
  `report-...-search-<shape>.hgrm` per search shape in mixed runs.

The process exits non-zero (2) if the measured error rate exceeds 1%; the first 5 exceptions are printed.

## Caveats — read before quoting numbers

- **Relative, not absolute**: single-node engines on a laptop, default configs, one client process.
  Useful for comparing the two engines and spotting regressions, not for sizing production.
- **Rate limiting / coordinated omission**: a shared Guava RateLimiter paces all worker threads (defaults:
  500 ops/s load, 200 ops/s run — deliberately low for laptops; never run unthrottled). Latencies are
  **service times**: the limiter acquire happens outside the timed section, so queueing delay near
  saturation is not attributed to operations and high percentiles are understated when the engine can't
  sustain the target rate. Keep the rate well below saturation for meaningful histograms.
- **JVM warmup**: use `--warmup S` (default 10 s of `run`) — those ops execute but are excluded from
  histograms and throughput.
- **Visibility semantics differ**: Cassandra writes are immediately queryable; OpenSearch is
  near-real-time (default `refresh_interval`, ~1 s). `load` issues one explicit `_refresh` at the end;
  the mixed phase does not, which is each engine's natural operating mode.
- **Request-text parsing**: point reads are prepared (CQL) / GET (OS); writes and searches are sent as
  fresh statement/JSON text per request on both engines, so both pay per-request parsing.
- **Timeouts and retries are aligned**: the CQL driver runs with a 60 s read timeout and
  `FallthroughRetryPolicy` (no transparent retries), matching the OS HTTP client's 60 s request timeout
  with no retries — a stall in the 12–60 s range is an error sample on both engines, not an error on one
  and a driver-absorbed retry/success on the other. The launcher-generated `cassandra.yaml` also raises the
  **server-side** request timeouts (read/range/write/aggregation) to the same 60 s budget: the stock defaults
  (2–10 s) would abort slow requests server-side, converting Cassandra's latency tail into error samples
  while OpenSearch records the same stalls as successes. **When benchmarking a node the launcher did not
  configure, apply the same yaml overrides manually or the comparison is biased.**
- **Point reads carry no payload on either side**: CQL `SELECT id ... WHERE id = ?` vs OS
  `GET /_doc/<id>?_source=false` — both are existence checks, so neither engine is charged for
  serializing the document body.
- OpenSearch `GET /_doc/<id>` 404s (reads racing appends) count as misses, not errors — same as an empty
  CQL result.

## Tests

```bash
# unit (no external deps)
ant test -Dtest.name=DataGeneratorTest
ant test -Dtest.name=MixSchedulerTest
ant test -Dtest.name=RateLimitedRunnerTest
ant test -Dtest.name=ReportJsonTest
ant test -Dtest.name=CassandraConfGeneratorTest
# integration: in-JVM Cassandra (requireNetwork) / Docker OpenSearch (OpenSearchFixture)
ant test -Dtest.name=PerfParityCassandraIntegrationTest
ant test -Dtest.name=PerfParityOpenSearchIntegrationTest
```

The external `cassandra start|stop|reset` lifecycle is deliberately not exercised from JUnit (it forks a
full server); verify it manually with the Quick start above.
