# perf-parity — Cassandra (this branch) vs OpenSearch benchmark harness

`perf-parity` runs identical, deterministic workloads against **(a)** a single-node Cassandra launched
from this checkout's build (the `opensearch-catchup` branch, with its SAI text/nested/aggregation query
extensions) and **(b)** a single-node OpenSearch (`opensearchproject/opensearch:3.6.0`) in Docker, and
reports latency histograms (HdrHistogram) and throughput in both human-readable and JSON form.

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
  ~0.1–1% of rows). Reports write throughput + latency histogram.
- **run** is the mixed phase: writes (50% overwrite a random existing id, 50% append a new id), point
  reads by random id (Cassandra `SELECT ... WHERE id = ?` vs OpenSearch `GET /<index>/_doc/<id>`), and
  searches drawn round-robin from the workload's query set. `--rows N` must match the loaded id space.

## Workloads and their query sets

All searches are bounded (CQL `LIMIT 100` / OS `"size": 100`; aggregations return bounded bucket sets).

| workload | Cassandra search set | OpenSearch twin |
|---|---|---|
| `text` | `LIKE 'p%'`, `LIKE '%mid%'`, `: any(...)` (OR), `: '...'` (AND), `: phrase(...)`, `: fuzzy(t, 1)`, string range | `prefix`, `wildcard`, `match` (OR), `match` operator=and, `match_phrase`, `fuzzy` fuzziness=1, `range` on keyword |
| `nested` | UDT path `addr.city = ...`, UDT path `addr.lat` range, `people CONTAINS ELEMENT (city = ... AND age >= ...)` | `term`/`range` on dotted object paths, `nested` + bool-must (same-element semantics) |
| `aggregation` | `GROUP BY category` with count/sum/avg/min/max, `FACET terms(brand, 10)`, `FACET histogram(price, 50)`, `FACET range(price, 0, 100, 250)` | `terms` agg + metric sub-aggs, count-only `terms` agg, `histogram` agg (`min_doc_count: 1`), `range` agg |

The `GROUP BY` runs in aggregation mode **'rows'** by default: it is always exact and has no
restrictions. Mode `'index'` (index-pushed partial aggregation) additionally requires CL
`ONE`/`LOCAL_ONE`/`NODE_LOCAL`, the GA index format, non-analyzed grouped column and fixed-width numeric
metric columns (see MIGRATION.md), so it is opt-in: `--cassandra-aggregation-mode index`.

## Output

Every phase prints a 10-second interval progress line, then a final aligned table (per op type: count,
achieved ops/s, errors, p50/p90/p99/p99.9/max ms) and writes to `--report` (default
`perf-parity-reports/`):

- `report-<engine>-<workload>-<timestamp>.json` — config echo + per-op stats + percentile list
  (p50/p75/p90/p95/p99/p99.9/p99.99/max);
- `report-...-<op>.hgrm` — the raw HdrHistogram percentile distribution per op type (milliseconds).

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
