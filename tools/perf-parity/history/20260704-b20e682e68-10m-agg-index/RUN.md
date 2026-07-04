# perf-parity run: aggregation @ b20e682e68

## Provenance

- **Git SHA**: `b20e682e68c2c75052cc06baeae8786c9240b5d4-dirty` — dirty files: `M tools/bin/analyzecompactionlog;?? tools/perf-parity/scripts/;`
- **Branch**: `opensearch-catchup`
- **Run date (UTC)**: 2026-07-04T21:27:12Z
- **perf-parity tool version**: same SHA as above
- **OpenSearch image**: opensearchproject/opensearch:3.6.0 (only if the opensearch engine ran; engines: cassandra)

## Configuration

- **workload**: `aggregation`
- **rows**: `10000000`
- **engines**: `cassandra`
- **load-rate**: `5000`
- **load-threads**: `8`
- **mix**: `searches=100`
- **rate**: `20`
- **threads**: `8`
- **duration**: `600`
- **warmup**: `60`
- **seed**: `42`
- **heap**: `4G`
- **aggregation-mode**: `index`
- **compact**: `1`
- **server-timeouts-ms**: `60000`
- **JVM_EXTRA_OPTS**: `-Dcassandra.sai.latest.version=ga -Dcassandra.sai.max_automaton_expansions=50000000`
- **JAVA_HOME**: `/home/eolivelli/.sdkman/candidates/java/22.0.2-oracle`

## Environment

- **cpu**: AMD Ryzen 7 7735HS with Radeon Graphics
- **nproc**: 16
- **mem**: 61Gi
- **uname**: Linux 6.17.0-35-generic x86_64
- **docker**: Docker version 29.1.3, build 29.1.3-0ubuntu3~24.04.2

## Results

### load / cassandra / aggregation (`report-load-cassandra-aggregation-20260704-220111-248.json`)

- config echo: `{"rows": "10000000", "rate": "5000.0", "threads": "8", "seed": "42"}`
- measured: 2000.63 s, total ops 10000000, errors 0 — **achieved 4998.4 ops/s vs target 5000**

| op / shape | count | ops/s | errors | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| write | 10000000 | 4998.4 | 0 | 0.222 | 0.271 | 0.495 | 3.481 | 144.383 |

### run / cassandra / aggregation (`report-run-cassandra-aggregation-20260704-221325-725.json`)

- config echo: `{"rows": "10000000", "mix": "searches=100", "rate": "20.0", "threads": "8", "duration": "600", "warmup": "60", "seed": "42", "cassandraAggregationMode": "index"}`
- measured: 601.41 s, total ops 10364, errors 0 — **achieved 17.2 ops/s vs target 20**

| op / shape | count | ops/s | errors | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| search | 10364 | 17.2 | 0 | 4.451 | 1849.343 | 1941.503 | 2105.343 | 2330.623 |
| search/facet-histogram | 2591 | 4.3 | 0 | 4.847 | 5.995 | 6.935 | 12.583 | 12.847 |
| search/facet-range | 2591 | 4.3 | 0 | 4.259 | 5.267 | 9.871 | 12.599 | 13.159 |
| search/facet-terms | 2591 | 4.3 | 0 | 1.761 | 2.499 | 3.157 | 9.775 | 10.207 |
| search/group-by-metrics | 2591 | 4.3 | 0 | 1838.079 | 1903.615 | 2026.495 | 2211.839 | 2330.623 |

### Data sizes

```
cassandra aggregation data-bytes-after-load 1777768733
cassandra aggregation data-bytes-after-compact 2712578123
cassandra aggregation data-bytes-after-run 1793228776
```

### Exact commands issued

```
/home/eolivelli/dev/cassandra/tools/bin/perf-parity cassandra reset
read_request_timeout: 60000ms
range_request_timeout: 60000ms
/home/eolivelli/dev/cassandra/tools/bin/perf-parity cassandra start --heap 4G
/home/eolivelli/dev/cassandra/tools/bin/perf-parity load --engine cassandra --workload aggregation --rows 10000000 --rate 5000 --threads 8 --seed 42 --report /home/eolivelli/dev/cassandra/build/perf-reports/20260704-fu-validation-agg
/home/eolivelli/dev/cassandra/bin/nodetool flush perfparity
/home/eolivelli/dev/cassandra/bin/nodetool compact perfparity
/home/eolivelli/dev/cassandra/tools/bin/perf-parity run --engine cassandra --workload aggregation --rows 10000000 --mix searches=100 --rate 20 --threads 8 --duration 600 --warmup 60 --seed 42 --cassandra-aggregation-mode index --report /home/eolivelli/dev/cassandra/build/perf-reports/20260704-fu-validation-agg
/home/eolivelli/dev/cassandra/tools/bin/perf-parity cassandra reset
```

## Comparison with previous run

**Purpose of this run: validate PERF-FU2** (batched sequential `COLUMN_VALUES` scan for metric
pushdown, commit `dbfa1b471f`, merged in `d1b469e5c3`).

No comparable history entry exists yet (first entry under the history mechanism for this label).
Baseline is the pre-history 10M report's "extra phase": **`363574b832`**
(docs/sai-parity/PERF-10M-REPORT.md §5.2; raw JSON
`build/perf-reports/10m/report-run-cassandra-aggregation-20260704-152739-908.json`), identical
parameters and identical extra-phase setup (searches-only mix, 20 ops/s target, 8 threads,
600 s + 60 s warmup, seed 42, flush + major compaction after load, server read/range request
timeouts raised to 60 s, `--cassandra-aggregation-mode index`). Delta = this run (`b20e682e68`)
vs baseline (`363574b832`); Cassandra only — OpenSearch was not re-run (unchanged by the patches).

| shape | baseline p50/p90/p99 ms | this run p50/p90/p99 ms | delta p50/p90/p99 |
|---|---|---|---|
| **group-by-metrics** | **2109.4 / 2195.5 / 2455.6** | **1838.1 / 1903.6 / 2026.5** | **-12.9% / -13.3% / -17.5%** |
| facet-terms | 1.82 / 2.49 / 2.87 | 1.76 / 2.50 / 3.16 | -3.3% / +0.2% / +10.0% |
| facet-histogram | 4.80 / 5.96 / 6.64 | 4.85 / 6.00 / 6.93 | +0.9% / +0.7% / +4.5% |
| facet-range | 4.17 / 5.17 / 5.91 | 4.26 / 5.27 / 9.87 | +2.2% / +1.9% / +67.0% |
| achieved total rate | 15.0 / 20 ops/s | 17.2 / 20 ops/s | +14.9% |

**Verdict — FU-2 is a real but modest end-to-end win.** `group-by-metrics` improved ~13% at
p50/p90 and ~18% at p99 (2109 → 1838 ms p50), and the reduced per-query cost lifted the achieved
rate from 15.0 to 17.2 of the 20 ops/s target. It does not approach OpenSearch's 170 ms p50
(baseline §5.1): after batching the presence-bitmap/value-block reads, the remaining ~1.8 s per
query is dominated by the rest of the pushdown fold (postings iteration over all 10M rowids ×
5 aggregates × 20 groups and its per-rowid bookkeeping), so further gains need the fold itself
made columnar/vectorized, not more I/O batching. Count-only facets never touch `COLUMN_VALUES`
and are unchanged, as expected (the facet-range p99 +67% is 5.9 → 9.9 ms on ~2.6 k samples with
group-by queries hammering the same 8 workers — scheduling noise, not a regression signal;
p99.9 is 12.6 vs 12.1 ms).

## Anomalies & caveats

- **Achieved rate 17.2/20 ops/s** (baseline 15.0/20): still short of target — group-by-metrics
  at ~1.8 s continues to saturate its share of the 8 workers. Latencies are service times under
  partial saturation; the shortfall itself is the honest signal. Zero errors in load, compaction
  and run.
- **No guardrail refusal**: flush + major compaction (66.7 s, matching the baseline's 66 s) gave
  pushdown the clean single-sstable view; the `max_conflict_rows` guardrail did not trigger.
- **`data-bytes-after-compact` (2.71 GB) exceeds after-load (1.78 GB)** because the pre-compaction
  sstables/snapshot had not been cleared when the size was captured immediately after `nodetool
  compact`; after-run settles at 1.79 GB, in line with the baseline's 1.79 GB.
- **Server config override**: `read_request_timeout` and `range_request_timeout` raised to
  60000ms in `conf/cassandra.yaml` for this run (analytics-style config matching the baseline
  extra phase; defaults 5 s/10 s), restored via `git checkout -- conf/cassandra.yaml` afterwards
  (verified).
- **Rows-mode GROUP BY was deliberately not re-run**: known non-completing at 10M rows even at
  60 s timeouts (baseline §5.2/§5.3); FU-2 does not touch the rows-mode path.
- **Dirty tree**: `M tools/bin/analyzecompactionlog` (pre-existing, unrelated to server code —
  the only dirt in tracked files) plus the then-untracked `tools/perf-parity/scripts/`
  (committed with the sibling text entry). No server/source dirt.
- OpenSearch was deliberately not re-run (engine unchanged by FU-1/FU-2); OS comparison numbers
  are the baseline's (PERF-10M-REPORT.md §5.1).

