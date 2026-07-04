# perf-parity run: text @ b20e682e68

## Provenance

- **Git SHA**: `b20e682e68c2c75052cc06baeae8786c9240b5d4-dirty` — dirty files: `M tools/bin/analyzecompactionlog;?? tools/perf-parity/scripts/;`
- **Branch**: `opensearch-catchup`
- **Run date (UTC)**: 2026-07-04T20:41:25Z
- **perf-parity tool version**: same SHA as above
- **OpenSearch image**: opensearchproject/opensearch:3.6.0 (only if the opensearch engine ran; engines: cassandra)

## Configuration

- **workload**: `text`
- **rows**: `10000000`
- **engines**: `cassandra`
- **load-rate**: `5000`
- **load-threads**: `8`
- **mix**: `writes=40,reads=40,searches=20`
- **rate**: `300`
- **threads**: `16`
- **duration**: `600`
- **warmup**: `60`
- **seed**: `42`
- **heap**: `4G`
- **aggregation-mode**: `rows`
- **compact**: `0`
- **server-timeouts-ms**: `default`
- **JVM_EXTRA_OPTS**: `-Dcassandra.sai.latest.version=ga -Dcassandra.sai.max_automaton_expansions=50000000`
- **JAVA_HOME**: `/home/eolivelli/.sdkman/candidates/java/22.0.2-oracle`

## Environment

- **cpu**: AMD Ryzen 7 7735HS with Radeon Graphics
- **nproc**: 16
- **mem**: 61Gi
- **uname**: Linux 6.17.0-35-generic x86_64
- **docker**: Docker version 29.1.3, build 29.1.3-0ubuntu3~24.04.2

## Results

### load / cassandra / text (`report-load-cassandra-text-20260704-211523-386.json`)

- config echo: `{"rows": "10000000", "rate": "5000.0", "threads": "8", "seed": "42"}`
- measured: 2000.0 s, total ops 10000000, errors 0 — **achieved 5000.0 ops/s vs target 5000**

| op / shape | count | ops/s | errors | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| write | 10000000 | 5000.0 | 0 | 0.239 | 0.291 | 0.803 | 4.075 | 123.135 |

### run / cassandra / text (`report-run-cassandra-text-20260704-212632-335.json`)

- config echo: `{"rows": "10000000", "mix": "writes=40,reads=40,searches=20", "rate": "300.0", "threads": "16", "duration": "600", "warmup": "60", "seed": "42", "cassandraAggregationMode": "rows"}`
- measured: 603.422 s, total ops 45010, errors 0 — **achieved 74.6 ops/s vs target 300**

| op / shape | count | ops/s | errors | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| write | 17960 | 29.8 | 0 | 0.813 | 1.336 | 5.327 | 44.895 | 61.727 |
| read | 18022 | 29.9 | 0 | 0.745 | 1.203 | 5.071 | 44.703 | 79.871 |
| search | 9028 | 15.0 | 0 | 28.175 | 6995.967 | 7376.895 | 7626.751 | 7909.375 |
| search/fuzzy | 1290 | 2.1 | 0 | 17.823 | 31.167 | 64.671 | 85.695 | 86.335 |
| search/like-contains | 1289 | 2.1 | 0 | 7086.079 | 7335.935 | 7618.559 | 7819.263 | 7909.375 |
| search/like-prefix | 1290 | 2.1 | 0 | 75.071 | 129.279 | 198.271 | 321.791 | 336.895 |
| search/match-and | 1290 | 2.1 | 0 | 17.247 | 31.103 | 62.879 | 85.119 | 107.903 |
| search/match-any | 1289 | 2.1 | 0 | 15.895 | 29.679 | 58.815 | 91.711 | 95.487 |
| search/phrase | 1290 | 2.1 | 0 | 16.943 | 29.359 | 65.599 | 97.407 | 111.871 |
| search/string-range | 1290 | 2.1 | 0 | 105.919 | 168.191 | 279.551 | 375.807 | 378.879 |

### Data sizes

```
cassandra text data-bytes-after-load 2597221605
cassandra text data-bytes-after-run 2597221605
```

### Exact commands issued

```
/home/eolivelli/dev/cassandra/tools/bin/perf-parity cassandra reset
/home/eolivelli/dev/cassandra/tools/bin/perf-parity cassandra start --heap 4G
/home/eolivelli/dev/cassandra/tools/bin/perf-parity load --engine cassandra --workload text --rows 10000000 --rate 5000 --threads 8 --seed 42 --report /home/eolivelli/dev/cassandra/build/perf-reports/20260704-fu-validation-text
/home/eolivelli/dev/cassandra/tools/bin/perf-parity run --engine cassandra --workload text --rows 10000000 --mix writes=40,reads=40,searches=20 --rate 300 --threads 16 --duration 600 --warmup 60 --seed 42 --cassandra-aggregation-mode rows --report /home/eolivelli/dev/cassandra/build/perf-reports/20260704-fu-validation-text
/home/eolivelli/dev/cassandra/tools/bin/perf-parity cassandra reset
```

## Comparison with previous run

**Purpose of this run: validate PERF-FU1** (automaton-guided seek-skipping in the trie terms
dictionary, commit `c154308165`, merged in `d1b469e5c3`).

No comparable history entry exists yet (this is the first entry under the history mechanism).
Baseline is the pre-history 10M report: **`363574b832`** (docs/sai-parity/PERF-10M-REPORT.md §4;
raw JSONs `build/perf-reports/10m/`, not committed), identical parameters (seed 42, 10M rows,
mix writes=40,reads=40,searches=20, 300 ops/s target, 16 threads, 600 s + 60 s warmup, same
`JVM_EXTRA_OPTS` incl. `max_automaton_expansions=50000000`). Delta = this run (`b20e682e68`)
vs baseline (`363574b832`); Cassandra only — OpenSearch was not re-run (unchanged by the patches).

| op / shape | baseline p50/p90/p99 ms | this run p50/p90/p99 ms | delta p50 |
|---|---|---|---|
| write | 0.81 / 1.28 / 5.53 | 0.81 / 1.34 / 5.33 | +1.0% |
| read | 0.74 / 1.17 / 5.29 | 0.74 / 1.20 / 5.07 | +0.3% |
| like-prefix | 77.1 / 136.1 / 207.5 | 75.1 / 129.3 / 198.3 | -2.7% |
| **like-contains** | **6750 / 7016 / 7315** | **7086 / 7336 / 7619** | **+5.0%** |
| match-any | 14.5 / 28.3 / 58.9 | 15.9 / 29.7 / 58.8 | +9.5% |
| match-and | 17.0 / 29.1 / 64.7 | 17.2 / 31.1 / 62.9 | +1.4% |
| phrase | 16.9 / 28.9 / 60.7 | 16.9 / 29.4 / 65.6 | +0.2% |
| **fuzzy** | **20.2 / 38.1 / 69.3** | **17.8 / 31.2 / 64.7** | **-11.9%** |
| string-range | 105.2 / 166.9 / 259.2 | 105.9 / 168.2 / 279.6 | +0.7% |
| achieved total rate | 78.5 / 300 ops/s | 74.6 / 300 ops/s | -5.0% |

**Verdict — FU-1 does not move the benchmark's headline shape.** `like-contains`
(`sku LIKE '%c042-%'`) is unchanged within noise (+5% p50; the whole run is saturated, see
below), and the run is still starved at ~75/300 ops/s. This is consistent with FU-1's own design
notes (commit message + PERF-FOLLOWUPS.md FU-1: "leading-`%` patterns still skip poorly in the
worst case — the win is data-dependent"): a leading-`%` infix automaton (`.*c042-.*`) never
enters a reject state on any prefix, so `AutomatonSeeker` classifies the entire walk as linear
and the intersection degenerates to the same full bounded scan as before. The remaining
6.9 s-vs-212 ms gap against OpenSearch is per-visited-term cost (trie iteration + per-term
automaton run), not skipping; closing it needs a different follow-up (cheaper term visits),
not more seeking.

The one shape where skipping can engage is **fuzzy** (Levenshtein automatons reject most
prefixes): -12% p50 / -18% p90. Directionally right but modest, and partially confounded by
saturation noise — a clean measurement of FU-1's effect on fuzzy would need a searches-only or
like-contains-free run. like-prefix and string-range do not use the automaton path (trie range
scans) and are unchanged, as expected.

## Anomalies & caveats

- **Achieved rate 74.6/300 ops/s** — the run is still saturated by `like-contains` monopolizing
  the 16 workers (same failure mode as the baseline, which achieved 78.5). All latencies are
  service times under saturation: per-op numbers are honest, but every shape's throughput and
  tail is distorted upward, and small per-shape deltas (±10%) are inside run-to-run noise here.
  Zero errors; load held the full 5000 ops/s.
- **All per-shape deltas vs baseline are within saturation noise except the fuzzy improvement's
  direction**; treat the -12%/-18% fuzzy delta as indicative, not pinned.
- **Dirty tree**: `M tools/bin/analyzecompactionlog` (pre-existing, unrelated to server code —
  the only dirt in tracked files) plus the then-untracked `tools/perf-parity/scripts/` (the
  harness scripts introduced by and committed with this entry). No server/source dirt.
- OpenSearch was deliberately not re-run (engine unchanged by FU-1/FU-2); OS comparison numbers
  are the baseline's (PERF-10M-REPORT.md §4).

