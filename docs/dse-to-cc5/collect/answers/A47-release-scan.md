# Answers to Q47 — One paste: which DSE releases have two settings

| | |
|---|---|
| Questionnaire | `Q47-release-scan.md` |
| DSE version inspected | every `6.8.*` and `6.9.*` tag of `$HOME/dev/bdp` (release candidates left out) |
| Comparison baseline | n/a |
| Collector | bob |
| Date | 2026-10-07 |
| Completeness | 1 answered / 1 total (Q47.1) |

### Q47.1 — The scan

Columns: tag, then the number of DSE source files under `dse-db/src/java` that name
`hint_window_persistent_enabled`, `enable_legacy_ssl_storage_port`, `ssl_storage_port`.

```
6.8.0 0 0 3
6.8.0-operator-KO-117-1 0 0 3
6.8.0-operator-KO-121-1 0 0 3
6.8.0-operator-KO-121-2 0 0 3
6.8.1 0 0 3
6.8.1-government_of_israel-hotfix-DSP-21128 0 0 3
6.8.2 0 0 3
6.8.3 0 0 3
6.8.4 0 0 3
6.8.5 0 0 3
6.8.6 0 0 3
6.8.7 0 0 3
6.8.8 0 0 3
6.8.9 0 0 3
6.8.9-amex-hotfix-DSP-22141 0 0 3
6.8.10 0 0 3
6.8.11 0 0 3
6.8.11-dreamworks-hotfix-DSP-22585 0 0 3
6.8.12 0 0 3
6.8.13 0 0 3
6.8.14 0 0 3
6.8.15 0 0 3
6.8.16 0 0 3
6.8.17 0 0 3
6.8.18 0 0 3
6.8.19 0 0 3
6.8.20 0 0 3
6.8.21 0 0 3
6.8.22 0 0 3
6.8.23 0 0 3
6.8.24 0 0 3
6.8.25 0 0 3
6.8.26 0 0 3
6.8.27 0 0 3
6.8.28 0 0 3
6.8.29 0 0 3
6.8.30 0 0 3
6.8.31 0 0 3
6.8.32 0 0 3
6.8.33 0 0 3
6.8.34 0 0 3
6.8.35 0 0 3
6.8.36 0 0 3
6.8.37 0 0 3
6.8.38 0 0 3
6.8.39 0 0 3
6.8.40 0 0 3
6.8.41 0 0 3
6.8.42 0 0 3
6.8.43 0 0 3
6.8.44 0 0 3
6.8.45 0 0 3
6.8.46 0 0 3
6.8.47 0 0 3
6.8.48 0 0 3
6.8.49 0 0 3
6.8.50 0 0 3
6.8.51 0 0 3
6.8.52 0 0 3
6.8.53 0 0 3
6.8.54 0 0 3
6.8.55 0 0 3
6.8.56 0 0 3
6.8.57 0 0 3
6.8.58 0 0 3
6.8.59 0 0 3
6.8.60 0 0 3
6.8.61 0 0 3
6.8.62 0 0 3
6.8.63 0 0 3
6.8.64 0 0 3
6.8.65 2 0 3
6.8.66 2 0 3
6.9.0 0 0 3
6.9.0-early-preview 0 0 3
6.9.0-early-preview.1 0 0 3
6.9.1 0 0 3
6.9.2 0 0 3
6.9.3 0 0 3
6.9.4 0 0 3
6.9.5 0 0 3
6.9.6 0 0 3
6.9.7 0 1 5
6.9.8 0 1 5
6.9.9 0 1 5
6.9.10 0 1 5
6.9.11 0 1 5
6.9.11-core 0 1 5
6.9.12 0 1 5
6.9.13 0 1 5
6.9.14 0 1 5
6.9.15 0 1 5
6.9.16 0 1 5
6.9.17 0 1 5
6.9.18 0 1 5
6.9.19 0 1 5
6.9.20 0 1 5
6.9.21 0 1 5
6.9.22 0 1 5
6.9.23 2 1 5
6.9.24 2 1 5
6.9.25 2 1 5
6.9.26 2 1 5
```

Summary (computed from the output above; tags whose last number is 0 were not really scanned):

```
first 6.8 tag whose first number is above 0: 6.8.65
first 6.8 tag whose second number is above 0: none
tags whose last number is 0: none
```
