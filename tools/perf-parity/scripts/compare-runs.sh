#!/usr/bin/env bash
#
# compare-runs.sh <dir-A> <dir-B>
#
# Per-op / per-search-shape p50/p90/p99 and ops/s deltas between two directories containing
# perf-parity report-*.json files (history entries or raw output dirs). A is the baseline,
# B the candidate; deltas are B relative to A (negative latency delta = B faster).
# Reports are matched by (phase, engine, workload).

set -euo pipefail

A="${1:?usage: compare-runs.sh <dir-A> <dir-B>}"
B="${2:?usage: compare-runs.sh <dir-B> <dir-B>}"

python3 - "$A" "$B" <<'EOF'
import json, sys, glob

def load(d):
    reports = {}
    for f in sorted(glob.glob(f"{d}/report-*.json")):
        r = json.load(open(f))
        key = (r["phase"], r["engine"], r["workload"])
        reports[key] = r  # last one wins on duplicates
    return reports

a, b = load(sys.argv[1]), load(sys.argv[2])
common = [k for k in a if k in b]
if not common:
    print("no matching (phase, engine, workload) reports between the two directories")
    sys.exit(1)
for k in sorted(set(a) - set(b)): print(f"only in A: {k}")
for k in sorted(set(b) - set(a)): print(f"only in B: {k}")

def rows(r):
    out = {}
    for op, s in r["ops"].items():
        out[op] = s
        for shape, ss in s.get("shapes", {}).items():
            out[f"search/{shape}"] = ss
    return out

def pct(old, new):
    if old == 0: return "n/a"
    return f"{(new-old)/old*100:+.1f}%"

for k in sorted(common):
    ra, rb = a[k], b[k]
    print(f"\n=== {k[0]} / {k[1]} / {k[2]} ===")
    ta = ra["totalOps"]/ra["measuredSeconds"]; tb = rb["totalOps"]/rb["measuredSeconds"]
    print(f"achieved total ops/s: A {ta:.1f} -> B {tb:.1f} ({pct(ta,tb)}); "
          f"errors A {ra['totalErrors']} B {rb['totalErrors']}")
    hdr = f"{'op/shape':<24}{'ops/s A':>9}{'ops/s B':>9}{'d%':>8} | {'p50 A':>9}{'p50 B':>9}{'d%':>8} | {'p90 A':>9}{'p90 B':>9}{'d%':>8} | {'p99 A':>9}{'p99 B':>9}{'d%':>8}"
    print(hdr); print("-"*len(hdr))
    oa, ob = rows(ra), rows(rb)
    for op in oa:
        if op not in ob:
            print(f"{op:<24} (missing in B)"); continue
        sa, sb = oa[op], ob[op]
        la, lb = sa["latencyMs"], sb["latencyMs"]
        print(f"{op:<24}{sa['opsPerSec']:>9.2f}{sb['opsPerSec']:>9.2f}{pct(sa['opsPerSec'],sb['opsPerSec']):>8}"
              f" | {la['p50']:>9.2f}{lb['p50']:>9.2f}{pct(la['p50'],lb['p50']):>8}"
              f" | {la['p90']:>9.2f}{lb['p90']:>9.2f}{pct(la['p90'],lb['p90']):>8}"
              f" | {la['p99']:>9.2f}{lb['p99']:>9.2f}{pct(la['p99'],lb['p99']):>8}")
    for op in ob:
        if op not in oa: print(f"{op:<24} (missing in A)")
EOF
