#!/usr/bin/env bash
#
# make-report.sh <raw-dir> <history-dir>
#
# Turns a raw perf-parity output directory (produced by run-workload.sh) into a committed
# history entry: copies the report-*.json files (never .hgrm, logs, or data) and generates
# RUN.md from provenance.txt + sizes.txt + the JSON reports. The Comparison and Anomalies
# sections are emitted as TODO stubs — fill them in before committing.

set -euo pipefail

RAW="${1:?usage: make-report.sh <raw-dir> <history-dir>}"
HIST="${2:?usage: make-report.sh <raw-dir> <history-dir>}"

mkdir -p "$HIST"
cp "$RAW"/report-*.json "$HIST"/

python3 - "$RAW" "$HIST" <<'EOF'
import json, sys, glob, os

raw, hist = sys.argv[1], sys.argv[2]

prov = {}
if os.path.exists(f"{raw}/provenance.txt"):
    for line in open(f"{raw}/provenance.txt"):
        if ": " in line:
            k, v = line.split(": ", 1)
            prov[k.strip()] = v.strip()
        elif line.strip().endswith(":"):
            prov[line.strip()[:-1]] = ""

sizes = open(f"{raw}/sizes.txt").read().strip() if os.path.exists(f"{raw}/sizes.txt") else "(not captured)"
commands = open(f"{raw}/commands.txt").read().strip() if os.path.exists(f"{raw}/commands.txt") else "(not captured)"

sha = prov.get("git-sha", "UNKNOWN")
dirty = prov.get("git-dirty", "unknown") == "yes"
sha_disp = sha + ("-dirty" if dirty else "")

out = []
out.append(f"# perf-parity run: {prov.get('workload','?')} @ {sha[:10]}\n")
out.append("## Provenance\n")
out.append(f"- **Git SHA**: `{sha_disp}`" + (f" — dirty files: `{prov.get('git-dirty-files','')}`" if dirty else ""))
out.append(f"- **Branch**: `{prov.get('git-branch','?')}`")
out.append(f"- **Run date (UTC)**: {prov.get('date-utc','?')}")
out.append(f"- **perf-parity tool version**: same SHA as above")
out.append(f"- **OpenSearch image**: opensearchproject/opensearch:3.6.0 (only if the opensearch engine ran; engines: {prov.get('engines','?')})\n")
out.append("## Configuration\n")
for k in ("workload","rows","engines","load-rate","load-threads","mix","rate","threads",
          "duration","warmup","seed","heap","aggregation-mode","compact","server-timeouts-ms",
          "JVM_EXTRA_OPTS","JAVA_HOME"):
    out.append(f"- **{k}**: `{prov.get(k,'?')}`")
out.append("")
out.append("## Environment\n")
for k in ("cpu","nproc","mem","uname","docker"):
    out.append(f"- **{k}**: {prov.get(k,'?')}")
out.append("")
out.append("## Results\n")

def fmt_row(name, s):
    l = s["latencyMs"]
    return (f"| {name} | {s['count']} | {s['opsPerSec']:.1f} | {s['errors']} | "
            f"{l['p50']:.3f} | {l['p90']:.3f} | {l['p99']:.3f} | {l['p99_9']:.3f} | {l['max']:.3f} |")

for f in sorted(glob.glob(f"{raw}/report-*.json")):
    d = json.load(open(f))
    cfg = d.get("config", {})
    out.append(f"### {d['phase']} / {d['engine']} / {d['workload']} (`{os.path.basename(f)}`)\n")
    out.append(f"- config echo: `{json.dumps(cfg)}`")
    tgt = float(cfg.get("rate", "nan"))
    ach = d["totalOps"] / d["measuredSeconds"] if d.get("measuredSeconds") else float("nan")
    out.append(f"- measured: {d.get('measuredSeconds','?')} s, total ops {d.get('totalOps','?')}, "
               f"errors {d.get('totalErrors','?')} — **achieved {ach:.1f} ops/s vs target {tgt:.0f}**\n")
    out.append("| op / shape | count | ops/s | errors | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms |")
    out.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for op, s in d["ops"].items():
        out.append(fmt_row(op, s))
        for shape, ss in s.get("shapes", {}).items():
            out.append(fmt_row(f"search/{shape}", ss))
    out.append("")

out.append("### Data sizes\n")
out.append("```\n" + sizes + "\n```\n")
out.append("### Exact commands issued\n")
out.append("```\n" + commands + "\n```\n")
out.append("## Comparison with previous run\n\nTODO: delta table vs the most recent comparable history entry (name both SHAs), or state that no comparable prior run exists.\n")
out.append("## Anomalies & caveats\n\nTODO: failed phases, achieved-rate shortfalls, saturation distortion, guardrail refusals.\n")

with open(f"{hist}/RUN.md", "w") as fh:
    fh.write("\n".join(out) + "\n")
print(f"wrote {hist}/RUN.md")
EOF
