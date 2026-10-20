#!/usr/bin/env bash
#
# Copyright IBM Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Checks the runbook split of stage 14b (plan/stages.md, decision 3cj): the short RUNBOOK.md and RUNBOOK-REFERENCE.md.
# Read-only: it reads the files with git show and git grep from the refs given, never from the working tree, and builds
# nothing.
#   (a) every runbook citation in src/java and test (and in SECURITY.md and PREFLIGHT.md) maps, through CITATIONS
#       below, to anchors that exist in RUNBOOK.md with the same label, in the same section (ANCHORS below); a citation
#       that neither the table nor the numbering rule (section N item X -> sN-itemX, ...) maps fails;
#   (b) no SHA (a word of 7 to 40 lowercase hex digits with a letter and a digit, outside a UUID; 0x1B62 is no word of
#       its own) and no PR number (#N, PR N, PR#N, pull/N) in either file;
#   (c) the links: every RUNBOOK-REFERENCE.md#<id> of RUNBOOK.md, every RUNBOOK.md#<id> and every (#<id>) of either file,
#       and every RUNBOOK.md#<id> and RUNBOOK-REFERENCE.md#<id> of OVERVIEW.md and PREFLIGHT.md, resolves to an explicit
#       anchor; every anchor of RUNBOOK.md is in the reference; in both files every anchor is
#       unique, in the scheme, at its label, in its section, and after a heading's marks, not before them;
#   (d) every anchor of the reference is a row of its Appendix R, and each row names existing RUNBOOK.md anchors or
#       starts its last cell with "reference only: <reason>";
#   (e) every backticked text of 25 characters or more in RUNBOOK.md that is not a command, a setting or a path, split
#       at <...>, at [ and ] and at the ellipses (U+2026 and "..."), is found in src/java (a report, still noisy: the
#       code fills in with {} what the runbook writes out, and pads column output);
#   (f) the length of each section of RUNBOOK.md against the plan's targets (a report);
#   (g) the reference, without its anchors (and the lines only they filled), its title, its banner, its header's Version
#       and Status rows, "## Header history" and "## Appendix R", is the base RUNBOOK.md without its title and those two
#       rows, once the base has stage 15 (a)'s change (appendix A's preamble and A.1's heading, the plan's heading note;
#       both shown apart), compared paragraph by paragraph, line breaks aside; and the paragraphs of the reference's
#       Header history ("**Version.**" and "**Status.**") are the base's Version and Status rows, word for word.
# It exits 1 when (a), (b), (c), (d) or (g) fails, 2 on a usage or git error (a ref or file missing, no code to scan),
# 0 otherwise.
#
# Before the split (--pre-split): (a) prints the citation -> anchor table it built from the code ref and finds each
# label in the right section of today's RUNBOOK.md; (b), (e) and (f) run on today's RUNBOOK.md, (b) and (d) on the draft
# step inventory (plan/runbook-split-inventory.md of a ref before the split, rows checked against ANCHORS; the split
# moved it into the reference's Appendix R and removed the file, so --pre-split stops with exit 2 on a docs ref without
# it); (g), with --base, reports the differences between the base RUNBOOK.md and the docs ref's. (c) needs the reference
# and is skipped. KEEP=1 in the environment keeps the directory of the intermediate files and prints its path.
#
# Usage: check-runbook-split.sh [--docs <ref>] [--code <ref>] [--base <ref>] [--pre-split] [--inventory <path>]
#   --docs  the ref holding docs/dse-to-cc5/RUNBOOK.md, RUNBOOK-REFERENCE.md, SECURITY.md, PREFLIGHT.md and OVERVIEW.md
#           (default eolivelli/dse-to-cc5)
#   --code  the ref holding src/java and test (default eolivelli/dse-to-cc5-integration)
#   --base  the ref of the RUNBOOK.md the reference was copied from (after R-a to R-e), for (g) (default 3a547110f81,
#           the commit "DSE 6 compatibility docs: runbook change R-e (-Dcassandra.ssl_storage_port), before the split"
#           of dse-to-cc5: find it by that subject if a rebase changed its hash)
#   --pre-split (or --inventory-only)  the checks before the split, as above
#   --inventory  the draft inventory's path in the docs ref, for --pre-split
#                (default docs/dse-to-cc5/plan/runbook-split-inventory.md)
# Example, from any checkout of the repository, after git fetch eolivelli:
#   docs/dse-to-cc5/tools/check-runbook-split.sh
#   docs/dse-to-cc5/tools/check-runbook-split.sh --docs HEAD --code <ref> --base <ref of the runbook before the split>
#   docs/dse-to-cc5/tools/check-runbook-split.sh --pre-split --docs <ref before the split>
# (end of usage)
set -u -o pipefail

DOCS=eolivelli/dse-to-cc5
CODE=eolivelli/dse-to-cc5-integration
BASE=3a547110f81
PRE=0
INVENTORY=docs/dse-to-cc5/plan/runbook-split-inventory.md
BASE_SET=0
usage() {
  if [ "$1" = 0 ]; then sed -n '/^# Usage:/,/^# (end of usage)/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'
  else sed -n '/^# Usage:/,/^# (end of usage)/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//' >&2; fi
  exit "$1"
}
need() { if [ $# -lt 2 ] || [ -z "$2" ]; then echo "$1 needs a value" >&2; usage 2; fi; }
while [ $# -gt 0 ]; do
  case "$1" in
    --docs) need "$@"; DOCS=$2; shift 2 ;;
    --code) need "$@"; CODE=$2; shift 2 ;;
    --base) need "$@"; BASE=$2; BASE_SET=1; shift 2 ;;
    --inventory) need "$@"; INVENTORY=$2; shift 2 ;;
    --pre-split|--inventory-only) PRE=1; shift ;;
    -h|--help) usage 0 ;;
    *) echo "unknown argument: $1" >&2; usage 2 ;;
  esac
done

REPO=$(git -C "$(dirname "$0")" rev-parse --show-toplevel 2>/dev/null || git rev-parse --show-toplevel) || exit 2
G() { git -C "$REPO" "$@"; }
[ "$PRE" = 1 ] && [ "$BASE_SET" = 0 ] && BASE=
for r in "$DOCS" "$CODE" ${BASE:+"$BASE"}; do
  G rev-parse -q --verify "$r^{commit}" > /dev/null || { echo "not a commit: $r" >&2; exit 2; }
done
if [ "$PRE" = 0 ] && [ -z "$BASE" ]; then echo "--base must name a ref after the split (check (g))" >&2; exit 2; fi
T=$(mktemp -d) || exit 2
if [ -n "${KEEP:-}" ]; then echo "intermediate files in $T" >&2; else trap 'rm -rf "$T"' EXIT; fi
# gshow <ref> <path> <file>: the file at that ref, or exit 2.
gshow() { G cat-file -e "$1:$2" 2>/dev/null || { echo "no $2 in $1" >&2; exit 2; }; G show "$1:$2" > "$3" || exit 2; }
D=docs/dse-to-cc5
gshow "$DOCS" "$D/RUNBOOK.md" "$T/short.md"
gshow "$DOCS" "$D/SECURITY.md" "$T/security.md"
gshow "$DOCS" "$D/PREFLIGHT.md" "$T/preflight.md"
gshow "$DOCS" "$D/OVERVIEW.md" "$T/overview.md"
if [ "$PRE" = 0 ]; then
  gshow "$DOCS" "$D/RUNBOOK-REFERENCE.md" "$T/ref.md"
elif G cat-file -e "$DOCS:$INVENTORY" 2>/dev/null; then
  gshow "$DOCS" "$INVENTORY" "$T/inventory.md"
else
  echo "no $INVENTORY in $DOCS: run --pre-split on a docs ref before the split, or without it after the split" >&2
  exit 2
fi
for p in src/java test; do G cat-file -e "$CODE:$p" 2>/dev/null || { echo "no $p in $CODE" >&2; exit 2; }; done
FAIL=0
fail() { echo "FAIL: $*"; FAIL=1; }

# ANCHORS: anchor|label|status|section. The anchor scheme of stage 14b's plan ("scheme"), with the twelve additions the
# draft inventory proposed, accepted with the split ("accepted"). The label is what the text of the anchor (the rest of
# its line after <a id="..."></a>, else the text before the anchor on that line, else the next non-empty line) starts
# with, once list markers, heading marks and bold are taken off, when the label ends with "." or a space; any other
# label must occur in that text. The section is the section anchor ("-" for a section anchor itself) after which, and
# before the next section anchor, the anchor must stand.
cat > "$T/anchors" <<'EOF'
header|Runbook|scheme|-
validated|Validated|scheme|header
not-validated|Not validated|scheme|header
brief|The procedure in brief|scheme|-
use|How to use this runbook|accepted|-
security|Security first|scheme|-
stop|Stopping a node|scheme|-
s0|0. Known limitations|scheme|-
s1|1. Before the first node|scheme|-
s1-release|Required DSE release|scheme|s1
s1-build|Build requirement|scheme|s1
s1-tls69|Internode TLS on DSE 6.9|scheme|s1
s1-order|Order of work|scheme|s1
s1-order-2b|The `dse.yaml` and `cassandra.yaml` changes|scheme|s1
s1-item0|0.|scheme|s1
s1-item1|1.|scheme|s1
s1-item1b|1b.|accepted|s1
s1-item2|2.|scheme|s1
s1-item3|3.|scheme|s1
s1-item4|4.|scheme|s1
s1-item5|5.|scheme|s1
s1-item6|6.|scheme|s1
s1-item7|7.|scheme|s1
s2|2. Pin the SAI on-disk version|scheme|-
s3|3. Per node|scheme|-
s3-order-dc|Order across data centers|scheme|s3
s3-staging|Staging, before 3a|scheme|s3
s3a|3a. Preflight|scheme|-
s3a-p0|P0.|scheme|s3a
s3a-p1|P1.|scheme|s3a
s3a-p2|P2.|scheme|s3a
s3a-p3|P3.|scheme|s3a
s3a-p4|P4.|scheme|s3a
s3a-p5|P5.|scheme|s3a
s3a-p6|P6.|scheme|s3a
s3a-p7|P7.|scheme|s3a
s3a-p8|P8.|scheme|s3a
s3a-p9|P9.|scheme|s3a
s3b|3b. The node itself|scheme|-
s3b-batches|Batches, before step 0|scheme|s3b
s3b-wayback|A failure after the drain, before HCD 2.0 starts|scheme|s3b
s3b-step0|0.|scheme|s3b
s3b-step1|1.|scheme|s3b
s3b-step2|2.|scheme|s3b
s3b-step3|3.|scheme|s3b
s3b-step3b|3b.|scheme|s3b
s3b-step4|4.|scheme|s3b
s3b-step5|5.|scheme|s3b
s3b-step6|6.|scheme|s3b
s3b-step6b|6b.|accepted|s3b
s3b-step6c|6c.|scheme|s3b
s3b-step7|7.|scheme|s3b
s3b-auth-start|Starting an upgraded node while other replicas are down|scheme|s3b
s3b-seeds|Seeds|scheme|s3b
s3b-load|Expected load during the mixed phase|scheme|s3b
s3b-hints|Hints to DSE nodes|accepted|s3b
s4|4. Rolling a node back to DSE|scheme|-
s4-time|Time limit|scheme|s4
s4-hints|First drain this node's hints|accepted|s4
s4-step0|0.|scheme|s4
s4-step1|1.|scheme|s4
s4-step2|2.|scheme|s4
s4-step3|3.|scheme|s4
s4-step4|4.|scheme|s4
s4-paxos|Then complete the node's open Paxos rounds|accepted|s4
s4-step5|5.|scheme|s4
s4-step6|6.|scheme|s4
s4-restore|Then restore and start DSE|scheme|s4
s4-logs|What to expect in the logs at DSE's start|accepted|s4
s4-tls|With internode TLS on DSE 6.9|scheme|s4
s4-gate|The restart gate|scheme|s4
s4-t0|T0.|scheme|s4
s4-t1|T1.|scheme|s4
s4-t2|T2.|scheme|s4
s4-t3|T3.|scheme|s4
s4-last|After the last rollback|scheme|s4
s5|5. After the last node|scheme|-
s5-f1|F1.|scheme|s5
s5-f2|F2.|scheme|s5
s5-f3|F3.|scheme|s5
s5-f4|F4.|scheme|s5
s6|6. Troubleshooting|scheme|-
s6-paxos|Cannot decode system.paxos|accepted|s6
s6-variant|requires paxos_variant v1|accepted|s6
s6-batch|of system.batches|accepted|s6
s6-tls-dn|After a rollback with internode TLS|accepted|s6
a|Appendix A|accepted|-
a1|A.1 |scheme|a
a2|A.2 |scheme|a
a3|A.3 |scheme|a
a4|A.4 |scheme|a
a5|A.5 |scheme|a
a6|A.6 |scheme|a
a7|A.7 |scheme|a
a8|A.8 |scheme|a
a9|A.9 |scheme|a
a10|A.10 |scheme|a
a11|A.11 |scheme|a
b|Appendix B|scheme|-
c|Appendix C|scheme|-
history|Header history|scheme|-
r|Appendix R|scheme|-
EOF

# CITATIONS: key|anchors|where. A key is a citation as the extraction below normalizes it (lower case, no quotes, commas
# or parentheses); "-" is a citation of the document as a whole, with no anchor to check. "where" says who cites it (S:
# src/java/org/apache/cassandra, T: test/*/org/apache/cassandra, SEC: SECURITY.md, PRE: PREFLIGHT.md) and is not read. A
# numbered key the table does not hold is mapped by the numbering rule (section N -> sN, section N item X -> sN-itemX,
# section N step(s) X [and Y] -> sN-stepX [sN-stepY], section N pX/tX/fX -> sN-pX/tX/fX, appendix a.N -> aN, appendix b
# -> b), reported as derived, and must name anchors of ANCHORS.
# Built from git grep -n -i -E 'runbook|section|appendix|Stopping a node|step 2b|Validated' on src/java and test of
# dse-to-cc5-integration (2026-10-20) and the runbook mentions of SECURITY.md. Every citation found there:
#   by number, after "runbook" ("runbook section 3a, P3", "upgrade runbook, section 4, step 6", "runbook (section 4)",
#     "section 4 of the runbook", "runbook appendix A"), or as a runbook_steps text ("Section 1, item 0 (EC2 names): ...");
#   by name: "Required DSE release", "Internode TLS on DSE 6.9", "Stopping a node", "Security first", "Starting an
#     upgraded node while other replicas are down", "step 2b of the order of work", "the runbook's header (its
#     Validated and Not validated rows) and section 0", "the rollback procedure of the runbook", "the DSE 6 upgrade
#     runbook", "the preflight section of the upgrade runbook";
#   in prose: the remaining phrases below (the runbook's preflight, remedy, replication rules, ...);
#   in PREFLIGHT.md, which cites only the runbook's sections (its "Sections cited are those of RUNBOOK.md"), every
#     "section N[, item X | step(s) X [and Y] | PX [to PY] [and PZ] | TX | FX | "<heading>" | order of work step X]" and
#     appendix, with or without "runbook" before it, and the named headings above, but "section N below" or "above",
#     which is one of its own sections; its prose about the runbook is not checked.
# Left out: "section 1a" in gms/DseEchoRetries.java:50 (it cites A54, not the runbook), every "section" of a collect/
# or plan .md file or of SECURITY.md, A42 or A57, a bare check label ("P1 checked between nodes") and identifiers
# (runbookSteps, runbook_steps, method names): none of them is a runbook citation. The code cites one appendix, A.11
# (R-e's "check it by hand: runbook appendix A.11").
cat > "$T/citations" <<'EOF'
section 0|s0|S:tools/dsepreflight/NodeInspector, SchemaInspector (TDE, decision 3i)
section 1|s1|S:tools/dsepreflight/DsePreflight, NodeInspector (INTERNODE_TLS); T:DsePreflightTest
section 3|s3|SEC (with "Starting an upgraded node ...")
section 3b|s3b|S:tools/dsepreflight/PaxosRollback (the snapshot); T:PaxosRollbackTest
section 4|s4|S:tools/dsepreflight/DsePreflight (usage), NodeInspector, PaxosRollback
section 1 item 0|s1-item0|S:service/StartupChecks, tools/dsepreflight/NodeInspector (EC2, runbook_steps); T:Dse6StartupChecksTest, DsePreflightTest; SEC
section 1 item 1|s1-item1|S:tools/dsepreflight/NodeInspector, SchemaInspector
section 1 item 1b|s1-item1b|S:tools/dsepreflight/NodeInspector, SchemaInspector
section 1 item 2|s1-item2|S:tools/dsepreflight/SchemaInspector, NodeInspector (runbook_steps); T:DsePreflightTest
section 1 item 3|s1-item3|S:tools/dsepreflight/NodeInspector; T:DsePreflightTest
section 1 item 4 and section 2|s1-item4 s2|S:tools/dsepreflight/NodeInspector (runbook_steps)
section 1 item 5|s1-item5|S:tools/dsepreflight/NodeInspector (runbook_steps)
section 1 internode tls on dse 6.9|s1-tls69|S:tools/dsepreflight/NodeInspector (runbook_steps); T:DsePreflightTest
section 1 internode tls|s1-tls69|T:DsePreflightTest (a prefix of the runbook_steps text)
section 3a p1|s3a-p1|S:tools/dsepreflight/NodeInspector
section 3a p2|s3a-p2|S:tools/dsepreflight/NodeInspector
section 3a p3|s3a-p3|S:tools/dsepreflight/NodeInspector, ClusterAggregate
section 3a p5|s3a-p5|S:tools/dsepreflight/NodeInspector (and runbook_steps); T:DsePreflightTest
section 3a p6|s3a-p6|S:tools/dsepreflight/NodeInspector
section 3a p8|s3a-p8|S:tools/dsepreflight/NodeInspector (runbook_steps)
section 3b step 0|s3b-step0|S:tools/dsepreflight/NodeInspector (and runbook_steps); T:DsePreflightTest
section 3b step 1|s3b-step1|S:tools/dsepreflight/NodeInspector (runbook_steps)
section 3b step 2|s3b-step2|S:tools/dsepreflight/NodeInspector
section 3b step 3|s3b-step3|S:tools/dsepreflight/NodeInspector, ClusterAggregate (and runbook_steps); T:DsePreflightTest, ClusterAggregateTest
section 3b steps 0 and 3b|s3b-step0 s3b-step3b|S:tools/dsepreflight/NodeInspector
section 4 step 5|s4-step5|S:tools/dsepreflight/PaxosRollback; T:PaxosRollbackTest
section 4 step 6|s4-step6|S:tools/dsepreflight/PaxosRollback
section 4 steps 5 and 6|s4-step5 s4-step6|S:tools/dsepreflight/DsePreflight
appendix a|a|SEC (the grants of UNMASK and SELECT_MASKED)
required dse release|s1-release|S:tools/dsepreflight/NodeInspector; T:DsePreflightTest
internode tls on dse 6.9|s1-tls69|S:tools/dsepreflight/NodeInspector; T:DsePreflightTest
stopping a node|stop|S:tools/dsepreflight/NodeInspector; T:DsePreflightTest
security first|security|SEC
starting an upgraded node while other replicas are down|s3b-auth-start|SEC
step 2b of the order of work|s1-order-2b|S:tools/dsepreflight/NodeInspector; T:DsePreflightTest
runbook's header its validated and not validated rows and section 0|validated not-validated s0|S:tools/dsepreflight/NodeInspector; T:DsePreflightTest
rollback procedure of the runbook|s4|S:service/Dse6AccessControlCheck, Dse6NonCoreTraces; T:dsecompat tests, Dse6AccessControlCheckTest, Dse6NonCoreTracesTest, Dse6IndexClassesTest; SEC
dse 6 upgrade runbook|-|S:config/InternodeCompatibilityMode, service/Dse6NonCoreTraces, Dse6SaiVersionPin, StartupChecks; T:several
preflight section of the upgrade runbook|s1-item0|S:tools/dsepreflight/DsePreflight (usage)
runbook's preflight|s1-item0|S:index/SecondaryIndexManager; T:Dse6IndexClassesTest
runbook drains dse|s3b-step2|S:hints/DseHintsConverter
replication rules of the runbook|s4-step6|S:tools/dsepreflight/PaxosRollback
as the runbook prescribes|s4-step5|S:tools/dsepreflight/PaxosRollback
the runbook requires|s4-step5|S:tools/dsepreflight/PaxosRollback
the runbook passes|s4-step5|T:PaxosRollbackTest
as the runbook quotes it|a7|S:service/DseUpgradeGuards
step of the upgrade runbook|s5-f4|S:auth/CassandraAuthorizer
runbook's remedy|s6-paxos|T:dsecompat/DsePaxosStateTest, dsecompat/DseFixtures
runbook keeps paxos_variant v1|s5|T:dsecompat/DsePaxosStateTest
runbook's rule on paxos repair|s5|T:service/paxos/uncommitted/DsePaxosRowsTest
see the runbook|-|S:tools/dsepreflight/Finding
runbook steps for this node|-|S:tools/dsepreflight/DsePreflight (printed heading)
steps of the runbook that apply|-|S:tools/dsepreflight/NodeReport
the runbook step add|-|S:tools/dsepreflight/NodeInspector
the runbook runbook.md|-|SEC
appendix a.11|a11|S:tools/dsepreflight/ClusterAggregate, NodeInspector (R-e); T:ClusterAggregateTest, DsePreflightTest; PRE
section 1 required dse release|s1-release|PRE
section 1 order of work step 4b|s1-order|PRE
section 3 seeds|s3b-seeds|PRE (in section 3, under 3b)
section 3 staging before 3a|s3-staging|PRE
section 3a p1 to p4 and p9|s3a-p1 s3a-p2 s3a-p3 s3a-p4 s3a-p9|PRE
section 3b batches before step 0|s3b-batches|PRE
EOF
# Skipped citations, as file:line: the known false positive, kept as a safeguard (the extraction does not match it
# today: the file says no "runbook", and a "section" after a collect/ path is skipped anyway).
SKIP='src/java/org/apache/cassandra/gms/DseEchoRetries.java:50'

# The extraction: one line of output per citation, "file:line<TAB>key", and "file:line<TAB>?<TAB>text" for a line with
# a "runbook" of prose outside every citation the patterns know. Each source line is read joined with the next one,
# Java string concatenations ("... " + newline "...") and comment continuations undone, so that a citation cut across
# two lines is found once, on the line where it starts.
cat > "$T/extract.awk" <<'EOF'
BEGIN {
  Q1 = "(,? (items? [0-9][0-9a-z]*|steps? [0-9][0-9a-z]*( and [0-9][0-9a-z]*)?|[ptf][0-9]|internode tls( on dse 6\\.9)?))?( and section [0-9][a-z]?)?"
  P1 = "runbook(,? | \\()section [0-9][a-z]?" Q1
  P2 = "(^|\")Section [0-9][a-z]?, (items? [0-9][0-9a-z]*( and section [0-9][a-z]?)?|steps? [0-9][0-9a-z]*( and [0-9][0-9a-z]*)?|[PTF][0-9]|internode TLS( on DSE 6\\.9)?)"
  P3 = "section [0-9][a-z]? of the runbook"
  P5 = "runbook,? appendix [a-c](\\.[0-9]+)?"
  PD = "(sections? [0-9][a-z]?(,? (items? [0-9][0-9a-z]*|steps? [0-9][0-9a-z]*( and [0-9][0-9a-z]*)?|p[0-9]( to p[0-9])?( and p[0-9])?|[tf][0-9]|\"[^\"]+\"|order of work step [0-9][a-z]?))?|appendix [a-c](\\.[0-9]+)?)"
  n = split("\"required dse release\"|\"internode tls on dse 6\\.9\"|\"stopping a node\"|\"security first\"|" \
            "\"starting an upgraded node while other replicas are down\"|step 2b of the order of work|" \
            "runbook's header \\(its validated and not validated rows\\) and section 0|rollback procedure of the runbook|" \
            "dse 6 upgrade runbook|preflight section of the upgrade runbook|runbook's preflight|runbook drains dse|" \
            "replication rules of the runbook|as the runbook prescribes|the runbook requires|the runbook passes|" \
            "as the runbook quotes it|step of the upgrade runbook|runbook's remedy|runbook keeps paxos_variant v1|" \
            "runbook's rule on paxos repair|\\(see the runbook\\)|runbook steps for this node|" \
            "steps of the runbook that apply|the runbook step add|the runbook \\(.runbook\\.md", NAMED, "|")
}
function prep(i,   l) {
  l = L[i]; sub(/\r$/, "", l); gsub(/\\"/, "\"", l)
  C[i] = (l ~ /"[ \t]*\+[ \t]*$/); if (C[i]) sub(/"[ \t]*\+[ \t]*$/, "", l)
  sub(/^[ \t]+/, "", l)
  Q[i] = (l ~ /^\+?[ \t]*"/)
  if (Q[i]) sub(/^\+?[ \t]*"/, "", l); else sub(/^(\*|\/\/)[ \t]?/, "", l)
  S[i] = l
}
function normkey(s) {
  s = tolower(s); gsub(/["`]/, "", s); gsub(/[,()]/, " ", s); gsub(/[ \t]+/, " ", s); sub(/^ /, "", s); sub(/ $/, "", s)
  return s
}
# Every match of re in text that starts within the first lim characters (the line itself, before the next one joined
# with sep characters); kind 1 drops "runbook" before "section", kind 3 "of the runbook" after it, kind 5 "runbook"
# before "appendix". Each match is a span; one that runs into the next line covers that line's first characters.
function scan(i, text, lim, sep, re, kind,   off, rest, k, cnt, st, e) {
  off = 0; rest = text; cnt = 0
  while (match(rest, re)) {
    st = off + RSTART; e = st + RLENGTH - 1
    if (st > lim) break
    k = substr(rest, RSTART, RLENGTH)
    if (index(tolower(substr(text, st > 60 ? st - 60 : 1, st > 60 ? 60 : st - 1)), "collect/") == 0 &&
        !(kind == 6 && substr(text, e + 1, 6) ~ /^ (below|above)$/)) {
      k = tolower(k)
      if (kind == 1) sub(/^runbook(,? | \()/, "", k)
      if (kind == 3) sub(/ of the runbook$/, "", k)
      if (kind == 5) sub(/^runbook,? /, "", k)
      print file ":" i "\t" normkey(k); cnt++
      NS++; SPS[NS] = st; SPE[NS] = e
      if (e - lim - sep > COVER[i + 1]) COVER[i + 1] = e - lim - sep
    }
    off = e; rest = substr(rest, RSTART + RLENGTH)
  }
  return cnt
}
{ L[NR] = $0 }
END {
  for (i = 1; i <= NR; i++) prep(i)
  for (i = 1; i <= NR; i++) {
    lim = length(S[i]); NS = 0
    sep = (i < NR && C[i] && Q[i + 1]) ? 0 : 1
    t = i < NR ? S[i] (sep ? " " : "") S[i + 1] : S[i]
    lt = tolower(t)
    if (doc) scan(i, lt, lim, sep, PD, 6)
    else { scan(i, lt, lim, sep, P1, 1); scan(i, t, lim, sep, P2, 2); scan(i, lt, lim, sep, P3, 3); scan(i, lt, lim, sep, P5, 5) }
    for (j = 1; j <= n; j++) scan(i, lt, lim, sep, NAMED[j], 4)
    if (doc) continue
    # a "runbook" of prose (not inside an identifier such as runbookSteps or runbook_steps, nor RUNBOOK-REFERENCE.md)
    # outside every span
    ls = tolower(S[i]); q = 1
    while ((p = index(substr(ls, q), "runbook")) > 0) {
      pos = q + p - 1; q = pos + 7
      b = pos > 1 ? substr(ls, pos - 1, 1) : " "; a = substr(ls, pos + 7, 1)
            if (b ~ /[a-z0-9_]/ || a ~ /[a-z0-9_]/ || substr(ls, pos, 17) == "runbook-reference") continue
      inside = (pos + 6 <= COVER[i])
      for (k = 1; k <= NS && !inside; k++) if (pos >= SPS[k] && pos + 6 <= SPE[k]) inside = 1
      if (!inside) { print file ":" i "\t?\t" S[i]; break }
    }
  }
}
EOF

# The anchors of a file, with mode=post: "id<TAB>ok" or "id<TAB><reason>" for each anchor of the file: unique, in
# ANCHORS and in its order (history and r aside), at its label, in its section, and inside its block: after a heading's
# marks, a table row's "|", a list marker or a quote's ">", never before them, and never alone on a line directly
# followed by a list item or a table row (it would join them and change how the Markdown renders). The label is read
# from the anchor's line, the anchors taken off (or from the next non-empty line when the anchor is alone on its line).
# With mode=pre, on today's RUNBOOK.md, which has no anchors: "id<TAB>found|missing", found when the label is on a line
# of the anchor's section (the sections found by their headings, outside fenced blocks; the header is the part before
# the first of them).
cat > "$T/locate.awk" <<'EOF'
function clean(s) {
  gsub(/<a id="[^"]*"><\/a>/, "", s); sub(/^[ \t]+/, "", s); sub(/^#+[ \t]+/, "", s); sub(/^[-*][ \t]+/, "", s)
  gsub(/\*\*/, "", s); sub(/^[ \t]+/, "", s); sub(/[ \t]+$/, "", s); return s
}
function ok(id, s,   l) { l = LAB[id]; return (l ~ /[. ]$/) ? substr(s, 1, length(l)) == l : index(s, l) > 0 }
BEGIN { BLOCK = "^[ \t]*(#|\\||[-*+] |>|[0-9]+[a-z]?\\. )" }
FILENAME == ARGV[1] { split($0, x, "|"); LAB[x[1]] = x[2]; PAR[x[1]] = x[4]; if (x[4] == "-") SEC[x[1]] = 1
                      if (x[1] != "history" && x[1] != "r") IDX[x[1]] = ++nidx; next }
/^[ \t]*```/ { fence = !fence; if (mode == "pre") next }
mode == "pre" {
  if (FNR == 1) cur = "header"
  if (!fence && $0 ~ /^#+ /) { h = clean($0); for (id in SEC) if (id != "header" && index(h, LAB[id]) == 1) { cur = id; HIT[id] = 1 } }
  if (FNR == 1) HIT["header"] = 1
  t = clean($0); for (id in PAR) if (PAR[id] == cur && ok(id, t)) HIT[id] = 1
  next
}
alone != "" && FNR == aloneline + 1 {
  if ($0 ~ BLOCK && $0 !~ /^[ \t]*#/) { na = split(alone, al, " "); for (j = 1; j <= na; j++) BAD[al[j]] = "stands alone on the line before a list item or a table row: put it inside that block" }
  alone = ""
}
pending != "" && NF { np = split(pending, pl, " "); for (j = 1; j <= np; j++) TXT[pl[j]] = clean($0); pending = "" }
/<a id="/ {
  line = $0; bare = line; gsub(/<a id="[^"]*"><\/a>/, "", bare)
  headbad = (line ~ /^[ \t]*<a id="/ && bare ~ BLOCK)
  rest = line; sub(/.*<a id="[^"]*"><\/a>/, "", rest)
  before = line; sub(/<a id=.*/, "", before)
  text = before rest
  if (text !~ /[^ \t]/) aloneline = FNR
  s = line
  while (match(s, /<a id="[^"]*"><\/a>/)) {
    id = substr(s, RSTART + 7, RLENGTH - 13); s = substr(s, RSTART + RLENGTH)
    if (!(id in N)) ORDER[++no] = id
    N[id]++
    if (id in SEC) cur = id
    WHERE[id] = cur
    if (headbad) BAD[id] = "comes before the marks of its block (a heading, a table row, a list item or a quote): put it after them"
    if (text ~ /[^ \t]/) TXT[id] = clean(text); else { pending = pending " " id; alone = alone " " id }
  }
}
END {
  if (mode == "pre") { for (id in LAB) print id "\t" ((id in HIT) ? "found" : "missing"); exit }
  for (j = 1; j <= no; j++) {
    id = ORDER[j]; r = ""
    if (!(id in LAB)) r = "is not an anchor of the scheme (ANCHORS)"
    else if (N[id] > 1) r = "appears " N[id] " times"
    else if (id in BAD) r = BAD[id]
    else if (!ok(id, TXT[id])) r = "is at \"" substr(TXT[id], 1, 60) "\", expected label \"" LAB[id] "\""
    else if (PAR[id] != "-" && WHERE[id] != PAR[id]) r = "is in section " (WHERE[id] == "" ? "(none)" : WHERE[id]) ", expected in " PAR[id]
    else if ((id in IDX) && IDX[id] < maxidx) r = "is out of the order of ANCHORS: it comes after " maxid " (this anchor or " maxid " is out of place)"
    if ((id in IDX) && IDX[id] > maxidx) { maxidx = IDX[id]; maxid = id }
    print id "\t" (r == "" ? "ok" : r)
  }
}
EOF

echo "== (a) runbook citations in $CODE (src/java, test) and $DOCS (SECURITY.md, PREFLIGHT.md)"
G grep -l -I -i -E 'runbook|"section [0-9]|stopping a node|step 2b' "$CODE" -- src/java test | sed "s|^$CODE:||" > "$T/files"
[ -s "$T/files" ] || { echo "no file of src/java or test in $CODE names the runbook: wrong --code ref?" >&2; exit 2; }
: > "$T/cites"
while read -r f; do
  G show "$CODE:$f" | awk -v file="$f" -f "$T/extract.awk" >> "$T/cites" || exit 2
done < "$T/files"
awk -v file="$D/SECURITY.md" -f "$T/extract.awk" "$T/security.md" >> "$T/cites"
awk -v file="$D/PREFLIGHT.md" -v doc=1 -f "$T/extract.awk" "$T/preflight.md" >> "$T/cites"
for s in $SKIP; do grep -v -F "$s"$'\t' "$T/cites" > "$T/cites.k"; mv "$T/cites.k" "$T/cites"; done
awk -F'\t' '$2 == "?"' "$T/cites" > "$T/prose"
awk -F'\t' '$2 != "?"' "$T/cites" > "$T/keyed"
grep -q -v -e "^$D/SECURITY.md:" -e "^$D/PREFLIGHT.md:" "$T/keyed" || { echo "no runbook citation found in $CODE: wrong --code ref?" >&2; exit 2; }
# key -> anchors: the table first, else the numbering rule; "UNMAPPED" when neither applies.
awk -F'|' '
  function derive(k,   w, n, sec, lab) {
    if (k ~ /^appendix [a-c]$/) return substr(k, 10, 1)
    if (k ~ /^appendix a\.[0-9]+$/) return "a" substr(k, 12)
    if (k !~ /^section [0-9][a-z]?( |$)/) return ""
    n = split(k, w, " "); sec = "s" w[2]
    if (n == 2) return sec
    if (n == 3 && w[3] ~ /^[ptf][0-9]$/) return sec "-" w[3]
    if (w[3] ~ /^items?$/) lab = sec "-item"; else if (w[3] ~ /^steps?$/) lab = sec "-step"; else return ""
    if (n == 4) return lab w[4]
    if (n == 6 && w[5] == "and") return lab w[4] " " lab w[6]
    return ""
  }
  FILENAME == ARGV[1] { a[$1] = $2; next }
  FILENAME == ARGV[2] { known[$1] = 1; next }
  { split($0, x, "\t"); how = "table"
    if (x[2] in a) m = a[x[2]]
    else { m = derive(x[2]); how = "derived"; nn = split(m, y, " "); for (i = 1; i <= nn; i++) if (!(y[i] in known)) m = ""; if (m == "") { m = "UNMAPPED"; how = "" } }
    print x[1] "\t" x[2] "\t" m "\t" how }' "$T/citations" "$T/anchors" "$T/keyed" > "$T/mapped"
echo "$(wc -l < "$T/keyed") citations on $(cut -f1 "$T/keyed" | sort -u | wc -l) lines of $(cut -d: -f1 "$T/keyed" | sort -u | wc -l) files; table: $(wc -l < "$T/citations") entries"
while IFS=$'\t' read -r where key _; do fail "unmapped citation \"$key\" at $where"; done < <(awk -F'\t' '$3 == "UNMAPPED"' "$T/mapped")
while IFS=$'\t' read -r where key m _; do echo "  note: \"$key\" at $where mapped by the numbering rule to $m"; done < <(awk -F'\t' '$4 == "derived"' "$T/mapped")
while IFS=$'\t' read -r where _ text; do fail "\"runbook\" in prose outside every known citation at $where: $text"; done < "$T/prose"
awk -F'\t' '$3 != "-" && $3 != "UNMAPPED" { n = split($3, x, " "); for (i = 1; i <= n; i++) print x[i] }' "$T/mapped" | sort -u > "$T/used"
awk -F'|' '$2 != "-" { n = split($2, x, " "); for (i = 1; i <= n; i++) print x[i] }' "$T/citations" | sort -u > "$T/tabled"
while read -r a; do grep -q "^$a|" "$T/anchors" || fail "CITATIONS names $a, which is not in ANCHORS"; done < "$T/tabled"
cut -f2 "$T/keyed" | sort | uniq -c | awk '{ c = $1; $1 = ""; sub(/^ /, ""); print $0 "\t" c }' > "$T/counts"
if [ "$PRE" = 1 ]; then
  echo "-- the citation -> anchor table (key -> anchors: citing lines)"
  awk -F'|' 'FILENAME == ARGV[1] { split($0, x, "\t"); c[x[1]] = x[2]; next } { printf "  %-70s -> %-24s %s\n", $1, $2, ($1 in c) ? c[$1] : "0 (not cited)" }' \
    "$T/counts" "$T/citations"
  echo "-- the labels of the anchors cited, each in its section of today's RUNBOOK.md"
  awk -v mode=pre -f "$T/locate.awk" "$T/anchors" "$T/short.md" > "$T/located"
  while read -r a; do
    grep -qx "$a"$'\tfound' "$T/located" || fail "label \"$(grep "^$a|" "$T/anchors" | cut -d'|' -f2)\" of $a is in no line of its section ($(grep "^$a|" "$T/anchors" | cut -d'|' -f4)) of today's RUNBOOK.md"
  done < "$T/used"
  echo "  $(wc -l < "$T/used") anchors cited, each label checked"
else
  awk -v mode=post -f "$T/locate.awk" "$T/anchors" "$T/short.md" > "$T/short.loc"
  while read -r a; do
    r=$(awk -F'\t' -v id="$a" '$1 == id { print $2 }' "$T/short.loc")
    [ "$r" = ok ] || fail "RUNBOOK.md: anchor $a ${r:-is missing} (cited as: $(awk -F'\t' -v id="$a" '(" " $3 " ") ~ (" " id " ") { print $2 }' "$T/mapped" | sort -u | head -3 | paste -sd ';' -))"
  done < "$T/used"
fi
awk -F'|' 'FILENAME == ARGV[1] { split($0, x, "\t"); c[x[1]] = 1; next } !($1 in c) { print "  note: table entry not cited any more: " $1 }' "$T/counts" "$T/citations"

# (b) SHAs and PR numbers.
check_b() { # file name
  awk -v name="$2" 'BEGIN { h = "[0-9a-fA-F]"; h4 = h h h h; uuid = h4 h4 "-" h4 "-" h4 "-" h4 "-" h4 h4 h4 }
  { s = $0; gsub(uuid, " ", s)
    n = split(s, w, /[^0-9A-Za-z_]+/)
    for (i = 1; i <= n; i++) if (length(w[i]) >= 7 && length(w[i]) <= 40 && w[i] ~ /^[0-9a-f]+$/ && w[i] ~ /[a-f]/ && w[i] ~ /[0-9]/)
      print name ":" NR ": a SHA-like word: " w[i]
    s = $0
    while (match(s, /(^|[^A-Za-z0-9&])#[0-9]+|(^|[^A-Za-z])PR ?#?[0-9]+|pull\/[0-9]+/)) {
      m = substr(s, RSTART, RLENGTH); sub(/^[^#Pp]+/, "", m); print name ":" NR ": a PR number: " m; s = substr(s, RSTART + RLENGTH) }
  }' "$1"
}
echo "== (b) SHAs and PR numbers"
for f in short.md ref.md inventory.md; do
  [ -f "$T/$f" ] || continue
  case "$f" in short.md) name=RUNBOOK.md ;; ref.md) name=RUNBOOK-REFERENCE.md ;; *) name=$(basename "$INVENTORY") ;; esac
  out=$(check_b "$T/$f" "$name")
  if [ -n "$out" ]; then while read -r l; do fail "$l"; done <<< "$out"; else echo "  $name: none"; fi
done

# (c) links and anchors.
anchors_of() { grep -o '<a id="[^"]*"></a>' "$1" | sed 's/<a id="//; s/"><\/a>//' | sort -u; }
links_of() { # file pattern -> the ids its links of that pattern name
  grep -o -E "$2#[A-Za-z0-9_-]+" "$1" | sed 's/.*#//' | sort -u
}
if [ "$PRE" = 0 ]; then
  echo "== (c) links and anchors"
  anchors_of "$T/ref.md" > "$T/ref.ids"
  anchors_of "$T/short.md" > "$T/short.ids"
  # name file pattern ids-file
  while read -r name f pat ids shown; do
    links_of "$T/$f" "$pat" > "$T/l"
    while read -r a; do grep -qx -e "$a" "$T/$ids" || fail "$name links $shown#$a, which is no anchor of $( [ "$ids" = ref.ids ] && echo the reference || echo RUNBOOK.md )"; done < "$T/l"
  done <<'EOF'
RUNBOOK.md short.md RUNBOOK-REFERENCE\.md ref.ids RUNBOOK-REFERENCE.md
RUNBOOK.md short.md (^|[^-A-Za-z])RUNBOOK\.md short.ids RUNBOOK.md
RUNBOOK.md short.md \]\( short.ids ](
RUNBOOK-REFERENCE.md ref.md (^|[^-A-Za-z])RUNBOOK\.md short.ids RUNBOOK.md
RUNBOOK-REFERENCE.md ref.md \]\( ref.ids ](
OVERVIEW.md overview.md (^|[^-A-Za-z])RUNBOOK\.md short.ids RUNBOOK.md
OVERVIEW.md overview.md RUNBOOK-REFERENCE\.md ref.ids RUNBOOK-REFERENCE.md
PREFLIGHT.md preflight.md (^|[^-A-Za-z])RUNBOOK\.md short.ids RUNBOOK.md
PREFLIGHT.md preflight.md RUNBOOK-REFERENCE\.md ref.ids RUNBOOK-REFERENCE.md
EOF
  while read -r a; do grep -qx -e "$a" "$T/ref.ids" || fail "anchor $a of RUNBOOK.md is not in the reference"; done < "$T/short.ids"
  awk -v mode=post -f "$T/locate.awk" "$T/anchors" "$T/ref.md" > "$T/ref.loc"
  while IFS=$'\t' read -r a r; do [ "$r" = ok ] || fail "RUNBOOK-REFERENCE.md: anchor $a $r"; done < "$T/ref.loc"
  while IFS=$'\t' read -r a r; do [ "$r" = ok ] || grep -qx -e "$a" "$T/used" || fail "RUNBOOK.md: anchor $a $r"; done < "$T/short.loc"
  echo "  $(wc -l < "$T/short.ids") anchors in RUNBOOK.md, $(wc -l < "$T/ref.ids") in the reference, each checked"
fi

# (d) the step inventory: Appendix R of the reference, or the draft before the split. A row: | `anchor` | ... | target |;
# the target names RUNBOOK.md#<id> links, or starts with "reference only:" and a reason; a final "?" marks a doubtful row.
rows_of() { # file -> anchor<TAB>target
  awk '/^\|/ { n = split($0, c, "|"); if (n < 4) next; first = c[2]; last = c[n - 1]
         if (!match(first, /`[a-z0-9-]+`/)) next
         a = substr(first, RSTART + 1, RLENGTH - 2); sub(/^[ \t]+/, "", last); sub(/[ \t]+$/, "", last); print a "\t" last }' "$1"
}
D_RAN=1
if [ "$PRE" = 0 ]; then
  echo "== (d) Appendix R of the reference"
  awk '/^## / { p = ($0 ~ /^## (<a id="r"><\/a>)?Appendix R/) } p' "$T/ref.md" > "$T/appr"
  [ -s "$T/appr" ] || fail "the reference has no \"## Appendix R\""
  rows_of "$T/appr" > "$T/rows"
  cp "$T/short.ids" "$T/targets"
  cp "$T/ref.ids" "$T/known"
elif [ -f "$T/inventory.md" ]; then
  echo "== (d) the draft inventory $INVENTORY, against ANCHORS"
  rows_of "$T/inventory.md" > "$T/rows"
  cut -d'|' -f1 "$T/anchors" | sort > "$T/targets"
  cp "$T/targets" "$T/known"
fi
if [ "$D_RAN" = 1 ]; then
  if [ "$PRE" = 0 ]; then
    cut -d'|' -f1 "$T/anchors" | while read -r a; do grep -qx -e "$a" "$T/ref.ids" || echo "FAIL: anchor $a of ANCHORS is not in the reference"; done > "$T/gone"
    [ -s "$T/gone" ] && { cat "$T/gone"; FAIL=1; }
  fi
  grep -vx r "$T/known" > "$T/must"
  cut -f1 "$T/rows" | sort -u > "$T/rowids"
  while read -r a; do grep -qx -e "$a" "$T/rowids" || fail "anchor $a has no row in the inventory"; done < "$T/must"
  while read -r a; do grep -qx -e "$a" "$T/known" || fail "row anchor $a is not an anchor of the reference"; done < "$T/rowids"
  while IFS=$'\t' read -r a target; do
    ids=$(grep -o 'RUNBOOK\.md#[A-Za-z0-9_-]*' <<< "$target" | sed 's/.*#//')
    case "$target" in
      "reference only:"*) r=${target#reference only:}; r=${r%\?}; [ -n "${r// /}" ] || fail "row $a: \"reference only\" without a reason" ;;
      *) [ -n "$ids" ] || fail "row $a: the target names no RUNBOOK.md anchor and is not \"reference only: <reason>\": $target" ;;
    esac
    for i in $ids; do grep -qx -e "$i" "$T/targets" || fail "row $a: target RUNBOOK.md#$i is not an anchor of RUNBOOK.md"; done
  done < "$T/rows"
  echo "  $(wc -l < "$T/rows") rows, $(wc -l < "$T/rowids") distinct anchors; reference only: $(cut -f2 "$T/rows" | grep -c '^reference only:'); doubtful (?): $(cut -f2 "$T/rows" | grep -c '?$')"
  [ "$PRE" = 1 ] && echo "  anchors added to the scheme: $(grep '|accepted|' "$T/anchors" | cut -d'|' -f1 | paste -sd ' ' -)"
fi

# (e) backticked texts of RUNBOOK.md in src/java (a report). Paragraphs are joined first, as Markdown wraps code spans.
# Texts without a space, and those that start like a command, a statement, a setting or a path, are left out. A text is
# split at <...> (a value the node fills in), at [ and ] (a part present only in some cases, or a list) and at the
# ellipses; each fragment of 15 characters or more is looked for in the lines of src/java and in the string literals of
# the files that name DSE, with Java's concatenations undone and cut at {}, %s, %d and at the variables concatenated in.
echo "== (e) backticked texts of 25 characters or more in RUNBOOK.md, searched in $CODE:src/java (report only)"
awk '/^[ \t]*```/ { fence = !fence; next } fence { next }
     NF { l = $0; sub(/^[ \t]+/, "", l); para = para " " l; next } { flush() } END { flush() }
     function flush(   s, t) { s = para; para = ""
       while (match(s, /`[^`]+`/)) { t = substr(s, RSTART + 1, RLENGTH - 2); s = substr(s, RSTART + RLENGTH); if (length(t) >= 25) print t } }' \
  "$T/short.md" | sort -u > "$T/ticks.all"
CMD='^(nodetool|cqlsh|systemctl|journalctl|grep|ls |du |df |find |awk|tr |unzip|gzip|ss |ps |date |java|update-alternatives|alternatives|tee|scp|tar |rsync|cat |ALTER |SELECT |DELETE |CREATE |COPY |DROP |GRANT |REVOKE |UNRESTRICT|CONSISTENCY|JAVA_HOME|-D|-X|/|<|collect/|conf/|plan/|tools/|commitlog/|metadata/|data/|[a-z_]+(\.[a-z_]+)*: |[a-z_.]+ = )'
grep -v -E "$CMD" "$T/ticks.all" | grep ' ' > "$T/ticks"
awk '{ t = $0; gsub(/<[^>]*>/, "\n", t); gsub(/[][]/, "\n", t); gsub(/…/, "\n", t); gsub(/\.\.\./, "\n", t)
       n = split(t, f, "\n"); for (i = 1; i <= n; i++) { s = f[i]; sub(/^[ \t]+/, "", s); sub(/[ \t]+$/, "", s); if (length(s) >= 15) print $0 "\t" s } }' \
  "$T/ticks" > "$T/frags"
cut -f2 "$T/frags" | sort -u > "$T/fragset"
{ cat "$T/fragset"; sed 's/"/\\"/g' "$T/fragset"; } | sort -u > "$T/pats"
G grep -h -F -f "$T/pats" "$CODE" -- src/java > "$T/corpus" 2>/dev/null
G grep -l -I 'DSE' "$CODE" -- src/java | sed "s|^$CODE:||" | while read -r f; do G show "$CODE:$f"; done |
  awk '{ l = $0; gsub(/\\"/, "\"", l); sub(/^[ \t]+/, "", l); q = (l ~ /^\+?[ \t]*"/); if (q) sub(/^\+?[ \t]*"/, "", l)
         c = (l ~ /"[ \t]*\+[ \t]*$/); if (c) sub(/"[ \t]*\+[ \t]*$/, "", l)
         gsub(/"[ \t]*\+[^"]*\+[ \t]*"/, "\n", l); gsub(/\{\}|%s|%d/, "\n", l)
         printf (pc && q) ? "%s" : "\n%s", l; pc = c } END { print "" }' >> "$T/corpus"
while read -r s; do grep -qF -e "$s" -e "$(sed 's/"/\\"/g' <<< "$s")" "$T/corpus" && echo "$s"; done < "$T/fragset" > "$T/found"
awk -F'\t' 'FILENAME == ARGV[1] { ok[$0] = 1; next } { all[$1] = 1; if (!($2 in ok)) bad[$1] = bad[$1] "\t" $2 }
     END { n = 0; nb = 0; for (t in all) { n++; if (t in bad) { nb++; print "B\t" t bad[t] } }; print "A\t" n "\t" nb }' "$T/found" "$T/frags" | sort > "$T/eout"
echo "  $(wc -l < "$T/ticks.all") texts; $(( $(wc -l < "$T/ticks.all") - $(wc -l < "$T/ticks") )) left out (commands, statements, settings, paths, no space)"
awk -F'\t' '$1 == "A" { print "  " $2 " texts with a fragment of 15 characters or more; " $2 - $3 " found, " $3 " with a fragment not found:" }' "$T/eout"
awk -F'\t' '$1 == "B" { print "  `" $2 "`"; for (i = 3; i <= NF; i++) print "      not found: " $i }' "$T/eout"

# (f) section lengths against the plan's targets (a report).
echo "== (f) section lengths of RUNBOOK.md (target lines; report only)"
awk 'BEGIN {
       n = split("The procedure in brief|brief|60;How to use|how to use|18;Security first|security first|25;Stopping a node|stopping a node|10;" \
                 "0\\.|0|45;1\\.|1|140;2\\.|2|30;3\\.|3 intro|20;3a\\.|3a|25;3b\\.|3b|140;4\\.|4|140;5\\.|5|35;6\\.|6|40;" \
                 "Appendix A|A|160;Appendix B|B|36;Appendix C|C|20", e, ";")
       for (i = 1; i <= n; i++) { split(e[i], x, "|"); re[i] = x[1]; nm[i] = x[2]; tg[i] = x[3] }
       cur = "header"; order[++k] = cur }
     /^[ \t]*```/ { fence = !fence }
     { h = $0; gsub(/<a id="[^"]*"><\/a>/, "", h) }
     !fence && h ~ /^##+ / { sub(/^##+ +/, "", h); for (i = 1; i <= n; i++) if (h ~ ("^" re[i])) { cur = nm[i]; if (!(cur in len)) order[++k] = cur; break } }
     { len[cur]++; bytes += length($0) + 1 }
     END { for (j = 1; j <= k; j++) { c = order[j]; t = ""; for (i = 1; i <= n; i++) if (nm[i] == c) t = tg[i]
             w = ""; if (t != "") w = sprintf(" / %d%s", t, (len[c] > t + 0) ? "  WARN: over the target" : "")
             printf "  %-16s %5d%s\n", c, len[c], w }
           printf "  %-16s %5d / 900%s; %d bytes / 81920%s\n", "total", NR, (NR > 900) ? "  WARN" : "", bytes, (bytes > 81920) ? "  WARN" : "" }' "$T/short.md"

# (g) the reference against the base RUNBOOK.md.
strip() { # file -> the text compared: no anchors (a line only they filled is dropped), of the part before the first
          # "## " only the header table's rows but Version and Status, no Header history or Appendix R, appendix A's
          # preamble paragraph and A.1's heading replaced by markers, no trailing blanks, and the empty lines at the end
          # of the file dropped
  awk 'function out(s) { if (s == "") { blanks++; return } while (blanks > 0) { print ""; blanks-- } print s }
       /^[ \t]*```/ { fence = !fence }
       { had = ($0 ~ /<a id="/); gsub(/<a id="[^"]*"><\/a>/, ""); sub(/[ \t]+$/, ""); if (had && $0 == "") next }
       !fence && /^## / { body = 1; skip = ($0 ~ /^## (Header history|Appendix R)/); apre = ($0 ~ /^## Appendix A/); }
       !body { if ($0 ~ /^\| / && $0 !~ /^\| (Version|Status) \|/ && $0 !~ /^\| \| \|$/) out($0); next }
       skip { next }
       { out($0) }' "$1" |
  # stage 15 (a)'s change applied to the base (a no-op on the reference), then one line per paragraph
  sed -e 's/^The refusals of stages 1, 2 and 9 and the texts/The refusals of stages 1, 2, 9 and 15 (a) and the texts/' \
      -e 's/^\(### A\.1 Configuration of the mode\) (stage 1), refused at startup$/\1 (stages 1 and 15 (a)), refused at startup/' |
  awk '/^[ \t]*```/ { if (p != "") print p; p = ""; print; fence = !fence; next }
       fence { print; next }
       /^$/ || /^\|/ || /^#/ { if (p != "") print p; p = ""; print; next }
       /^[ \t]*([-*+] |[0-9]+[a-z]?\. |>)/ { if (p != "") print p; p = $0; next }
       { sub(/^[ \t]+/, "", $0); p = (p == "") ? $0 : p " " $0 }
       END { if (p != "") print p }'
}
# The Version and Status rows of the base, and the paragraphs of the reference's Header history under "**Version.**" and
# "**Status.**", as words, one per line.
rows_words() { awk -v r="$2" 'index($0, "| " r " | ") == 1 { s = substr($0, length(r) + 6); sub(/ \|[ \t]*$/, "", s); print s }' "$1" | tr -s ' \t' '\n\n'; }
hist_words() { awk -v r="$2" '/^## / { h = ($0 ~ /Header history/) } h && /^\*\*[A-Za-z ]+\.\*\*$/ { p = ($0 == "**" r ".**"); next } h && p' "$1" | tr -s ' \t' '\n\n' | grep -v '^$'; }
if [ -n "$BASE" ]; then
  gshow "$BASE" "$D/RUNBOOK.md" "$T/base.md"
  if [ "$PRE" = 0 ]; then echo "== (g) RUNBOOK-REFERENCE.md against $BASE:RUNBOOK.md"; other="$T/ref.md"
  else echo "== (g) $DOCS:RUNBOOK.md against $BASE:RUNBOOK.md (a report before the split)"; other="$T/short.md"; fi
  strip "$T/base.md" > "$T/g.base"
  strip "$other" > "$T/g.other"
  if diff -u "$T/g.base" "$T/g.other" > "$T/g.diff"; then echo "  no difference (paragraph by paragraph, line breaks aside)"
  elif [ "$PRE" = 0 ]; then fail "the text differs from the base (diff -u base other, one line per paragraph, cut at 160 characters):"; sed 's/^/    /' "$T/g.diff" | cut -c1-164 | head -100
  else echo "  differences (one line per paragraph, cut at 160 characters):"; sed 's/^/    /' "$T/g.diff" | cut -c1-164 | head -100; fi
  if [ "$PRE" = 0 ]; then
    for r in Version Status; do
      rows_words "$T/base.md" "$r" > "$T/g.row"
      hist_words "$T/ref.md" "$r" > "$T/g.hist"
      if [ -s "$T/g.row" ] && cmp -s "$T/g.row" "$T/g.hist"; then echo "  Header history, $r: the base's $r row word for word ($(wc -l < "$T/g.row") words)"
      else fail "Header history, $r: not the base's $r row word for word (first difference: $(diff "$T/g.row" "$T/g.hist" | head -3 | paste -sd ' ' -))"; fi
    done
  fi
  for f in base.md "$(basename "$other")"; do
    sed 's/<a id="[^"]*"><\/a>//g' "$T/$f" > "$T/g.show"
    echo "  in $f: $(grep -m1 '^### A\.1 ' "$T/g.show")"
    echo "    $(awk '/^The refusals of stages/ { p = 1 } p && /^[ \t]*$/ { exit } p' "$T/g.show" | head -2 | paste -sd ' ' - | cut -c1-150)"
  done
else
  echo "== (g) skipped: no --base"
fi

echo "== $([ "$FAIL" = 0 ] && echo PASS || echo FAIL)"
exit "$FAIL"
