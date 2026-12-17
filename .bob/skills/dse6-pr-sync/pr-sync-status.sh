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

# pr-sync-status.sh: sync state of the dse6-split PRs between eolivelli/cassandra and datastax/cassandra.
#
# Usage (from the root of the checkout):
#   bash .bob/skills/dse6-pr-sync/pr-sync-status.sh              status of every open dse6-split PR
#   bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --json       the same, as a JSON array
#   bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>  one PR: its commits, the author check, its next step
#                                                                and, when it has one, the plan of that step (the
#                                                                consent question and the plan script to run)
#   bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --plan       the plan of the whole series: every step of every
#                                                                PR, one consent question, one plan script to run
#   bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --body-diff  for every PR whose title or description on
#                                                                datastax/cassandra the plan would rewrite (BODY), the
#                                                                unified diff of the current text against the new one;
#                                                                and the PRs whose text is refused (writes nothing)
#   ... [--json | --plan | --body-diff] --feat-leader <eolivelli|origin>
#                                                                only when the owner said which side of a rebased
#                                                                feature branch leads (REFERENCE.md#feature-branch)
#   ... --verbose                                                with any mode: the full output on stdout (the table,
#                                                                every step, every text, progress lines on stderr)
#   bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --merge <n> [--merge-message <file>]
#                                                                only when the owner asks: the checks and the plan of
#                                                                the squash merge of that one PR into the feature
#                                                                branch on datastax/cassandra (its own consent question,
#                                                                its own plan script; REFERENCE.md#merge)
#
# The branch layout of 2026-12-17 (FEAT_RETIRED): the feature branch HCD-608-dse-to-hcd2-feat was merged into main on
# datastax/cassandra and deleted there, so the series targets main: a fork PR with base main is ported with base main,
# the maintainers of datastax/cassandra merge it, and this skill never merges into main (--merge is refused) nor
# touches the retired branch (its row is RETIRED; --feat-leader is refused). HCD-608-integration holds every patch for
# end-to-end tests (a generated branch, never merged).
# The branch layout of 2026-11-18 (FEAT_RETIRED empty): the series targets the feature branch (its reviewed patches
# are merged into it on datastax/cassandra; it is merged into main at the end). Only the feature and integration
# branches have PRs against main then.
#
# eolivelli/cassandra is the source of truth of the PR branches and datastax/cassandra (git remote origin) mirrors it:
# for every open PR of eolivelli/cassandra labelled dse6-split, the origin branch must hold the eolivelli head and the
# origin PR must have the eolivelli PR's base (the feature branch, or the origin branch of the lower PR for a stacked
# PR; main for the integration PR). The feature branch itself goes the other way once created: datastax/cassandra
# leads, eolivelli/cassandra follows by fast-forward. For each PR it reads:
#   - the PR's own commits, from GitHub and from git (eolivelli <base>..<head>), and their authors: every author email
#     must be at ibm.com, without co-authors;
#   - its peer PR on datastax/cassandra (open, merged or closed), matched by head branch, then by title, and the
#     origin labels;
#   - for a stacked PR (base dse6/..., dse51/... or the preview branch), the lower PR, on both repositories;
#   - the dse6-ported-to-origin label of the eolivelli PR;
#   - the title and description of both PRs: the eolivelli ones, translated for datastax/cassandra (the references to
#     the PRs of the fork become their origin PRs), must equal the origin ones,
# and prints the next step (NEXT): one or more actions joined by "+" (RETARGET, PORT, UPDATE, RESTACK, BASE,
# ORIGIN_LABEL, LABEL, BODY), or one of DONE, WAIT, SKIP, OWNER, STOP (REFERENCE.md#next). The feature branch has a
# row of its own, with its actions (FEAT_CREATE, FEAT_FF, FEAT_PUSH, FEAT_FORCE_ORIGIN, FEAT_FORCE_EOL, MAIN_FF,
# FEAT_PR, FEAT_ORIGIN_PR, ORIGIN_LABEL, LABEL).
#
# The branches dse-to-cc5* (the project's own branches, with its notes and skills) live on eolivelli/cassandra only:
# a PR with such a head or base is a STOP, and the plan script refuses any push or PR on datastax/cassandra naming one.
# No text this skill writes on datastax/cassandra (a title, a description, a squash message, the messages of the
# commits it pushes) may name them, or hold a word of PUBLIC_DENY_RE: such a PR is a STOP, such a merge refused.
#
# Read-only on GitHub: it never pushes, never edits a PR, never adds a label or a comment. It runs `git fetch`
# (remote-tracking refs and objects only; the working tree and the local branches are not touched). --plan,
# --check and --merge write the plan script under ~/.cache/dse6-pr-sync/; the plan script does the writes, and only
# when run, as its RUN line says: bash <plan file> <plan id>, the plan id being the start of the plan file's hash,
# which the short consent names (the plan script refuses to run when the two differ).
#
# Output: every mode but --json writes its full detail to a run directory, ~/.cache/dse6-pr-sync/run-<time>-<pid>/
# (status.txt: the table of every PR; texts.txt: every title and description a plan would write on datastax/cassandra,
# as diffs; plan.txt: every step and the long text of the consent), and prints on stdout a short summary (the PRs
# grouped by NEXT, every STOP and OWNER row with the section of REFERENCE.md that explains it, the plan's counts, the
# short consent, the RUN line). With --verbose, stdout has the full detail as before 2026-11-20 (with CONSENT_DETAIL=,
# the long consent, before the short CONSENT=). The plan script prints the same way: without --verbose (its second
# argument) only the failures, the new PRs, the merge's lines and the end; the rest goes to plan-run.log in the run
# directory of the plan.
#
# Exit codes: 0 done (--check: NEXT is not STOP; --plan: PLAN=READY or PLAN=EMPTY; --merge: MERGE=READY),
#             1 --check: NEXT is STOP (author check BAD among others); --plan: PLAN=BLOCKED; --merge: MERGE=REFUSED,
#             2 usage error, 3 a repository could not be read (nothing about it is reported then).
#
# Requires: gh (authenticated for github.com), jq, git, curl.

# The plan script is written with emit '...': its $ expansions are meant for the plan script, not for this one.
# shellcheck disable=SC2016
set -euo pipefail

EOLIVELLI_REPO="eolivelli/cassandra"
ORIGIN_REPO="datastax/cassandra"
ORIGIN_OWNER="datastax"
MAIN_BRANCH="main"
# On 2026-11-14 both repositories renamed main-5.0 (HCD 2.0) to main and the former main (HCD 1.2, the 4.0 line) to
# main-4.0. A branch named main-5.0 again, or an open PR with that base, is the old layout: STOP
# (REFERENCE.md#stop-old-layout). A PR merged into main-5.0 before the rename counts as merged into main.
OLD_MAIN_BRANCH="main-5.0"
# The HCD 1.2 line: never a base, never pushed.
NEVER_BRANCH="main-4.0"
RENAME_NOTE="$OLD_MAIN_BRANCH was renamed $MAIN_BRANCH on both repositories on 2026-11-14"
RENAME_NOTE+=" (and the former $MAIN_BRANCH to $NEVER_BRANCH)"
# The text of a STOP for a base main-5.0.
OLD_BASE_TEXT="but $RENAME_NOTE: this is the old branch layout, so nothing is planned against it; tell the user."
# The author check (REFERENCE.md#stop-authors): every commit of a PR must have an author email at ibm.com (the domain
# exactly, any case; one @, a local part of ASCII letters, digits and . _ % + -) and no co-author. The same ERE serves
# awk, jq and bash alike in any locale: listed characters only (no range, no character class, no case folding), no
# backslash. (jq's $ also matches before a final newline: jq tests the email with its newlines shown as <LF>.)
AUTHOR_DOMAIN="ibm.com"
AUTHOR_LOCAL_CHARS="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._%+-"
AUTHOR_EMAIL_RE="^[$AUTHOR_LOCAL_CHARS]+@[iI][bB][mM][.][cC][oO][mM]\$"
# The identity of the commits the skill itself makes (the rebases of a RETARGET): never anyone else's.
OWN_EMAIL="enrico.olivelli@ibm.com"
OWN_NAME="Enrico Olivelli"
SOURCE_LABEL="dse6-split"
PORTED_LABEL="dse6-ported-to-origin"
ORIGIN_LABEL="dse-to-hcd2"
WORK_DIR="$HOME/.cache/dse6-pr-sync"
PLAN_MAX_AGE=7200
# The run directory of this run (open_run_dir), kept for a day: the full table, every step, every text.
RUN_DIR="$WORK_DIR/run-$(date +%Y%m%d-%H%M%S)-$$"
RUN_KEEP_MIN=1440
# The preview branch: main plus merges of the tops of the server-side stacks, rebuilt often by the owner. Its
# eolivelli PR (draft, never merged) keeps the origin branch in sync; other PRs (the test-only P21 and P40, the
# preflight tool from P22) are stacked on it.
PREVIEW_BRANCH="dse-to-hcd-server-side-preview"
# The feature branch (decision 3ew, 2026-11-18): the target of the series. Created on datastax/cassandra at the commit
# eolivelli has (a commit of main); then its PRs are merged into it there, and eolivelli fast-forwards to it. Its PR
# against main is opened once it is ahead of main (GitHub refuses a PR without commits) and merged at the very end.
FEAT_BRANCH="HCD-608-dse-to-hcd2-feat"
FEAT_TITLE="HCD-608: DSE 6.8/6.9 and DSE 5.1 to HCD 2.0 in-place upgrade"
FEAT_BODY="The in-place upgrade from DSE 6.8, DSE 6.9 and DSE 5.1 to HCD 2.0 (HCD-608). This branch collects the"
FEAT_BODY+=" reviewed patches of the series, each one merged here through its own pull request after its review."
FEAT_BODY+=$'\n\n'"It is merged into main once the series is complete: do not merge it before."
# The layout of 2026-12-17: the feature branch was merged into main on datastax/cassandra and deleted there, so it is
# retired and the series targets main: a new patch is a fork PR with base main (or stacked on a branch of the series),
# ported with base main; the maintainers of datastax/cassandra merge it. The feature branch is never created, pushed
# or forced again, nor a base; a branch of that name back on datastax/cassandra is a STOP of its row, and a fork PR
# still on it an OWNER (retarget it to main). Empty: the layout of 2026-11-18 (the series targets the feature branch).
FEAT_RETIRED=yes
RETIRED_DATE="2026-12-17"
# The branch the series targets: main while the feature branch is retired, else the feature branch.
if [[ -n "$FEAT_RETIRED" ]]; then TARGET_BRANCH="$MAIN_BRANCH"; else TARGET_BRANCH="$FEAT_BRANCH"; fi
# The integration branch: every patch, reviewed or not, for end-to-end tests; generated, force-pushed at each refresh,
# never merged, never retargeted. Its PR (a draft against main) only keeps the branch in sync on datastax/cassandra.
INTEG_BRANCH="HCD-608-integration"
# The project's own branches (its notes, its skills, the branches the test runs use): never on datastax/cassandra.
PRIVATE_GLOB="dse-to-cc5*"
# The directory of the reader documents, whose name a text may give (docs/dse-to-cc5/RUNBOOK.md): not a branch.
DOCS_DIR="docs/dse-to-cc5"
# The reader documents, the only files of that directory the integration branch may carry to datastax/cassandra.
READER_DOCS=(OVERVIEW.md RUNBOOK.md RUNBOOK-REFERENCE.md RUNBOOK-DSE51.md PREFLIGHT.md SECURITY.md)
# The words that never appear in a text this skill writes on datastax/cassandra (grep -E, case-insensitive), besides
# the names of the project's own branches.
PUBLIC_DENY_RE='eolivelli|claude|anthropic|co-authored[- ]?by|generated[[:space:]]+with|ai[- ]?assistant'
PUBLIC_DENY_RE+='|(^|[^[:alnum:]_])llms?([^[:alnum:]_]|$)'
# What a reference to a PR of the series that has no origin PR yet becomes in a translated text (see translate_text).
LATER_TEXT="a later PR"
# The mark, in a translated text of a plan, of the number of the origin PR a PORT of the same plan opens for the fork PR
# <n>: @@ORIGIN_PR_OF_<n>@@, filled in by the plan script once that PR exists.
MARK_PREFIX="@@ORIGIN_PR_OF_"
# The prefixes of the branches of the stacked series: dse6/ (the DSE 6 PRs) and dse51/ (the DSE 5.1 PRs, a stack on
# top of a dse6/ PR). Both follow the same rules; the dse51/ stack is not merged into the preview branch. The
# prefixes go into a regular expression as they are: letters and digits only.
STACK_PREFIXES=(dse6 dse51)
STACK_ALT=$(IFS='|'; echo "${STACK_PREFIXES[*]}")
STACK_RE="^($STACK_ALT)/[A-Za-z0-9._/-]+\$"
# The prefixes for the messages: "dse6/..., dse51/..." and "dse6/* and dse51/*".
STACK_TEXT="${STACK_PREFIXES[*]/%//...}"
STACK_TEXT="${STACK_TEXT// /, }"
STACK_GLOBS="${STACK_PREFIXES[*]/%//*}"
STACK_GLOBS="${STACK_GLOBS// / and }"
# The heads of the PRs this skill pushes: the stacked series, the preview branch and the integration branch. Their
# bases: the feature branch, a branch of the series or the preview branch (main for the integration PR only).
BRANCH_RE="^(($STACK_ALT)/[A-Za-z0-9._/-]+|$PREVIEW_BRANCH|$INTEG_BRANCH)\$"
# The preview PR: a draft, with this title prefix.
PREVIEW_TITLE="HCD-608: [PREVIEW]"
# Actions that write to datastax/cassandra (blocked when gh cannot reach it).
ORIGIN_WRITES=" RETARGET PORT UPDATE RESTACK BASE ORIGIN_LABEL BODY FEAT_CREATE FEAT_PUSH FEAT_FORCE_ORIGIN FEAT_ORIGIN_PR "
# Actions that change an origin branch or base (a PR stacked on it waits for them in --check).
ORIGIN_SYNCS=" RETARGET PORT UPDATE RESTACK BASE "

usage() {
  echo "Usage: bash .bob/skills/dse6-pr-sync/pr-sync-status.sh [--json | --check <eolivelli PR number> | --plan" >&2
  echo "       | --body-diff] [--feat-leader eolivelli|origin] (with the status, --json, --plan or --body-diff, only on" >&2
  echo "       the owner's word)" >&2
  echo "       | --merge <eolivelli PR number> [--merge-message <file>] (one PR, only when the owner asks)" >&2
  echo "       [--verbose] (anywhere: the full output on stdout)" >&2
  exit 2
}

# is_stack <branch>: the branch is one of the stacked series (dse6/..., dse51/...).
is_stack() {
  [[ "$1" =~ $STACK_RE ]]
}

# public_problem <text>: sets PUB_LINE to the first line of the text that must not be written to datastax/cassandra,
# and PUB_WHY to the reason ("names one of the project's own branches (dse-to-cc5*)": anything "dse-to-cc5" but the
# directory docs/dse-to-cc5 of the reader documents; or 'holds "<word>"', a word of PUBLIC_DENY_RE); both "" when the
# text may be written. Returns 0 when there is a problem.
# (No pipe into grep -q: under pipefail its early exit would make sed fail with SIGPIPE on a long text.)
public_problem() {
  local t i w
  PUB_LINE=""
  PUB_WHY=""
  t=$(sed -E "s#$DOCS_DIR(/|[^-A-Za-z0-9_]|\$)#\1#g" <<<"$1")
  i=$(grep -n -i -m 1 -E -e "${PRIVATE_GLOB%\*}" <<<"$t" | cut -d: -f1 || true)
  if [[ -n "$i" ]]; then
    PUB_WHY="names one of the project's own branches ($PRIVATE_GLOB)"
  else
    i=$(grep -n -i -m 1 -E -e "$PUBLIC_DENY_RE" <<<"$t" | cut -d: -f1 || true)
    if [[ -z "$i" ]]; then
      # A phrase of the list split by a line break: the lines joined.
      w=$(tr '\n' ' ' <<<"$t" | grep -o -i -m 1 -E -e "$PUBLIC_DENY_RE" | head -n 1 || true)
      [[ -n "$w" ]] || return 1
      PUB_WHY="holds \"$(tr -s ' ' <<<"$w" | sed -E 's/^[^[:alnum:]]+//; s/[^[:alnum:]]+$//')\" across a line break, never"
      PUB_WHY+=" written to $ORIGIN_REPO"
      # The first line that, joined with the next one, holds it.
      PUB_LINE=$(awk -v re="$PUBLIC_DENY_RE" 'NR > 1 && tolower(prev " " $0) ~ re { print prev " / " $0; exit } { prev = $0 }' \
        <<<"$t")
      PUB_LINE="${PUB_LINE:-(two lines joined)}"
      if [[ ${#PUB_LINE} -gt 160 ]]; then PUB_LINE="${PUB_LINE:0:160}..."; fi
      return 0
    fi
    w=$(sed -n "${i}p" <<<"$t" | grep -o -i -m 1 -E -e "$PUBLIC_DENY_RE" | head -n 1 |
      sed -E 's/^[^[:alnum:]]+//; s/[^[:alnum:]]+$//' || true)
    PUB_WHY="holds \"$w\", never written to $ORIGIN_REPO"
  fi
  PUB_LINE=$(sed -n "${i}p" <<<"$1")
  if [[ ${#PUB_LINE} -gt 160 ]]; then PUB_LINE="${PUB_LINE:0:160}..."; fi
  return 0
}

# is_private <branch>: one of the project's own branches (dse-to-cc5*), which never go to datastax/cassandra.
is_private() {
  # shellcheck disable=SC2053  # the right side is a glob on purpose
  [[ "$1" == $PRIVATE_GLOB ]]
}

die() {
  echo "ERROR: $* (see REFERENCE.md#errors)" >&2
  exit 3
}

log() {
  echo "$*" >&2
}

# progress <text>: a progress line on stderr, only with --verbose.
progress() {
  [[ -z "$VERBOSE" ]] || echo "$*" >&2
}

MODE=table
CHECK_PR=""
# --verbose, anywhere among the arguments: the full output of every mode on stdout (the table, every step, every text),
# as before 2026-11-20, besides the files of the run directory. Without it, stdout is a short summary
# (REFERENCE.md#output).
VERBOSE=""
ARGS=()
for a in "$@"; do
  if [[ "$a" == "--verbose" ]]; then VERBOSE=yes; else ARGS+=("$a"); fi
done
set -- ${ARGS[@]+"${ARGS[@]}"}
# The side that leads after the owner rebased the feature branch onto main on one repository only (the two then
# differ): given only on the owner's word, never guessed.
FEAT_LEADER=""
if [[ "${1:-}" == "--feat-leader" || "${2:-}" == "--feat-leader" ]]; then
  if [[ "${1:-}" == "--feat-leader" ]]; then
    [[ $# -eq 2 ]] || usage
    FEAT_LEADER="$2"
    set --
  else
    [[ $# -eq 3 && ( "$1" == "--json" || "$1" == "--plan" || "$1" == "--body-diff" ) ]] || usage
    FEAT_LEADER="$3"
    set -- "$1"
  fi
  [[ "$FEAT_LEADER" == "eolivelli" || "$FEAT_LEADER" == "origin" ]] || usage
  if [[ -n "$FEAT_RETIRED" ]]; then
    echo "ERROR: --feat-leader refused: the feature branch $FEAT_BRANCH is retired (layout of $RETIRED_DATE: merged into" \
      "$MAIN_BRANCH on $ORIGIN_REPO), so no side of it leads; run again without it (see REFERENCE.md#feature-branch)" >&2
    exit 2
  fi
fi
case "${1:-}" in
  "") [[ $# -eq 0 ]] || usage ;;
  --json) [[ $# -eq 1 ]] || usage; MODE=json ;;
  --plan) [[ $# -eq 1 ]] || usage; MODE=plan ;;
  --body-diff) [[ $# -eq 1 ]] || usage; MODE=bodydiff ;;
  --check) [[ $# -eq 2 && "$2" =~ ^[0-9]+$ ]] || usage; MODE=check; CHECK_PR="$2" ;;
  --merge)
    [[ ( $# -eq 2 || ( $# -eq 4 && "$3" == "--merge-message" ) ) && "$2" =~ ^[0-9]+$ ]] || usage
    MODE=merge; CHECK_PR="$2"; MERGE_MSG_FILE="${4:-}" ;;
  *) usage ;;
esac
# The owner's squash message (--merge-message): read before anything else, so that a wrong path fails at once.
MERGE_MSG_TEXT=""
if [[ -n "${MERGE_MSG_FILE:-}" ]]; then
  [[ -f "$MERGE_MSG_FILE" && -r "$MERGE_MSG_FILE" ]] || { echo "ERROR: cannot read the message file $MERGE_MSG_FILE" >&2; exit 2; }
  MERGE_MSG_TEXT=$(tr -d '\r' <"$MERGE_MSG_FILE")
fi

for cmd in gh jq git curl; do
  command -v "$cmd" >/dev/null 2>&1 || die "'$cmd' is required but not found in PATH."
done

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

REPO_DIR=$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel 2>/dev/null) ||
  die "the script is not inside a git checkout."

# remote_check <remote> <owner/repo>: the remote must exist and point to that GitHub repository.
remote_check() {
  local url
  url=$(git -C "$REPO_DIR" remote get-url "$1" 2>/dev/null) || die "git remote '$1' is missing (expected github.com/$2)."
  [[ "$url" =~ github\.com[:/]$2(\.git)?/?$ ]] || die "git remote '$1' is $url, expected github.com/$2."
}
remote_check eolivelli "$EOLIVELLI_REPO"
remote_check origin "$ORIGIN_REPO"

gh auth status --hostname github.com >/dev/null 2>&1 || die "gh is not logged in to github.com (run: gh auth status)."
GH_LOGIN=$(gh api user --jq .login 2>"$TMP/gh.err") || die "gh api user: $(tr '\n' ' ' <"$TMP/gh.err")"

# ── git helpers (fetch objects, test ancestry) ───────────────────────────────────────────────────────────────────────

# ensure_commit <remote> <refspec> <sha>: makes sure the commit is in the local object store, fetching it if needed.
ensure_commit() {
  if git -C "$REPO_DIR" cat-file -e "$3^{commit}" 2>/dev/null; then
    return 0
  fi
  git -C "$REPO_DIR" fetch --quiet --no-write-fetch-head "$1" "$2" 2>"$TMP/git.err" ||
    die "git fetch $1 $2 failed: $(tr '\n' ' ' <"$TMP/git.err")"
  git -C "$REPO_DIR" cat-file -e "$3^{commit}" 2>/dev/null ||
    die "commit $3 is not in $1 $2: it moved while checking; run the command again."
}

# have_commit <sha>: the commit must be in the local object store (fetched at the start).
have_commit() {
  git -C "$REPO_DIR" cat-file -e "$1^{commit}" 2>/dev/null ||
    die "commit $1 is not in the local repository after the fetch: a branch moved while reading; run the command again."
}

# is_ancestor <sha1> <sha2>: sets ANC to yes when sha1 is in the history of sha2 (or equal), else no.
is_ancestor() {
  local rc=0
  git -C "$REPO_DIR" merge-base --is-ancestor "$1" "$2" 2>"$TMP/git.err" || rc=$?
  case "$rc" in
    0) ANC=yes ;;
    1) ANC=no ;;
    *) die "git merge-base --is-ancestor $1 $2 failed: $(tr '\n' ' ' <"$TMP/git.err")" ;;
  esac
}

# rev_set <range>: the commits of the range, sorted, one per line.
rev_set() {
  git -C "$REPO_DIR" rev-list "$1" | sort
}

# The commits of a range with author and co-authors: <sha> TAB <author email> TAB <co-authors> TAB <subject>. Git
# keeps a tab inside an author email or a trailer, so each field is read by a git log of its own (<sha> SPACE <field>,
# one line per commit) and a tab inside one is shown as <TAB>: the fields never shift.
range_log() {
  local ae co su
  ae=$(git -C "$REPO_DIR" log --format='%H %ae' "$1") || die "git log $1 failed"
  co=$(git -C "$REPO_DIR" log --format='%H %(trailers:key=Co-authored-by,valueonly,separator=%x2C)' "$1") ||
    die "git log $1 failed"
  su=$(git -C "$REPO_DIR" log --format='%H %s' "$1") || die "git log $1 failed"
  AE="$ae" CO="$co" SU="$su" awk '
    function load(v, m,   n, i, l, k) {
      n = split(v, l, "\n")
      for (i = 1; i <= n; i++) { k = index(l[i], " "); if (k > 0) m[substr(l[i], 1, k - 1)] = substr(l[i], k + 1) }
    }
    BEGIN {
      load(ENVIRON["CO"], co); load(ENVIRON["SU"], su)
      n = split(ENVIRON["AE"], l, "\n")
      for (i = 1; i <= n; i++) {
        k = index(l[i], " "); if (k == 0) continue
        h = substr(l[i], 1, k - 1); e = substr(l[i], k + 1); c = co[h]; s = su[h]
        gsub(/\t/, "<TAB>", e); gsub(/\t/, "<TAB>", c); gsub(/\t/, " ", s)
        printf "%s\t%s\t%s\t%s\n", h, e, c, s
      }
    }'
}
print_log() {
  awk -F'\t' '$1 != "" { printf "  %s  %s%s  %s\n", substr($1, 1, 10), $2, ($3 == "" ? "" : " co-author " $3), $4 }' <<<"$1"
}
# bad_in_log <range_log output>: the authors failing the author check, comma-separated ("" when none), sorted by byte
# like jq's unique.
bad_in_log() {
  awk -F'\t' -v r="$AUTHOR_EMAIL_RE" '$1 != "" && ($2 !~ r || $3 != "") {
      print ($2 == "" ? "(no email)" : $2) ($3 == "" ? "" : " co-author " $3) }' <<<"$1" | LC_ALL=C sort -u |
    paste -sd, -
}

# ── eolivelli/cassandra (gh, authenticated) ──────────────────────────────────────────────────────────────────────────

# The body too: the title and the body are translated for datastax/cassandra (PORT, BODY).
EOL_FIELDS="number,title,url,state,isDraft,headRefName,baseRefName,headRefOid,labels,body"

progress "Reading the open $SOURCE_LABEL PRs of $EOLIVELLI_REPO..."
SOURCE_PRS=$(gh pr list --repo "$EOLIVELLI_REPO" --label "$SOURCE_LABEL" --state open --limit 500 \
  --json "$EOL_FIELDS" 2>"$TMP/gh.err") || die "cannot read $EOLIVELLI_REPO: $(tr '\n' ' ' <"$TMP/gh.err")"
SOURCE_PRS=$(jq -c 'sort_by(.number)' <<<"$SOURCE_PRS")
# The feature branch's PR is not a PR of the series (its row is separate); it is looked up by its head, whatever its
# labels.
FEAT_EOL_PRS=$(gh pr list --repo "$EOLIVELLI_REPO" --head "$FEAT_BRANCH" --state open --limit 10 \
  --json "number,title,url,isDraft,baseRefName,labels" 2>"$TMP/gh.err") ||
  die "cannot read the PRs of $FEAT_BRANCH on $EOLIVELLI_REPO: $(tr '\n' ' ' <"$TMP/gh.err")"
SOURCE_PRS=$(jq -c --arg f "$FEAT_BRANCH" 'map(select(.headRefName != $f))' <<<"$SOURCE_PRS")

# pr_commits <n>: the PR's own commits as GitHub lists them, [{sha, emails: [author and co-authors], total}], total
# being GitHub's count of the PR's commits. Read in pages: gh pr view --json commits gives the first 100 only.
COMMITS_QUERY='query($owner: String!, $name: String!, $n: Int!, $endCursor: String) {'
COMMITS_QUERY+=' repository(owner: $owner, name: $name) { pullRequest(number: $n) {'
COMMITS_QUERY+=' commits(first: 100, after: $endCursor) { totalCount pageInfo { hasNextPage endCursor }'
COMMITS_QUERY+=' nodes { commit { oid authors(first: 100) { nodes { email } } } } } } } }'
pr_commits() {
  local out
  out=$(gh api graphql --paginate --raw-field query="$COMMITS_QUERY" --raw-field owner="${EOLIVELLI_REPO%%/*}" \
    --raw-field name="${EOLIVELLI_REPO#*/}" --field n="$1" \
    --jq '.data.repository.pullRequest.commits as $c | $c.nodes[]
          | {sha: .commit.oid, emails: [.commit.authors.nodes[].email], total: $c.totalCount}' \
    2>"$TMP/gh.err") || die "cannot read the commits of $EOLIVELLI_REPO#$1: $(tr '\n' ' ' <"$TMP/gh.err")"
  jq -cs '.' <<<"$out" || die "cannot read the commits of $EOLIVELLI_REPO#$1: bad JSON"
}

# ── datastax/cassandra (read only: gh when it can, else unauthenticated REST) ────────────────────────────────────────

ORIGIN_API=""
SSO_URL=""
RATE_FILE="$TMP/rate"

# origin_fetch <REST path with query>: reads it into $TMP/origin.body, sets OCODE to the HTTP status (200, 404, ...).
# Exits 3 when the read itself fails or the unauthenticated budget is used up.
origin_fetch() {
  local path="$1" reset
  if [[ "$ORIGIN_API" == "gh" ]]; then
    if gh api "$path" >"$TMP/origin.body" 2>"$TMP/origin.err"; then
      OCODE=200
    elif grep -q 'HTTP 404' "$TMP/origin.err"; then
      OCODE=404
    else
      die "cannot read $ORIGIN_REPO (gh api $path): $(tr '\n' ' ' <"$TMP/origin.err")"
    fi
    return 0
  fi
  OCODE=$(curl -sS --max-time 60 -D "$TMP/origin.hdr" -o "$TMP/origin.body" -w '%{http_code}' \
    -H 'Accept: application/vnd.github+json' "https://api.github.com/$path" 2>"$TMP/origin.err") ||
    die "cannot read $ORIGIN_REPO (curl $path): $(tr '\n' ' ' <"$TMP/origin.err")"
  tr -d '\r' <"$TMP/origin.hdr" | awk 'tolower($1) == "x-ratelimit-remaining:" { print $2 }' >"$RATE_FILE"
  if [[ "$OCODE" != "200" && "$OCODE" != "404" ]]; then
    reset=$(tr -d '\r' <"$TMP/origin.hdr" | awk 'tolower($1) == "x-ratelimit-reset:" { print $2 }')
    if [[ "$(cat "$RATE_FILE")" == "0" && -n "$reset" ]]; then
      die "cannot read $ORIGIN_REPO: the unauthenticated REST limit (60 requests per hour) is used up until $(date -d "@$reset" '+%H:%M'); run again after that time."
    fi
    die "cannot read $ORIGIN_REPO (unauthenticated REST $path): HTTP $OCODE $(jq -r '.message // empty' "$TMP/origin.body" 2>/dev/null)"
  fi
}

# origin_get <REST path with query>: prints the JSON body; exits 3 (never prints "not found") when the read fails.
# Call it only as a plain assignment, x=$(origin_get ...), so that the exit stops the script.
origin_get() {
  origin_fetch "$1"
  [[ "$OCODE" == "200" ]] || die "cannot read $ORIGIN_REPO ($1): HTTP $OCODE"
  cat "$TMP/origin.body"
}

progress "Probing read access to $ORIGIN_REPO..."
if gh api "repos/$ORIGIN_REPO" --jq .full_name >/dev/null 2>"$TMP/probe.err"; then
  ORIGIN_API=gh
else
  ORIGIN_API=curl
  SSO_URL=$(grep -o 'https://github\.com/orgs/[^ ]*/sso[^ ]*' "$TMP/probe.err" | head -n 1 || true)
  log "NOTE: gh cannot read $ORIGIN_REPO: $(grep -o '^[^.]*' "$TMP/probe.err" | head -n 1 || true)."
  log "NOTE: reading $ORIGIN_REPO with unauthenticated REST instead (read only, 60 requests per hour)."
  probe=$(origin_get "repos/$ORIGIN_REPO")
  [[ -n "$probe" ]] || die "cannot read $ORIGIN_REPO with unauthenticated REST (empty answer)."
fi
# A merge needs gh on datastax/cassandra (its reviews, its review threads, the merge itself): refused at once, before
# the reads of the series spend the unauthenticated budget.
if [[ "$MODE" == "merge" && "$ORIGIN_API" == "curl" ]]; then
  echo "MERGE=REFUSED: gh cannot read or write $ORIGIN_REPO (SAML), so nothing can be merged there. The user must authorize the gh token for the $ORIGIN_OWNER organization first: ${SSO_URL:-see gh auth status}. Then run the merge check again."
  exit 1
fi

# The label every origin PR of the series carries. The owner creates it; this skill never does.
origin_fetch "repos/$ORIGIN_REPO/labels/$ORIGIN_LABEL"
ORIGIN_LABEL_EXISTS=no
if [[ "$OCODE" == "200" ]]; then ORIGIN_LABEL_EXISTS=yes; fi
ORIGIN_LABEL_CMD="gh label create $ORIGIN_LABEL --repo $ORIGIN_REPO --description \"DSE 6 to HCD 2.0 compatibility\""

# A REST pull request as {number, title, url, state: open|merged|closed, base, head, head_sha, author, head_repo,
# merge_commit, labels, body}. The body is left out of what --json prints (NO_BODY).
NORM='{number, title, url: .html_url, state: (if .merged_at then "merged" else .state end),
       base: .base.ref, head: .head.ref, head_sha: .head.sha, author: (.user.login // null),
       head_repo: (.head.repo.full_name // null), merge_commit: (.merge_commit_sha // null),
       labels: [(.labels // [])[] | .name], body: (.body // "")}'
NO_BODY='if . == null then null else del(.body) end'
# From several PRs, the open one first, else the last merged, else the last closed; null when none.
PICK='(map(select(.state == "open")) | sort_by(-.number)) + (map(select(.state == "merged")) | sort_by(-.number))
      + (map(select(.state == "closed")) | sort_by(-.number)) | .[0] // null'

declare -A ORIGIN_BY_BRANCH=()
# origin_pr_by_branch <branch>: sets R to the origin PR whose head is datastax:<branch> (JSON), or "null".
origin_pr_by_branch() {
  local q json
  if [[ -z "${ORIGIN_BY_BRANCH[$1]+set}" ]]; then
    q=$(jq -rn --arg h "$ORIGIN_OWNER:$1" '$h | @uri')
    json=$(origin_get "repos/$ORIGIN_REPO/pulls?head=$q&state=all&per_page=100")
    ORIGIN_BY_BRANCH[$1]=$(jq -c "[.[] | $NORM] | $PICK" <<<"$json")
  fi
  R="${ORIGIN_BY_BRANCH[$1]}"
}

OWN_PRS=""
# origin_pr_by_title <title>: sets R to the origin PR of the gh user with exactly that title (JSON), or "null".
origin_pr_by_title() {
  local q page total json numbers n all
  if [[ -z "$OWN_PRS" ]]; then
    q=$(jq -rn --arg q "repo:$ORIGIN_REPO is:pr author:$GH_LOGIN" '$q | @uri')
    OWN_PRS="[]"
    page=1
    while :; do
      json=$(origin_get "search/issues?q=$q&per_page=100&page=$page")
      total=$(jq '.total_count' <<<"$json")
      OWN_PRS=$(jq -c --argjson more "$(jq -c '[.items[] | {number, title}]' <<<"$json")" '. + $more' <<<"$OWN_PRS")
      if [[ $(jq 'length' <<<"$OWN_PRS") -ge "$total" || $page -ge 10 || $(jq '.items | length' <<<"$json") -eq 0 ]]; then
        break
      fi
      page=$((page + 1))
    done
  fi
  numbers=$(jq -r --arg t "$1" '.[] | select(.title == $t) | .number' <<<"$OWN_PRS")
  all="[]"
  for n in $numbers; do
    json=$(origin_get "repos/$ORIGIN_REPO/pulls/$n")
    # (Through stdin: with its body, a PR may be longer than an argument may be.)
    all=$({ echo "$all"; jq -c "$NORM" <<<"$json"; } | jq -cs '.[0] + [.[1]]')
  done
  R=$(jq -c "$PICK" <<<"$all")
}

# ── branches of both repositories (git) ──────────────────────────────────────────────────────────────────────────────

declare -A EOL_SHA_OF=() ORIGIN_SHA_OF=()
# OLD_SHA_OF[<remote>]: the SHA of a branch main-5.0 on that remote (the old layout), never fetched; kept out of the
# arrays of read_heads, so that a base main-5.0 is never read as a branch.
declare -A OLD_SHA_OF=()
# read_heads <remote> <array name>: <array>[<branch>] = sha, for main, every branch of the stacked series, the preview
# branch, the feature branch and the integration branch; and for main-5.0, only to tell that it exists (the old
# layout).
# shellcheck disable=SC2034  # arr is a name reference to the caller's array
read_heads() {
  local out sha ref b p
  local -a patterns=("refs/heads/$MAIN_BRANCH" "refs/heads/$OLD_MAIN_BRANCH" "refs/heads/$PREVIEW_BRANCH"
    "refs/heads/$FEAT_BRANCH" "refs/heads/$INTEG_BRANCH")
  for p in "${STACK_PREFIXES[@]}"; do patterns+=("refs/heads/$p/*"); done
  out=$(git -C "$REPO_DIR" ls-remote "$1" "${patterns[@]}" 2>"$TMP/git.err") ||
    die "git ls-remote $1 failed: $(tr '\n' ' ' <"$TMP/git.err")"
  local -n arr="$2"
  while read -r sha ref; do
    [[ -n "$sha" && "$ref" == refs/heads/* ]] || continue
    b="${ref#refs/heads/}"
    if [[ "$b" == "$OLD_MAIN_BRANCH" ]]; then
      OLD_SHA_OF["$1"]="$sha"
    elif [[ "$b" == "$MAIN_BRANCH" || "$b" == "$PREVIEW_BRANCH" || "$b" == "$FEAT_BRANCH" || "$b" == "$INTEG_BRANCH" ]] ||
         is_stack "$b"; then
      arr["$b"]="$sha"
    fi
  done <<<"$out"
}
# The branches are listed first (git ls-remote), so that a missing main is reported before the fetch fails on it.
read_heads eolivelli EOL_SHA_OF
read_heads origin ORIGIN_SHA_OF
EOL_MAIN_SHA="${EOL_SHA_OF[$MAIN_BRANCH]:-}"
ORIGIN_MAIN_SHA="${ORIGIN_SHA_OF[$MAIN_BRANCH]:-}"
# The old layout: a branch named main-5.0 on either repository (for example pushed back from a stale clone).
OLD_ON=""
if [[ -n "${OLD_SHA_OF[eolivelli]:-}" ]]; then
  OLD_ON="$EOLIVELLI_REPO (at ${OLD_SHA_OF[eolivelli]:0:10})"
fi
if [[ -n "${OLD_SHA_OF[origin]:-}" ]]; then
  OLD_ON="${OLD_ON:+$OLD_ON and }$ORIGIN_REPO (at ${OLD_SHA_OF[origin]:0:10})"
fi
OLD_LAYOUT_TEXT=""
if [[ -n "$OLD_ON" ]]; then
  OLD_LAYOUT_TEXT="the branch $OLD_MAIN_BRANCH exists on $OLD_ON, but $RENAME_NOTE: this is the old branch layout"
  OLD_LAYOUT_TEXT+=" (pushed back from a stale clone?), so nothing is synced until the owner sorts it out;"
  OLD_LAYOUT_TEXT+=" tell the user."
fi
[[ -n "$EOL_MAIN_SHA" ]] || die "eolivelli has no branch $MAIN_BRANCH.${OLD_LAYOUT_TEXT:+ Also: $OLD_LAYOUT_TEXT}"
[[ -n "$ORIGIN_MAIN_SHA" ]] || die "origin has no branch $MAIN_BRANCH.${OLD_LAYOUT_TEXT:+ Also: $OLD_LAYOUT_TEXT}"
progress "Fetching $MAIN_BRANCH, the $STACK_GLOBS branches, $PREVIEW_BRANCH, $FEAT_BRANCH and $INTEG_BRANCH of both" \
  "repositories..."
# Only the branches named here are fetched, each forced into its own remote-tracking ref: in a clone made before the
# rename, origin/main and eolivelli/main (the HCD 1.2 line there) are overwritten with the new main, and
# origin/main-5.0, eolivelli/main-5.0 and the local main and main-5.0 are never read. No dse-to-cc5* branch is read.
for remote in eolivelli origin; do
  # The preview, feature and integration branches are fetched with a pattern so that the fetch does not fail while
  # one is missing on a remote (branches whose name starts with it come too; they are ignored).
  refspecs=("+refs/heads/$MAIN_BRANCH:refs/remotes/$remote/$MAIN_BRANCH"
    "+refs/heads/$PREVIEW_BRANCH*:refs/remotes/$remote/$PREVIEW_BRANCH*"
    "+refs/heads/$FEAT_BRANCH*:refs/remotes/$remote/$FEAT_BRANCH*"
    "+refs/heads/$INTEG_BRANCH*:refs/remotes/$remote/$INTEG_BRANCH*")
  for p in "${STACK_PREFIXES[@]}"; do refspecs+=("+refs/heads/$p/*:refs/remotes/$remote/$p/*"); done
  git -C "$REPO_DIR" fetch --quiet --no-write-fetch-head "$remote" "${refspecs[@]}" 2>"$TMP/git.err" ||
    die "git fetch $remote failed: $(tr '\n' ' ' <"$TMP/git.err")"
done
have_commit "$EOL_MAIN_SHA"
have_commit "$ORIGIN_MAIN_SHA"

# ── the series: PRs, their lower PR, topological order ───────────────────────────────────────────────────────────────

declare -A P_JSON=() BY_HEAD=() P_BRANCH=() P_BASE=() P_SHA=()
ALL_NUMS=()
while IFS= read -r pr; do
  [[ -n "$pr" ]] || continue
  n=$(jq -r '.number' <<<"$pr")
  ALL_NUMS+=("$n")
  P_JSON[$n]="$pr"
  P_BRANCH[$n]=$(jq -r '.headRefName' <<<"$pr")
  P_BASE[$n]=$(jq -r '.baseRefName' <<<"$pr")
  P_SHA[$n]=$(jq -r '.headRefOid' <<<"$pr")
  BY_HEAD[${P_BRANCH[$n]}]="$n"
done < <(jq -c '.[]' <<<"$SOURCE_PRS")

# lower_of <n>: the eolivelli PR whose head is the base of #n ("" when the base is not a PR of the series).
lower_of() {
  echo "${BY_HEAD[${P_BASE[$1]}]:-}"
}

# Topological order: a PR comes after its lower PR; among the PRs ready at each step, the lowest number first.
TOPO=()
declare -A IN_TOPO=() CYCLIC=()
while [[ ${#TOPO[@]} -lt ${#ALL_NUMS[@]} ]]; do
  picked=""
  for n in "${ALL_NUMS[@]}"; do
    [[ -z "${IN_TOPO[$n]:-}" ]] || continue
    l=$(lower_of "$n")
    if [[ -z "$l" || -n "${IN_TOPO[$l]:-}" ]]; then
      picked="$n"
      break
    fi
  done
  if [[ -z "$picked" ]]; then
    # The rest form a cycle of bases: each of them is a STOP.
    for n in "${ALL_NUMS[@]}"; do
      if [[ -z "${IN_TOPO[$n]:-}" ]]; then
        TOPO+=("$n"); IN_TOPO[$n]=1; CYCLIC[$n]=1
      fi
    done
    break
  fi
  TOPO+=("$picked")
  IN_TOPO[$picked]=1
done

# ── the feature branch ───────────────────────────────────────────────────────────────────────────────────────────────

# The direction rule. The skill creates the origin feature branch at the commit eolivelli has, a commit of origin main
# (nothing new is published). From then on the PRs are merged into it on datastax/cassandra, so origin leads and
# eolivelli follows by fast-forward only (FEAT_FF). Eolivelli may lead only while its branch holds nothing but
# commits of origin main (a move onto a newer main before any merge: FEAT_PUSH, a fast-forward too). A feature branch
# that differs on the two repositories in any other way was rebased on one side: the owner says which side leads
# (--feat-leader), the plan checks that the leader is the other side's commits replayed onto the current origin main,
# and force-pushes it to the other side with a lease. Anything else is a STOP.
EOL_FEAT_SHA="${EOL_SHA_OF[$FEAT_BRANCH]:-}"
ORIGIN_FEAT_SHA="${ORIGIN_SHA_OF[$FEAT_BRANCH]:-}"
# The feature branch as the plan leaves it on both repositories ("" when its row is a STOP): the base of the RETARGET
# rebases and of the PRs' commit checks.
TARGET_SHA=""
F_CLASS=""
F_TOKENS=""
F_TEXT=""
# yes when the branch part of the row has no problem: the PRs that need the origin feature branch may go on.
F_BRANCH_OK=""
F_EOL_PR="null"
F_ORIGIN="null"
F_AHEAD=""
# yes when the integration branch needs eolivelli main fast-forwarded (MAIN_FF, a step of the row's own).
F_INTEG_MAIN_FF=""

# own_subjects <base> <head>: the author and subject of each commit of base..head, oldest first, merges left out.
own_subjects() {
  git -C "$REPO_DIR" log --reverse --no-merges --format='%ae %s' "$1..$2"
}

# leader_check <leader sha> <other sha>: sets LEAD_PROBLEM to "" when the leader is a rebase of the other side onto
# the current origin main (it contains origin main, and holds the same commits, by author and subject, as the other
# side holds on top of main: so it publishes no commit of a new author or subject), else to what is wrong.
leader_check() {
  local mb
  LEAD_PROBLEM=""
  is_ancestor "$ORIGIN_MAIN_SHA" "$1"
  if [[ "$ANC" == "no" ]]; then
    LEAD_PROBLEM="it does not contain origin $MAIN_BRANCH ${ORIGIN_MAIN_SHA:0:10}, so it is not a rebase onto $MAIN_BRANCH"
    return 0
  fi
  mb=$(git -C "$REPO_DIR" merge-base "$2" "$ORIGIN_MAIN_SHA") || die "git merge-base $2 $ORIGIN_MAIN_SHA failed"
  if [[ "$(own_subjects "$ORIGIN_MAIN_SHA" "$1")" != "$(own_subjects "$mb" "$2")" ]]; then
    LEAD_PROBLEM="its commits on top of $MAIN_BRANCH are not those of the other side (by author and subject, in"
    LEAD_PROBLEM+=" order): a merge on one side is missing on the other"
  fi
}

# evaluate_feat: sets the F_* results and TARGET_SHA. Run before the PRs (their RETARGET and commit checks use it).
evaluate_feat() {
  local e="$EOL_FEAT_SHA" o="$ORIGIN_FEAT_SHA" m="$ORIGIN_MAIN_SHA" em="$EOL_MAIN_SHA" after=""
  local cls="" btext="" ptext="" pstop="" n_eol o_state o_base o_author o_repo o_labelled e_labelled e_base t
  local -a tokens=() btok=()
  progress "Checking $FEAT_BRANCH..."
  origin_pr_by_branch "$FEAT_BRANCH"
  F_ORIGIN="$R"
  n_eol=$(jq 'length' <<<"$FEAT_EOL_PRS")
  F_EOL_PR=$(jq -c '.[0] // null' <<<"$FEAT_EOL_PRS")

  if [[ -n "$FEAT_RETIRED" ]]; then
    evaluate_retired
    return 0
  fi

  # The branch.
  if [[ -z "$e" ]]; then
    cls=STOP
    btext="$FEAT_BRANCH does not exist on $EOLIVELLI_REPO${o:+ (it does on $ORIGIN_REPO, at ${o:0:10})}: the owner creates it there"
    btext+=" at a commit of origin $MAIN_BRANCH; tell the user."
  elif [[ -n "$FEAT_LEADER" && -n "$o" && "$e" != "$o" ]] && { is_ancestor "$e" "$o"; [[ "$ANC" == "no" ]]; } &&
       { is_ancestor "$o" "$e"; [[ "$ANC" == "no" ]]; }; then
    # Diverged, and the owner said which side leads.
    if [[ "$FEAT_LEADER" == "eolivelli" ]]; then
      leader_check "$e" "$o"
      if [[ -n "$LEAD_PROBLEM" ]]; then
        cls=STOP; btext="--feat-leader eolivelli, but eolivelli $FEAT_BRANCH ${e:0:10}: $LEAD_PROBLEM; tell the user."
      else
        tokens+=(FEAT_FORCE_ORIGIN); after="$e"
        btext="Rebased onto $MAIN_BRANCH on $EOLIVELLI_REPO (the owner: eolivelli leads): force-push ${e:0:10} to origin"
        btext+=" $FEAT_BRANCH (with lease, origin read at ${o:0:10})."
      fi
    else
      leader_check "$o" "$e"
      if [[ -n "$LEAD_PROBLEM" ]]; then
        cls=STOP; btext="--feat-leader origin, but origin $FEAT_BRANCH ${o:0:10}: $LEAD_PROBLEM; tell the user."
      else
        tokens+=(FEAT_FORCE_EOL); after="$o"
        btext="Rebased onto $MAIN_BRANCH on $ORIGIN_REPO (the owner: origin leads): force-push ${o:0:10} to eolivelli"
        btext+=" $FEAT_BRANCH (with lease, eolivelli read at ${e:0:10})."
      fi
    fi
  elif [[ -n "$FEAT_LEADER" ]]; then
    cls=STOP
    btext="--feat-leader $FEAT_LEADER was given, but $FEAT_BRANCH has not diverged between the two repositories"
    btext+=" (eolivelli ${e:0:10}, origin ${o:-none}): nothing to lead; run again without it and tell the user."
  elif [[ -z "$o" ]]; then
    is_ancestor "$e" "$m"
    if [[ "$ANC" == "no" ]]; then
      cls=STOP
      btext="Not on $ORIGIN_REPO yet, and eolivelli $FEAT_BRANCH ${e:0:10} is not a commit of origin $MAIN_BRANCH:"
      btext+=" creating it there would publish new commits; tell the user."
    else
      tokens+=(FEAT_CREATE); after="$e"
      btext="Not on $ORIGIN_REPO yet: create it there at ${e:0:10}, the commit eolivelli has (a commit of origin"
      btext+=" $MAIN_BRANCH: nothing new is published)."
    fi
  elif [[ "$e" == "$o" ]]; then
    after="$e"; btext="The same commit ${e:0:10} on both repositories."
  else
    is_ancestor "$e" "$o"
    if [[ "$ANC" == "yes" ]]; then
      tokens+=(FEAT_FF); after="$o"
      btext="Origin has new commits (PRs merged there): fast-forward eolivelli $FEAT_BRANCH ${e:0:10} to ${o:0:10}"
      btext+=" (no force)."
    else
      is_ancestor "$o" "$e"
      if [[ "$ANC" == "yes" ]]; then
        is_ancestor "$e" "$m"
        if [[ "$ANC" == "yes" ]]; then
          tokens+=(FEAT_PUSH); after="$e"
          btext="Eolivelli moved it onto a newer $MAIN_BRANCH before any merge: fast-forward origin $FEAT_BRANCH"
          btext+=" ${o:0:10} to ${e:0:10}, a commit of origin $MAIN_BRANCH (no force, nothing new is published)."
        else
          cls=STOP
          btext="eolivelli $FEAT_BRANCH ${e:0:10} has commits that origin ${o:0:10} lacks, not from origin $MAIN_BRANCH:"
          btext+=" the PRs are merged on $ORIGIN_REPO, so this skill never pushes them from $EOLIVELLI_REPO; tell the user."
        fi
      else
        cls=STOP
        btext="It differs on the two repositories (eolivelli ${e:0:10}, origin ${o:0:10}): after a rebase onto"
        btext+=" $MAIN_BRANCH the owner says which side leads (--feat-leader eolivelli or origin); tell the user."
      fi
    fi
  fi
  if [[ "$n_eol" -gt 1 ]]; then
    cls=STOP; btext="$btext $EOLIVELLI_REPO has $n_eol open PRs with head $FEAT_BRANCH; tell the user."
  fi
  if [[ -z "$cls" ]]; then
    F_BRANCH_OK=yes
    TARGET_SHA="$after"
  fi
  # The integration branch built on a newer main than eolivelli's: eolivelli main follows origin's (no force). A step
  # of its own, kept when the row stops for its PRs or its branch.
  if integ_on_newer_main; then
    F_INTEG_MAIN_FF=yes
    tokens+=(MAIN_FF)
    btext="$btext The integration branch is built on origin $MAIN_BRANCH, ahead of eolivelli's: fast-forward eolivelli"
    btext+=" $MAIN_BRANCH (no force)."
  fi

  btok=(${tokens[@]+"${tokens[@]}"})

  # Its PR against main, on both repositories: possible only once the branch is ahead of main (GitHub refuses a PR
  # without commits).
  if [[ -n "$F_BRANCH_OK" ]]; then
    is_ancestor "$after" "$m"
    if [[ "$ANC" == "no" ]]; then F_AHEAD=yes; fi
    o_state=$(jq -r '.state // "none"' <<<"$F_ORIGIN")
    o_base=$(jq -r '.base // ""' <<<"$F_ORIGIN")
    o_author=$(jq -r '.author // ""' <<<"$F_ORIGIN")
    o_repo=$(jq -r '.head_repo // ""' <<<"$F_ORIGIN")
    o_labelled=$(jq --arg l "$ORIGIN_LABEL" 'if . == null then false else any(.labels[]; . == $l) end' <<<"$F_ORIGIN")
    e_base=$(jq -r '.baseRefName // ""' <<<"$F_EOL_PR")
    e_labelled=$(jq --arg l "$PORTED_LABEL" 'if . == null then false else any(.labels[]; .name == $l) end' <<<"$F_EOL_PR")
    if [[ "$F_EOL_PR" != "null" && "$e_base" != "$MAIN_BRANCH" ]]; then
      pstop=yes; ptext="Its PR #$(jq -r .number <<<"$F_EOL_PR") on $EOLIVELLI_REPO has base $e_base, not $MAIN_BRANCH; tell the user."
    elif [[ "$o_state" == "closed" ]]; then
      pstop=yes; ptext="Its origin PR #$(jq -r .number <<<"$F_ORIGIN") is closed without merge; tell the user."
    elif [[ "$o_state" == "open" && "$o_base" != "$MAIN_BRANCH" ]]; then
      pstop=yes; ptext="Its origin PR #$(jq -r .number <<<"$F_ORIGIN") has base $o_base, not $MAIN_BRANCH; tell the user."
    elif [[ "$o_state" != "none" && ( "$o_author" != "$GH_LOGIN" || "$o_repo" != "$ORIGIN_REPO" ) ]]; then
      pstop=yes
      ptext="Its origin PR #$(jq -r .number <<<"$F_ORIGIN") is by ${o_author:-unknown} with its head on ${o_repo:-a deleted repository}:"
      ptext+=" this skill changes only the gh user's own PRs with their head on $ORIGIN_REPO; tell the user."
    else
      if [[ "$o_state" == "merged" ]]; then
        ptext="Merged into $MAIN_BRANCH on $ORIGIN_REPO as #$(jq -r .number <<<"$F_ORIGIN"): the series is in $MAIN_BRANCH."
      elif [[ "$o_state" == "open" ]]; then
        ptext="Its origin PR #$(jq -r .number <<<"$F_ORIGIN") is open."
      elif [[ -n "$F_AHEAD" ]]; then
        if [[ "$ORIGIN_LABEL_EXISTS" == "no" ]]; then
          pstop=yes; ptext="The label $ORIGIN_LABEL does not exist on $ORIGIN_REPO: the owner creates it first ($ORIGIN_LABEL_CMD); tell the user."
        else
          tokens+=(FEAT_ORIGIN_PR); ptext="Ahead of $MAIN_BRANCH: open its PR against $MAIN_BRANCH on $ORIGIN_REPO (draft)."
        fi
      else
        ptext="No PR yet: not yet possible, level with $MAIN_BRANCH (GitHub refuses a PR without commits); it is opened"
        ptext+=" once the first patch is merged into it."
      fi
      if [[ -z "$pstop" && "$o_state" != "none" && "$o_labelled" != "true" ]]; then
        if [[ "$ORIGIN_LABEL_EXISTS" == "no" ]]; then
          pstop=yes; ptext="The label $ORIGIN_LABEL does not exist on $ORIGIN_REPO: the owner creates it first ($ORIGIN_LABEL_CMD); tell the user."
        else
          tokens+=(ORIGIN_LABEL)
        fi
      fi
      if [[ -z "$pstop" && "$F_EOL_PR" == "null" && -n "$F_AHEAD" ]]; then
        if [[ "$em" != "$m" && " ${tokens[*]} " != *" MAIN_FF "* ]]; then
          is_ancestor "$em" "$m"
          if [[ "$ANC" == "no" ]]; then
            pstop=yes; ptext="Its PR on $EOLIVELLI_REPO cannot be opened: eolivelli $MAIN_BRANCH has commits that origin $MAIN_BRANCH lacks; tell the user."
          else
            tokens+=(MAIN_FF)
          fi
        fi
        if [[ -z "$pstop" ]]; then
          tokens+=(FEAT_PR); ptext="$ptext Open its PR against $MAIN_BRANCH on $EOLIVELLI_REPO (draft)."
        fi
      fi
      if [[ -z "$pstop" && "$e_labelled" != "true" ]] && [[ "$o_state" != "none" || " ${tokens[*]} " == *" FEAT_ORIGIN_PR "* ]] &&
         [[ "$F_EOL_PR" != "null" || " ${tokens[*]} " == *" FEAT_PR "* ]]; then
        tokens+=(LABEL)
      fi
    fi
    if [[ -n "$pstop" ]]; then
      # A STOP of its PRs only: the steps of the branch itself stay (the PRs of the series need them), the PR
      # steps go.
      cls=STOP
      tokens=(${btok[@]+"${btok[@]}"})
      if [[ ${#tokens[@]} -gt 0 ]]; then ptext="$ptext (The steps of the branch itself still run in a sync all.)"; fi
    fi
  fi

  if [[ -z "$cls" ]]; then
    if [[ ${#tokens[@]} -eq 0 ]]; then cls=DONE; else cls=ACT; fi
  fi
  F_CLASS="$cls"
  F_TOKENS="${tokens[*]:-}"
  F_TEXT="${btext}${ptext:+ $ptext}"
  if [[ "$cls" == "ACT" && "$ORIGIN_API" == "curl" ]]; then
    for t in "${tokens[@]}"; do
      if [[ "$ORIGIN_WRITES" == *" $t "* ]]; then
        F_TEXT="$F_TEXT BLOCKED now: gh cannot write to $ORIGIN_REPO (see the WARNING at the end)."
        break
      fi
    done
  fi
}

# feat_has <token>: the feature branch's row has that action.
feat_has() { [[ " $F_TOKENS " == *" $1 "* ]]; }
# feat_branch_tokens: the actions of the row that move the branch itself (the rest is about its PRs).
feat_branch_tokens() {
  local t out=""
  for t in $F_TOKENS; do
    case "$t" in
      FEAT_CREATE|FEAT_FF|FEAT_PUSH|FEAT_FORCE_ORIGIN|FEAT_FORCE_EOL) [[ -z "$F_BRANCH_OK" ]] || out="$out $t" ;;
      MAIN_FF) [[ -z "$F_INTEG_MAIN_FF" ]] || out="$out $t" ;;
    esac
  done
  echo "${out# }"
}

# feat_json: the row of the feature branch for --json and the table.
feat_json() {
  jq -cn --arg branch "$FEAT_BRANCH" --arg e "$EOL_FEAT_SHA" --arg o "$ORIGIN_FEAT_SHA" --arg m "$ORIGIN_MAIN_SHA" \
    --arg ahead "${F_BRANCH_OK:+${F_AHEAD:-no}}" --argjson eol_pr "$F_EOL_PR" --argjson origin "$(jq -c "$NO_BODY" <<<"$F_ORIGIN")" \
    --arg leader "$FEAT_LEADER" \
    --arg next "$(if [[ "$F_CLASS" == "ACT" ]]; then tr ' ' '+' <<<"$F_TOKENS"; else echo "$F_CLASS"; fi)" \
    --arg text "$F_TEXT" \
    '{kind: "feature", number: (if $eol_pr == null then null else $eol_pr.number end), branch: $branch,
      eolivelli_sha: (if $e == "" then null else $e end), origin_sha: (if $o == "" then null else $o end),
      origin_main_sha: $m, ahead_of_main: (if $ahead == "" then null else $ahead == "yes" end), eolivelli_pr: $eol_pr,
      origin_pr: $origin,
      leader: (if $leader == "" then null else $leader end), next: $next, next_text: $text}'
}

# ── one PR: collect the facts and decide the next step ───────────────────────────────────────────────────────────────

# Results per PR number.
declare -A P_CLASS=() P_TOKENS=() P_TEXT=() P_OWNER_CMD=() P_OWNER_STEPS=() P_ORIGIN=() P_OBRANCH=() P_OLEASE=()
declare -A P_DBASE=() P_GROUP=() P_OLDP=() P_NEWP=() P_GITLOG=() P_AUTHOR=() P_AUTHOR_TEXT=() P_EVAL=() P_LOWER=()
declare -A EVALUATED=() P_PREVIEW_CONFLICT=()

has_token() { [[ " ${P_TOKENS[$1]:-} " == *" $2 "* ]]; }
origin_writes() {
  local t
  for t in ${P_TOKENS[$1]:-}; do
    [[ "$ORIGIN_WRITES" == *" $t "* ]] && return 0
  done
  return 1
}
origin_syncs() {
  local t
  for t in ${P_TOKENS[$1]:-}; do
    [[ "$ORIGIN_SYNCS" == *" $t "* ]] && return 0
  done
  return 1
}
next_of() {
  if [[ "${P_CLASS[$1]}" == "ACT" ]]; then
    tr ' ' '+' <<<"${P_TOKENS[$1]}"
  else
    echo "${P_CLASS[$1]}"
  fi
}

# merged_into <origin PR JSON>: sets MERGED_INTO to "target" when the origin PR is merged into the feature branch,
# "main" when it is merged into main, or into main-5.0 before the rename (GitHub keeps that base on merged PRs; its
# merge commit must then be in the history of origin main), else "" (not merged, or merged elsewhere).
merged_into() {
  local fields state base merge
  MERGED_INTO=""
  # One jq for the three fields, separated by the unit separator (not whitespace, so an empty field stays a field).
  fields=$(jq -r '[.state // "none", .base // "", .merge_commit // ""] | join("\u001f")' <<<"$1") ||
    die "jq cannot read an origin PR: $1"
  IFS=$'\x1f' read -r state base merge <<<"$fields"
  [[ "$state" == "merged" ]] || return 0
  if [[ -n "$FEAT_RETIRED" ]]; then
    # The series targets main: merged into main is merged into the target; into the retired feature branch (or
    # main-5.0) only when its merge commit is in the history of origin main.
    if [[ "$base" == "$MAIN_BRANCH" ]]; then MERGED_INTO=target; return 0; fi
    [[ ( "$base" == "$FEAT_BRANCH" || "$base" == "$OLD_MAIN_BRANCH" ) && -n "$merge" ]] || return 0
    git -C "$REPO_DIR" cat-file -e "$merge^{commit}" 2>/dev/null || return 0
    is_ancestor "$merge" "$ORIGIN_MAIN_SHA"
    if [[ "$ANC" == "yes" ]]; then MERGED_INTO=target; fi
    return 0
  fi
  if [[ "$base" == "$FEAT_BRANCH" ]]; then MERGED_INTO=target; return 0; fi
  if [[ "$base" == "$MAIN_BRANCH" ]]; then MERGED_INTO=main; return 0; fi
  [[ "$base" == "$OLD_MAIN_BRANCH" && -n "$merge" ]] || return 0
  git -C "$REPO_DIR" cat-file -e "$merge^{commit}" 2>/dev/null || return 0
  is_ancestor "$merge" "$ORIGIN_MAIN_SHA"
  if [[ "$ANC" == "yes" ]]; then MERGED_INTO=main; fi
}

# merged_head_in <sorted SHAs>: prints "#<m> (<branch>)" when one of the SHAs is the head of an origin PR merged into
# the feature branch or into main (merged_into) that this run has read, else nothing.
merged_head_in() {
  local b j
  for b in "${!ORIGIN_BY_BRANCH[@]}"; do
    j="${ORIGIN_BY_BRANCH[$b]}"
    [[ "$j" != "null" ]] || continue
    merged_into "$j"
    if [[ -n "$MERGED_INTO" ]] && grep -qxF -- "$(jq -r '.head_sha' <<<"$j")" <<<"$1"; then
      echo "#$(jq -r .number <<<"$j") ($b)"
      return 0
    fi
  done
}

declare -A MERGED_INTO_BY_BRANCH=()
# merged_into_branch <origin branch> <origin head> <eolivelli head>: sets MERGED_CHILD to "#<m> (<head branch>)" when an
# origin PR merged into the origin branch (its base) has its merge commit in the history of the origin head but not of
# the eolivelli head: a force-push of what eolivelli has there (RESTACK, or the rebased head of a RETARGET) would drop
# that merge from every origin branch. Else to "". The merged PRs are read on origin by their base (once per branch),
# so a PR whose fork PR is closed, or was never ported from the fork, counts too.
merged_into_branch() {
  local j m q
  MERGED_CHILD=""
  if [[ -z "${MERGED_INTO_BY_BRANCH[$1]+set}" ]]; then
    q=$(jq -rn --arg b "$1" '$b | @uri')
    # The 100 most recently updated closed PRs with that base: a branch of the series has far fewer.
    j=$(origin_get "repos/$ORIGIN_REPO/pulls?base=$q&state=closed&per_page=100")
    MERGED_INTO_BY_BRANCH[$1]=$(jq -c "[.[] | $NORM | select(.state == \"merged\")]" <<<"$j") ||
      die "jq cannot read the merged PRs of origin $1"
  fi
  while IFS= read -r j; do
    [[ -n "$j" ]] || continue
    m=$(jq -r '.merge_commit // ""' <<<"$j")
    [[ -n "$m" ]] && git -C "$REPO_DIR" cat-file -e "$m^{commit}" 2>/dev/null || continue
    is_ancestor "$m" "$2"
    [[ "$ANC" == "yes" ]] || continue
    is_ancestor "$m" "$3"
    [[ "$ANC" == "no" ]] || continue
    MERGED_CHILD="#$(jq -r .number <<<"$j") ($(jq -r .head <<<"$j"))"
    return 0
  done < <(jq -c '.[]' <<<"${MERGED_INTO_BY_BRANCH[$1]}")
}

# on_newer_main <head sha>: true when eolivelli main is behind origin main (a fast-forward) and the head is built on a
# commit of origin main newer than eolivelli main: its eolivelli PR against main then lists main's newer commits too,
# until eolivelli main follows.
on_newer_main() {
  local mb
  [[ -n "$1" && "$EOL_MAIN_SHA" != "$ORIGIN_MAIN_SHA" ]] || return 1
  is_ancestor "$EOL_MAIN_SHA" "$ORIGIN_MAIN_SHA"
  [[ "$ANC" == "yes" ]] || return 1
  # Built on origin main or on a commit of it newer than eolivelli main.
  have_commit "$1"
  mb=$(git -C "$REPO_DIR" merge-base "$1" "$ORIGIN_MAIN_SHA") || return 1
  [[ "$mb" != "$EOL_MAIN_SHA" ]] || return 1
  is_ancestor "$EOL_MAIN_SHA" "$mb"
  [[ "$ANC" == "yes" ]]
}
# integ_on_newer_main: on_newer_main for the eolivelli integration branch, when it has an open PR of the series.
integ_on_newer_main() {
  [[ -n "${BY_HEAD[$INTEG_BRANCH]:-}" ]] || return 1
  on_newer_main "${EOL_SHA_OF[$INTEG_BRANCH]:-}"
}

# main_ff_add <why>: the row gets MAIN_FF (a fast-forward of eolivelli main to origin main, no force), once.
main_ff_add() {
  [[ -z "$F_INTEG_MAIN_FF" ]] || return 0
  F_INTEG_MAIN_FF=yes
  F_TOKENS="${F_TOKENS:+$F_TOKENS }MAIN_FF"
  [[ "$F_CLASS" == "STOP" ]] || F_CLASS=ACT
  F_TEXT+=" MAIN_FF: $1: fast-forward eolivelli $MAIN_BRANCH ${EOL_MAIN_SHA:0:10} to origin $MAIN_BRANCH"
  F_TEXT+=" ${ORIGIN_MAIN_SHA:0:10} (no force)."
}

# evaluate_retired: the row of the retired feature branch (FEAT_RETIRED): RETIRED, information only, whether or not
# eolivelli still has the branch; a STOP when datastax/cassandra has a branch of that name again. Never an action of
# the branch itself: its only action is MAIN_FF, when a PR of the series on main is built on origin main ahead of
# eolivelli's (main_ff_rule adds the cases known after the PRs are evaluated).
evaluate_retired() {
  local e="$EOL_FEAT_SHA" o="$ORIGIN_FEAT_SHA" n why=""
  TARGET_SHA="$ORIGIN_MAIN_SHA"
  F_BRANCH_OK=yes
  if [[ -n "$o" ]]; then
    F_CLASS=STOP
    F_TEXT="retired on $RETIRED_DATE (merged into $MAIN_BRANCH on $ORIGIN_REPO and deleted there), but $ORIGIN_REPO has a"
    F_TEXT+=" branch $FEAT_BRANCH again, at ${o:0:10}: this skill never pushes, forces nor targets it, and the series"
    F_TEXT+=" targets $MAIN_BRANCH; tell the user."
  else
    F_CLASS=RETIRED
    F_TEXT="retired on $RETIRED_DATE: merged into $MAIN_BRANCH on $ORIGIN_REPO and deleted there; the series targets"
    F_TEXT+=" $MAIN_BRANCH."
    [[ -z "$e" ]] || F_TEXT+=" $EOLIVELLI_REPO still has it, at ${e:0:10}: left alone, never pushed."
  fi
  if integ_on_newer_main; then why="the integration branch"; fi
  for n in ${ALL_NUMS[@]+"${ALL_NUMS[@]}"}; do
    if [[ "${P_BASE[$n]}" == "$MAIN_BRANCH" && "${P_BRANCH[$n]}" != "$INTEG_BRANCH" &&
          "${EOL_SHA_OF[${P_BRANCH[$n]}]:-}" == "${P_SHA[$n]}" ]] && ! is_private "${P_BRANCH[$n]}" &&
       on_newer_main "${P_SHA[$n]}"; then
      why="${why:+$why, }#$n"
    fi
  done
  [[ -z "$why" ]] || main_ff_add "$why built on origin $MAIN_BRANCH, ahead of eolivelli's"
}

# main_ff_rule: with the feature branch retired, eolivelli main behind origin main (a fast-forward) also gets MAIN_FF
# for a RETARGET onto main in the plan (its eolivelli base change checks that eolivelli main is origin main), and for
# a PR of the series merged into main on datastax/cassandra whose merge eolivelli main lacks (the cleanup after the
# merge: the fork PR's commits are then in eolivelli main too).
main_ff_rule() {
  local n why="" mc
  [[ -n "$FEAT_RETIRED" && -z "$F_INTEG_MAIN_FF" && "$EOL_MAIN_SHA" != "$ORIGIN_MAIN_SHA" ]] || return 0
  is_ancestor "$EOL_MAIN_SHA" "$ORIGIN_MAIN_SHA"
  [[ "$ANC" == "yes" ]] || return 0
  for n in "${TOPO[@]}"; do
    [[ -n "${EVALUATED[$n]:-}" ]] || continue
    if [[ "${P_CLASS[$n]}" == "ACT" && "${P_GROUP[$n]:-}" == "$n" ]]; then
      why="${why:+$why, }the RETARGET of #$n"
    elif [[ "${P_CLASS[$n]}" == "DONE" || "${P_CLASS[$n]}" == "ACT" ]] &&
         [[ "$(jq -r '.state // "none"' <<<"${P_ORIGIN[$n]}")" == "merged" ]]; then
      merged_into "${P_ORIGIN[$n]}"
      mc=$(jq -r '.merge_commit // ""' <<<"${P_ORIGIN[$n]}")
      [[ "$MERGED_INTO" == "target" && -n "$mc" ]] && git -C "$REPO_DIR" cat-file -e "$mc^{commit}" 2>/dev/null || continue
      is_ancestor "$mc" "$EOL_MAIN_SHA"
      [[ "$ANC" == "yes" ]] || why="${why:+$why, }#$n merged on $ORIGIN_REPO"
    fi
  done
  [[ -z "$why" ]] || main_ff_add "$why"
}

FEAT_PATCH_IDS=""
# in_feature <base> <head>: prints "<k> commit(s) (<sha>, ...)" for the commits of base..head whose change (git
# patch-id) is one of the commits of the feature branch (origin main..TARGET_SHA), else nothing.
in_feature() {
  local own found
  if [[ -z "$FEAT_PATCH_IDS" ]]; then
    FEAT_PATCH_IDS=$(git -C "$REPO_DIR" log --no-merges -p --format='commit %H' "$ORIGIN_MAIN_SHA..$TARGET_SHA" |
      git -C "$REPO_DIR" patch-id --stable | awk '{ print $1 }' | sort -u)
    FEAT_PATCH_IDS="${FEAT_PATCH_IDS:-none}"
  fi
  own=$(git -C "$REPO_DIR" log --no-merges -p --format='commit %H' "$1..$2" | git -C "$REPO_DIR" patch-id --stable)
  found=$(awk 'NR == FNR { f[$1] = 1; next } ($1 in f) { print substr($2, 1, 10) }' <(echo "$FEAT_PATCH_IDS") \
    <(echo "$own") | paste -sd, -)
  [[ -z "$found" ]] || echo "$(tr ',' '\n' <<<"$found" | wc -l) commit(s) ($found)"
}

declare -A MAIN_PATCH_IDS=()
# in_main <base> <head>: prints "<k> commit(s) (<sha>, ...)" for the commits of base..head whose change (git patch-id)
# is one of the commits of origin main since the head's merge base with it, else nothing.
in_main() {
  local mb own found
  mb=$(git -C "$REPO_DIR" merge-base "$2" "$ORIGIN_MAIN_SHA") || return 0
  if [[ -z "${MAIN_PATCH_IDS[$mb]+set}" ]]; then
    MAIN_PATCH_IDS[$mb]=$(git -C "$REPO_DIR" log --no-merges -p --format='commit %H' "$mb..$ORIGIN_MAIN_SHA" |
      git -C "$REPO_DIR" patch-id --stable | awk '{ print $1 }' | sort -u)
    MAIN_PATCH_IDS[$mb]="${MAIN_PATCH_IDS[$mb]:-none}"
  fi
  own=$(git -C "$REPO_DIR" log --no-merges -p --format='commit %H' "$1..$2" | git -C "$REPO_DIR" patch-id --stable)
  found=$(awk 'NR == FNR { f[$1] = 1; next } ($1 in f) { print substr($2, 1, 10) }' <(echo "${MAIN_PATCH_IDS[$mb]}") \
    <(echo "$own") | paste -sd, -)
  [[ -z "$found" ]] || echo "$(tr ',' '\n' <<<"$found" | wc -l) commit(s) ($found)"
}

# integ_outside <base> <head>: prints (comma-separated, at most 5) the paths changed by base...head that the
# integration branch may not carry to datastax/cassandra; nothing when there is none.
integ_outside() {
  local top changed allowed
  top=$(git -C "$REPO_DIR" ls-tree --name-only "$ORIGIN_MAIN_SHA") || die "git ls-tree $ORIGIN_MAIN_SHA failed"
  changed=$(git -C "$REPO_DIR" diff --name-only "$1...$2") || die "git diff $1...$2 failed"
  allowed=$(printf "$DOCS_DIR/%s\n" "${READER_DOCS[@]}")
  awk -v top="$top" -v allowed="$allowed" -v docs="$DOCS_DIR/" '
    BEGIN { n = split(top, t, "\n"); for (i = 1; i <= n; i++) ok[t[i]] = 1
            n = split(allowed, a, "\n"); for (i = 1; i <= n; i++) doc[a[i]] = 1 }
    $0 == "" { next }
    index($0, docs) == 1 { if (!($0 in doc)) bad[++k] = $0; next }
    { split($0, p, "/"); if (!(p[1] in ok)) bad[++k] = $0 }
    END { for (i = 1; i <= k && i <= 5; i++) printf "%s%s", (i > 1 ? "," : ""), bad[i] }' <<<"$changed"
}

# on_origin_base <base> <head sha> <sorted own commits>: true when the commits of origin <base>..<head> are the PR's own
# commits (eolivelli <base>..<head>), so that the eolivelli and origin bases do not differ under the PR. The origin
# feature branch is taken as the plan leaves it (TARGET_SHA); a stacked base is checked by its own rules.
on_origin_base() {
  local b_sha
  case "$1" in
    "$MAIN_BRANCH") b_sha="$ORIGIN_MAIN_SHA" ;;
    "$FEAT_BRANCH") b_sha="${TARGET_SHA:-${EOL_SHA_OF[$FEAT_BRANCH]:-}}" ;;
    *) return 0 ;;
  esac
  [[ -n "$b_sha" && "$(rev_set "$b_sha..$2")" == "$3" ]]
}

# evaluate <n>: sets the P_* results of #n. Its lower PR must be evaluated first (topological order). Not called in
# $(...), so that the origin lookups stay cached (the unauthenticated REST budget is 60 requests per hour) and a failed
# read stops the script.
evaluate() {
  local num="$1" pr title head base sha labelled commits n_commits bad gh_shas base_sha git_log git_shas git_bad
  local gh_total
  local origin match o_num o_state o_base o_head o_sha o_author o_repo o_labelled o_branch_sha
  local lower="" l_num="" lo="null" lo_state="none" lo_num="" lo_tip="" lo_base="" lo_merge="" lo_main="" lo_into=""
  local target_sha="${TARGET_SHA:-${EOL_SHA_OF[$FEAT_BRANCH]:-}}"
  local dbase="" group="" old_parent="" new_parent="" cls="" text="" owner_cmd="" owner_steps="" t
  local author_check="OK" author_text="" push="" half_retarget merged_pr preview_inside own_merges o_merges
  local preview_conflict="" integ_private="" stale stale_top=""
  local -a tokens=()
  pr="${P_JSON[$num]}"
  title=$(jq -r '.title' <<<"$pr")
  head="${P_BRANCH[$num]}"
  base="${P_BASE[$num]}"
  sha="${P_SHA[$num]}"
  labelled=$(jq --arg l "$PORTED_LABEL" 'any(.labels[]; .name == $l)' <<<"$pr")

  progress "Checking #$num ($head)..."
  commits=$(pr_commits "$num")
  n_commits=$(jq 'length' <<<"$commits")
  gh_total=$(jq '.[0].total // 0' <<<"$commits")
  commits=$(jq -c 'map(del(.total))' <<<"$commits")
  # GitHub lists the git author first, then the co-authors of the trailers (its email whatever the GitHub account).
  # Shown like range_log shows them: an empty or null email as (no email), a tab as <TAB> (and a newline as <LF>).
  bad=$(jq -r --arg r "$AUTHOR_EMAIL_RE" '[.[]
      | (.emails | map(. // "" | if . == "" then "(no email)" else gsub("\t"; "<TAB>") | gsub("\n"; "<LF>") end)) as $e
      | select(($e | length) != 1 or ($e[0] | test($r) | not))
      | ($e[0] // "(no email)") + (if ($e | length) > 1 then " co-author " + ($e[1:] | join(",")) else "" end)]
    | unique | join(",")' <<<"$commits")
  gh_shas=$(jq -r '.[].sha' <<<"$commits" | sort)

  # The PR's own commits from git: eolivelli <base>..<head>, compared with GitHub's list.
  base_sha="${EOL_SHA_OF[$base]:-}"
  git_log=""
  if [[ "${EOL_SHA_OF[$head]:-}" == "$sha" && -n "$base_sha" ]]; then
    have_commit "$sha"
    have_commit "$base_sha"
    git_log=$(range_log "$base_sha..$sha")
  fi
  git_shas=$(cut -f1 <<<"$git_log" | sed '/^$/d' | sort)
  git_bad=$(bad_in_log "$git_log")
  if [[ "$git_shas" != "$gh_shas" ]]; then
    author_check=BAD
    author_text="MISMATCH: git and GitHub list different commits for the PR (GitHub: $(wc -w <<<"$gh_shas"), git: $(wc -w <<<"$git_shas"))."
  fi
  if [[ -n "$git_bad" || -n "$bad" || "$n_commits" -eq 0 ]]; then
    author_check=BAD
    author_text="${author_text:+$author_text }BAD AUTHORS: git: ${git_bad:-none}; GitHub: ${bad:-none}"
  fi

  origin_pr_by_branch "$head"
  origin="$R"
  match="branch"
  if [[ "$origin" == "null" ]]; then
    origin_pr_by_title "$title"
    origin="$R"
    match="title"
    # A merged or closed origin PR of another branch with the same title (a patch re-landed under a new branch keeps
    # its title) is not this PR's: the new branch is ported as a new PR.
    if [[ "$origin" != "null" && "$(jq -r '.state' <<<"$origin")" != "open" &&
          "$(jq -r '.head' <<<"$origin")" != "$head" ]]; then
      origin="null"
    fi
  fi
  if [[ "$origin" == "null" ]]; then match=""; fi
  o_num=$(jq -r '.number // ""' <<<"$origin")
  o_state=$(jq -r '.state // "none"' <<<"$origin")
  o_base=$(jq -r '.base // ""' <<<"$origin")
  o_head=$(jq -r '.head // ""' <<<"$origin")
  o_sha=$(jq -r '.head_sha // ""' <<<"$origin")
  o_author=$(jq -r '.author // ""' <<<"$origin")
  o_repo=$(jq -r '.head_repo // ""' <<<"$origin")
  o_labelled=$(jq --arg l "$ORIGIN_LABEL" 'if . == null then false else any(.labels[]; . == $l) end' <<<"$origin")
  P_ORIGIN[$num]="$origin"
  P_OBRANCH[$num]="${o_head:-$head}"
  o_branch_sha="${ORIGIN_SHA_OF[${o_head:-$head}]:-}"
  P_OLEASE[$num]="${o_branch_sha:-none}"

  # Merge commits among the PR's own commits: only the preview has them (the stacks are linear).
  own_merges=0
  if [[ -n "$git_log" ]]; then
    own_merges=$(git -C "$REPO_DIR" rev-list --merges --count "$base_sha..$sha")
  fi
  # An origin PR with base the preview while the eolivelli PR has another base: either the owner moved it off the
  # preview on eolivelli (its origin head then still holds the preview's merge commits), or someone else retargeted
  # it onto the preview on origin (its origin head has no merge commit).
  o_merges=""
  if [[ "$o_state" == "open" && "$o_base" == "$PREVIEW_BRANCH" && "$base" != "$PREVIEW_BRANCH" && -n "$o_sha" ]]; then
    ensure_commit origin "refs/pull/$o_num/head" "$o_sha"
    o_merges=$(git -C "$REPO_DIR" rev-list --merges --count "${target_sha:-$ORIGIN_MAIN_SHA}..$o_sha")
  fi
  # A PR merged into the preview branch (a server-side stack) can never have the preview as base.
  preview_inside=""
  if [[ "$head" != "$PREVIEW_BRANCH" && -n "${EOL_SHA_OF[$PREVIEW_BRANCH]:-}" && "${EOL_SHA_OF[$head]:-}" == "$sha" ]]; then
    have_commit "${EOL_SHA_OF[$PREVIEW_BRANCH]}"
    is_ancestor "$sha" "${EOL_SHA_OF[$PREVIEW_BRANCH]}"
    [[ "$ANC" == "no" ]] || preview_inside=yes
  fi

  # The integration branch is generated from the project's branches: it may change only what is under a top-level
  # entry of origin main's tree, and of the reader documents' directory only the reader documents. The project's own
  # files (its notes, skills, tooling and local configuration, the lab submodule) never come with it.
  if [[ "$head" == "$INTEG_BRANCH" && -n "$git_log" ]]; then
    integ_private=$(integ_outside "$base_sha" "$sha")
  fi

  # The lower PR's origin peer, for a stacked PR (base dse6/..., dse51/... or the preview branch).
  if is_stack "$base" || [[ "$base" == "$PREVIEW_BRANCH" ]]; then
    lower="$base"
    l_num="${BY_HEAD[$base]:-}"
    if [[ -n "$l_num" && -n "${P_ORIGIN[$l_num]+set}" ]]; then
      lo="${P_ORIGIN[$l_num]}"
    else
      origin_pr_by_branch "$base"
      lo="$R"
    fi
    lo_state=$(jq -r '.state // "none"' <<<"$lo")
    lo_num=$(jq -r '.number // ""' <<<"$lo")
    lo_tip=$(jq -r '.head_sha // ""' <<<"$lo")
    lo_base=$(jq -r '.base // ""' <<<"$lo")
    lo_merge=$(jq -r '.merge_commit // ""' <<<"$lo")
    merged_into "$lo"
    lo_into="$MERGED_INTO"
    # Merged into the feature branch, or into main before the feature branch was cut (P00): the stack above it goes
    # onto the feature branch. Merged into main later: the feature branch lacks it until the owner rebases it.
    if [[ "$lo_into" == "target" ]]; then
      lo_main=yes
    elif [[ "$lo_into" == "main" && -n "$TARGET_SHA" && -n "$lo_merge" ]] &&
         git -C "$REPO_DIR" cat-file -e "$lo_merge^{commit}" 2>/dev/null; then
      is_ancestor "$lo_merge" "$TARGET_SHA"
      [[ "$ANC" == "no" ]] || lo_main=yes
    fi
  fi
  # A RETARGET that stopped between the eolivelli push and the eolivelli base change: the PR already sits on the
  # feature branch with the merge but still has the merged branch as base (its commit list then holds the feature
  # branch's commits too).
  half_retarget=""
  if [[ "$lower" != "$PREVIEW_BRANCH" && -n "$lo_main" && -n "$lo_merge" && "${EOL_SHA_OF[$head]:-}" == "$sha" ]] &&
     git -C "$REPO_DIR" cat-file -e "$lo_merge^{commit}" 2>/dev/null; then
    ensure_commit origin "refs/pull/$lo_num/head" "$lo_tip"
    is_ancestor "$lo_tip" "$sha"
    if [[ "$ANC" == "no" ]]; then
      is_ancestor "$lo_merge" "$sha"
      [[ "$ANC" == "no" ]] || half_retarget=yes
    fi
  fi

  if is_private "$head" || is_private "$base"; then
    cls=STOP; text="its $(if is_private "$head"; then echo "head $head"; else echo "base $base"; fi) is one of the"
    text+=" project's own branches ($PRIVATE_GLOB), which stay on $EOLIVELLI_REPO only: this skill never pushes them to"
    text+=" $ORIGIN_REPO nor uses them as a base there; tell the user."
  elif [[ -n "${CYCLIC[$num]:-}" ]]; then
    cls=STOP; text="its base $base is part of a cycle of bases among the dse6-split PRs; tell the user."
  elif ! [[ "$head" =~ $BRANCH_RE ]]; then
    cls=STOP; text="branch $head is neither a $STACK_TEXT branch nor $PREVIEW_BRANCH nor $INTEG_BRANCH: this skill syncs only those; tell the user."
  elif [[ "$base" == "$OLD_MAIN_BRANCH" ]]; then
    cls=STOP; text="its base on $EOLIVELLI_REPO is $OLD_MAIN_BRANCH, $OLD_BASE_TEXT"
  elif [[ "$base" == "$NEVER_BRANCH" ]]; then
    cls=STOP
    text="its base on $EOLIVELLI_REPO is $NEVER_BRANCH, the HCD 1.2 line: this skill never targets it; tell the user."
  elif [[ -n "$FEAT_RETIRED" && "$base" == "$FEAT_BRANCH" ]] &&
       ! { [[ "$o_state" == "merged" ]] && merged_into "$origin" && [[ "$MERGED_INTO" == "target" ]]; }; then
    # (A fork PR whose origin PR is merged, its merge in origin main, is a merged PR like the others: DONE.)
    cls=OWNER
    text="its base on $EOLIVELLI_REPO is $FEAT_BRANCH, retired on $RETIRED_DATE (merged into $MAIN_BRANCH on"
    text+=" $ORIGIN_REPO): the series targets $MAIN_BRANCH now, so the owner retargets it to $MAIN_BRANCH on"
    text+=" $EOLIVELLI_REPO first (and rebases it onto $MAIN_BRANCH when it holds commits $MAIN_BRANCH lacks); tell the user."
    owner_cmd="gh pr edit $num --repo $EOLIVELLI_REPO --base $MAIN_BRANCH"
  elif [[ -n "$half_retarget" ]]; then
    cls=OWNER
    text="#$num already sits on $TARGET_BRANCH with the merge (a sync plan rebased it), but its base on $EOLIVELLI_REPO is still $lower, whose origin PR #$lo_num is merged: only its base is left; tell the user."
    owner_cmd="gh pr edit $num --repo $EOLIVELLI_REPO --base $TARGET_BRANCH"
  elif [[ "${EOL_SHA_OF[$head]:-}" != "$sha" ]]; then
    cls=STOP; text="eolivelli $head is at ${EOL_SHA_OF[$head]:-nothing} on git, GitHub says ${sha:0:10}: it moved while reading; run again."
  elif [[ "$base" != "$FEAT_BRANCH" && "$base" != "$MAIN_BRANCH" && "$base" != "$PREVIEW_BRANCH" ]] && ! is_stack "$base"; then
    cls=STOP; text="unexpected base '$base' on $EOLIVELLI_REPO (expected $TARGET_BRANCH, $STACK_TEXT or $PREVIEW_BRANCH; $MAIN_BRANCH for the integration PR); tell the user."
  elif [[ "$head" == "$INTEG_BRANCH" && "$base" != "$MAIN_BRANCH" ]]; then
    cls=STOP; text="the integration PR #$num has base $base on $EOLIVELLI_REPO: it must have base $MAIN_BRANCH; tell the user."
  elif [[ "$head" == "$INTEG_BRANCH" && $(jq -r '.isDraft' <<<"$pr") != "true" ]]; then
    cls=STOP; text="the integration PR #$num is not a draft on $EOLIVELLI_REPO: it is never to be merged, so it must be a draft; tell the user."
  elif [[ "$head" == "$INTEG_BRANCH" ]] && integ_on_newer_main; then
    cls=STOP; text="eolivelli $MAIN_BRANCH is behind origin $MAIN_BRANCH, on which the integration branch is built, so"
    text+=" its eolivelli PR lists $MAIN_BRANCH's newer commits too: the $(if [[ -n "$FEAT_RETIRED" ]]; then echo plan; else echo "feature branch's row"; fi)"
    text+=" fast-forwards eolivelli $MAIN_BRANCH (MAIN_FF); run the sync again after that plan."
  elif [[ -n "$FEAT_RETIRED" && "$base" == "$MAIN_BRANCH" ]] && on_newer_main "$sha"; then
    cls=STOP; text="eolivelli $MAIN_BRANCH is behind origin $MAIN_BRANCH, on which #$num is built, so its eolivelli PR"
    text+=" lists $MAIN_BRANCH's newer commits too: a sync of the whole series (--plan) fast-forwards eolivelli"
    text+=" $MAIN_BRANCH first (MAIN_FF); run the sync again after that plan."
  elif [[ "$head" == "$PREVIEW_BRANCH" && "$base" != "$TARGET_BRANCH" ]]; then
    cls=STOP; text="the preview PR #$num has base $base on $EOLIVELLI_REPO: it must have base $TARGET_BRANCH; tell the user."
  elif [[ "$head" == "$PREVIEW_BRANCH" && $(jq -r '.isDraft' <<<"$pr") != "true" ]]; then
    cls=STOP; text="the preview PR #$num is not a draft on $EOLIVELLI_REPO: it is never to be merged, so it must be a draft; tell the user."
  elif [[ "$head" == "$PREVIEW_BRANCH" && "$title" != "$PREVIEW_TITLE"* ]]; then
    cls=STOP; text="the preview PR #$num has a title that does not start with \"$PREVIEW_TITLE\"; tell the user."
  elif [[ -n "$preview_inside" && "$base" == "$PREVIEW_BRANCH" ]]; then
    cls=STOP; preview_conflict=yes
    text="#$num is merged into the preview branch $PREVIEW_BRANCH, so it cannot have it as base on $EOLIVELLI_REPO; tell the user."
  elif [[ "$gh_total" -ne "$n_commits" ]]; then
    cls=STOP; text="GitHub lists $n_commits of the $gh_total commits of #$num, so its author check cannot be done;"
    text+=" tell the user."
  elif [[ "$head" != "$PREVIEW_BRANCH" && "$head" != "$INTEG_BRANCH" && "$own_merges" -gt 0 ]]; then
    cls=STOP; text="#$num has $own_merges merge commit(s) among its own commits (did it keep the preview's commits when its base changed?): only the preview and integration PRs may have them; tell the user."
  elif [[ -z "$base_sha" ]]; then
    cls=STOP; text="the base branch $base does not exist on $EOLIVELLI_REPO; tell the user."
  elif [[ "$n_commits" -eq 0 ]]; then
    cls=STOP; text="the PR has no commits; tell the user."
  elif [[ "$author_check" == "BAD" ]]; then
    cls=STOP; text="the author check failed ($author_text); do not port; tell the user."
  elif [[ "$o_state" == "closed" ]]; then
    cls=STOP; text="origin PR #$o_num is closed without merge; tell the user."
  elif [[ "$o_state" == "open" && "$o_base" == "$OLD_MAIN_BRANCH" ]]; then
    cls=STOP; text="origin PR #$o_num has base $OLD_MAIN_BRANCH on $ORIGIN_REPO, $OLD_BASE_TEXT"
  elif [[ "$o_state" == "open" && "$o_base" == "$NEVER_BRANCH" ]]; then
    cls=STOP; text="origin PR #$o_num has base $NEVER_BRANCH on $ORIGIN_REPO, the HCD 1.2 line: this skill never"
    text+=" targets it, nor changes such a PR; tell the user."
  elif [[ -n "$o_head" ]] && is_private "$o_head"; then
    cls=STOP; text="origin PR #$o_num has the head $o_head, one of the project's own branches ($PRIVATE_GLOB), which must"
    text+=" never be on $ORIGIN_REPO; tell the user."
  elif [[ "$head" == "$INTEG_BRANCH" && -n "$integ_private" ]]; then
    cls=STOP; text="the integration branch changes $integ_private, outside what it may carry to $ORIGIN_REPO (the"
    text+=" top-level entries of $MAIN_BRANCH, and of $DOCS_DIR the reader documents only); tell the user."
  elif [[ "$head" == "$INTEG_BRANCH" && "$o_state" == "merged" ]]; then
    cls=STOP; text="origin PR #$o_num of the integration branch $INTEG_BRANCH shows merged into $o_base: it is never merged; tell the user."
  elif [[ "$head" == "$INTEG_BRANCH" && "$o_state" == "open" && "$o_base" != "$MAIN_BRANCH" ]]; then
    cls=STOP; text="origin PR #$o_num of the integration branch has base $o_base on $ORIGIN_REPO: it is never retargeted, its base is $MAIN_BRANCH; tell the user."
  elif [[ "$head" == "$PREVIEW_BRANCH" && "$o_state" == "merged" ]]; then
    cls=STOP; text="origin PR #$o_num of the preview branch $PREVIEW_BRANCH shows merged into $o_base: the preview is never merged; tell the user."
  elif [[ "$lower" == "$PREVIEW_BRANCH" && "$lo_state" == "merged" ]]; then
    cls=STOP; text="its base is the preview branch $PREVIEW_BRANCH, whose origin PR #$lo_num shows merged: the preview is never merged; tell the user."
  elif [[ -n "$preview_inside" && "$o_base" == "$PREVIEW_BRANCH" ]]; then
    cls=STOP; preview_conflict=yes
    text="origin PR #$o_num has base $PREVIEW_BRANCH on $ORIGIN_REPO (retargeted there by someone else), but #$num is merged into the preview branch; tell the user."
  elif [[ "$o_merges" == "0" ]]; then
    cls=STOP
    text="origin PR #$o_num has base $PREVIEW_BRANCH on $ORIGIN_REPO but #$num has $base on $EOLIVELLI_REPO, and the origin branch never held the preview: someone else retargeted it there; tell the user."
  elif [[ "$o_state" == "merged" && "$o_base" != "$OLD_MAIN_BRANCH" ]] && { merged_into "$origin"; [[ -z "$MERGED_INTO" ]]; }; then
    # (merged into the old main-5.0: the PRs above it say what is wrong, as before the rename)
    cls=STOP
    if [[ -n "$FEAT_RETIRED" ]]; then
      text="origin PR #$o_num is merged into $o_base, not $TARGET_BRANCH: its change is not in origin $MAIN_BRANCH. On"
    else
      text="origin PR #$o_num is merged into $o_base, not $FEAT_BRANCH: its squash is in no feature branch. On"
    fi
    text+=" $ORIGIN_REPO only a PR whose base is $TARGET_BRANCH may be merged; the owner re-lands it under a new branch"
    text+=" on $EOLIVELLI_REPO (the same commits, a new fork PR on the same base, the PRs above it retargeted there)"
    text+=" and closes this fork PR; tell the user."
  elif [[ "$o_state" == "merged" ]]; then
    [[ "$o_labelled" == "true" ]] || tokens+=(ORIGIN_LABEL)
    [[ "$labelled" == "true" ]] || tokens+=(LABEL)
    text="origin PR #$o_num is merged."
  else
    # The lower PR: the eolivelli base when it is dse6/..., dse51/... or the preview branch (never merged, never a
    # RETARGET).
    if [[ -n "$lower" ]]; then
      if [[ "$lo_state" == "merged" ]]; then
        if [[ -z "$lo_into" && "$lo_base" == "$OLD_MAIN_BRANCH" ]]; then
          cls=STOP; text="the origin PR #$lo_num of $lower is merged into $OLD_MAIN_BRANCH, but its merge commit"
          text+=" ${lo_merge:-(none)} is not in the history of origin $MAIN_BRANCH, and $RENAME_NOTE: was it merged"
          text+=" into a $OLD_MAIN_BRANCH of the old layout? Tell the user."
        elif [[ -z "$lo_into" ]]; then
          cls=STOP; text="the origin PR #$lo_num of $lower is merged into $lo_base, not $TARGET_BRANCH; tell the user."
        elif [[ -z "$TARGET_SHA" ]]; then
          cls=STOP; text="the origin PR #$lo_num of $lower is merged, but the feature branch $FEAT_BRANCH is not in a state this skill can rebase onto (see its row); tell the user."
        elif [[ -z "$lo_main" ]]; then
          cls=STOP; text="the origin PR #$lo_num of $lower is merged into $MAIN_BRANCH, and its merge commit"
          text+=" ${lo_merge:-(none)} is not in the history of $FEAT_BRANCH: the owner rebases the feature branch onto"
          text+=" $MAIN_BRANCH first; tell the user."
        else
          ensure_commit origin "refs/pull/$lo_num/head" "$lo_tip"
          is_ancestor "$lo_tip" "$sha"
          if [[ "$ANC" == "no" ]]; then
            cls=OWNER
            text="the origin PR #$lo_num of $lower is merged into $lo_base, but #$num does not contain its head ${lo_tip:0:10}, so this skill cannot tell its own commits; tell the user."
            owner_steps="on $EOLIVELLI_REPO, rebase only the commits of #$num onto $TARGET_BRANCH (synced with origin $TARGET_BRANCH), push $head with --force-with-lease and retarget #$num to $TARGET_BRANCH"
          elif [[ "$(rev_set "$lo_tip..$sha")" != "$git_shas" ]]; then
            cls=STOP; text="the commits between the head ${lo_tip:0:10} of the merged origin PR #$lo_num and the head of #$num are not the PR's commits (eolivelli $lower moved after the merge); tell the user."
          elif [[ -n "$FEAT_RETIRED" && "$EOL_MAIN_SHA" != "$ORIGIN_MAIN_SHA" ]] &&
               { is_ancestor "$EOL_MAIN_SHA" "$ORIGIN_MAIN_SHA"; [[ "$ANC" == "no" ]]; }; then
            cls=STOP; text="the origin PR #$lo_num of $lower is merged into $MAIN_BRANCH, but eolivelli $MAIN_BRANCH has"
            text+=" commits that origin $MAIN_BRANCH lacks: a RETARGET onto $MAIN_BRANCH would leave #$num listing them;"
            text+=" tell the user."
          else
            # The rebase goes onto the target as the plan leaves it (the feature branch's row: created or
            # fast-forwarded first; main: eolivelli main fast-forwarded first, MAIN_FF).
            group="$num"; old_parent="$lo_tip"; new_parent="$TARGET_SHA"; dbase="$TARGET_BRANCH"
          fi
        fi
      elif [[ "$lo_state" == "closed" ]]; then
        cls=STOP; text="the origin PR #$lo_num of $lower is closed without merge; tell the user."
      elif [[ -z "$l_num" ]]; then
        cls=STOP; text="its base $lower is not the branch of an open $SOURCE_LABEL PR of $EOLIVELLI_REPO, and has no merged origin PR; tell the user."
      elif [[ "${P_CLASS[$l_num]}" == "STOP" || "${P_CLASS[$l_num]}" == "OWNER" || "${P_CLASS[$l_num]}" == "SKIP" ]]; then
        cls=SKIP; text="its lower PR #$l_num ($lower) is ${P_CLASS[$l_num]}: it waits until #$l_num is fixed."
      else
        is_ancestor "${P_SHA[$l_num]}" "$sha"
        if [[ "$ANC" == "no" ]]; then
          cls=OWNER
          text="#$num does not contain the head ${P_SHA[$l_num]:0:10} of its base $lower (#$l_num) on $EOLIVELLI_REPO: the owner restacks $head onto $lower on $EOLIVELLI_REPO first; tell the user."
          owner_steps="on $EOLIVELLI_REPO, rebase only the commits of #$num onto $lower (git rebase --onto eolivelli/$lower <old tip of $lower> $head), then push $head with --force-with-lease"
        else
          dbase="${P_OBRANCH[$l_num]}"
          if [[ -n "${P_GROUP[$l_num]:-}" ]]; then
            group="${P_GROUP[$l_num]}"; old_parent="${P_SHA[$l_num]}"; new_parent="NEW_$l_num"
          fi
        fi
      fi
    elif [[ -z "$FEAT_RETIRED" && "$base" == "$MAIN_BRANCH" && "$head" != "$INTEG_BRANCH" ]]; then
      cls=OWNER
      text="its base on $EOLIVELLI_REPO is $MAIN_BRANCH, but since 2026-11-18 the series targets $FEAT_BRANCH (only the"
      text+=" feature and integration branches have PRs against $MAIN_BRANCH): the owner retargets it on"
      text+=" $EOLIVELLI_REPO first; tell the user."
      owner_cmd="gh pr edit $num --repo $EOLIVELLI_REPO --base $FEAT_BRANCH"
    else
      # The target for the series (the feature branch, or main once it is retired), main for the integration PR.
      dbase="$base"
    fi

    if [[ -z "$cls" ]]; then
      if [[ -n "$group" ]]; then tokens+=(RETARGET); fi
      if [[ "$o_state" == "none" ]]; then
        if [[ "$labelled" == "true" ]]; then
          cls=STOP; text="labelled $PORTED_LABEL but no PR on $ORIGIN_REPO matches its branch or title; tell the user."
        elif [[ -n "$o_branch_sha" && ( -n "$group" || "$o_branch_sha" != "$sha" ) ]]; then
          cls=STOP; text="branch $head exists on $ORIGIN_REPO at ${o_branch_sha:0:10} without a PR, and differs from the head to push; tell the user."
        elif [[ -z "$group" ]] && ! on_origin_base "$base" "$sha" "$git_shas"; then
          cls=STOP; text="origin/$base..$head is not the PR's commits: eolivelli $base and origin $base differ under it; tell the user."
        else
          tokens+=(PORT LABEL)
          text="not on $ORIGIN_REPO yet: open a PR there with base $dbase."
        fi
      else
        # The origin PR is open. Before pushing to its branch: a dse6/* or dse51/* (or the preview) branch on
        # datastax/cassandra, known to git.
        if [[ "$o_sha" != "$sha" || -n "$group" ]]; then
          if ! [[ "$o_head" =~ $BRANCH_RE ]]; then
            cls=STOP; text="the head branch $o_head of origin PR #$o_num is neither a $STACK_TEXT branch nor $PREVIEW_BRANCH nor $INTEG_BRANCH: this skill pushes only to those; tell the user."
          elif [[ "$o_repo" != "$ORIGIN_REPO" ]]; then
            cls=STOP; text="the head of origin PR #$o_num is on ${o_repo:-a deleted repository}, not on $ORIGIN_REPO; tell the user."
          elif [[ "$o_branch_sha" != "$o_sha" ]]; then
            cls=STOP; text="origin branch $o_head is at ${o_branch_sha:-nothing}, its PR #$o_num says ${o_sha:0:10}: GitHub has not caught up (normal for a minute after a push); run again in a minute."
          fi
        fi
        # A force-push over the origin branch (RESTACK, or the rebased head of a RETARGET) must not drop the merge of
        # an origin PR merged into that branch.
        if [[ -z "$cls" && -n "$o_sha" && "$o_sha" != "$sha" ]]; then
          have_commit "$o_sha"
          is_ancestor "$o_sha" "$sha"
          # Only when the origin head holds a commit GitHub made that eolivelli lacks (a squash is committed by GitHub):
          # the read of the merged PRs costs a request of the REST budget.
          if [[ ( "$ANC" == "no" || -n "$group" ) ]] &&
             git -C "$REPO_DIR" log --format=%ce "$sha..$o_sha" | grep -qxF "noreply@github.com"; then
            merged_into_branch "$o_head" "$o_sha" "$sha"
            if [[ -n "$MERGED_CHILD" ]]; then
              cls=STOP
              text="the origin PR $MERGED_CHILD is merged into origin $o_head, not $TARGET_BRANCH, and its merge is in"
              text+=" origin $o_head (${o_sha:0:10}) but not in the eolivelli head ${sha:0:10}: a force-push would drop"
              text+=" it from every origin branch, so nothing is pushed to $o_head. On $ORIGIN_REPO only a PR whose"
              text+=" base is $TARGET_BRANCH may be merged; the owner re-lands that PR under a new branch on"
              text+=" $EOLIVELLI_REPO, closes its old fork PR, and decides whether the merge may be dropped from origin"
              text+=" $o_head; tell the user."
            fi
          fi
        fi
        if [[ -n "$cls" ]]; then
          :
        elif [[ -z "$group" ]]; then
          if [[ "$o_sha" == "$sha" ]]; then
            push=""
          else
            have_commit "$o_sha"
            is_ancestor "$o_sha" "$sha"
            if [[ "$ANC" == "yes" ]]; then push=UPDATE; else push=RESTACK; fi
            tokens+=("$push")
          fi
          [[ "$o_base" == "$dbase" ]] || tokens+=(BASE)
        elif [[ "$group" != "$num" && "$o_base" != "$dbase" ]]; then
          tokens+=(BASE)
        fi
        [[ "$o_labelled" == "true" ]] || tokens+=(ORIGIN_LABEL)
        [[ "$labelled" == "true" ]] || tokens+=(LABEL)
        [[ -n "$cls" ]] || text="origin PR #$o_num is open."
        if [[ -z "$cls" && -z "$group" && -n "$push" ]] && ! on_origin_base "$base" "$sha" "$git_shas"; then
          cls=STOP; text="origin/$base..$head is not the PR's commits: eolivelli $base and origin $base differ under it; tell the user."
        fi
      fi
    fi
  fi

  # The commits to push must not hold the commits of an origin PR already merged (they are in the feature branch or in
  # main, squashed). Not for the preview branch: it merges the stacks by design, and the owner rebuilds it after a
  # merge; nor for the generated integration branch.
  if [[ -z "$cls" && -z "$group" && "$head" != "$PREVIEW_BRANCH" && "$head" != "$INTEG_BRANCH" ]] && [[ " ${tokens[*]} " == *" PORT "* || " ${tokens[*]} " == *" UPDATE "* || " ${tokens[*]} " == *" RESTACK "* || " ${tokens[*]} " == *" BASE "* ]]; then
    if [[ "$o_state" == "open" && "$o_base" != "$dbase" ]] && is_stack "$o_base"; then
      origin_pr_by_branch "$o_base"
    fi
    merged_pr=$(merged_head_in "$git_shas")
    if [[ -n "$merged_pr" ]]; then
      cls=OWNER
      text="#$num still holds the commits of the origin PR $merged_pr, already merged: pushing them would bring them back; tell the user."
      owner_steps="on $EOLIVELLI_REPO, either give #$num back the merged branch as base (this skill then rebases it, RETARGET), or rebase only its own commits onto $TARGET_BRANCH and push $head with --force-with-lease"
    fi
  fi

  # With the feature branch retired: the commits to push must not hold a change already in origin main under another
  # SHA (a leftover of the feature branch, retargeted to main without a rebase; a commit cherry-picked upstream).
  if [[ -z "$cls" && -z "$group" && -n "$FEAT_RETIRED" && -n "$git_log" && "$head" != "$PREVIEW_BRANCH" &&
        "$head" != "$INTEG_BRANCH" ]] &&
     [[ " ${tokens[*]} " == *" PORT "* || " ${tokens[*]} " == *" UPDATE "* || " ${tokens[*]} " == *" RESTACK "* ||
        " ${tokens[*]} " == *" BASE "* ]]; then
    stale=$(in_main "$base_sha" "$sha")
    if [[ -n "$stale" ]]; then
      cls=OWNER; tokens=()
      text="#$num holds $stale whose change is already in origin $MAIN_BRANCH under another SHA (a leftover of the"
      text+=" retired feature branch?): pushing it would publish it again; the owner restacks it on $EOLIVELLI_REPO"
      text+=" first; tell the user."
      owner_steps="on $EOLIVELLI_REPO, rebase only the commits of #$num that are its own onto $MAIN_BRANCH (synced"
      owner_steps+=" with origin $MAIN_BRANCH), dropping those already there, then push $head with --force-with-lease"
    fi
  fi

  # A PR on the feature branch may still hold commits whose change is already in it under another SHA (after a rebase
  # of the feature branch, the squash of a PR merged before): they are not its own, and pushing them would bring them
  # back.
  # Not for the preview: made of merges, it is rebuilt by the owner after a merge, never rebased.
  if [[ -z "$cls" && -z "$group" && -z "$FEAT_RETIRED" && "$o_state" != "merged" && "$base" == "$FEAT_BRANCH" &&
     -n "$TARGET_SHA" &&
     -n "$git_log" && "$head" != "$PREVIEW_BRANCH" ]]; then
    stale=$(in_feature "$base_sha" "$sha")
    if [[ -n "$stale" ]]; then
      # The newest of them (git log lists the newest first): the upstream of the owner's rebase.
      stale_top=$(sed -E 's/^.*\(([0-9a-f]+).*$/\1/' <<<"$stale")
      cls=OWNER; tokens=()
      text="#$num holds $stale whose change is already in $FEAT_BRANCH under another SHA (the feature branch was"
      text+=" rebased?): the owner restacks it on $EOLIVELLI_REPO first; tell the user."
      owner_steps="on $EOLIVELLI_REPO, rebase only the commits of #$num onto $FEAT_BRANCH (git rebase --onto"
      owner_steps+=" eolivelli/$FEAT_BRANCH ${stale_top:-<its last commit that is not its own>} $head, when the commits"
      owner_steps+=" above it are its own), then push $head with --force-with-lease"
    fi
  fi

  # Writes to an existing origin PR: only to the gh user's own PR, with its head on datastax/cassandra.
  if [[ -z "$cls" && "$o_state" != "none" ]]; then
    for t in "${tokens[@]}"; do
      if [[ "$ORIGIN_WRITES" == *" $t "* ]]; then
        if [[ "$o_author" != "$GH_LOGIN" ]]; then
          cls=STOP; text="origin PR #$o_num is by ${o_author:-unknown}, not by the gh user $GH_LOGIN: this skill changes only its own PRs; tell the user."
        elif [[ "$o_repo" != "$ORIGIN_REPO" ]]; then
          cls=STOP; text="the head of origin PR #$o_num is on ${o_repo:-a deleted repository}, not on $ORIGIN_REPO; tell the user."
        fi
        break
      fi
    done
  fi
  # The title and the body that a PORT copies to datastax/cassandra are checked with the others (body_guard).
  # The commits pushed to datastax/cassandra carry their messages: the same guard as for a title or a body.
  if [[ -z "$cls" && -n "$git_log" ]] && [[ " ${tokens[*]} " == *" PORT "* || " ${tokens[*]} " == *" UPDATE "* ||
       " ${tokens[*]} " == *" RESTACK "* || " ${tokens[*]} " == *" RETARGET "* ]] &&
     public_problem "$(git -C "$REPO_DIR" log --format=%B "$base_sha..$sha")"; then
    cls=STOP; text="a commit message of #$num $PUB_WHY, which the push would publish on $ORIGIN_REPO (in the line"
    text+=" \"$PUB_LINE\"): the owner rewords it on $EOLIVELLI_REPO first; tell the user."
  fi
  if [[ -z "$cls" && "$ORIGIN_LABEL_EXISTS" == "no" ]] && [[ " ${tokens[*]} " == *" PORT "* || " ${tokens[*]} " == *" ORIGIN_LABEL "* ]]; then
    cls=STOP; text="the label $ORIGIN_LABEL does not exist on $ORIGIN_REPO: the owner creates it first ($ORIGIN_LABEL_CMD); this skill never creates it; tell the user."
  fi

  if [[ -z "$cls" ]]; then
    if [[ ${#tokens[@]} -eq 0 ]]; then
      cls=DONE
      if [[ "$o_state" == "merged" && -n "$FEAT_RETIRED" ]]; then
        text="merged into $o_base on $ORIGIN_REPO as #$o_num, both labels there; closing #$num on $EOLIVELLI_REPO is the"
        text+=" owner's."
      elif [[ "$o_state" == "merged" ]]; then
        text="merged on $ORIGIN_REPO as #$o_num, both labels there."
      else
        text="open on $ORIGIN_REPO as #$o_num, same head and base, both labels there."
      fi
    else
      cls=ACT
      for t in "${tokens[@]}"; do
        case "$t" in
          RETARGET)
            if [[ "$group" == "$num" ]]; then
              text="$text RETARGET: the origin PR #$lo_num of $lower is merged into $lo_base: rebase $head onto $TARGET_BRANCH, push it to both repositories (force-with-lease) and give the PR base $TARGET_BRANCH on both."
            else
              text="$text RETARGET: moves with the rebase of #$group: rebase $head onto the rebased $lower and push it to both repositories (force-with-lease)."
            fi ;;
          UPDATE) text="$text UPDATE: eolivelli has new commits on top of origin $o_head: push them (fast-forward)." ;;
          RESTACK) text="$text RESTACK: origin $o_head (${o_sha:0:10}) is not in the history of the eolivelli head ${sha:0:10}: force-push the eolivelli head (force-with-lease)." ;;
          BASE) text="$text BASE: origin PR #$o_num has base $o_base, the eolivelli PR $dbase: change it." ;;
          ORIGIN_LABEL) text="$text ORIGIN_LABEL: add the label $ORIGIN_LABEL to origin PR #$o_num." ;;
          LABEL) text="$text LABEL: add the link comment and the label $PORTED_LABEL to #$num." ;;
        esac
      done
      text="${text# }"
    fi
  fi

  P_CLASS[$num]="$cls"
  P_TOKENS[$num]="${tokens[*]:-}"
  [[ "$cls" == "ACT" ]] || P_TOKENS[$num]=""
  if [[ "$cls" == "ACT" && "$ORIGIN_API" == "curl" ]] && origin_writes "$num"; then
    text="$text BLOCKED now: gh cannot write to $ORIGIN_REPO (see the WARNING at the end)."
  fi
  P_TEXT[$num]="$text"
  P_OWNER_CMD[$num]="$owner_cmd"
  P_OWNER_STEPS[$num]="$owner_steps"
  P_DBASE[$num]="$dbase"
  P_LOWER[$num]="$lower"
  P_GITLOG[$num]="$git_log"
  P_AUTHOR[$num]="$author_check"
  P_AUTHOR_TEXT[$num]="$author_text"
  P_PREVIEW_CONFLICT[$num]="$preview_conflict"
  if [[ "$cls" == "ACT" && -n "$group" ]]; then
    P_GROUP[$num]="$group"; P_OLDP[$num]="$old_parent"; P_NEWP[$num]="$new_parent"
  fi
  EVALUATED[$num]=1

  # (The bodies are left out: they are not printed, and an argument has a limit of length.)
  P_EVAL[$num]=$(jq -cn --arg kind "$(if [[ "$head" == "$INTEG_BRANCH" ]]; then echo integration; else echo pr; fi)" \
    --argjson pr "$(jq -c 'del(.body)' <<<"$pr")" --argjson commits "$commits" --arg bad "$bad" --argjson labelled "$labelled" \
    --argjson origin "$(jq -c "$NO_BODY" <<<"$origin")" --arg match "$match" --arg obsha "$o_branch_sha" --argjson olab "$o_labelled" \
    --arg lower "$lower" --arg lower_pr "$l_num" --argjson lower_origin "$(jq -c "$NO_BODY" <<<"$lo")" --arg dbase "$dbase" \
    --arg next "$(next_of "$num")" --arg text "$text" --arg owner_cmd "$owner_cmd" --arg owner_steps "$owner_steps" \
    --arg group "${P_GROUP[$num]:-}" --arg oldp "${P_OLDP[$num]:-}" --arg newp "${P_NEWP[$num]:-}" \
    --arg author "$author_check" --arg author_text "$author_text" \
    '{kind: $kind, number: $pr.number, title: $pr.title, url: $pr.url, draft: $pr.isDraft,
      branch: $pr.headRefName, base: $pr.baseRefName, head_sha: $pr.headRefOid,
      commits: $commits, author_ok: ($author == "OK"),
      author_problem: (if $author_text == "" then null else $author_text end),
      bad_authors: (if $bad == "" then null else $bad end),
      labelled: $labelled,
      origin_pr: (if $origin == null then null else $origin + {matched_by: $match, labelled: $olab} end),
      origin_branch_sha: (if $obsha == "" then null else $obsha end),
      lower: (if $lower == "" then null else
        {branch: $lower, eolivelli_pr: (if $lower_pr == "" then null else ($lower_pr | tonumber) end),
         origin_pr: $lower_origin} end),
      origin_base: (if $dbase == "" then null else $dbase end),
      next: $next, next_text: $text, owner_command: (if $owner_cmd == "" then null else $owner_cmd end),
      owner_steps: (if $owner_steps == "" then null else $owner_steps end),
      retarget: (if $group == "" then null else
        {root: ($group | tonumber), old_parent: $oldp, new_parent: $newp} end)}')
}

# demote <n> <class> <text>: replaces the result of an evaluated PR (no actions, no owner command any more).
demote() {
  P_CLASS[$1]="$2"
  P_TOKENS[$1]=""
  P_TEXT[$1]="$3"
  P_GROUP[$1]=""
  P_OWNER_CMD[$1]=""
  P_OWNER_STEPS[$1]=""
  P_EVAL[$1]=$(jq -c --arg nx "$2" --arg t "$3" \
    '.next = $nx | .next_text = $t | .retarget = null | .owner_command = null | .owner_steps = null' <<<"${P_EVAL[$1]}")
}

# old_layout_rules: with a branch main-5.0 on either repository (the old layout), every PR with an action or an owner
# step is a STOP: in the old layout main is the HCD 1.2 line, so neither a plan nor an owner command may target it.
old_layout_rules() {
  local n l
  [[ -n "$OLD_LAYOUT_TEXT" ]] || return 0
  # Whatever its class: a STOP of its PRs alone would still move the branch (and eolivelli main).
  if [[ "$F_CLASS" != "DONE" && "$F_CLASS" != "RETIRED" ]]; then F_CLASS=STOP; F_TEXT="$OLD_LAYOUT_TEXT"; fi
  F_TOKENS=""; F_BRANCH_OK=""; F_INTEG_MAIN_FF=""; TARGET_SHA=""
  for n in "${TOPO[@]}"; do
    [[ -n "${EVALUATED[$n]:-}" ]] || continue
    if [[ "${P_CLASS[$n]}" == "ACT" || "${P_CLASS[$n]}" == "OWNER" ]]; then
      demote "$n" STOP "$OLD_LAYOUT_TEXT"
    elif [[ "${P_CLASS[$n]}" == "SKIP" ]]; then
      # Its text names the class of its lower PR, which may have just become a STOP.
      l=$(lower_of "$n")
      demote "$n" SKIP "its lower PR #$l (${P_BASE[$n]}) is ${P_CLASS[$l]}: it waits until #$l is fixed."
    fi
  done
}

# old_layout_note [stderr]: prints the OLD_LAYOUT line when a branch main-5.0 exists (to stderr with "stderr").
old_layout_note() {
  [[ -n "$OLD_LAYOUT_TEXT" ]] || return 0
  if [[ "${1:-}" == "stderr" ]]; then log "OLD_LAYOUT: $OLD_LAYOUT_TEXT"; else echo "OLD_LAYOUT: $OLD_LAYOUT_TEXT"; fi
}

# preview_rules: the rules of the preview branch that need every PR evaluated (skip_above then gives the SKIP of the PRs
# above a PR they stopped).
# - The origin preview PR shows merged: every server-side stack may be in the feature branch now; nothing is synced.
# - A PR merged into the preview has the preview as base: pushing the preview would mark that PR as merged on
#   GitHub, so the preview is not pushed.
preview_rules() {
  local pv="${BY_HEAD[$PREVIEW_BRANCH]:-}" n why=""
  [[ -n "$pv" && -n "${EVALUATED[$pv]:-}" ]] || return 0
  if [[ $(jq -r '.state // "none"' <<<"${P_ORIGIN[$pv]}") == "merged" ]]; then
    for n in "${TOPO[@]}"; do
      if [[ -n "${EVALUATED[$n]:-}" && "$n" != "$pv" && "${P_CLASS[$n]}" == "ACT" ]]; then
        demote "$n" STOP "the preview PR #$pv shows merged on $ORIGIN_REPO: the server-side stacks may be in $FEAT_BRANCH now, so nothing is synced until the owner sorts it out; tell the user."
      fi
    done
    return 0
  fi
  for n in "${TOPO[@]}"; do
    if [[ -n "${P_PREVIEW_CONFLICT[$n]:-}" ]]; then why="$why #$n"; fi
  done
  if [[ -n "$why" && "${P_CLASS[$pv]}" == "ACT" ]]; then
    demote "$pv" STOP "PR(s)$why, merged into the preview, have it as base: pushing the preview would mark them as merged on GitHub; fix their base first; tell the user."
  fi
}

# feat_rules: a PR whose actions need the origin feature branch (a PORT or a BASE onto it, a RETARGET onto it) waits
# while the branch's row is a STOP, or while the plan force-pushes it (a rebase of the feature branch: the PRs follow
# in the next plan).
feat_rules() {
  local n why=""
  [[ -z "$FEAT_RETIRED" ]] || return 0
  if [[ -z "$F_BRANCH_OK" ]]; then
    why="the feature branch $FEAT_BRANCH is $F_CLASS (its row)"
  elif feat_has FEAT_FORCE_ORIGIN || feat_has FEAT_FORCE_EOL; then
    why="this plan force-pushes the rebased feature branch $FEAT_BRANCH: run the sync again after it"
  fi
  [[ -n "$why" ]] || return 0
  for n in "${TOPO[@]}"; do
    if [[ -n "${EVALUATED[$n]:-}" && "${P_CLASS[$n]}" == "ACT" ]] && needs_feat "$n"; then
      demote "$n" SKIP "it waits: $why."
    fi
  done
}

# needs_feat <n>: #n's actions need the origin feature branch (it becomes or is checked as its base).
# With the feature branch retired: #n is a RETARGET onto main (it needs the row's MAIN_FF, when there is one).
needs_feat() {
  if [[ -n "$FEAT_RETIRED" ]]; then
    [[ "${P_DBASE[$1]:-}" == "$MAIN_BRANCH" ]] && has_token "$1" RETARGET
    return
  fi
  [[ "${P_DBASE[$1]:-}" == "$FEAT_BRANCH" ]] && { has_token "$1" PORT || has_token "$1" BASE || has_token "$1" RETARGET; }
}

# skip_above: a PR with an action above a STOP, OWNER or SKIP PR is a SKIP too.
skip_above() {
  local n l
  for n in "${TOPO[@]}"; do
    l=$(lower_of "$n")
    if [[ -n "$l" && -n "${EVALUATED[$n]:-}" && "${P_CLASS[$n]}" == "ACT" ]] &&
       [[ "${P_CLASS[$l]:-}" == "STOP" || "${P_CLASS[$l]:-}" == "OWNER" || "${P_CLASS[$l]:-}" == "SKIP" ]]; then
      demote "$n" SKIP "its lower PR #$l (${P_BASE[$n]}) is ${P_CLASS[$l]}: it waits until #$l is fixed."
    fi
  done
}

# ── titles and descriptions on datastax/cassandra ────────────────────────────────────────────────────────────────────

# The title and the description of an eolivelli PR are written on datastax/cassandra (by a PORT, and by a BODY when
# they changed on eolivelli afterwards) translated, the same way for both (TEXT_JQ_DEFS, TRANSLATE_JQ):
# - carriage returns are dropped; the phrases ", ported from <ref>", " (ported from <ref>)" and "fork PR " before a
#   <ref> are removed, <ref> being a reference to a PR of the fork (#80, eolivelli/cassandra#80 or its URL);
# - #80 and eolivelli/cassandra#80 become #<m>, the origin PR of fork PR #80 (open or merged: for a fork PR closed
#   after its origin PR was merged, that merged PR), or the words of LATER_TEXT for an open PR of the series that has
#   no origin PR yet ("PR #80" too; in a plan that ports it, the mark of MARK_PREFIX, filled in once it is opened);
#   https://github.com/eolivelli/cassandra/pull/80 (also /files, /commits) becomes the URL of that origin PR;
# - a URL of a branch, a file at a branch or a comparison (tree, blob, commits, compare) of
#   github.com/eolivelli/cassandra becomes the same URL on github.com/datastax/cassandra when its branches are there;
#   else, as the target of an inline Markdown link, the link becomes its text.
# A line is refused, and so is the whole text, when it names a fork PR that is not one of the series, one closed
# without an origin PR merged, or whose origin PR was closed without merge; says that a closed fork PR is closed (on
# datastax/cassandra its number is a merged PR); links to a fork PR with no origin PR yet, or to a branch of the fork
# that is not on datastax/cassandra outside an inline Markdown link; or still holds "ported from <ref>" or "fork PR".
# After the translation the guard (public_problem) refuses any line that names a dse-to-cc5* branch or holds a word of
# PUBLIC_DENY_RE, and a title or description longer than GitHub keeps: then nothing at all is written for that PR
# (STOP). Nothing else of the text is changed. The comparison with the origin text ignores carriage returns, blanks at
# the ends of lines and blank lines at the end (GitHub keeps what an edit in its web page sends).
TEXT_JQ_DEFS='
def fork_ref: "(?:https://github\\.com/eolivelli/cassandra/pull/|eolivelli/cassandra#|#)[0-9]+(?![A-Za-z0-9_])";
def hash_re: "(?<p>^|[^A-Za-z0-9_/&#])(?<w>(?:[Tt]he )?(?:PR )?)(?<q>(?:eolivelli/cassandra)?)#(?<n>[0-9]+)(?![A-Za-z0-9_])";
def glued_re: "(?<=[A-Za-z0-9_])#[0-9]+(?![A-Za-z0-9_])";
# The first number glued to a word or a number (PR#80, #80#81) on the line, with the word (its leading punctuation
# dropped): not one of <owner>/<repo>#<n>, nor of a URL (a "/" in the word). The word by string operations, not by a
# regular expression, which would backtrack on a long line.
def glued($l): [first($l | match(glued_re; "g") | . as $m | ($l[0:$m.offset] | split(" ") | last // "") as $w
  | select($w | contains("/") | not) | ($w | sub("^[^A-Za-z0-9_#]+"; "")) + $m.string)];
def url_re: "(?<p>^|[^A-Za-z0-9_/])https://github\\.com/eolivelli/cassandra/pull/(?<n>[0-9]+)(?<s>/files|/commits)?(?![A-Za-z0-9_/#?=&%-]|[.][A-Za-z0-9])";
def branch_url: "https://github\\.com/eolivelli/cassandra/(?:tree|blob|commits|compare)/";
def num: sub("^0+(?=[0-9])"; "");
def unphrase: gsub("\r"; "") | gsub(", ported from " + fork_ref; ""; "i") | gsub(" \\(ported from " + fork_ref + "\\)"; ""; "i")
  | gsub("\\bfork PR (?=" + fork_ref + ")"; ""; "i");
def numbers: [(match(hash_re; "g"), match(url_re; "g")) | .captures[] | select(.name == "n") | .string | num] | unique;
'
# The translation of the text $t, with $map ({"<fork PR number>": {num: "<origin PR number>", closed: <true when the
# fork PR is closed>} | {mark: "<mark>"} | {later: true} | {refuse: "<why>"}}) and $branches (the branches on
# datastax/cassandra): {text, refused: [{line, text, why}]}.
TRANSLATE_JQ='
def entry($n): $map[$n | num] // {refuse: "#\($n) is not known"};
def hash_of($n): entry($n) | if .num then "#" + .num elif .mark then "#" + .mark elif .later then $later else null end;
def on_origin($r): any($branches[]; . as $b | $r == $b or ($r | startswith($b + "/")));
def burl($u): ($u | capture("^https://github\\.com/eolivelli/cassandra/(?<k>tree|blob|commits|compare)/(?<r>.+)$")) as $c
  | if $c.k == "compare" then ($c.r | split("...")) as $ab
      | if ($ab | length) == 2 and all($ab[]; . as $x | any($branches[]; . == $x)) then
          "https://github.com/datastax/cassandra/compare/" + $c.r else null end
    elif on_origin($c.r) then "https://github.com/datastax/cassandra/" + $c.k + "/" + $c.r
    else null end;
def bare_url: "(?<p>^|[^A-Za-z0-9_/(\\[])(?<u>" + branch_url + "[^)\\s<>\"`]*[^)\\s<>\"`.,;:!?])";
($t | unphrase) as $t1
| {refused: [$t1 | split("\n") | to_entries[] | (.key + 1) as $i | .value as $l
    | ([$l | match(hash_re; "g") | .captures[] | select(.name == "n") | .string | select(entry(.) | .refuse)]
       | if length > 0 then {line: $i, text: $l, why: (map(entry(.) | .refuse) | unique | join("; "))} else empty end),
      ([$l | (match(hash_re; "g"), match(url_re; "g")) | . as $m | (.captures[] | select(.name == "n") | .string) as $n
        | select((entry($n) | .closed) and (($l[($m.offset + $m.length):] | test("^[^.\n]{0,60}\\bclosed\\b"; "i"))
            or ($l[([$m.offset - 30, 0] | max):$m.offset] | test("\\bclosed\\b[^.]*$"; "i"))))
        | $n]
       | if length > 0 then {line: $i, text: $l, why: (map("it says that the fork PR #\(.) is closed, but on datastax/cassandra #\(entry(.) | .num) is a merged PR: reword it") | unique | join("; "))}
         else empty end),
      ([$l | match(url_re; "g") | .captures[] | select(.name == "n") | .string | select(entry(.) | .num | not)]
       | if length > 0 then {line: $i, text: $l, why: (map(. as $n | entry($n) | .refuse // "a link to #\($n), which has no PR on datastax/cassandra yet (write #\($n) instead)") | unique | join("; "))}
         else empty end),
      ([$l | match(bare_url; "g") | .captures[] | select(.name == "u") | .string | select((burl(.) | not) and (test("dse-to-cc5"; "i") | not))]
       | if length > 0 then {line: $i, text: $l, why: "a link to the fork that cannot be moved to datastax/cassandra (\(.[0]))"} else empty end),
      (if ($l | test("ported from " + fork_ref; "i")) then {line: $i, text: $l, why: "\"ported from\" a fork PR"}
       else empty end),
      (if ($l | test("\\bfork PR"; "i")) then {line: $i, text: $l, why: "the words \"fork PR\""} else empty end),
      (glued($l) | if length > 0 then {line: $i, text: $l, why: "a PR number glued to a word or a number (\(.[0]))"}
       else empty end),
      (if ($l | contains($markprefix)) then {line: $i, text: $l, why: "the mark \($markprefix)"} else empty end)],
   text: ($t1
    | gsub("\\[(?<x>[^\\]\n]*)\\]\\((?<u>" + branch_url + "[^)\\s]+)\\)";
        burl(.u) as $v | if $v then "[" + .x + "](" + $v + ")" elif (.u | test("dse-to-cc5"; "i")) then "[" + .x + "](" + .u + ")"
        else .x end)
    | gsub(bare_url; burl(.u) as $v | if $v then .p + $v else .p + .u end)
    | gsub(url_re; entry(.n) as $e | if $e.num then .p + "https://github.com/datastax/cassandra/pull/" + $e.num + (.s // "")
        else .p + "https://github.com/eolivelli/cassandra/pull/" + .n + (.s // "") end)
    | gsub(hash_re; hash_of(.n) as $v | if $v == null then .p + .w + .q + "#" + .n
        elif $v == $later then .p + (if (.w | startswith("The ")) then ($v[0:1] | ascii_upcase) + $v[1:] else $v end)
        else .p + .w + $v end))}
'
# The comparison form of a description (norm_body) and of a title (norm_title).
NORM_JQ='def norm_body: gsub("\r"; "") | split("\n") | map(sub("[ \t]+$"; "")) | join("\n") | sub("\n+$"; "");
def norm_title: gsub("\r"; "") | sub("^\\s+"; "") | sub("\\s+$"; "");'
# The longest title and description GitHub keeps, in characters.
TITLE_MAX=256
BODY_MAX=65536

declare -A REF_ENTRY=() P_TR_TITLE=() P_TR_BODY=() P_TR_MARKS=() P_TR_REFS=() P_BODY_WHAT=() P_BODY_REFUSED=()
ORIGIN_BRANCHES_JSON=""

# ref_entry <n>: sets REF_ENTRY[<n>] to what fork PR #<n> (no leading zero), named in a title or a description,
# becomes on datastax/cassandra (the JSON of TRANSLATE_JQ's $map, without the mark of a PORT: see translate_pr). An
# open PR of the series: its origin PR (as evaluate matched it; for a PR this run did not evaluate, as evaluate would:
# by its branch, then by its title); the feature branch's PR: its origin PR; any other number is read on
# eolivelli/cassandra: a PR of the series closed there counts with its origin PR (by its branch) only when that one is
# merged.
ref_entry() {
  local n="$1" o j st head why="" closed=false
  [[ -z "${REF_ENTRY[$n]+set}" ]] || return 0
  if [[ ${#n} -gt 9 ]]; then
    why="#$n is not a pull request number"
  elif [[ -n "${P_JSON[$n]+set}" ]]; then
    if [[ -n "${EVALUATED[$n]:-}" ]]; then
      o="${P_ORIGIN[$n]}"
    else
      origin_pr_by_branch "${P_BRANCH[$n]}"
      o="$R"
      if [[ "$o" == "null" ]]; then
        origin_pr_by_title "$(jq -r .title <<<"${P_JSON[$n]}")"
        o="$R"
        if [[ "$o" != "null" && "$(jq -r '.state' <<<"$o")" != "open" && "$(jq -r '.head' <<<"$o")" != "${P_BRANCH[$n]}" ]]; then
          o="null"
        fi
      fi
    fi
  elif [[ "$(jq -r '.number // ""' <<<"$F_EOL_PR")" == "$n" ]]; then
    o="$F_ORIGIN"
  else
    if ! j=$(gh pr view "$n" --repo "$EOLIVELLI_REPO" --json number,state,headRefName,labels 2>"$TMP/gh.err"); then
      grep -q 'Could not resolve to a PullRequest' "$TMP/gh.err" ||
        die "cannot read $EOLIVELLI_REPO#$n: $(tr '\n' ' ' <"$TMP/gh.err")"
      why="#$n is not a pull request of $EOLIVELLI_REPO"
    elif ! jq -e --arg l "$SOURCE_LABEL" 'any(.labels[]; .name == $l)' <<<"$j" >/dev/null; then
      why="#$n is not a PR of the series (no label $SOURCE_LABEL)"
    elif [[ "$(jq -r .state <<<"$j")" == "OPEN" ]]; then
      o="null"
    else
      closed=true
      head=$(jq -r .headRefName <<<"$j")
      origin_pr_by_branch "$head"
      o="$R"
      st=$(jq -r '.state // "none"' <<<"$o")
      [[ "$st" == "merged" ]] || why="#$n is closed on $EOLIVELLI_REPO, and its origin PR is $st, not merged"
    fi
  fi
  if [[ -n "$why" ]]; then
    REF_ENTRY[$n]=$(jq -cn --arg w "$why" '{refuse: $w}')
    return 0
  fi
  st=$(jq -r '.state // "none"' <<<"$o")
  case "$st" in
    open|merged) REF_ENTRY[$n]=$(jq -c --argjson c "$closed" '{num: (.number | tostring), closed: $c}' <<<"$o") ;;
    none) REF_ENTRY[$n]='{"later":true}' ;;
    *) REF_ENTRY[$n]=$(jq -cn --arg w "the origin PR #$(jq -r .number <<<"$o") of #$n is closed without merge" '{refuse: $w}') ;;
  esac
}

# translate_text <text> <map>: sets TR_TEXT and TR_REFUSED (the JSON array of the refused lines) to the translation of
# the text (TRANSLATE_JQ), and TR_LEN to its length in characters. The text goes through a file: a description may be
# longer than an argument may be.
translate_text() {
  local out
  printf '%s' "$1" >"$TMP/tr.in"
  out=$(jq -cn --rawfile t "$TMP/tr.in" --argjson map "$2" --argjson branches "$ORIGIN_BRANCHES_JSON" \
    --arg later "$LATER_TEXT" --arg markprefix "$MARK_PREFIX" "$TEXT_JQ_DEFS$TRANSLATE_JQ") ||
    die "jq cannot translate a text (TRANSLATE_JQ)"
  TR_TEXT=$(jq -r '.text' <<<"$out")
  TR_REFUSED=$(jq -c '.refused' <<<"$out")
  TR_LEN=$(jq -r '.text | length' <<<"$out")
}

# ports_in <n>: true when a PR named in the texts of #<n> (translate_pr) is a PORT of this run.
ports_in() {
  local r
  for r in ${P_TR_REFS[$1]:-}; do
    if [[ -n "${P_JSON[$r]+set}" && "${P_CLASS[$r]:-}" == "ACT" ]] && has_token "$r" PORT; then return 0; fi
  done
  return 1
}

# translate_pr <n> <marks: yes or no>: sets P_TR_TITLE, P_TR_BODY, P_TR_REFS (the fork PRs the texts name) and
# P_TR_MARKS (the fork PRs whose mark they hold) of #<n>, and TR_WHY to "" or to what refuses them (then nothing may be
# written for #<n>). With marks=yes, a fork PR that this run ports gets the mark of its origin PR number instead of
# LATER_TEXT.
translate_pr() {
  local n="$1" title body r map="{}" marks="" refs="" e worst tlen blen
  title=$(jq -r '.title' <<<"${P_JSON[$n]}")
  body=$(jq -r '.body // ""' <<<"${P_JSON[$n]}")
  if [[ -z "$ORIGIN_BRANCHES_JSON" ]]; then
    ORIGIN_BRANCHES_JSON=$(printf '%s\n' "${!ORIGIN_SHA_OF[@]}" | jq -Rcs 'split("\n") | map(select(. != ""))')
  fi
  printf '%s\n%s' "$title" "$body" >"$TMP/tr.in"
  for r in $(jq -rn --rawfile t "$TMP/tr.in" "$TEXT_JQ_DEFS"'$t | unphrase | numbers | .[]'); do
    ref_entry "$r"
    refs="$refs $r"
    e="${REF_ENTRY[$r]}"
    if [[ "$2" == "yes" && "$e" == '{"later":true}' && -n "${P_JSON[$r]+set}" && "${P_CLASS[$r]:-}" == "ACT" ]] &&
       has_token "$r" PORT; then
      e=$(jq -cn --arg m "$MARK_PREFIX$r@@" '{mark: $m}')
      marks="$marks $r"
    fi
    map=$(jq -c --arg k "$r" --argjson v "$e" '. + {($k): $v}' <<<"$map")
  done
  # The lengths are measured with every PR not on origin yet written as a number of nine digits (with "the", "PR"
  # kept): the longest a mark filled in by the plan can make the text; LATER_TEXT is no longer than that.
  worst=$(jq -c 'map_values(if .later or .mark then {num: "999999999"} else . end)' <<<"$map")
  TR_WHY=""
  translate_text "$title" "$worst"
  tlen="$TR_LEN"
  translate_text "$body" "$worst"
  blen="$TR_LEN"
  translate_text "$title" "$map"
  P_TR_TITLE[$n]="$TR_TEXT"
  if [[ "$TR_REFUSED" != "[]" ]]; then
    TR_WHY=$(jq -r '.[0] | "its title: \(.why) (\"\(.text)\")"' <<<"$TR_REFUSED")
  elif [[ "$tlen" -gt "$TITLE_MAX" ]]; then
    TR_WHY="its title, translated, may have up to $tlen characters, more than GitHub keeps ($TITLE_MAX)"
  fi
  translate_text "$body" "$map"
  P_TR_BODY[$n]="$TR_TEXT"
  if [[ -z "$TR_WHY" && "$TR_REFUSED" != "[]" ]]; then
    TR_WHY=$(jq -r '.[0] | "line \(.line) of its description: \(.why) (\"\(.text | if length > 160 then .[0:160] + "..." else . end)\")"' <<<"$TR_REFUSED")
  elif [[ -z "$TR_WHY" && "$blen" -gt "$BODY_MAX" ]]; then
    TR_WHY="its description, translated, may have up to $blen characters, more than GitHub keeps ($BODY_MAX)"
  fi
  if [[ -z "$TR_WHY" ]] && public_problem "${P_TR_TITLE[$n]}"$'\n'"${P_TR_BODY[$n]}"; then
    TR_WHY="its title or body $PUB_WHY, in the line \"$PUB_LINE\""
  fi
  P_TR_MARKS[$n]="${marks# }"
  P_TR_REFS[$n]="${refs# }"
}

# origin_open <n>: the origin PR of #<n> is open.
origin_open() { [[ "$(jq -r '.state // "none"' <<<"${P_ORIGIN[$1]:-null}")" == "open" ]]; }
# text_candidate <n>: the texts of #<n> go to datastax/cassandra: a PORT, or an open origin PR, of a PR that is an
# action or DONE.
text_candidate() {
  [[ -n "${EVALUATED[$1]:-}" ]] && [[ "${P_CLASS[$1]}" == "ACT" || "${P_CLASS[$1]}" == "DONE" ]] &&
    { origin_open "$1" || has_token "$1" PORT; }
}

# texts_differ <n>: true when the translated title or description of #<n> differs from its open origin PR's (in the
# comparison form; a mark always differs: the origin PR it stands for does not exist yet); sets TEXTS_WHAT to "the
# title", "the description" or "the title and the description".
texts_differ() {
  local n="$1" o="${P_ORIGIN[$1]}"
  TEXTS_WHAT=""
  if [[ "${P_TR_TITLE[$n]}" == *"$MARK_PREFIX"* ]] ||
     ! jq -ne --arg a "${P_TR_TITLE[$n]}" --arg b "$(jq -r .title <<<"$o")" "$NORM_JQ"'($a | norm_title) == ($b | norm_title)' >/dev/null; then
    TEXTS_WHAT="the title"
  fi
  printf '%s' "${P_TR_BODY[$n]}" >"$TMP/tr.a"
  jq -r '.body // ""' <<<"$o" >"$TMP/tr.b"
  if [[ "${P_TR_BODY[$n]}" == *"$MARK_PREFIX"* ]] ||
     ! jq -ne --rawfile a "$TMP/tr.a" --rawfile b "$TMP/tr.b" "$NORM_JQ"'($a | norm_body) == ($b | norm_body)' >/dev/null; then
    TEXTS_WHAT="${TEXTS_WHAT:+$TEXTS_WHAT and }the description"
  fi
  [[ -n "$TEXTS_WHAT" ]]
}

# body_guard: every PR whose title and description go to datastax/cassandra (text_candidate) is a STOP when the
# translation refuses them.
body_guard() {
  local n
  for n in "${TOPO[@]}"; do
    text_candidate "$n" || continue
    translate_pr "$n" no
    if [[ -n "$TR_WHY" ]]; then
      P_BODY_REFUSED[$n]="$TR_WHY"
      demote "$n" STOP "$TR_WHY: nothing is written for #$n on $ORIGIN_REPO until the owner rewords the PR on $EOLIVELLI_REPO; tell the user."
    fi
  done
}

# body_foreign: an open origin PR by someone else (or with its head elsewhere) whose texts differ from the
# translation is a STOP: this skill never writes them.
body_foreign() {
  local n o
  for n in "${TOPO[@]}"; do
    text_candidate "$n" && origin_open "$n" || continue
    o="${P_ORIGIN[$n]}"
    [[ "$(jq -r '.author // ""' <<<"$o")" != "$GH_LOGIN" || "$(jq -r '.head_repo // ""' <<<"$o")" != "$ORIGIN_REPO" ]] ||
      continue
    texts_differ "$n" || continue
    demote "$n" STOP "origin PR #$(jq -r .number <<<"$o") is by $(jq -r '.author // "unknown"' <<<"$o") with its head on $(jq -r '.head_repo // "a deleted repository"' <<<"$o"), and its title or description no longer matches #$n's, translated: this skill changes only its own PRs; tell the user."
  done
}

# preview_merged: the origin PR of the preview shows merged (preview_rules then stops every action).
preview_merged() {
  local pv="${BY_HEAD[$PREVIEW_BRANCH]:-}"
  [[ -n "$pv" && -n "${EVALUATED[$pv]:-}" && $(jq -r '.state // "none"' <<<"${P_ORIGIN[$pv]}") == "merged" ]]
}

# body_tokens: an open origin PR whose title or description differs from those of its eolivelli PR translated gets the
# action BODY (a rewrite of both from the eolivelli PR). Run last, when every STOP and SKIP is settled and so the PORTs
# of the plan are known: their numbers are marks in the texts, filled in by the plan script (a PORT whose own text
# holds a mark gets a last step that fills it in). It stops no PR: the guard and the owner check ran before.
body_tokens() {
  local n o t
  preview_merged && return 0
  local l
  for n in "${TOPO[@]}"; do
    text_candidate "$n" || continue
    # The translation of body_guard stands, unless a PR it names is ported by this run (then with its mark). Its
    # TR_WHY is not read again: the guard passed the same text, its lengths measured with the longest number a mark
    # can become (translate_pr).
    if ports_in "$n"; then translate_pr "$n" yes; fi
    has_token "$n" PORT && continue
    o="${P_ORIGIN[$n]}"
    # Never another user's PR (body_foreign stopped it when its text differs without marks; with a mark it waits).
    [[ "$(jq -r '.author // ""' <<<"$o")" == "$GH_LOGIN" && "$(jq -r '.head_repo // ""' <<<"$o")" == "$ORIGIN_REPO" ]] ||
      continue
    # Above a STOP, OWNER or SKIP PR nothing is done (as skip_above does for the actions): the PR stays DONE.
    l=$(lower_of "$n")
    if [[ -n "$l" ]] && [[ "${P_CLASS[$l]:-}" == "STOP" || "${P_CLASS[$l]:-}" == "OWNER" || "${P_CLASS[$l]:-}" == "SKIP" ]]; then
      continue
    fi
    texts_differ "$n" || continue
    P_BODY_WHAT[$n]="$TEXTS_WHAT"
    t="${P_TEXT[$n]% BLOCKED now: *}"
    if [[ "${P_CLASS[$n]}" == "DONE" ]]; then t="origin PR #$(jq -r .number <<<"$o") is open, same head and base, both labels there."; fi
    if [[ "$TEXTS_WHAT" == *" and "* ]]; then
      t="$t BODY: $TEXTS_WHAT of origin PR #$(jq -r .number <<<"$o") differ from those of #$n translated for $ORIGIN_REPO"
    else
      t="$t BODY: $TEXTS_WHAT of origin PR #$(jq -r .number <<<"$o") differs from that of #$n translated for $ORIGIN_REPO"
    fi
    t+=" (--body-diff shows how): rewrite the title and the description from #$n."
    if [[ "$ORIGIN_API" == "curl" ]]; then t="$t BLOCKED now: gh cannot write to $ORIGIN_REPO (see the WARNING at the end)."; fi
    P_CLASS[$n]=ACT
    P_TOKENS[$n]="${P_TOKENS[$n]:+${P_TOKENS[$n]} }BODY"
    P_TEXT[$n]="$t"
    P_EVAL[$n]=$(jq -c --arg nx "$(next_of "$n")" --arg t "$t" '.next = $nx | .next_text = $t' <<<"${P_EVAL[$n]}")
  done
}

# body_diff: --body-diff, read-only. For every PR with the action BODY, its origin title and description against those
# the plan would write (both in the comparison form: no carriage returns, no blanks at the ends of lines), as a unified
# diff; the number of a PR the same plan opens is shown as "#<origin PR of #<n>, opened by the plan>". For every PORT,
# the title and the description it would write. Then the PRs whose text is refused, and a summary line. Sets BD_STATS
# (one short entry per BODY and PORT, for the summary on stdout: "#<n> -> #<m> title, +<a>/-<b>" or "#<n> new PR,
# <k> line(s)"), BD_DIFF (of each BODY's PR: the title now and new when it changes, and the lines the description loses
# and gains) and BD_SUMMARY (the summary line).
BD_STATS=()
declare -A BD_DIFF=()
BD_SUMMARY=""
body_diff() {
  local n m k t b ot dir rc what add del st x where=above
  local -a rewrite=() refused=() ports=() refused_lines=()
  BD_STATS=()
  BD_DIFF=()
  dir="$TMP/body-diff"
  mkdir -p "$dir"
  for n in "${TOPO[@]}"; do
    [[ -n "${EVALUATED[$n]:-}" ]] || continue
    if [[ -n "${P_BODY_REFUSED[$n]:-}" ]]; then
      refused+=("#$n")
      refused_lines+=("BODY_REFUSED #$n: ${P_BODY_REFUSED[$n]}")
      continue
    fi
    has_token "$n" PORT || has_token "$n" BODY || continue
    t="${P_TR_TITLE[$n]}"
    b="${P_TR_BODY[$n]}"
    for k in ${P_TR_MARKS[$n]}; do
      t="${t//"$MARK_PREFIX$k@@"/<origin PR of #$k, opened by the plan>}"
      b="${b//"$MARK_PREFIX$k@@"/<origin PR of #$k, opened by the plan>}"
    done
    if has_token "$n" PORT; then
      ports+=("#$n")
      echo "BODY_PORT #$n (a new origin PR)"
      echo "  TITLE new: $t"
      printf '%s\n' "$b"
      echo "BODY_PORT_END #$n"
      BD_STATS+=("#$n new PR, $(printf '%s\n' "$b" | wc -l | tr -d ' ') line(s)")
      continue
    fi
    m=$(jq -r .number <<<"${P_ORIGIN[$n]}")
    rewrite+=("#$m")
    what="${P_BODY_WHAT[$n]}"
    echo "BODY_DIFF #$n -> $ORIGIN_REPO#$m ($what)"
    ot=$(jq -r .title <<<"${P_ORIGIN[$n]}")
    st="#$n -> #$m"
    if [[ "$what" == *title* ]]; then
      echo "  TITLE now: $ot"
      echo "  TITLE new: $t"
      st+=" title"
      BD_DIFF[$n]="TITLE now: $ot"$'\n'"TITLE new: $t"
    fi
    if [[ "$what" == *description* ]]; then
      jq -r '.body // ""' <<<"${P_ORIGIN[$n]}" >"$dir/in"
      jq -rn --rawfile t "$dir/in" "$NORM_JQ"'$t | norm_body' >"$dir/origin-$m.md"
      printf '%s' "$b" >"$dir/in"
      jq -rn --rawfile t "$dir/in" "$NORM_JQ"'$t | norm_body' >"$dir/translated-$m.md"
      rc=0
      git -C "$dir" -c diff.noprefix=false diff --no-index --no-ext-diff --no-textconv --no-color -- \
        "origin-$m.md" "translated-$m.md" >"$dir/diff" || rc=$?
      [[ $rc -le 1 ]] || die "git diff --no-index failed on the description of $ORIGIN_REPO#$m"
      cat "$dir/diff"
      # The lines added and removed, after the header (the lines before the first hunk).
      read -r add del < <(awk '/^@@/ { h = 1; next } h && /^\+/ { a++ } h && /^-/ { d++ } END { print a + 0, d + 0 }' \
        "$dir/diff")
      if [[ "$st" == *" title" ]]; then st+=","; fi
      x=$(awk '/^@@/ { h = 1; next } h && /^[-+]/' "$dir/diff")
      if [[ -n "$x" ]]; then BD_DIFF[$n]="${BD_DIFF[$n]:+${BD_DIFF[$n]}$'\n'}$x"; fi
      st+=" +$add/-$del"
    fi
    BD_STATS+=("$st")
    echo "BODY_DIFF_END #$n"
  done
  [[ ${#refused_lines[@]} -eq 0 ]] || printf '%s\n' "${refused_lines[@]}"
  BD_SUMMARY="BODY_DIFF_SUMMARY: ${#rewrite[@]} origin PR(s) to rewrite (${rewrite[*]:-none}); ${#refused[@]} refused"
  BD_SUMMARY+=" (${refused[*]:-none}); ${#ports[@]} PR(s) to port, their texts @where@ (${ports[*]:-none})."
  # The file has the texts above the line; the summary on stdout (without --verbose) points to the file.
  echo "${BD_SUMMARY/@where@/above}"
  [[ -n "$VERBOSE" ]] || where="in texts.txt"
  BD_SUMMARY="${BD_SUMMARY/@where@/$where}"
}

# post_rules: the rules that need every evaluated PR, in this order. The texts' rules come after the others, each
# followed by skip_above; body_tokens last, once every STOP and SKIP is settled.
post_rules() {
  preview_rules
  feat_rules
  skip_above
  body_guard
  skip_above
  body_foreign
  skip_above
  body_tokens
  main_ff_rule
  old_layout_rules
}

rate_note() {
  if [[ "$ORIGIN_API" == "curl" ]]; then
    log "NOTE: $ORIGIN_REPO was read with unauthenticated REST ($(cat "$RATE_FILE" 2>/dev/null || echo "?") requests left this hour)."
    log "WARNING: ORIGIN_API=curl: gh cannot write to $ORIGIN_REPO either, so no action that writes there can be done now;"
    log "WARNING: the user must authorize the gh token for the $ORIGIN_OWNER organization (SSO) first: ${SSO_URL:-see gh auth status}"
  fi
}

# ── the output: the full table (status.txt; stdout with --verbose) and the short summary (stdout) ───────────────────

# row_anchor <class> <text>: the section of REFERENCE.md that explains a row of that class (STOP, OWNER, SKIP, WAIT, or
# FEATURE for the feature branch's row) with that text. Only the presentation: the rules do not depend on it.
row_anchor() {
  case "$1" in
    OWNER) echo owner; return 0 ;;
    SKIP) echo skip; return 0 ;;
    WAIT) echo wait; return 0 ;;
    FEATURE) echo stop-feature; return 0 ;;
  esac
  case "$2" in
    # The refusals of a title, a description or a commit message first: their texts quote a line of the PR. Then the
    # texts that name the preview or the integration branch among others (a branch the skill does not sync).
    "its title"*|"line "[0-9]*|"its description"*|"a commit message of"*) echo stop-text ;;
    *"neither a "*|*"unexpected base"*|*"does not exist on $EOLIVELLI_REPO"*|*"without a PR"*) echo stop-branch-names ;;
    *"is not the PR's commits"*|*"but no PR on $ORIGIN_REPO"*) echo stop-branch-names ;;
    *"is merged into $OLD_MAIN_BRANCH"*) echo stop-stack ;;
    *"$OLD_MAIN_BRANCH"*|*"$NEVER_BRANCH"*) echo stop-old-layout ;;
    *"project's own branches"*) echo stop-private ;;
    *"gh cannot write"*) echo saml ;;
    *" is by "*|*"not on $ORIGIN_REPO"*|*"someone else"*) echo stop-foreign ;;
    *"not $FEAT_BRANCH"*|*", not $TARGET_BRANCH: "*|*", not $TARGET_BRANCH, "*) echo stop-foreign-squash ;;
    *"author check"*|*"merge commit(s) among its own commits"*|*"commits of a PR"*|*"has no commits"*)
      echo stop-authors ;;
    *"has not caught up"*|*"moved while reading"*) echo stop-catching-up ;;
    *"label $ORIGIN_LABEL does not exist"*) echo stop-label ;;
    *"$PREVIEW_BRANCH"*|*"preview PR"*|*"the preview"*) echo stop-preview ;;
    *"$INTEG_BRANCH"*|*"integration"*) echo stop-integration ;;
    *"(MAIN_FF)"*|*"origin $MAIN_BRANCH lacks"*) echo main-layout ;;
    *"closed without merge"*|*"is merged"*|*"merged origin PR"*|*"cycle of bases"*|*"is not the branch of an open"*)
      echo stop-stack ;;
    *"are not the PR's commits"*) echo stop-stack ;;
    *) echo stop ;;
  esac
}

# print_table: the full status table of every PR (status.txt; stdout with --verbose).
print_table() {
  echo ""
  echo "dse6-split PRs of $EOLIVELLI_REPO and their peers on $ORIGIN_REPO (origin read via: $ORIGIN_API; base before upper)"
  echo "================================================================================================================"
  jq -r '.[] | select(.kind == "feature") |
    (if $retired != "" then "FEATURE \(.branch)  retired on \($retired) (merged into main on \($o)): the series targets main"
     else "FEATURE \(.branch)  the target of the series: its PRs are merged into it on \($o); merged into main at the end" end),
    "    branch  eolivelli \(.eolivelli_sha // "none" | .[0:10]), origin \(.origin_sha // "none" | .[0:10]), origin main \(.origin_main_sha[0:10]), \(if .ahead_of_main == null then "unknown against main" elif .ahead_of_main then "ahead of main" else "level with main" end)",
    "    PR      eolivelli \(if .eolivelli_pr == null then "none" else "#\(.eolivelli_pr.number) base \(.eolivelli_pr.baseRefName)\(if .eolivelli_pr.isDraft then " draft" else "" end)" end); origin \(if .origin_pr == null then "none" else "#\(.origin_pr.number) \(.origin_pr.state), base \(.origin_pr.base), \(.origin_pr.url)" end)",
    "    NEXT    \(.next): \(.next_text)",
    ""' --arg o "$ORIGIN_REPO" --arg retired "${FEAT_RETIRED:+$RETIRED_DATE}" <<<"$RESULTS"
  if [[ ${#TOPO[@]} -eq 0 ]]; then
    echo "No open PR of $EOLIVELLI_REPO carries the label $SOURCE_LABEL."
  fi
  jq -r '.[] |
    "#\(.number)  \(.title)",
    "    branch  \(.branch) (\(.head_sha[0:10]))  base \(.base)\(if .draft then "  draft" else "" end)",
    "    author  \(if .author_ok then "OK" else (.author_problem // "BAD AUTHORS: no commits") end) (\(.commits | length) commit(s))",
    "    origin  \(if .origin_pr == null then "none" else
         "#\(.origin_pr.number) \(.origin_pr.state), base \(.origin_pr.base), head \(.origin_pr.head_sha[0:10]), matched by \(.origin_pr.matched_by), \(.origin_pr.url)" end)",
    "    olabel  \(if .origin_pr == null then "-" elif .origin_pr.labelled then "yes" else "no" end)",
    "    label   \(if .labelled then "yes" else "no" end)",
    "    NEXT    \(.next): \(.next_text)",
    (if .owner_command then "    owner   (for the owner only, never run by this skill) \(.owner_command)" else empty end),
    (if .owner_steps then "    owner   (steps for the owner only, never done by this skill) \(.owner_steps)" else empty end),
    ""' <<<"$PR_RESULTS"
  echo "================================================================================================================"
  jq -r '"Total \(length); ported (origin PR open or merged) \([.[] | select(.origin_pr.state == "open" or .origin_pr.state == "merged")] | length); author problems \([.[] | select(.author_ok | not)] | length)",
    (group_by(.next) | .[] | "NEXT \(.[0].next): \([.[] | "#\(.number)"] | join(" "))")' <<<"$PR_RESULTS"
  echo "FEATURE $FEAT_BRANCH: $(jq -r '.[0].next' <<<"$RESULTS")"
  [[ "$ORIGIN_LABEL_EXISTS" == "yes" ]] || echo "ORIGIN_LABEL_MISSING: the label $ORIGIN_LABEL does not exist on $ORIGIN_REPO; the owner creates it: $ORIGIN_LABEL_CMD"
  old_layout_note
}

# print_texts: the short lines of the texts a plan writes on datastax/cassandra (BD_STATS of body_diff): one per PR
# when they are few, else one line for all; then, when they hold at most TEXTS_SHOWN lines in all, the changed lines of
# every description rewrite (BD_DIFF) and every new title, so that the owner sees what the consent covers.
TEXTS_SHOWN=40
print_texts() {
  local st n total=0
  [[ ${#BD_STATS[@]} -gt 0 ]] || return 0
  echo "TEXTS ${#BD_STATS[@]} (description rewrites and new PR texts; every diff and text in $RUN_DIR/texts.txt):"
  if [[ ${#BD_STATS[@]} -le 5 ]]; then
    printf '  %s\n' "${BD_STATS[@]}"
  else
    echo "  $(printf '%s; ' "${BD_STATS[@]}" | sed 's/; $//')"
  fi
  for st in "${BD_STATS[@]}"; do
    n="${st%% *}"
    n="${n#\#}"
    [[ -z "${BD_DIFF[$n]:-}" ]] || total=$((total + $(wc -l <<<"${BD_DIFF[$n]}")))
  done
  if [[ $total -gt 0 && $total -le $TEXTS_SHOWN ]]; then
    echo "TEXTS_CHANGES ($total line(s); the new PR texts in texts.txt):"
    for st in "${BD_STATS[@]}"; do
      n="${st%% *}"
      n="${n#\#}"
      if [[ -n "${BD_DIFF[$n]:-}" ]]; then
        echo "  #$n:"
        sed 's/^/    /' <<<"${BD_DIFF[$n]}"
      fi
    done
  elif [[ $total -gt 0 ]]; then
    echo "TEXTS_CHANGES: $total changed line(s), more than $TEXTS_SHOWN: the owner reads them in $RUN_DIR/texts.txt"
  fi
}

# skip_key <n>: the group of a SKIP PR in the summary: the PR it waits for (down its chain of SKIP PRs that wait for
# their lower PR), or, when the PR (or one of that chain) waits for something else, that PR's text.
skip_key() {
  local n="$1" l hops=0
  if [[ "${P_TEXT[$n]}" != "its lower PR "* ]]; then
    echo "SKIP (${P_TEXT[$n]%.}; see REFERENCE.md#skip)"
    return 0
  fi
  l=$(lower_of "$n")
  while [[ -n "$l" && "${P_CLASS[$l]:-}" == "SKIP" && "${P_TEXT[$l]}" == "its lower PR "* ]] &&
    [[ $hops -lt ${#TOPO[@]} ]]; do
    l=$(lower_of "$l")
    hops=$((hops + 1))
  done
  if [[ -n "$l" && "${P_CLASS[$l]:-}" == "SKIP" ]]; then
    l="$l, which waits: ${P_TEXT[$l]#it waits: }"
    echo "SKIP (above #${l%.}; see REFERENCE.md#skip)"
  else
    echo "SKIP (above #$l, ${P_CLASS[$l]:-?}; see REFERENCE.md#skip)"
  fi
}

# print_summary: the short summary of a status or a plan on stdout, bounded in lines whatever the number of PRs but for
# the rows that need attention: the run directory, the feature branch's row, the counts; then what needs attention,
# every line of it to be reported (SAML, the old layout, the missing label, every STOP and OWNER row with its text and
# the section of REFERENCE.md that explains it, the SKIP PRs grouped by the PR they wait for); then the PRs with
# actions grouped by NEXT, DONE as a count, and the texts the plan writes.
print_summary() {
  local n k nx fnext fa
  local -A grp=()
  local -a keys=() skeys=() attn=()
  local done_n=0
  echo "RUN_DIR=$RUN_DIR (status.txt: every row; texts.txt: every text written on $ORIGIN_REPO)"
  fnext=$(jq -r '.next' <<<"$(feat_json)")
  case "$F_CLASS" in
    DONE) echo "FEATURE $FEAT_BRANCH: DONE" ;;
    RETIRED) echo "FEATURE $FEAT_BRANCH: RETIRED (merged into $MAIN_BRANCH on $RETIRED_DATE; the series targets $MAIN_BRANCH)" ;;
    STOP|OWNER)
      fa=$(row_anchor STOP "$F_TEXT")
      [[ "$fa" == stop-old-layout || "$fa" == stop-label ]] || fa=stop-feature
      echo "FEATURE $FEAT_BRANCH: $fnext: $F_TEXT (see REFERENCE.md#$fa)" ;;
    *)
      if [[ -n "$FEAT_RETIRED" ]]; then
        echo "FEATURE $FEAT_BRANCH: RETIRED (merged into $MAIN_BRANCH on $RETIRED_DATE; the series targets $MAIN_BRANCH); $fnext"
      else
        echo "FEATURE $FEAT_BRANCH: $fnext"
      fi ;;
  esac
  jq -r '"PRS \(length) (ported \([.[] | select(.origin_pr.state == "open" or .origin_pr.state == "merged")] | length),"
    + " author problems \([.[] | select(.author_ok | not)] | length))"' <<<"$PR_RESULTS"
  if [[ "$ORIGIN_API" == "curl" ]]; then
    echo "READ_ONLY: gh cannot write to $ORIGIN_REPO (SAML): no action that writes there can be done until the owner" \
      "authorizes the gh token for the $ORIGIN_OWNER organization: ${SSO_URL:-see gh auth status}" \
      "(see REFERENCE.md#saml)"
  fi
  old_layout_note
  if [[ "$ORIGIN_LABEL_EXISTS" != "yes" ]]; then
    echo "ORIGIN_LABEL_MISSING: the label $ORIGIN_LABEL does not exist on $ORIGIN_REPO; the owner creates it:" \
      "$ORIGIN_LABEL_CMD (see REFERENCE.md#stop-label)"
  fi
  for n in "${TOPO[@]}"; do
    [[ -n "${EVALUATED[$n]:-}" ]] || continue
    nx=$(next_of "$n")
    case "${P_CLASS[$n]}" in
      DONE) done_n=$((done_n + 1)); continue ;;
      ACT) k="$nx"; [[ -n "${grp[$k]+set}" ]] || keys+=("$k") ;;
      SKIP) k=$(skip_key "$n"); [[ -n "${grp[$k]+set}" ]] || skeys+=("$k") ;;
      *)
        attn+=("${P_CLASS[$n]} #$n: ${P_TEXT[$n]} (see REFERENCE.md#$(row_anchor "${P_CLASS[$n]}" "${P_TEXT[$n]}"))")
        [[ -z "${P_OWNER_CMD[$n]}" ]] || attn+=("  owner command (the owner's, never run): ${P_OWNER_CMD[$n]}")
        [[ -z "${P_OWNER_STEPS[$n]}" ]] || attn+=("  owner steps (the owner's, never done): ${P_OWNER_STEPS[$n]}")
        continue ;;
    esac
    grp[$k]="${grp[$k]:-} #$n"
  done
  [[ ${#attn[@]} -eq 0 ]] || printf '%s\n' "${attn[@]}"
  for k in ${skeys[@]+"${skeys[@]}"}; do
    set -- ${grp[$k]}
    echo "SKIP $# ${k#SKIP }: $*"
  done
  for k in ${keys[@]+"${keys[@]}"}; do
    set -- ${grp[$k]}
    echo "$k $#: $*"
  done
  [[ $done_n -eq 0 ]] || echo "DONE $done_n"
  print_texts
}

# ── the plan script ──────────────────────────────────────────────────────────────────────────────────────────────────

PLAN_LINES=()
PLAN_STEPS=()
emit() { PLAN_LINES+=("$*"); }
qv() { printf '%q' "$1"; }
# qs <text>: the text as one single-quoted shell word.
qs() { printf "'%s'" "${1//\'/\'\\\'\'}"; }
STEP_NO=0
new_step() {
  STEP_NO=$((STEP_NO + 1))
  PLAN_STEPS+=("  $STEP_NO. $1")
  emit ""
  emit "STEP=$(qs "$STEP_NO. $1")"
  emit 'echo "STEP $STEP"'
}
end_step() { emit 'step_ok'; }
# src_of <n>: the commit to push for #n: its eolivelli head, or the rebased one ($NEW_<n>) inside a RETARGET.
src_of() {
  if [[ -n "${P_GROUP[$1]:-}" ]]; then echo "\"\$NEW_$1\""; else echo "${P_SHA[$1]}"; fi
}
ostate_of() { jq -r '.state | ascii_upcase' <<<"${P_ORIGIN[$1]}"; }
ofield() { jq -r "$2" <<<"${P_ORIGIN[$1]}"; }

# emit_lower_check <n>: for a stacked PR, origin must hold its lower branch at the lower's head (synced before it).
emit_lower_check() {
  local l
  l=$(lower_of "$1")
  if [[ "${P_DBASE[$1]}" == "$FEAT_BRANCH" ]]; then
    emit "ref_at origin $FEAT_BRANCH"
    emit "[[ \"\$REF\" == $TARGET_SHA ]] || fail \"origin $FEAT_BRANCH is at \$REF, not at ${TARGET_SHA:0:10}: its step did not run\""
  elif [[ "${P_DBASE[$1]}" != "$MAIN_BRANCH" && -n "$l" ]]; then
    emit "ref_at origin ${P_DBASE[$1]}"
    emit "[[ \"\$REF\" == $(src_of "$l") ]] || fail \"origin ${P_DBASE[$1]} is at \$REF, not at the head of #$l: its step did not run\""
  fi
}

# ported_label_step: the first time a plan labels an eolivelli PR, a step that creates the label when it is missing
# (it uses the label_create of gen_plan).
ported_label_step() {
  [[ -z "$label_create" ]] || return 0
  label_create=no
  if ! gh api "repos/$EOLIVELLI_REPO/labels/$PORTED_LABEL" >/dev/null 2>"$TMP/gh.err"; then
    grep -q 'HTTP 404' "$TMP/gh.err" || die "cannot read the labels of $EOLIVELLI_REPO: $(tr '\n' ' ' <"$TMP/gh.err")"
    label_create=yes
    new_step "create the label $PORTED_LABEL on $EOLIVELLI_REPO"
    emit "gh label create $PORTED_LABEL --repo $EOLIVELLI_REPO --color 0075ca --description \"This PR has been ported to datastax/cassandra\""
    end_step
  fi
}

# emit_plan_header: the start of every plan script (its variables, its helpers, the expiry and run-once checks)
# for plan $plan_id made at $created (locals of the caller), written to $PLAN_FILE.
emit_plan_header() {
  emit '#!/usr/bin/env bash'
  emit "# Plan $plan_id of the dse6-pr-sync skill, written by pr-sync-status.sh on $(date '+%Y-%m-%d %H:%M')."
  emit '# Run it only once, only after the user answered yes to the CONSENT line printed with it, with the RUN'
  emit '# line printed with it: bash <this file> <plan id> [--verbose]. The plan id is the start of the hash of this'
  emit '# file: the script refuses to run when the file was changed. It stops at the first failure. Without'
  emit '# --verbose, stdout gets only the lines the user is told (the failure, the merge, the end with the new PRs);'
  emit '# the rest goes to $LOG.'
  emit 'set -eEuo pipefail'
  emit '# fd 3: the lines for the user (say), stdout from the start; without --verbose stdout goes to the log later.'
  emit 'exec 3>&1'
  emit 'export GIT_TERMINAL_PROMPT=0'
  emit "PLAN_ID=$(qv "$plan_id")"
  emit "REPO=$(qv "$REPO_DIR")"
  emit "WT=$(qv "$WORK_DIR/rebase-$plan_id")"
  emit "MARK=$(qv "$PLAN_FILE.started")"
  emit "REASON=$(qv "$PLAN_FILE.reason")"
  emit 'LOGGING=no'
  emit "CREATED=$created"
  emit "LOG=$(qv "$RUN_DIR/plan-run.log")"
  emit 'PLAN_ARG="${1:-}"'
  emit 'VERBOSE=""'
  emit 'if [[ "${2:-}" == "--verbose" ]]; then VERBOSE=yes; fi'
  emit 'STEPS_OK=0'
  emit '# The PRs this plan opened, "<fork PR or branch>=<repository>#<number>" each: the end line names them.'
  emit 'NEW_PRS=""'
  emit 'BODY_FILE=""'
  emit "TEXTS=$(qv "$WORK_DIR/body-$plan_id-")"
  emit '# remove_texts: the files of the titles and descriptions this plan writes (made with it), once it ends.'
  emit 'remove_texts() { rm -f "$TEXTS"*; }'
  emit '# The rebases of a RETARGET: committed as the owner (each commit keeps its author), no hooks, no signing, no'
  emit '# update of local branches.'
  emit "GITX=(-c core.hooksPath=/dev/null -c commit.gpgSign=false -c rebase.updateRefs=false -c rebase.autoSquash=false -c $(qv "user.name=$OWN_NAME") -c $(qv "user.email=$OWN_EMAIL"))"
  emit '# The same identity whatever the environment says (GIT_COMMITTER_* would override user.*), and no author'
  emit '# override: a rebase keeps each commit'"'"'s author.'
  emit "export GIT_COMMITTER_NAME=$(qv "$OWN_NAME") GIT_COMMITTER_EMAIL=$(qv "$OWN_EMAIL")"
  emit 'unset GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_AUTHOR_DATE GIT_COMMITTER_DATE'
  emit "AUTHOR_EMAIL_RE=$(qs "$AUTHOR_EMAIL_RE")"
  emit 'STEP="0. preflight"'
  emit 'cleanup() {'
  emit '  if [[ -d "$WT" ]]; then'
  emit '    git -C "$WT" rebase --abort >/dev/null 2>&1 || true'
  emit '    git -C "$REPO" worktree remove --force "$WT" >/dev/null 2>&1 || true'
  emit '  fi'
  emit '  git -C "$REPO" worktree prune >/dev/null 2>&1 || true'
  emit '  if [[ -n "$BODY_FILE" ]]; then rm -f "$BODY_FILE"; fi'
  emit '}'
  emit '# say <line>: a line for the user, on stdout (and in the log without --verbose).'
  emit 'say() {'
  emit '  if [[ -z "$VERBOSE" && "$LOGGING" == yes ]]; then echo "$*"; fi'
  emit '  echo "$*" >&3'
  emit '}'
  emit '# fail_anchor <reason>: the section of REFERENCE.md that explains a STEP_FAIL reason.'
  emit 'fail_anchor() {'
  emit '  case "$1" in'
  emit '    LEASE:*) echo "(see REFERENCE.md#step-fail-lease)" ;;'
  emit '    REBASE_*) echo "(see REFERENCE.md#step-fail-rebase)" ;;'
  emit '    PRIVATE:*|PUBLIC:*|RETIRED:*) echo "(see REFERENCE.md#step-fail-private)" ;;'
  emit '    NOT_MERGEABLE:*|MERGE_*) echo "(see REFERENCE.md#step-fail-merge)" ;;'
  emit '    *) echo "(see REFERENCE.md#step-fail-command)" ;;'
  emit '  esac'
  emit '}'
  emit 'step_ok() {'
  emit '  echo "STEP_OK $STEP"'
  emit '  STEPS_OK=$((STEPS_OK + 1))'
  emit '}'
  emit 'plan_done() {'
  emit '  if [[ -n "$VERBOSE" ]]; then'
  emit '    echo "PLAN_DONE $PLAN_ID"'
  emit '  else'
  emit '    say "PLAN_DONE $PLAN_ID: steps 0 to $((STEPS_OK - 1)) OK${NEW_PRS:+; new PR(s):$NEW_PRS}; log: $LOG"'
  emit '  fi'
  emit '}'
  emit '# stopped <reason>: reports the failed step once and stops. In a $(...) subshell it only leaves its reason in'
  emit '# $REASON and exits: the main shell (its ERR trap) reports that reason instead of "the command above failed".'
  emit '# A subshell that leaves a reason always fails the step, so a reason is never left over for a later failure.'
  emit 'stopped() {'
  emit '  local why="$*"'
  emit '  if [[ $BASHPID != "$$" ]]; then'
  emit '    printf "%s" "$why" >"$REASON"'
  emit '    exit 1'
  emit '  fi'
  emit '  if [[ -s "$REASON" ]]; then why=$(<"$REASON"); fi'
  emit '  rm -f "$REASON"'
  emit '  # The section of REFERENCE.md only without --verbose (the line stays as it was with it).'
  emit '  if [[ -z "$VERBOSE" ]]; then why+=" $(fail_anchor "$why")"; fi'
  emit '  say "STEP_FAIL $STEP: $why"'
  emit '  if [[ -n "$VERBOSE" ]]; then'
  emit '    echo "PLAN_STOPPED $PLAN_ID: the steps after this one did not run."'
  emit '  else'
  emit '    DONE_TEXT="no step was done"'
  emit '    if [[ $STEPS_OK -gt 0 ]]; then DONE_TEXT="steps 0 to $((STEPS_OK - 1)) were done before it"; fi'
  emit '    DONE_TEXT+="${NEW_PRS:+; new PR(s):$NEW_PRS}"'
  emit '    say "PLAN_STOPPED $PLAN_ID: the steps after this one did not run; $DONE_TEXT; log: $LOG"'
  emit '  fi'
  emit '  cleanup'
  emit '  remove_texts'
  emit '  exit 1'
  emit '}'
  emit 'fail() { stopped "$@"; }'
  emit '# A failing command: report it once, from the main shell (a $(...) subshell only passes the failure on).'
  emit '# shellcheck disable=SC2154  # rc is set inside the trap'
  emit "trap 'rc=\$?; [[ \$BASHPID == \"\$\$\" ]] || exit \"\$rc\"; stopped \"the command above failed (exit \$rc)\"' ERR"
  emit "trap 'stopped \"interrupted\"' INT TERM"
  emit '# have <sha>: the commit must be in the local repository.'
  emit 'have() {'
  emit '  git -C "$REPO" cat-file -e "$1^{commit}" || fail "commit $1 is missing locally; make a new plan"'
  emit '}'
  emit '# ref_at <remote> <branch>: sets REF to the SHA of the branch on the remote, or "none".'
  emit 'ref_at() {'
  emit '  local out'
  emit '  out=$(git -C "$REPO" ls-remote "$1" "refs/heads/$2") || fail "git ls-remote $1 failed"'
  emit '  REF=$(awk -v r="refs/heads/$2" '"'"'$2 == r { print $1 }'"'"' <<<"$out")'
  emit '  REF=${REF:-none}'
  emit '}'
  emit '# expect_ref <remote> <branch> <sha or none>: the branch must still be where the plan read it.'
  emit 'expect_ref() {'
  emit '  ref_at "$1" "$2"'
  emit '  [[ "$REF" == "$3" ]] || fail "LEASE: $1 $2 is at $REF, the plan read $3: it moved since the plan was made."'
  emit '}'
  emit '# expect_pr <repo> <number> <state> <base>: the PR must still have the state and base the plan read.'
  emit 'expect_pr() {'
  emit '  local got'
  emit '  got=$(gh pr view "$2" --repo "$1" --json state,baseRefName --jq '"'"'.state + " " + .baseRefName'"'"') || fail "cannot read $1#$2"'
  emit '  [[ "$got" == "$3 $4" ]] || fail "LEASE: $1#$2 is now $got, the plan read $3 $4: it changed since the plan was made."'
  emit '}'
  emit '# no_origin_pr <branch>: no PR of datastax/cassandra may have that head (on datastax/cassandra) yet.'
  emit 'no_origin_pr() {'
  emit '  local got'
  emit "  got=\$(gh pr list --repo $ORIGIN_REPO --head \"\$1\" --state all --json number,headRepositoryOwner --jq '[.[] | select(.headRepositoryOwner.login == \"$ORIGIN_OWNER\")] | length') || fail \"cannot list the PRs of $ORIGIN_REPO\""
  emit "  [[ \"\$got\" == 0 ]] || fail \"LEASE: $ORIGIN_REPO already has a PR with head \$1: it changed since the plan was made.\""
  emit '}'
  emit '# public_only <branch>...: the project'"'"'s own branches never go to datastax/cassandra (checked before every write).'
  emit 'public_only() {'
  emit '  local b msg'
  emit '  for b in "$@"; do'
  if [[ -n "$FEAT_RETIRED" ]]; then
    emit "    if [[ \"\$b\" == $FEAT_BRANCH ]]; then"
    emit "      msg=\"RETIRED: \$b, the feature branch retired on $RETIRED_DATE: never written to $ORIGIN_REPO\""
    emit '      [[ $BASHPID == "$$" ]] || echo "$msg" >&2'
    emit '      fail "$msg"'
    emit '    fi'
  fi
  emit "    [[ \"\$b\" == $PRIVATE_GLOB ]] || continue"
  emit "    msg=\"PRIVATE: \$b is one of the project's own branches ($PRIVATE_GLOB): never written to $ORIGIN_REPO\""
  emit '    # Inside $(...) the STEP_FAIL line is captured: say it on stderr too.'
  emit '    [[ $BASHPID == "$$" ]] || echo "$msg" >&2'
  emit '    fail "$msg"'
  emit '  done'
  emit '}'
  emit '# opush <git push arguments>: a push to datastax/cassandra; the destination of every refspec, and every lease,'
  emit '# must pass public_only.'
  emit 'opush() {'
  emit '  local a r'
  emit '  for a in "$@"; do'
  emit '    case "$a" in'
  emit '      --force-with-lease=*) r="${a#--force-with-lease=}"; r="${r%%:*}" ;;'
  emit '      -*) continue ;;'
  emit '      *:*) r="${a##*:}" ;;'
  emit '      *) continue ;;'
  emit '    esac'
  emit '    public_only "${r#refs/heads/}"'
  emit '  done'
  emit '  git -C "$REPO" push "$@"'
  emit '}'
  emit '# ogh <gh arguments>: a gh pr create or edit on datastax/cassandra; its head and base must pass public_only.'
  emit 'ogh() {'
  emit '  local a prev=""'
  emit '  for a in "$@"; do'
  emit '    case "$a" in --head=*|--base=*) public_only "${a#*=}" ;; esac'
  emit '    if [[ "$prev" == "--head" || "$prev" == "--base" ]]; then public_only "$a"; fi'
  emit '    prev="$a"'
  emit '  done'
  emit '  gh "$@"'
  emit '}'
  emit "PRIVATE_NAME=$(qv "${PRIVATE_GLOB%\*}")"
  emit "DOCS_DIR=$(qv "$DOCS_DIR")"
  emit "PUBLIC_DENY_RE=$(qs "$PUBLIC_DENY_RE")"
  emit "MARK_PREFIX=$(qv "$MARK_PREFIX")"
  emit '# public_text <file> <title>: the title and the body written to datastax/cassandra name no branch of the'
  emit '# project (the directory of the reader documents aside), hold no word of PUBLIC_DENY_RE and no mark left'
  emit '# unfilled.'
  emit 'public_text() {'
  emit '  local t bad'
  emit '  t=$({ echo "$2"; cat "$1"; } | sed -E "s#$DOCS_DIR(/|[^-A-Za-z0-9_]|\$)#\1#g")'
  emit '  if [[ "${t,,}" == *"$PRIVATE_NAME"* ]]; then'
  emit '    fail "PRIVATE: the title or the body names one of the project'"'"'s own branches; nothing was written"'
  emit '  fi'
  emit '  bad=$(tr "\n" " " <<<"$t" | grep -o -i -m 1 -E -e "$PUBLIC_DENY_RE" | head -n 1 || true)'
  emit '  [[ -z "$bad" ]] || fail "PUBLIC: the title or the body holds a text never written to datastax/cassandra (${bad:0:160}); nothing was written"'
  emit '  [[ "$t" != *"$MARK_PREFIX"* ]] || fail "the title or the body still holds a mark $MARK_PREFIX...; nothing was written"'
  emit '}'
  emit '# fork_lease <n> <fingerprint>: the title and the description of eolivelli PR #<n> are those the plan'
  emit '# translated.'
  emit 'fork_lease() {'
  emit '  local got'
  emit "  got=\$(gh pr view \"\$1\" --repo $EOLIVELLI_REPO --json title,body --jq '.title + \"\\n\" + (.body // \"\")' | git -C \"\$REPO\" hash-object --stdin) || fail \"cannot read $EOLIVELLI_REPO#\$1\""
  emit "  [[ \"\$got\" == \"\$2\" ]] || fail \"LEASE: the title or the description of $EOLIVELLI_REPO#\$1 changed since the plan was made: make a new plan.\""
  emit '}'
  emit '# origin_lease <m> <fingerprint>: origin PR #<m> has the state, author, head repository, title and description'
  emit '# the plan read.'
  emit 'origin_lease() {'
  emit '  local got'
  emit "  got=\$(gh api \"repos/$ORIGIN_REPO/pulls/\$1\" --jq '.state + \"\\n\" + .user.login + \"\\n\" + (.head.repo.full_name // \"\") + \"\\n\" + .title + \"\\n\" + (.body // \"\")' | git -C \"\$REPO\" hash-object --stdin) || fail \"cannot read $ORIGIN_REPO#\$1\""
  emit "  [[ \"\$got\" == \"\$2\" ]] || fail \"LEASE: the state, author, head repository, title or description of $ORIGIN_REPO#\$1 changed since the plan was made: make a new plan.\""
  emit '}'
  emit '# fill_mark <n> <URL of the origin PR of #<n>>: its number in place of the mark, in BODY_FILE and TITLE.'
  emit 'fill_mark() {'
  emit '  local m="${2##*/}"'
  emit '  [[ "$m" =~ ^[0-9]+$ ]] || fail "no origin PR number for #$1 (URL: $2)"'
  emit '  sed -i "s/$MARK_PREFIX$1@@/$m/g" "$BODY_FILE"'
  emit '  TITLE="${TITLE//"$MARK_PREFIX$1@@"/$m}"'
  emit '}'
  emit '# comment_once <n> <text>: posts the comment on the eolivelli PR unless it is already there.'
  emit 'comment_once() {'
  emit '  local got'
  emit "  got=\$(gh api --paginate \"repos/$EOLIVELLI_REPO/issues/\$1/comments\" --jq '.[].body') || fail \"cannot read the comments of $EOLIVELLI_REPO#\$1\""
  emit '  if grep -qxF -- "$2" <<<"$got"; then'
  emit '    echo "the comment is already there"'
  emit '  else'
  emit "    gh pr comment \"\$1\" --repo $EOLIVELLI_REPO --body \"\$2\""
  emit '  fi'
  emit '}'
  emit '# rebase_one <n> <head> <onto> <upstream>: rebases the commits upstream..head onto onto in $WT, sets NEW.'
  emit '# The rebased commits keep, commit by commit, their author (name, email, date) and subject, every author email'
  emit '# at ibm.com, all committed by the owner.'
  emit 'rebase_one() {'
  emit '  local old new who authors a'
  emit '  git -C "$WT" "${GITX[@]}" checkout --quiet --detach "$2"'
  emit '  if ! git -C "$WT" "${GITX[@]}" rebase --quiet --onto "$3" "$4"; then'
  emit '    fail "REBASE_CONFLICT: the rebase of #$1 onto ${3:0:10} stopped on a conflict; it was aborted. Nothing was written by this plan."'
  emit '  fi'
  emit '  NEW=$(git -C "$WT" rev-parse HEAD)'
  emit "  old=\$(git -C \"\$REPO\" log --reverse --format='%an <%ae>%x09%at%x09%s' \"\$4..\$2\") || fail \"git log failed\""
  emit "  new=\$(git -C \"\$REPO\" log --reverse --format='%an <%ae>%x09%at%x09%s' \"\$3..\$NEW\") || fail \"git log failed\""
  emit "  who=\$(git -C \"\$REPO\" log --format='%cn <%ce>' \"\$3..\$NEW\" | sort -u) || fail \"git log failed\""
  emit "  authors=\$(git -C \"\$REPO\" log --format='%ae' \"\$3..\$NEW\") || fail \"git log failed\""
  emit '  [[ -n "$old" && "$old" == "$new" ]] || fail "REBASE_BAD: the rebased commits of #$1 differ from the original ones (authors, author dates or subjects). Nothing was written by this plan."'
  emit "  [[ \"\$who\" == $(qv "$OWN_NAME <$OWN_EMAIL>") ]] || fail \"REBASE_BAD: the rebased commits of #\$1 have committer \$who, not $OWN_NAME <$OWN_EMAIL>. Nothing was written by this plan.\""
  emit '  while IFS= read -r a; do'
  emit "    [[ \"\$a\" =~ \$AUTHOR_EMAIL_RE ]] || fail \"REBASE_BAD: a rebased commit of #\$1 has author '\$a', not an email at $AUTHOR_DOMAIN. Nothing was written by this plan.\""
  emit '  done <<<"$authors"'
  emit '  echo "REBASE_OK #$1: $(wc -l <<<"$new") commit(s), new head ${NEW:0:10}"'
  emit '}'
  emit ''
  emit "echo \"PLAN \$PLAN_ID\""
  emit '# This file by its full path (git -C "$REPO" would read a relative one against the checkout).'
  emit 'SELF=$(CDPATH="" cd -- "$(dirname -- "${BASH_SOURCE[0]}")" 2>/dev/null && pwd) &&'
  emit '  SELF+="/$(basename -- "${BASH_SOURCE[0]}")" || SELF=""'
  emit 'GOT=$(git -C "$REPO" hash-object --no-filters -- "$SELF" 2>/dev/null || true)'
  emit 'if [[ ! "$GOT" =~ ^[0-9a-f]{40,64}$ ]]; then'
  emit '  echo "PLAN_CHANGED $PLAN_ID: git cannot hash this file, so it cannot be checked against the" \'
  emit '    "consent; nothing was done (see REFERENCE.md#plan-changed)."'
  emit '  exit 1'
  emit 'fi'
  emit 'if [[ ! "$PLAN_ARG" =~ ^[0-9a-f]{8}$ || "$PLAN_ARG" != "${GOT:0:8}" ]]; then'
  emit '  echo "PLAN_CHANGED $PLAN_ID: this file is plan ${GOT:0:8} now, not the plan" \'
  emit '    "${PLAN_ARG:-(none given)} of the consent: it was changed after the consent, or the RUN line was" \'
  emit '    "not run as printed; nothing was done." \'
  emit '    "Make a new plan and ask again (see REFERENCE.md#plan-changed)."'
  emit '  exit 1'
  emit 'fi'
  emit 'rm -f "$REASON"'
  emit "if (( \$(date +%s) - CREATED > $PLAN_MAX_AGE )); then"
  emit "  echo \"PLAN_EXPIRED \$PLAN_ID: the plan is older than $((PLAN_MAX_AGE / 3600)) hours; nothing was done.\" \\"
  emit '    "Make a new one (see REFERENCE.md#plan-expired)."'
  emit '  exit 1'
  emit 'fi'
  emit 'if [[ -e "$MARK" ]]; then'
  emit '  echo "PLAN_ALREADY_RUN $PLAN_ID: this plan was already run once; nothing was done. Make a new one" \'
  emit '    "(see REFERENCE.md#plan-expired)."'
  emit '  exit 1'
  emit 'fi'
  emit ': >"$MARK"'
  emit '# Without --verbose: stdout and stderr to the log, the lines for the user through say (fd 3).'
  emit 'if [[ -z "$VERBOSE" ]]; then'
  emit '  mkdir -p "$(dirname "$LOG")"'
  emit '  exec >>"$LOG" 2>&1'
  emit '  LOGGING=yes'
  emit 'fi'
  emit 'echo "STEP $STEP"'
}

# write_plan_file: writes the emitted lines to $PLAN_FILE (and removes the expired plans), sets PLAN_HASH: the first 8
# hex digits of the plan file's git blob hash, the id the consent names and the RUN line passes to the plan script,
# which refuses to run when its own hash differs (the file was changed after the consent).
write_plan_file() {
  mkdir -p "$WORK_DIR"
  # Old plans (and their marks and body files) are of no use once expired.
  find "$WORK_DIR" -maxdepth 1 -type f \( -name 'plan-*' -o -name 'body-*' \) -mmin +$((PLAN_MAX_AGE / 60)) -delete 2>/dev/null || true
  printf '%s\n' "${PLAN_LINES[@]}" >"$PLAN_FILE"
  PLAN_HASH=$(git -C "$REPO_DIR" hash-object --no-filters -- "$PLAN_FILE") || die "git hash-object failed on $PLAN_FILE"
  PLAN_HASH="${PLAN_HASH:0:8}"
}

# open_run_dir: creates the run directory RUN_DIR, where every mode but --json writes its full detail (the files the
# summary on stdout names), and removes the run directories older than RUN_KEEP_MIN minutes.
open_run_dir() {
  [[ ! -d "$RUN_DIR" ]] || return 0
  mkdir -p "$WORK_DIR"
  find "$WORK_DIR" -maxdepth 1 -type d -name 'run-*' -mmin +"$RUN_KEEP_MIN" -exec rm -rf {} + 2>/dev/null || true
  mkdir -p "$RUN_DIR"
}

# fork_fp <n>: the fingerprint of the title and the description of eolivelli PR #<n> as this run read them (fork_lease).
fork_fp() {
  jq -r '.title + "\n" + (.body // "")' <<<"${P_JSON[$1]}" | git -C "$REPO_DIR" hash-object --stdin
}
# origin_fp <n>: the fingerprint of the state, author, head repository, title and description of the origin PR of #<n>
# (origin_lease).
origin_fp() {
  jq -r '.state + "\n" + .author + "\n" + (.head_repo // "") + "\n" + .title + "\n" + (.body // "")' <<<"${P_ORIGIN[$1]}" |
    git -C "$REPO_DIR" hash-object --stdin
}

# unmark <text> <k>: the text with LATER_TEXT in place of the mark of fork PR #<k> (TRANSLATE_JQ's hash_re prefix;
# the mark holds no character special in a regular expression).
unmark() {
  printf '%s' "$1" >"$TMP/unmark.in"
  jq -rn --rawfile t "$TMP/unmark.in" --arg m "#$MARK_PREFIX$2@@" --arg later "$LATER_TEXT" \
    '$t | gsub("(?<p>^|[^A-Za-z0-9_/&#])The (?:PR )?" + $m; .p + ($later[0:1] | ascii_upcase) + $later[1:])
      | gsub("(?<p>^|[^A-Za-z0-9_/&#])(?:the )?(?:PR )?" + $m; .p + $later)' ||
    die "jq cannot write LATER_TEXT in place of a mark"
}

# write_texts <n> <port or final>: writes the translated description of #<n> (translate_pr) to a file of the plan; sets
# TEXT_FILE, TEXT_TITLE and TEXT_MARKS (the fork PRs ported by this plan whose numbers the final text gets). The text of
# a PORT has LATER_TEXT in place of every mark; the final text keeps the marks of the PRs this plan ports. Uses the nums
# of gen_plan.
write_texts() {
  local n="$1" k title body
  title="${P_TR_TITLE[$n]}"
  body="${P_TR_BODY[$n]}"
  TEXT_MARKS=""
  for k in ${P_TR_MARKS[$n]}; do
    if [[ "$2" == "port" || " ${nums[*]} " != *" $k "* ]] || ! has_token "$k" PORT; then
      # As TRANSLATE_JQ writes LATER_TEXT: without the words "the" and "PR" that the reference had before it.
      title=$(unmark "$title" "$k")
      body=$(unmark "$body" "$k")
    fi
    if [[ " ${nums[*]} " == *" $k "* ]] && has_token "$k" PORT; then TEXT_MARKS="$TEXT_MARKS $k"; fi
  done
  TEXT_MARKS="${TEXT_MARKS# }"
  mkdir -p "$WORK_DIR"
  TEXT_FILE="$WORK_DIR/body-$plan_id-$n-$2.md"
  printf '%s\n' "$body" >"$TEXT_FILE"
  TEXT_TITLE="$title"
}

# gen_plan <feature steps: all, branch or none> <PR numbers, topological order>: writes the plan script and sets
# PLAN_FILE, CONSENT, PLAN_N_STEPS. "branch" takes only the steps that move the feature branch itself (what the PRs
# need), "all" its PR steps too.
gen_plan() {
  local fmode="$1"
  shift
  local nums=("$@") n m b ob members root c comments label_line url_ref l t k
  local -a force_list=() leases_eol=() leases_origin=() expect_prs=() ported=() skipped=() roots=() feat_parts=()
  local -a fills=() rewrites=() rewrite_list=() fill_list=()
  local n_port=0 n_update=0 n_restack=0 n_base=0 n_move=0 n_olabel=0 n_label=0 n_groups=0 n_group_prs=0 label_create=""
  # The counts of the short consent (CONSENT): the writes on each repository, by kind.
  local c_obase=0 c_ebase=0 c_onew=0 c_opush=0 c_olabel=0 c_epush=0 c_enew=0 c_elabel=0
  local plan_id created hops ftoks="" feat_n="" feat_url=""
  if [[ "$fmode" == "all" ]]; then
    ftoks="$F_TOKENS"
  elif [[ "$fmode" == "branch" ]]; then
    ftoks="$(feat_branch_tokens)"
  fi
  plan_id="$(date +%Y%m%d-%H%M%S)-$$"
  created=$(date +%s)
  PLAN_FILE="$WORK_DIR/plan-$plan_id.sh"
  PLAN_LINES=(); PLAN_STEPS=(); STEP_NO=0
  for n in "${nums[@]}"; do
    if [[ "${P_GROUP[$n]:-}" == "$n" ]]; then roots+=("$n"); fi
  done

  # Preflight facts: every SHA, base and state the plan relies on.
  for n in "${nums[@]}"; do
    leases_eol+=("${P_BRANCH[$n]} ${P_SHA[$n]}")
    if [[ "$(ofield "$n" '.state // "none"')" == "none" ]]; then
      leases_origin+=("${P_BRANCH[$n]} ${P_OLEASE[$n]}")
    else
      if origin_writes "$n"; then
        expect_prs+=("$ORIGIN_REPO $(ofield "$n" .number) $(ostate_of "$n") $(qv "$(ofield "$n" .base)")")
      fi
      if has_token "$n" UPDATE || has_token "$n" RESTACK || has_token "$n" RETARGET; then
        leases_origin+=("${P_OBRANCH[$n]} ${P_OLEASE[$n]}")
      fi
    fi
    if [[ "${P_GROUP[$n]:-}" == "$n" ]]; then
      expect_prs+=("$EOLIVELLI_REPO $n OPEN ${P_BASE[$n]}")
    fi
  done
  # The feature branch, read on both repositories, whenever the plan moves it or a PR goes onto it.
  local feat_used="$ftoks"
  for n in "${nums[@]}"; do
    if needs_feat "$n"; then feat_used=yes; fi
  done
  if [[ -n "$feat_used" && -z "$FEAT_RETIRED" ]]; then
    leases_eol+=("$FEAT_BRANCH ${EOL_FEAT_SHA:-none}")
    leases_origin+=("$FEAT_BRANCH ${ORIGIN_FEAT_SHA:-none}")
  fi
  if [[ " $ftoks " == *" MAIN_FF "* ]]; then
    leases_eol+=("$MAIN_BRANCH $EOL_MAIN_SHA")
  fi

  emit_plan_header
  for c in "${leases_eol[@]}"; do
    emit "expect_ref eolivelli ${c%% *} ${c##* }"
  done
  for c in "${leases_origin[@]}"; do
    emit "expect_ref origin ${c%% *} ${c##* }"
  done
  for c in "${expect_prs[@]}"; do
    emit "expect_pr $c"
  done
  for n in "${nums[@]}"; do
    emit "have ${P_SHA[$n]}"
  done
  emit 'step_ok'

  # RETARGET rebases first, for every stack, before anything is written: a conflict writes nothing at all.
  for root in "${roots[@]}"; do
    members=""
    for c in "${nums[@]}"; do
      if [[ "${P_GROUP[$c]:-}" == "$root" ]]; then members="$members $c"; fi
    done
    members="${members# }"
    n_groups=$((n_groups + 1))
    new_step "#$root RETARGET: rebase #${members// / #} onto $TARGET_BRANCH ${TARGET_SHA:0:10} (temporary worktree, nothing pushed yet)"
    emit "have $TARGET_SHA"
    emit "have ${P_OLDP[$root]}"
    emit 'cleanup'
    emit "mkdir -p $(qv "$WORK_DIR")"
    emit "git -C \"\$REPO\" -c core.hooksPath=/dev/null worktree add --quiet --detach \"\$WT\" ${P_SHA[$root]}"
    for c in $members; do
      n_group_prs=$((n_group_prs + 1))
      if [[ "$c" == "$root" ]]; then
        emit "rebase_one $c ${P_SHA[$c]} ${P_NEWP[$c]} ${P_OLDP[$c]}"
      else
        emit "rebase_one $c ${P_SHA[$c]} \"\$${P_NEWP[$c]}\" ${P_OLDP[$c]}"
      fi
      emit "NEW_$c=\$NEW"
    done
    emit 'cleanup'
    end_step
  done

  # The feature branch itself, before any PR goes onto it (with the feature branch retired: eolivelli main, before a
  # RETARGET gives a PR base main there).
  for t in $ftoks; do
    case "$t" in
      MAIN_FF)
        [[ -n "$FEAT_RETIRED" ]] || continue
        c_epush=$((c_epush + 1))
        feat_parts+=("fast-forward eolivelli $MAIN_BRANCH to origin $MAIN_BRANCH (no force)")
        new_step "$MAIN_BRANCH MAIN_FF: fast-forward eolivelli $MAIN_BRANCH ${EOL_MAIN_SHA:0:10} to origin $MAIN_BRANCH ${ORIGIN_MAIN_SHA:0:10} (no force), so that the eolivelli PRs on $MAIN_BRANCH list only their own commits"
        emit "have $ORIGIN_MAIN_SHA"
        emit "git -C \"\$REPO\" push eolivelli $ORIGIN_MAIN_SHA:refs/heads/$MAIN_BRANCH" ;;
      FEAT_CREATE)
        c_opush=$((c_opush + 1))
        feat_parts+=("create the branch $FEAT_BRANCH on $ORIGIN_REPO at ${EOL_FEAT_SHA:0:10} (a commit of $MAIN_BRANCH, no force)")
        new_step "$FEAT_BRANCH FEAT_CREATE: create it on origin at ${EOL_FEAT_SHA:0:10}, the commit eolivelli has (a commit of origin $MAIN_BRANCH)"
        emit "have $EOL_FEAT_SHA"
        emit "opush origin $EOL_FEAT_SHA:refs/heads/$FEAT_BRANCH" ;;
      FEAT_PUSH)
        c_opush=$((c_opush + 1))
        feat_parts+=("fast-forward origin $FEAT_BRANCH to eolivelli's ${EOL_FEAT_SHA:0:10}, a commit of $MAIN_BRANCH (no force)")
        new_step "$FEAT_BRANCH FEAT_PUSH: fast-forward origin ${ORIGIN_FEAT_SHA:0:10} to ${EOL_FEAT_SHA:0:10}, a commit of origin $MAIN_BRANCH (no force)"
        emit "have $EOL_FEAT_SHA"
        emit "opush origin $EOL_FEAT_SHA:refs/heads/$FEAT_BRANCH" ;;
      FEAT_FF)
        c_epush=$((c_epush + 1))
        feat_parts+=("fast-forward eolivelli $FEAT_BRANCH to origin's ${ORIGIN_FEAT_SHA:0:10} (no force)")
        new_step "$FEAT_BRANCH FEAT_FF: fast-forward eolivelli ${EOL_FEAT_SHA:0:10} to origin's ${ORIGIN_FEAT_SHA:0:10} (no force)"
        emit "have $ORIGIN_FEAT_SHA"
        emit "git -C \"\$REPO\" push eolivelli $ORIGIN_FEAT_SHA:refs/heads/$FEAT_BRANCH" ;;
      FEAT_FORCE_ORIGIN)
        force_list+=("origin $FEAT_BRANCH (rebased, eolivelli leads)")
        feat_parts+=("force-push eolivelli's rebased $FEAT_BRANCH ${EOL_FEAT_SHA:0:10} to $ORIGIN_REPO (eolivelli leads)")
        new_step "$FEAT_BRANCH FEAT_FORCE_ORIGIN: force-push eolivelli's rebased ${EOL_FEAT_SHA:0:10} to origin (force-with-lease, origin read at ${ORIGIN_FEAT_SHA:0:10})"
        emit "have $EOL_FEAT_SHA"
        emit "opush --force-with-lease=refs/heads/$FEAT_BRANCH:$ORIGIN_FEAT_SHA origin $EOL_FEAT_SHA:refs/heads/$FEAT_BRANCH" ;;
      FEAT_FORCE_EOL)
        force_list+=("eolivelli $FEAT_BRANCH (rebased, origin leads)")
        feat_parts+=("force-push origin's rebased $FEAT_BRANCH ${ORIGIN_FEAT_SHA:0:10} to $EOLIVELLI_REPO (origin leads)")
        new_step "$FEAT_BRANCH FEAT_FORCE_EOL: force-push origin's rebased ${ORIGIN_FEAT_SHA:0:10} to eolivelli (force-with-lease, eolivelli read at ${EOL_FEAT_SHA:0:10})"
        emit "have $ORIGIN_FEAT_SHA"
        emit "git -C \"\$REPO\" push --force-with-lease=refs/heads/$FEAT_BRANCH:$EOL_FEAT_SHA eolivelli $ORIGIN_FEAT_SHA:refs/heads/$FEAT_BRANCH" ;;
      *) continue ;;
    esac
    end_step
  done

  for n in "${nums[@]}"; do
    b="${P_BRANCH[$n]}"
    ob="${P_OBRANCH[$n]}"
    m=$(ofield "$n" '.number // ""')

    # RETARGET pushes and bases: the whole stack, at the position of its first PR.
    if [[ "${P_GROUP[$n]:-}" == "$n" ]]; then
      root="$n"
      members=""
      for c in "${nums[@]}"; do
        if [[ "${P_GROUP[$c]:-}" == "$root" ]]; then members="$members $c"; fi
      done
      local lease_args="" ref_args="" o_lease_args="" o_ref_args="" o_list=""
      for c in $members; do
        lease_args="$lease_args --force-with-lease=refs/heads/${P_BRANCH[$c]}:${P_SHA[$c]}"
        ref_args="$ref_args \"\$NEW_$c:refs/heads/${P_BRANCH[$c]}\""
        force_list+=("eolivelli ${P_BRANCH[$c]}")
        if [[ "$(ofield "$c" '.state // "none"')" == "open" ]]; then
          o_lease_args="$o_lease_args --force-with-lease=refs/heads/${P_OBRANCH[$c]}:${P_OLEASE[$c]}"
          o_ref_args="$o_ref_args \"\$NEW_$c:refs/heads/${P_OBRANCH[$c]}\""
          o_list="$o_list ${P_OBRANCH[$c]}"
          force_list+=("origin ${P_OBRANCH[$c]}")
        fi
      done
      new_step "#$root RETARGET: push the rebased branches to eolivelli in one atomic push (force-with-lease):$(for c in $members; do printf ' %s' "${P_BRANCH[$c]}"; done)"
      emit "git -C \"\$REPO\" push --atomic$lease_args eolivelli$ref_args"
      end_step
      new_step "#$root RETARGET: give eolivelli PR #$root base $TARGET_BRANCH"
      c_ebase=$((c_ebase + 1))
      emit "ref_at eolivelli $TARGET_BRANCH"
      emit "[[ \"\$REF\" == $TARGET_SHA ]] || fail \"eolivelli $TARGET_BRANCH is at \$REF, not at ${TARGET_SHA:0:10}: its step did not run\""
      emit "expect_pr $EOLIVELLI_REPO $root OPEN ${P_BASE[$root]}"
      emit "gh pr edit $root --repo $EOLIVELLI_REPO --base $TARGET_BRANCH"
      end_step
      if [[ -n "$o_list" ]]; then
        new_step "#$root RETARGET: push the rebased branches to origin in one atomic push (force-with-lease):$o_list"
        emit "opush --atomic$o_lease_args origin$o_ref_args"
        end_step
      fi
      if [[ -n "$m" && "$(ofield "$root" .base)" != "$TARGET_BRANCH" ]]; then
        new_step "#$root RETARGET: give origin PR #$m base $TARGET_BRANCH"
        c_obase=$((c_obase + 1))
        emit_lower_check "$root"
        emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$root" .base)")"
        emit "ogh pr edit $m --repo $ORIGIN_REPO --base $TARGET_BRANCH"
        end_step
      fi
    fi

    url_ref=$(ofield "$n" '.url // ""')
    if has_token "$n" PORT; then
      n_port=$((n_port + 1))
      ported+=("#$n")
      local draft_flag="" kind="PR"
      if [[ $(jq -r '.isDraft' <<<"${P_JSON[$n]}") == "true" ]]; then draft_flag=" --draft"; kind="draft PR"; fi
      local what="head ${P_SHA[$n]:0:10}" refs_note=""
      if [[ -n "${P_GROUP[$n]:-}" ]]; then what="as rebased in the RETARGET step"; fi
      write_texts "$n" port
      if [[ -n "$TEXT_MARKS" ]]; then
        refs_note="; the numbers of the origin PRs of #${TEXT_MARKS// /, #} are filled in at the end of the plan"
        fills+=("$n")
      fi
      new_step "#$n PORT: push $b ($(cut -f1 <<<"${P_GITLOG[$n]}" | sed '/^$/d' | wc -l) commit(s), $what) to origin and open a $kind with base ${P_DBASE[$n]} and label $ORIGIN_LABEL, its title and description translated for $ORIGIN_REPO$refs_note"
      [[ -n "${P_GROUP[$n]:-}" ]] || emit "expect_ref eolivelli $b ${P_SHA[$n]}"
      emit "expect_ref origin $b ${P_OLEASE[$n]}"
      emit "no_origin_pr $b"
      emit_lower_check "$n"
      emit "fork_lease $n $(fork_fp "$n")"
      emit "BODY_FILE=$(qv "$TEXT_FILE")"
      emit "TITLE=$(qs "$TEXT_TITLE")"
      emit 'public_text "$BODY_FILE" "$TITLE"'
      emit "opush origin $(src_of "$n"):refs/heads/$b"
      emit "OUT=\$(ogh pr create --repo $ORIGIN_REPO --head $b --base $(qv "${P_DBASE[$n]}")$draft_flag --label $ORIGIN_LABEL --title \"\$TITLE\" --body-file \"\$BODY_FILE\")"
      emit "URL_$n=\$(grep -oE '^https://github\\.com/datastax/cassandra/pull/[0-9]+\$' <<<\"\$OUT\" | tail -n 1 || true)"
      emit "[[ -n \"\$URL_$n\" ]] || fail \"gh pr create printed no PR URL: \$OUT\""
      emit 'rm -f "$BODY_FILE"; BODY_FILE=""'
      emit "echo \"ORIGIN_PR_CREATED #$n \$URL_$n\""
      emit "NEW_PRS+=\" #$n=$ORIGIN_REPO#\${URL_$n##*/}\""
      end_step
      url_ref="\$URL_$n"
    fi
    if has_token "$n" UPDATE; then
      n_update=$((n_update + 1))
      new_step "#$n UPDATE: push $(git -C "$REPO_DIR" rev-list --count "${P_OLEASE[$n]}..${P_SHA[$n]}") new commit(s) of $b (head ${P_SHA[$n]:0:10}) to origin $ob, fast-forward (origin PR #$m)"
      emit "expect_ref eolivelli $b ${P_SHA[$n]}"
      emit "expect_ref origin $ob ${P_OLEASE[$n]}"
      emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$n" .base)")"
      emit "opush origin ${P_SHA[$n]}:refs/heads/$ob"
      end_step
    fi
    if has_token "$n" RESTACK; then
      n_restack=$((n_restack + 1))
      force_list+=("origin $ob")
      new_step "#$n RESTACK: force-push the eolivelli head ${P_SHA[$n]:0:10} of $b to origin $ob (force-with-lease, origin read at ${P_OLEASE[$n]:0:10}; origin PR #$m)"
      emit "expect_ref eolivelli $b ${P_SHA[$n]}"
      emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$n" .base)")"
      emit "opush --force-with-lease=refs/heads/$ob:${P_OLEASE[$n]} origin ${P_SHA[$n]}:refs/heads/$ob"
      end_step
    fi
    if has_token "$n" BASE; then
      if [[ "$(ofield "$n" .base)" == "$MAIN_BRANCH" && "${P_DBASE[$n]}" == "$FEAT_BRANCH" ]]; then
        n_move=$((n_move + 1))
      else
        n_base=$((n_base + 1))
      fi
      new_step "#$n BASE: change the base of origin PR #$m from $(ofield "$n" .base) to ${P_DBASE[$n]}"
      emit_lower_check "$n"
      emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$n" .base)")"
      emit "ogh pr edit $m --repo $ORIGIN_REPO --base $(qv "${P_DBASE[$n]}")"
      end_step
    fi
    if has_token "$n" ORIGIN_LABEL; then
      n_olabel=$((n_olabel + 1))
      new_step "#$n ORIGIN_LABEL: add the label $ORIGIN_LABEL to origin PR #$m ($(ofield "$n" .state))"
      emit "expect_pr $ORIGIN_REPO $m $(ostate_of "$n") $(qv "$(ofield "$n" .base)")"
      emit "ogh pr edit $m --repo $ORIGIN_REPO --add-label $ORIGIN_LABEL"
      end_step
    fi
    # BODY: at the end of the plan, after every push and base change.
    if has_token "$n" BODY; then rewrites+=("$n"); fi
    if has_token "$n" LABEL; then
      n_label=$((n_label + 1))
      ported_label_step
      label_line="Ported to datastax/cassandra: $url_ref"
      comments=""
      if [[ "$url_ref" != \$* ]]; then
        comments=$(gh api --paginate "repos/$EOLIVELLI_REPO/issues/$n/comments" --jq '.[].body' 2>"$TMP/gh.err") ||
          die "cannot read the comments of $EOLIVELLI_REPO#$n: $(tr '\n' ' ' <"$TMP/gh.err")"
      fi
      if [[ -n "$comments" ]] && grep -qxF -- "$label_line" <<<"$comments"; then
        new_step "#$n LABEL: add the label $PORTED_LABEL to eolivelli PR #$n (the link comment is already there)"
      else
        new_step "#$n LABEL: comment \"Ported to datastax/cassandra: <origin PR URL>\" on eolivelli PR #$n and add the label $PORTED_LABEL"
        emit "comment_once $n \"$label_line\""
      fi
      emit "gh pr edit $n --repo $EOLIVELLI_REPO --add-label $PORTED_LABEL"
      end_step
    fi
  done

  # The feature branch's PRs against main, once it is ahead of main: after the PRs, which do not need them.
  feat_n=$(jq -r '.number // ""' <<<"$F_EOL_PR")
  feat_url=$(jq -r '.url // ""' <<<"$F_ORIGIN")
  for t in $ftoks; do
    case "$t" in
      MAIN_FF)
        [[ -z "$FEAT_RETIRED" ]] || continue
        c_epush=$((c_epush + 1))
        feat_parts+=("fast-forward eolivelli $MAIN_BRANCH to origin $MAIN_BRANCH (no force)")
        new_step "$FEAT_BRANCH MAIN_FF: fast-forward eolivelli $MAIN_BRANCH ${EOL_MAIN_SHA:0:10} to origin $MAIN_BRANCH ${ORIGIN_MAIN_SHA:0:10} (no force), so that its PR there lists only its own commits"
        emit "have $ORIGIN_MAIN_SHA"
        emit "git -C \"\$REPO\" push eolivelli $ORIGIN_MAIN_SHA:refs/heads/$MAIN_BRANCH" ;;
      FEAT_PR)
        c_enew=$((c_enew + 1))
        feat_parts+=("open the PR of $FEAT_BRANCH against $MAIN_BRANCH on $EOLIVELLI_REPO (draft, label $SOURCE_LABEL)")
        new_step "$FEAT_BRANCH FEAT_PR: open its draft PR against $MAIN_BRANCH on $EOLIVELLI_REPO (label $SOURCE_LABEL)"
        emit "ref_at eolivelli $FEAT_BRANCH"
        emit "[[ \"\$REF\" == $TARGET_SHA ]] || fail \"eolivelli $FEAT_BRANCH is at \$REF, not at ${TARGET_SHA:0:10}: its step did not run\""
        emit "GOT=\$(gh pr list --repo $EOLIVELLI_REPO --head $FEAT_BRANCH --state open --json number --jq length)"
        emit "[[ \"\$GOT\" == 0 ]] || fail \"LEASE: $EOLIVELLI_REPO already has an open PR with head $FEAT_BRANCH: it changed since the plan was made.\""
        emit "BODY_FILE=$(qv "$WORK_DIR/body-$plan_id-feat.md")"
        emit "printf '%s\\n' $(qs "$FEAT_BODY") >\"\$BODY_FILE\""
        emit "OUT=\$(gh pr create --repo $EOLIVELLI_REPO --head $FEAT_BRANCH --base $MAIN_BRANCH --draft --label $SOURCE_LABEL --title $(qs "$FEAT_TITLE") --body-file \"\$BODY_FILE\")"
        emit "FEAT_N=\$(grep -oE '^https://github\\.com/eolivelli/cassandra/pull/[0-9]+\$' <<<\"\$OUT\" | tail -n 1 | grep -oE '[0-9]+\$' || true)"
        emit "[[ -n \"\$FEAT_N\" ]] || fail \"gh pr create printed no PR URL: \$OUT\""
        emit 'rm -f "$BODY_FILE"; BODY_FILE=""'
        emit "echo \"EOLIVELLI_PR_CREATED $FEAT_BRANCH #\$FEAT_N\""
        emit "NEW_PRS+=\" $FEAT_BRANCH=$EOLIVELLI_REPO#\$FEAT_N\""
        feat_n="\$FEAT_N" ;;
      FEAT_ORIGIN_PR)
        c_onew=$((c_onew + 1))
        feat_parts+=("open the PR of $FEAT_BRANCH against $MAIN_BRANCH on $ORIGIN_REPO (draft, label $ORIGIN_LABEL)")
        new_step "$FEAT_BRANCH FEAT_ORIGIN_PR: open its draft PR against $MAIN_BRANCH on $ORIGIN_REPO (label $ORIGIN_LABEL)"
        emit "ref_at origin $FEAT_BRANCH"
        emit "[[ \"\$REF\" == $TARGET_SHA ]] || fail \"origin $FEAT_BRANCH is at \$REF, not at ${TARGET_SHA:0:10}: its step did not run\""
        emit "no_origin_pr $FEAT_BRANCH"
        emit "BODY_FILE=$(qv "$WORK_DIR/body-$plan_id-feat.md")"
        emit "printf '%s\\n' $(qs "$FEAT_BODY") >\"\$BODY_FILE\""
        if public_problem "$FEAT_TITLE"$'\n'"$FEAT_BODY"; then die "the text of the feature branch's PR $PUB_WHY: $PUB_LINE"; fi
        emit "public_text \"\$BODY_FILE\" $(qs "$FEAT_TITLE")"
        emit "OUT=\$(ogh pr create --repo $ORIGIN_REPO --head $FEAT_BRANCH --base $MAIN_BRANCH --draft --label $ORIGIN_LABEL --title $(qs "$FEAT_TITLE") --body-file \"\$BODY_FILE\")"
        emit "URL_FEAT=\$(grep -oE '^https://github\\.com/datastax/cassandra/pull/[0-9]+\$' <<<\"\$OUT\" | tail -n 1 || true)"
        emit "[[ -n \"\$URL_FEAT\" ]] || fail \"gh pr create printed no PR URL: \$OUT\""
        emit 'rm -f "$BODY_FILE"; BODY_FILE=""'
        emit "echo \"ORIGIN_PR_CREATED $FEAT_BRANCH \$URL_FEAT\""
        emit "NEW_PRS+=\" $FEAT_BRANCH=$ORIGIN_REPO#\${URL_FEAT##*/}\""
        feat_url="\$URL_FEAT" ;;
      ORIGIN_LABEL)
        m=$(jq -r .number <<<"$F_ORIGIN")
        c_olabel=$((c_olabel + 1))
        feat_parts+=("add label $ORIGIN_LABEL to the PR of $FEAT_BRANCH on $ORIGIN_REPO")
        new_step "$FEAT_BRANCH ORIGIN_LABEL: add the label $ORIGIN_LABEL to its origin PR #$m"
        emit "expect_pr $ORIGIN_REPO $m $(jq -r '.state | ascii_upcase' <<<"$F_ORIGIN") $MAIN_BRANCH"
        emit "ogh pr edit $m --repo $ORIGIN_REPO --add-label $ORIGIN_LABEL" ;;
      LABEL)
        c_elabel=$((c_elabel + 1))
        feat_parts+=("label the PR of $FEAT_BRANCH on $EOLIVELLI_REPO $PORTED_LABEL")
        ported_label_step
        new_step "$FEAT_BRANCH LABEL: comment \"Ported to datastax/cassandra: <origin PR URL>\" on its eolivelli PR and add the label $PORTED_LABEL"
        emit "comment_once \"$feat_n\" \"Ported to datastax/cassandra: $feat_url\""
        emit "gh pr edit \"$feat_n\" --repo $EOLIVELLI_REPO --add-label $PORTED_LABEL" ;;
      *) continue ;;
    esac
    end_step
  done

  # The titles and descriptions: of the open origin PRs that differ (BODY), then the numbers of the PRs opened by this
  # plan in the descriptions of those it opened (made with LATER_TEXT in their place).
  for n in ${rewrites[@]+"${rewrites[@]}"}; do
    m=$(ofield "$n" .number)
    write_texts "$n" final
    rewrite_list+=("#$m${TEXT_MARKS:+ (with the number(s) of the origin PR(s) of #${TEXT_MARKS// /, #})}")
    new_step "#$n BODY: rewrite ${P_BODY_WHAT[$n]} of origin PR #$m from eolivelli PR #$n, translated for $ORIGIN_REPO"
    emit "fork_lease $n $(fork_fp "$n")"
    emit "origin_lease $m $(origin_fp "$n")"
    emit "BODY_FILE=$(qv "$TEXT_FILE")"
    emit "TITLE=$(qs "$TEXT_TITLE")"
    for k in $TEXT_MARKS; do emit "fill_mark $k \"\$URL_$k\""; done
    emit 'public_text "$BODY_FILE" "$TITLE"'
    emit "ogh pr edit $m --repo $ORIGIN_REPO --title \"\$TITLE\" --body-file \"\$BODY_FILE\""
    emit 'rm -f "$BODY_FILE"; BODY_FILE=""'
    end_step
  done
  for n in ${fills[@]+"${fills[@]}"}; do
    write_texts "$n" final
    fill_list+=("#$n")
    new_step "#$n PORT (end): write the number(s) of the origin PR(s) of #${TEXT_MARKS// /, #}, opened by this plan, into the description of the origin PR of #$n"
    emit "fork_lease $n $(fork_fp "$n")"
    emit "M=\${URL_$n##*/}"
    emit "expect_pr $ORIGIN_REPO \"\$M\" OPEN $(qv "${P_DBASE[$n]}")"
    emit "BODY_FILE=$(qv "$TEXT_FILE")"
    emit "TITLE=$(qs "$TEXT_TITLE")"
    for k in $TEXT_MARKS; do emit "fill_mark $k \"\$URL_$k\""; done
    emit 'public_text "$BODY_FILE" "$TITLE"'
    emit "ogh pr edit \"\$M\" --repo $ORIGIN_REPO --title \"\$TITLE\" --body-file \"\$BODY_FILE\""
    emit 'rm -f "$BODY_FILE"; BODY_FILE=""'
    end_step
  done
  emit ''
  emit 'remove_texts'
  emit 'plan_done'
  PLAN_N_STEPS=$STEP_NO
  write_plan_file

  local parts=(${feat_parts[@]+"${feat_parts[@]}"}) s
  [[ $n_port -eq 0 ]] || parts+=("port $n_port (new PR(s) on $ORIGIN_REPO with label $ORIGIN_LABEL, drafts as drafts: ${ported[*]})")
  [[ $n_update -eq 0 ]] || parts+=("update $n_update (fast-forward)")
  [[ $n_restack -eq 0 ]] || parts+=("restack $n_restack")
  [[ $n_base -eq 0 ]] || parts+=("change the base of $n_base")
  [[ $n_move -eq 0 ]] || parts+=("move $n_move origin PR(s) from $MAIN_BRANCH to $FEAT_BRANCH (a base change, no close)")
  [[ $n_groups -eq 0 ]] || parts+=("retarget $n_groups stack(s) onto $TARGET_BRANCH ($n_group_prs PR(s), on both repositories)")
  [[ $n_olabel -eq 0 ]] || parts+=("add label $ORIGIN_LABEL to $n_olabel existing origin PR(s)")
  [[ "$label_create" != "yes" ]] || parts+=("create the label $PORTED_LABEL on $EOLIVELLI_REPO")
  [[ $n_label -eq 0 ]] || parts+=("label $n_label eolivelli PR(s) $PORTED_LABEL")
  # The texts last, as in the plan: after the pushes and base changes (and their force-pushes, named before them).
  local then_text=""
  if [[ ${#rewrite_list[@]} -gt 0 ]]; then
    then_text="; then rewrite the description and the title of ${#rewrite_list[@]} existing origin PR(s) from their eolivelli PR(s), translated for $ORIGIN_REPO: $(printf '%s, ' "${rewrite_list[@]}" | sed 's/, $//')"
  fi
  if [[ ${#fill_list[@]} -gt 0 ]]; then
    then_text+="; then write the numbers of the origin PRs this plan opens into the description(s) of the ${#fill_list[@]} origin PR(s) it opens for ${fill_list[*]}"
  fi
  [[ ${#parts[@]} -gt 0 ]] || parts=("no push, no base change, no label")
  s=$(printf '%s; ' "${parts[@]}")
  s="${s%; }"
  if [[ ${#nums[@]} -gt 0 ]]; then
    CONSENT="Run sync plan $plan_id on ${#nums[@]} PR(s) ($(printf '#%s ' "${nums[@]}" | sed 's/ $//'))"
  else
    CONSENT="Run sync plan $plan_id on no PR"
  fi
  if [[ -n "$ftoks" && -n "$FEAT_RETIRED" ]]; then
    CONSENT="$CONSENT and eolivelli $MAIN_BRANCH"
  elif [[ -n "$ftoks" ]]; then
    CONSENT="$CONSENT and the feature branch $FEAT_BRANCH"
  fi
  CONSENT="$CONSENT: $s"
  if [[ ${#force_list[@]} -gt 0 ]]; then
    CONSENT="$CONSENT; ${#force_list[@]} force-push(es) with lease: $(printf '%s, ' "${force_list[@]}" | sed 's/, $//')"
  else
    CONSENT="$CONSENT; no force-push"
  fi
  CONSENT="$CONSENT$then_text"
  for n in "${TOPO[@]}"; do
    [[ -n "${EVALUATED[$n]:-}" ]] || continue
    case "${P_CLASS[$n]}" in
      STOP|OWNER|SKIP)
        # Above a branch this plan rebases: it stays on the old commits, and the owner restacks it afterwards.
        l=$(lower_of "$n")
        hops=0
        while [[ -n "$l" && -z "${P_GROUP[$l]:-}" && "${P_CLASS[$l]:-}" != "ACT" && $hops -lt ${#ALL_NUMS[@]} ]]; do
          l=$(lower_of "$l")
          hops=$((hops + 1))
        done
        if [[ -n "$l" && -n "${P_GROUP[$l]:-}" && " ${nums[*]} " == *" $l "* ]]; then
          skipped+=("#$n ${P_CLASS[$n]} (above the rebased #$l: the owner restacks it after this plan)")
        else
          skipped+=("#$n ${P_CLASS[$n]}")
        fi ;;
    esac
  done
  if [[ "$F_CLASS" == "STOP" && -n "$FEAT_RETIRED" ]]; then
    skipped+=("$FEAT_BRANCH STOP")
  elif [[ "$F_CLASS" == "STOP" && -n "$F_BRANCH_OK" ]]; then
    skipped+=("the PRs of $FEAT_BRANCH against $MAIN_BRANCH STOP")
  elif [[ "$F_CLASS" == "STOP" || "$F_CLASS" == "OWNER" ]]; then
    skipped+=("$FEAT_BRANCH $F_CLASS")
  fi
  [[ ${#skipped[@]} -eq 0 ]] || CONSENT="$CONSENT; not touched: $(printf '%s, ' "${skipped[@]}" | sed 's/, $//')"
  CONSENT_DETAIL="$CONSENT. Proceed? (yes / no)"

  # The short consent, bound to the plan file by its hash (the plan script refuses to run under another one): the
  # writes counted by kind, on each repository; every step and the long text above are in the run directory.
  local of=0 ef=0 above=0 x eparts=()
  for x in ${force_list[@]+"${force_list[@]}"}; do
    case "$x" in origin\ *) of=$((of + 1)) ;; eolivelli\ *) ef=$((ef + 1)) ;; esac
  done
  c_obase=$((c_obase + n_base + n_move))
  c_onew=$((c_onew + n_port))
  c_opush=$((c_opush + n_update))
  c_olabel=$((c_olabel + n_olabel))
  c_elabel=$((c_elabel + n_label))
  CONSENT="yes, run sync plan $PLAN_HASH: $of force-push(es), $c_obase base change(s), ${#rewrite_list[@]} description"
  CONSENT+=" rewrite(s), $c_onew new PR(s)"
  # The PORT (end) steps: the numbers of the origin PRs this plan opens, written into the descriptions it wrote.
  [[ ${#fill_list[@]} -eq 0 ]] || CONSENT+=", ${#fill_list[@]} description fill(s)"
  [[ $c_opush -eq 0 ]] || CONSENT+=", $c_opush push(es) without force"
  [[ $c_olabel -eq 0 ]] || CONSENT+=", $c_olabel label(s)"
  CONSENT+=" on $ORIGIN_REPO"
  [[ $ef -eq 0 ]] || eparts+=("$ef force-push(es)")
  [[ $c_ebase -eq 0 ]] || eparts+=("$c_ebase base change(s)")
  [[ $c_epush -eq 0 ]] || eparts+=("$c_epush push(es) without force")
  [[ $c_enew -eq 0 ]] || eparts+=("$c_enew new PR(s)")
  [[ $c_elabel -eq 0 ]] || eparts+=("$c_elabel label(s) and link comment(s)")
  [[ "$label_create" != "yes" ]] || eparts+=("the label $PORTED_LABEL created")
  if [[ ${#eparts[@]} -gt 0 ]]; then
    CONSENT+="; $(printf '%s, ' "${eparts[@]}" | sed 's/, $//') on $EOLIVELLI_REPO"
  fi
  for x in ${skipped[@]+"${skipped[@]}"}; do
    [[ "$x" != *"above the rebased"* ]] || above=$((above + 1))
  done
  [[ ${#skipped[@]} -eq 0 ]] || CONSENT+="; ${#skipped[@]} not touched (STOP, OWNER or SKIP)"
  [[ $above -eq 0 ]] || CONSENT+=", $above of them left on old commits above a rebased stack"
}

# print_plan <feature steps: all, branch or none> <PR numbers>: generates and prints the plan (PLAN=, the steps,
# CONSENT=, RUN=), sets PLAN_STATE.
print_plan() {
  local fmode="$1" n t ftoks="" blocked=()
  shift
  if [[ "$fmode" == "all" ]]; then ftoks="$F_TOKENS"; elif [[ "$fmode" == "branch" ]]; then ftoks="$(feat_branch_tokens)"; fi
  for n in "$@"; do
    if [[ "$ORIGIN_API" == "curl" ]] && origin_writes "$n"; then
      blocked+=("#$n")
    fi
  done
  for t in $ftoks; do
    if [[ "$ORIGIN_API" == "curl" && "$ORIGIN_WRITES" == *" $t "* ]]; then
      blocked+=("$FEAT_BRANCH")
      break
    fi
    if [[ -n "$FEAT_RETIRED" && "$t" != "MAIN_FF" ]]; then
      # Never reached: the only action of a retired row is MAIN_FF.
      die "the row of the retired $FEAT_BRANCH has the action $t"
    fi
  done
  if [[ $# -eq 0 && -z "$ftoks" ]]; then
    PLAN_STATE=EMPTY
    echo "PLAN=EMPTY: no PR has an action to run."
    return 0
  fi
  if [[ ${#blocked[@]} -gt 0 ]]; then
    PLAN_STATE=BLOCKED
    echo "PLAN=BLOCKED: ${blocked[*]} must write to $ORIGIN_REPO, and gh cannot (SAML). The user must authorize the gh token for the $ORIGIN_OWNER organization first: ${SSO_URL:-see gh auth status}. Then make the plan again."
    return 0
  fi
  gen_plan "$fmode" "$@"
  PLAN_STATE=READY
  plan_out "PLAN=READY ($PLAN_N_STEPS step(s), in this order; step 0 re-checks every SHA, base and state read here"
}

# plan_out <first line without its end, in one or more words>: prints a plan made by gen_plan or merge_mode
# (PLAN_STEPS, CONSENT_DETAIL, CONSENT, PLAN_FILE, PLAN_HASH): all of it to plan.txt in the run directory; on stdout,
# the steps and the long consent text only with --verbose, then the short CONSENT line and the RUN line.
plan_out() {
  local first="$*"
  open_run_dir
  {
    echo "$first):"
    printf '%s\n' "${PLAN_STEPS[@]}"
    echo "CONSENT_DETAIL=$CONSENT_DETAIL"
    echo "CONSENT=$CONSENT"
    echo "RUN=bash $(qv "$PLAN_FILE") $PLAN_HASH"
  } >"$RUN_DIR/plan.txt"
  if [[ -n "$VERBOSE" ]]; then
    echo "$first):"
    printf '%s\n' "${PLAN_STEPS[@]}"
    echo "CONSENT_DETAIL=$CONSENT_DETAIL"
  else
    echo "$first; every step and the full text of the consent in $RUN_DIR/plan.txt)"
  fi
  echo "CONSENT=$CONSENT"
  echo "RUN=bash $(qv "$PLAN_FILE") $PLAN_HASH"
}

# ── --merge <n>: the squash merge of one PR into the feature branch ──────────────────────────────────────────────────

# Only on the owner's request, one PR per consent: the PR's origin peer is squash-merged into the feature branch on
# datastax/cassandra, then eolivelli's feature branch is fast-forwarded to the squash. Never part of a sync plan.

# The review threads of a PR (GraphQL: the REST API does not tell whether a thread is resolved).
MF_QUERY='query($owner: String!, $name: String!, $n: Int!) { repository(owner: $owner, name: $name) {'
MF_QUERY+=' pullRequest(number: $n) { reviewThreads(first: 100) { totalCount nodes { isResolved } } } } }'
# The facts of a PR the merge relies on, from the PR ($pr), its reviews ($rv), its review threads ($th), the check runs
# ($cr) and the commit statuses ($st) of its head; $me is the gh user, whose own reviews do not count. Of each reviewer
# only the last review that approves, requests changes or is dismissed counts, as on GitHub.
MF_JQ='$pr.head.sha as $h
  | ($rv | to_entries | map(.value + {i: .key})
     | map(select(.user != $me and (.state == "APPROVED" or .state == "CHANGES_REQUESTED" or .state == "DISMISSED")))
     | group_by(.user) | map(max_by(.i))) as $last
  | (($cr | map({name, s: (if .status != "completed" then "pending"
        elif (.conclusion == "success" or .conclusion == "neutral" or .conclusion == "skipped") then "green"
        else "failing" end)}))
     + ($st | map({name, s: (if .state == "success" then "green" elif .state == "pending" then "pending"
        else "failing" end)}))) as $ck
  | {number: $pr.number, title: $pr.title, body: ($pr.body // ""),
     state: (if $pr.merged_at then "merged" else $pr.state end), draft: ($pr.draft // false),
     base: $pr.base.ref, head: $pr.head.ref, head_sha: $h, author: ($pr.user.login // null),
     head_repo: ($pr.head.repo.full_name // null), mergeable: $pr.mergeable,
     mergeable_state: ($pr.mergeable_state // "unknown"),
     approved: [$last[] | select(.state == "APPROVED" and .commit_id == $h) | .user],
     approved_old: [$last[] | select(.state == "APPROVED" and .commit_id != $h)
       | "\(.user) at \((.commit_id // "")[0:10])"],
     changes: [$last[] | select(.state == "CHANGES_REQUESTED") | .user],
     threads: {total: ($th.totalCount // 0), unresolved: ([($th.nodes // [])[] | select(.isResolved | not)] | length)},
     checks: {state: (if any($ck[]; .s == "failing") then "failing" elif any($ck[]; .s == "pending") then "pending"
                      elif ($ck | length) > 0 then "green" else "none" end),
              count: ($ck | length), failing: ([$ck[] | select(.s == "failing") | .name] | unique),
              pending: ([$ck[] | select(.s == "pending") | .name] | unique)}}'
# What must not change between the consent and the merge: the lease of the merge plan.
MF_LEASE_JQ='{head_sha, base, state, title, approved, approved_old, changes, threads, checks}'
# merge_facts, defined here and copied as it is into the merge plan, so that both read the facts the same way.
MF_FN=$(cat <<'EOF'
# merge_facts <repo> <PR number> <gh user>: prints the facts of the PR (MF_JQ) as one JSON line; 1 when a read fails.
merge_facts() {
  local pr rv th cr st h
  pr=$(gh api "repos/$1/pulls/$2") || return 1
  h=$(jq -r '.head.sha' <<<"$pr") || return 1
  rv=$(gh api --paginate "repos/$1/pulls/$2/reviews?per_page=100" --jq '.[] | {user: .user.login, state, commit_id}') ||
    return 1
  th=$(gh api graphql --raw-field query="$MF_QUERY" --raw-field owner="${1%%/*}" --raw-field name="${1#*/}" \
    --field n="$2" --jq '.data.repository.pullRequest.reviewThreads') || return 1
  cr=$(gh api --paginate "repos/$1/commits/$h/check-runs?per_page=100" --jq '.check_runs[] | {name, status, conclusion}') ||
    return 1
  st=$(gh api --paginate "repos/$1/commits/$h/status?per_page=100" --jq '.statuses[] | {name: .context, state}') ||
    return 1
  rv=$(jq -cs . <<<"$rv") && cr=$(jq -cs . <<<"$cr") && st=$(jq -cs . <<<"$st") || return 1
  # The PR through stdin: with its body, it may be longer than an argument may be.
  jq -c --argjson rv "$rv" --argjson th "$th" --argjson cr "$cr" --argjson st "$st" --arg me "$3" \
    ". as \$pr | $MF_JQ" <<<"$pr"
}
EOF
)
eval "$MF_FN"
# The lines of a message that credit someone (or something) else: never in a squash message of this skill.
TRAILER_RE='^[[:space:]]*(co-authored-by|signed-off-by|co-developed-by|assisted-by|generated-by|helped-by)[[:space:]]*:'
TRAILER_RE+='|^[^[:alnum:]]*generated (with|by) \[[^]]*\]\(https?://'
# The merge states of GitHub under which a merge may go on (the checks are shown in the consent).
MERGEABLE_OK=" clean unstable has_hooks "

# strip_trailers: the text on stdin without its attribution lines (TRAILER_RE).
strip_trailers() { grep -viE "$TRAILER_RE" || true; }

# summary_of: the summary of the PR description on stdin: its first section (the text under its first heading, up to
# the next heading) when it starts with a heading, else its first paragraph. Trailing blanks dropped.
summary_of() {
  awk '
    !started && /^[[:space:]]*$/ { next }
    !started { started = 1; if ($0 ~ /^#+[[:space:]]/) { section = 1; next } }
    section && /^#+[[:space:]]/ { exit }
    !section && /^[[:space:]]*$/ { exit }
    section && !any && /^[[:space:]]*$/ { next }
    { print; any = 1 }' | sed -E 's/[[:space:]]+$//'
}

# merge_refuse <reason>: the merge is refused; nothing is planned.
merge_refuse() {
  echo "MERGE=REFUSED: $* (see REFERENCE.md#merge-refused)"
  rate_note
  exit 1
}

# list_or_none <words>: "a, b" or "none".
list_or_none() { if [[ -n "$*" ]]; then echo "${*// /, }"; else echo none; fi; }

# merge_mode: --merge <n>. Every precondition is checked here and again by the plan script right before the merge.
merge_mode() {
  local n="$CHECK_PR" head base sha title o ostate m ohead obase oauthor orepo feat mf x parent
  local mg ms approved approved_old changes t_total t_unres ck_state ck_count ck_fail ck_pend subject body
  local children children_list eol_children="" q atext ctext draft_text="" children_text lease plan_id created c
  local authors n_authors
  local -a warn=()
  [[ -z "$OLD_LAYOUT_TEXT" ]] || { old_layout_note; merge_refuse "$OLD_LAYOUT_TEXT"; }
  if [[ -z "${P_JSON[$n]+set}" ]]; then
    if [[ "$(jq -r '.number // ""' <<<"$F_EOL_PR")" == "$n" ]]; then
      if [[ -n "$FEAT_RETIRED" ]]; then
        merge_refuse "#$n is the PR of the feature branch $FEAT_BRANCH, retired on $RETIRED_DATE: this skill never merges it."
      fi
      merge_refuse "#$n is the PR of the feature branch $FEAT_BRANCH against $MAIN_BRANCH: this skill never merges it" \
        "(it is merged into $MAIN_BRANCH at the very end, by hand, once the series is complete)."
    fi
    merge_refuse "#$n is not an open $SOURCE_LABEL PR of $EOLIVELLI_REPO: this skill merges only a PR of the series."
  fi
  head="${P_BRANCH[$n]}"
  base="${P_BASE[$n]}"
  sha="${P_SHA[$n]}"
  title=$(jq -r '.title' <<<"${P_JSON[$n]}")
  echo "MERGE_PR=#$n $(jq -r .url <<<"${P_JSON[$n]}")"
  if [[ "$head" == "$INTEG_BRANCH" ]]; then
    merge_refuse "#$n is the integration PR ($INTEG_BRANCH): it is never merged."
  elif [[ "$head" == "$PREVIEW_BRANCH" ]]; then
    merge_refuse "#$n is the preview PR ($PREVIEW_BRANCH): it is never merged."
  elif is_private "$head" || is_private "$base"; then
    merge_refuse "#$n has a head or base among the project's own branches ($PRIVATE_GLOB): never on $ORIGIN_REPO."
  elif ! is_stack "$head"; then
    merge_refuse "#$n has the head $head, not a $STACK_TEXT branch: this skill merges only the PRs of the series."
  fi
  # The layout of 2026-12-17: the series targets main, and merging into main on datastax/cassandra is done by the
  # repository's maintainers, never by this skill. Refused before the PRs are evaluated.
  if [[ -n "$FEAT_RETIRED" ]]; then
    if [[ "$base" == "$MAIN_BRANCH" ]]; then
      merge_refuse "#$n has base $MAIN_BRANCH, and so does its origin PR once ported: merging into $MAIN_BRANCH on" \
        "$ORIGIN_REPO is done by the repository's maintainers, not by this skill (the feature branch $FEAT_BRANCH is" \
        "retired since $RETIRED_DATE); the next status shows the origin PR merged once they merge it."
    elif [[ "$base" == "$FEAT_BRANCH" ]]; then
      merge_refuse "#$n has base $FEAT_BRANCH, retired on $RETIRED_DATE (merged into $MAIN_BRANCH): the owner retargets" \
        "it to $MAIN_BRANCH; merging into $MAIN_BRANCH on $ORIGIN_REPO is done by the repository's maintainers, not by" \
        "this skill."
    fi
    merge_refuse "#$n has base $base: once the PR of that branch is merged into $MAIN_BRANCH by the" \
      "maintainers of $ORIGIN_REPO, the sync moves #$n onto $MAIN_BRANCH (RETARGET); merging into $MAIN_BRANCH is" \
      "theirs, not this skill's."
  fi

  # Every PR, as for the status: the PR's own row must be DONE (fully synced).
  for x in "${TOPO[@]}"; do evaluate "$x"; done
  post_rules
  o="${P_ORIGIN[$n]}"
  ostate=$(jq -r '.state // "none"' <<<"$o")
  m=$(jq -r '.number // ""' <<<"$o")
  ohead="${P_OBRANCH[$n]}"
  obase=$(jq -r '.base // ""' <<<"$o")
  oauthor=$(jq -r '.author // ""' <<<"$o")
  orepo=$(jq -r '.head_repo // ""' <<<"$o")
  [[ "$ostate" != "none" ]] || merge_refuse "#$n has no PR on $ORIGIN_REPO yet: it is synced first (a sync)."
  echo "ORIGIN_PR=#$m $(jq -r .url <<<"$o")"
  [[ "$ostate" != "merged" ]] || merge_refuse "origin PR #$m of #$n is already merged (into $obase)."
  [[ "$ostate" == "open" ]] || merge_refuse "origin PR #$m of #$n is $ostate."
  if [[ "$oauthor" != "$GH_LOGIN" || "$orepo" != "$ORIGIN_REPO" ]]; then
    merge_refuse "origin PR #$m is by ${oauthor:-unknown} with its head on ${orepo:-a deleted repository}: this skill" \
      "merges only the gh user's own PRs with their head on $ORIGIN_REPO."
  fi
  if [[ "$obase" != "$FEAT_BRANCH" ]]; then
    if is_stack "$obase" || [[ "$obase" == "$PREVIEW_BRANCH" ]]; then
      parent="${BY_HEAD[$obase]:-}"
      merge_refuse "origin PR #$m has base $obase, its parent's branch, not $FEAT_BRANCH: merge its parent first" \
        "(${parent:+#$parent, }$obase); only a PR whose base is $FEAT_BRANCH may be merged: once the parent is merged" \
        "and the sync has moved #$n onto $FEAT_BRANCH, check the merge of #$n again."
    elif [[ "$obase" == "$MAIN_BRANCH" ]]; then
      merge_refuse "origin PR #$m has base $MAIN_BRANCH: this skill never merges into $MAIN_BRANCH, only into" \
        "$FEAT_BRANCH; the sync moves it there first (BASE)."
    fi
    merge_refuse "origin PR #$m has base $obase, not $FEAT_BRANCH: only a PR whose base is $FEAT_BRANCH may be merged."
  fi
  [[ "$base" == "$FEAT_BRANCH" ]] ||
    merge_refuse "#$n has base $base on $EOLIVELLI_REPO, not $FEAT_BRANCH: the two PRs differ; sync it first."
  if [[ "${P_CLASS[$n]}" != "DONE" ]]; then
    merge_refuse "#$n is not fully synced (NEXT $(next_of "$n"): ${P_TEXT[$n]}): only a PR whose origin branch holds" \
      "the eolivelli head, with both labels, is merged; sync it first, then check the merge again."
  fi
  feat="$ORIGIN_FEAT_SHA"
  if [[ -z "$F_BRANCH_OK" || -z "$feat" || "$EOL_FEAT_SHA" != "$feat" ]]; then
    merge_refuse "$FEAT_BRANCH differs on the two repositories (eolivelli ${EOL_FEAT_SHA:-none}, origin" \
      "${feat:-none}; its row: $F_CLASS): the sync brings them level first, then check the merge again."
  fi
  have_commit "$feat"
  is_ancestor "$feat" "$sha"
  [[ "$ANC" == "yes" ]] ||
    merge_refuse "#$n does not contain the head ${feat:0:10} of $FEAT_BRANCH: its squash would not be its head's tree;" \
      "the owner rebases $head onto $FEAT_BRANCH on $EOLIVELLI_REPO first, then the sync (RESTACK), then check again."
  [[ "${ORIGIN_SHA_OF[$ohead]:-}" == "$sha" ]] ||
    merge_refuse "origin $ohead is at ${ORIGIN_SHA_OF[$ohead]:-nothing}, not at the eolivelli head ${sha:0:10}; sync first."

  # The PR on GitHub: its state, its reviews, its review threads, its checks, whether it can be merged.
  mf=$(merge_facts "$ORIGIN_REPO" "$m" "$GH_LOGIN") || die "cannot read $ORIGIN_REPO#$m (its reviews, review threads and checks)."
  [[ "$(jq -r .head_sha <<<"$mf")" == "$sha" ]] ||
    merge_refuse "GitHub says the head of origin PR #$m is $(jq -r '.head_sha[0:10]' <<<"$mf"), not ${sha:0:10}: GitHub has" \
      "not caught up (normal for a minute after a push); check the merge again in a minute."
  [[ "$(jq -r '.state + " " + .base' <<<"$mf")" == "open $FEAT_BRANCH" ]] ||
    merge_refuse "origin PR #$m is now $(jq -r '.state + ", base " + .base' <<<"$mf"): it changed while reading; run again."
  mg=$(jq -r '.mergeable' <<<"$mf")
  ms=$(jq -r '.mergeable_state' <<<"$mf")
  if [[ "$mg" == "false" || "$ms" == "dirty" ]]; then
    merge_refuse "origin PR #$m has conflicts with $FEAT_BRANCH (GitHub: not mergeable, $ms): the owner resolves them first."
  elif [[ "$mg" != "true" || "$ms" == "unknown" ]]; then
    merge_refuse "GitHub has not computed yet whether origin PR #$m can be merged (mergeable $mg, $ms): check the merge" \
      "again in a minute."
  elif [[ "$ms" == "behind" ]]; then
    merge_refuse "origin PR #$m is behind $FEAT_BRANCH (GitHub: behind): the owner rebases it first."
  elif [[ "$ms" == "blocked" ]]; then
    merge_refuse "GitHub blocks the merge of origin PR #$m (mergeable state blocked: a rule of the branch); tell the user."
  elif [[ "$MERGEABLE_OK" != *" $ms "* && "$ms" != "draft" ]]; then
    merge_refuse "origin PR #$m has the mergeable state $ms, which this skill does not merge; tell the user."
  fi
  approved=$(jq -r '.approved | join(" ")' <<<"$mf")
  approved_old=$(jq -r '.approved_old | join(", ")' <<<"$mf")
  changes=$(jq -r '.changes | join(" ")' <<<"$mf")
  t_total=$(jq -r '.threads.total' <<<"$mf")
  t_unres=$(jq -r '.threads.unresolved' <<<"$mf")
  ck_state=$(jq -r '.checks.state' <<<"$mf")
  ck_count=$(jq -r '.checks.count' <<<"$mf")
  ck_fail=$(jq -r '.checks.failing | join(", ")' <<<"$mf")
  ck_pend=$(jq -r '.checks.pending | join(", ")' <<<"$mf")
  [[ "$t_total" -le 100 ]] ||
    merge_refuse "origin PR #$m has $t_total review threads, more than this skill reads (100): the owner checks it by hand."
  [[ -n "$approved" || -n "$approved_old" ]] ||
    merge_refuse "origin PR #$m has no approving review (by someone else than $GH_LOGIN): nothing is merged without one."

  # The squash message: the owner's file, else the PR title with " (#<m>)" (as GitHub does) and the summary of its
  # description. No attribution trailers.
  if [[ -n "$MERGE_MSG_TEXT" ]]; then
    subject=$(head -n 1 <<<"$MERGE_MSG_TEXT" | strip_trailers | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//')
    body=$(tail -n +2 <<<"$MERGE_MSG_TEXT" | strip_trailers | sed -E 's/[[:space:]]+$//' | sed -e '/./,$!d')
  else
    subject="$(jq -r .title <<<"$mf") (#$m)"
    body=$(jq -r .body <<<"$mf" | tr -d '\r' | strip_trailers | summary_of)
  fi
  [[ -n "$subject" ]] || merge_refuse "the message file $MERGE_MSG_FILE has no subject (its first line)."
  [[ -n "$body" ]] || body="Pull request #$m."
  # The same guard as for a title or a description written on datastax/cassandra.
  if public_problem "$subject"$'\n'"$body"; then
    merge_refuse "the squash message $PUB_WHY (in the line \"$PUB_LINE\"): the owner rewords it (the PR title or" \
      "description on $EOLIVELLI_REPO, which the sync then copies, or a message file with --merge-message)."
  fi

  # The origin PRs stacked on the branch (GitHub gives them base the feature branch when it deletes the branch), and
  # the eolivelli PRs stacked on it (the next sync rebases them: RETARGET).
  q=$(jq -rn --arg b "$ohead" '$b | @uri')
  x=$(origin_get "repos/$ORIGIN_REPO/pulls?base=$q&state=open&per_page=100")
  children=$(jq -r '.[].number' <<<"$x" | sort -n | paste -sd' ' -)
  children_list=none
  if [[ -n "$children" ]]; then children_list="#${children// / #}"; fi
  for x in "${TOPO[@]}"; do
    if [[ "${P_BASE[$x]}" == "$head" ]]; then eol_children="$eol_children #$x"; fi
  done
  eol_children="${eol_children# }"

  # The consent: every fact, and every reason for caution said in words.
  if [[ -n "$approved" ]]; then
    atext="approved at the head commit by $(list_or_none "$approved")"
    [[ -z "$approved_old" ]] || atext="$atext (and at an older commit only by $approved_old)"
  else
    atext="NOT approved at the head commit: approved only at an older commit ($approved_old)"
    warn+=("the approval is only at an older commit")
  fi
  if [[ -n "$changes" ]]; then
    atext="$atext; changes requested by $(list_or_none "$changes"), not dismissed"
    warn+=("changes requested")
  fi
  if [[ "$t_unres" -gt 0 ]]; then
    atext="$atext; $t_unres unresolved review thread(s)"
    warn+=("$t_unres unresolved review thread(s)")
  fi
  if [[ -z "$changes" && "$t_unres" -eq 0 ]]; then atext="$atext; no changes requested, no unresolved review thread"; fi
  case "$ck_state" in
    green) ctext="checks green ($ck_count)" ;;
    failing) ctext="checks FAILING ($ck_fail)"; warn+=("failing checks") ;;
    pending) ctext="checks PENDING ($ck_pend)"; warn+=("pending checks") ;;
    *) ctext="no checks reported on the head" ;;
  esac
  if [[ "$(jq -r .draft <<<"$mf")" == "true" ]]; then draft_text="mark it ready for review first (it is a draft); "; fi
  if [[ -n "$eol_children" ]]; then
    children_text="the PRs stacked on $ohead ($eol_children) are not rebased by this plan: the next sync rebases them"
    children_text+=" onto the new $FEAT_BRANCH (RETARGET)"
  else
    children_text="no PR is stacked on $ohead"
  fi
  # The squash is authored by the gh user alone and holds no attribution line: other authors are not credited.
  authors=$(cut -f2 <<<"${P_GITLOG[$n]}" | sed '/^$/d' | LC_ALL=C tr 'A-Z' 'a-z' | LC_ALL=C sort -u)
  n_authors=$(sed '/^$/d' <<<"$authors" | wc -l)
  authors=$(paste -sd, - <<<"$authors" | sed 's/,/, /g')
  if [[ "$n_authors" -gt 1 ]]; then warn+=("commits by $n_authors authors, the squash by $GH_LOGIN alone"); fi
  lease=$(jq -c "$MF_LEASE_JQ" <<<"$mf")

  echo "TITLE=$title"
  echo "DRAFT=$(jq -r 'if .draft then "yes (on origin: the plan marks it ready for review first)" else "no" end' <<<"$mf")"
  echo "BASE=$FEAT_BRANCH"
  echo "HEAD_BRANCH=$ohead"
  echo "HEAD_SHA=$sha"
  echo "FEATURE_HEAD=$feat (the same on both repositories, contained in the head)"
  echo "APPROVALS=at the head: $(list_or_none "$approved"); at an older commit only: ${approved_old:-none};" \
    "changes requested: $(list_or_none "$changes")"
  echo "REVIEW_THREADS=$t_unres unresolved of $t_total"
  echo "CHECKS=$ck_state ($ck_count): failing ${ck_fail:-none}; pending ${ck_pend:-none}"
  echo "MERGEABLE=yes ($ms)"
  echo "CHILDREN=origin PR(s) with base $ohead: $children_list; eolivelli PR(s) stacked on it: ${eol_children:-none}"
  echo "AUTHORS=${authors:-none} (the squash is authored by the gh user $GH_LOGIN alone, with no attribution line)"
  echo "SQUASH_SUBJECT=$subject"
  echo "SQUASH_BODY_BEGIN"
  printf '%s\n' "$body"
  echo "SQUASH_BODY_END"

  # The plan script.
  plan_id="$(date +%Y%m%d-%H%M%S)-$$"
  created=$(date +%s)
  PLAN_FILE="$WORK_DIR/plan-$plan_id.sh"
  PLAN_LINES=(); PLAN_STEPS=(); STEP_NO=0
  emit_plan_header
  emit "ORIGIN=$ORIGIN_REPO"
  emit "M=$m"
  emit "N=$n"
  emit "ME=$(qv "$GH_LOGIN")"
  emit "HEAD_SHA=$sha"
  emit "HEAD_BRANCH=$(qv "$ohead")"
  emit "HEAD_Q=$(qv "$q")"
  emit "FEAT=$FEAT_BRANCH"
  emit "FEAT_SHA=$feat"
  emit "MSG_TITLE=$(qs "$subject")"
  emit "MSG_BODY=$(qs "$body")"
  emit "MF_QUERY=$(qs "$MF_QUERY")"
  emit "MF_JQ=$(qs "$MF_JQ")"
  emit "MF_LEASE_JQ=$(qs "$MF_LEASE_JQ")"
  emit "MF_LEASE=$(qs "$lease")"
  emit "CHILDREN=$(qs "$children")"
  emit "TRAILER_RE=$(qs "$TRAILER_RE")"
  emit "SQUASH=''"
  emit "$MF_FN"
  emit '# origin_children: the open origin PRs with base the head branch, by number.'
  emit 'origin_children() {'
  emit '  gh api --paginate "repos/$ORIGIN/pulls?base=$HEAD_Q&state=open&per_page=100" --jq '"'"'.[].number'"'"' | sort -n | paste -sd" " -'
  emit '}'
  emit '# merge_lease: the PR, its reviews, review threads and checks, and the PRs stacked on it, as the consent said.'
  emit 'merge_lease() {'
  emit '  local mf got ch'
  emit '  mf=$(merge_facts "$ORIGIN" "$M" "$ME") || fail "cannot read $ORIGIN#$M (its reviews, review threads and checks)"'
  emit '  got=$(jq -c "$MF_LEASE_JQ" <<<"$mf") || fail "jq cannot read the facts of $ORIGIN#$M"'
  emit '  [[ "$got" == "$MF_LEASE" ]] || fail "LEASE: the state, reviews, review threads or checks of $ORIGIN#$M changed since the consent (now $got; at the consent $MF_LEASE): make a new merge plan and ask the consent again."'
  emit '  ch=$(origin_children) || fail "cannot list the PRs of $ORIGIN with base $HEAD_BRANCH"'
  emit '  [[ "$ch" == "$CHILDREN" ]] || fail "LEASE: the open PRs of $ORIGIN with base $HEAD_BRANCH are now ${ch:-none}, at the consent ${CHILDREN:-none}: make a new merge plan."'
  emit '}'
  emit '# merge_ready: right before the merge, GitHub must say the PR can be merged, at the agreed head and base.'
  emit 'merge_ready() {'
  emit '  local i got mg ms hs st bs'
  emit '  for i in 1 2 3 4 5 6 7 8 9 10; do'
  emit '    got=$(gh api "repos/$ORIGIN/pulls/$M" --jq '"'"'"\(.mergeable) \(.mergeable_state) \(.head.sha) \(.state) \(.base.ref)"'"'"') || fail "cannot read $ORIGIN#$M"'
  emit '    [[ ( "$got" == "null "* || "$got" == *" unknown "* ) && $i -lt 10 ]] || break'
  emit '    sleep 3'
  emit '  done'
  emit '  read -r mg ms hs st bs <<<"$got"'
  emit '  [[ "$st" == open && "$bs" == "$FEAT" ]] || fail "LEASE: $ORIGIN#$M is now $st with base $bs: it changed since the consent; nothing was merged."'
  emit '  [[ "$hs" == "$HEAD_SHA" ]] || fail "LEASE: the head of $ORIGIN#$M is now ${hs:0:10}, not ${HEAD_SHA:0:10}: someone pushed after the consent; nothing was merged."'
  emit '  [[ "$mg" == true ]] || fail "NOT_MERGEABLE: GitHub says $ORIGIN#$M cannot be merged now (mergeable $mg, $ms); nothing was merged."'
  emit "  [[ $(qv "$MERGEABLE_OK") == *\" \$ms \"* ]] || fail \"NOT_MERGEABLE: GitHub says \$ORIGIN#\$M is \$ms now; nothing was merged.\""
  emit '}'
  emit '# verify_fail <reason>: the squash is not what was agreed: stop, nothing else is done.'
  emit 'verify_fail() {'
  emit '  fail "MERGE_VERIFY: $*. The PR is merged on $ORIGIN (squash $SQUASH), but nothing else was done: eolivelli $FEAT was not fast-forwarded; tell the owner."'
  emit '}'
  emit '# child_report <origin PR>: its base after the merge.'
  emit 'child_report() {'
  emit '  local got'
  emit '  got=$(gh pr view "$1" --repo "$ORIGIN" --json state,baseRefName --jq '"'"'.state + " " + .baseRefName'"'"') || fail "cannot read $ORIGIN#$1"'
  emit '  if [[ "$got" == "OPEN $FEAT" ]]; then'
  emit '    say "CHILD #$1 base $FEAT: retargeted by GitHub"'
  emit '  else'
  emit '    say "CHILD #$1 $got: not retargeted (yet); the RETARGET of the next sync gives it base $FEAT"'
  emit '  fi'
  emit '}'
  emit "expect_ref eolivelli $FEAT_BRANCH $feat"
  emit "expect_ref origin $FEAT_BRANCH $feat"
  emit "expect_ref eolivelli $head $sha"
  emit "expect_ref origin $ohead $sha"
  emit "expect_pr $EOLIVELLI_REPO $n OPEN $FEAT_BRANCH"
  emit "expect_pr $ORIGIN_REPO $m OPEN $FEAT_BRANCH"
  emit "have $sha"
  emit "have $feat"
  emit 'merge_lease'
  emit 'step_ok'
  if [[ -n "$draft_text" ]]; then
    new_step "origin PR #$m is a draft: mark it ready for review"
    emit 'gh pr ready "$M" --repo "$ORIGIN"'
    end_step
  fi
  new_step "squash-merge origin PR #$m into $FEAT_BRANCH (merge method squash, pinned to the head ${sha:0:10}, the agreed subject and body)"
  emit 'merge_ready'
  emit 'MERGE_ERR=$(mktemp)'
  emit 'if ! OUT=$(gh api --method PUT "repos/$ORIGIN/pulls/$M/merge" --raw-field merge_method=squash --raw-field sha="$HEAD_SHA" --raw-field commit_title="$MSG_TITLE" --raw-field commit_message="$MSG_BODY" 2>"$MERGE_ERR"); then'
  emit '  fail "MERGE_REFUSED: GitHub did not merge $ORIGIN#$M: $(tr "\n" " " <"$MERGE_ERR") $(tr "\n" " " <<<"$OUT")(the merge is pinned to the head ${HEAD_SHA:0:10}: a push to $HEAD_BRANCH after the consent makes GitHub refuse it). Nothing was merged."'
  emit 'fi'
  emit 'rm -f "$MERGE_ERR"'
  emit 'SQUASH=$(jq -r "if .merged == true then .sha else empty end" <<<"$OUT" 2>/dev/null || true)'
  emit '[[ "$SQUASH" =~ ^[0-9a-f]{40}$ ]] || fail "MERGE_UNKNOWN: GitHub answered: $(tr "\n" " " <<<"$OUT"); check $ORIGIN#$M by hand and tell the owner."'
  emit 'say "MERGED $ORIGIN#$M squash $SQUASH"'
  end_step
  new_step "verify the squash: origin $FEAT_BRANCH is a new commit on ${feat:0:10} (its only parent) with the tree of ${sha:0:10}, the agreed subject and no attribution trailer"
  emit 'git -C "$REPO" fetch --quiet --no-write-fetch-head origin "+refs/heads/$FEAT:refs/remotes/origin/$FEAT" || verify_fail "git fetch of origin $FEAT failed"'
  emit 'ref_at origin "$FEAT"'
  emit '[[ "$REF" == "$SQUASH" ]] || verify_fail "origin $FEAT is at $REF, not at the squash GitHub reported"'
  emit 'git -C "$REPO" cat-file -e "$SQUASH^{commit}" || verify_fail "the squash is not in the local repository after the fetch"'
  emit 'GOT=$(git -C "$REPO" rev-list --parents -n 1 "$SQUASH")'
  emit '[[ "$GOT" == "$SQUASH $FEAT_SHA" ]] || verify_fail "the squash does not have the previous head ${FEAT_SHA:0:10} of $FEAT as its only parent (parents: ${GOT#* })"'
  emit '[[ "$(git -C "$REPO" rev-parse "$SQUASH^{tree}")" == "$(git -C "$REPO" rev-parse "$HEAD_SHA^{tree}")" ]] || verify_fail "the tree of the squash differs from the tree of the PR head ${HEAD_SHA:0:10}"'
  emit '[[ "$(git -C "$REPO" log -1 --format=%s "$SQUASH")" == "$MSG_TITLE" ]] || verify_fail "the subject of the squash is not the agreed one"'
  emit 'GOT=$(git -C "$REPO" log -1 --format=%B "$SQUASH" | grep -ciE "$TRAILER_RE" || true)'
  emit '[[ "$GOT" == 0 ]] || verify_fail "the squash message has $GOT attribution line(s)"'
  emit 'say "SQUASH_OK $SQUASH: parent ${FEAT_SHA:0:10}, the tree of ${HEAD_SHA:0:10}," \'
  emit '  "author $(git -C "$REPO" log -1 --format="%an <%ae>" "$SQUASH")"'
  end_step
  new_step "fast-forward eolivelli $FEAT_BRANCH ${feat:0:10} to the squash (no force)"
  emit 'expect_ref eolivelli "$FEAT" "$FEAT_SHA"'
  emit 'git -C "$REPO" push eolivelli "$SQUASH:refs/heads/$FEAT"'
  emit 'say "FEAT_FF_OK eolivelli $FEAT ${SQUASH:0:10}"'
  end_step
  new_step "report the branch $ohead on origin and the origin PRs that had it as base ($children_list)"
  emit 'ref_at origin "$HEAD_BRANCH"'
  emit 'if [[ "$REF" == none ]]; then'
  emit '  say "HEAD_BRANCH_DELETED $HEAD_BRANCH (by GitHub)"'
  emit 'else'
  emit '  say "HEAD_BRANCH_KEPT $HEAD_BRANCH at ${REF:0:10}"'
  emit 'fi'
  for c in $children; do emit "child_report $c"; done
  end_step
  emit ''
  emit "say \"MERGE_DONE #$n: $ORIGIN_REPO#$m squash-merged into $FEAT_BRANCH as \$SQUASH;\" \\"
  emit "  \"eolivelli $FEAT_BRANCH fast-forwarded to it\""
  if [[ -n "$eol_children" ]]; then
    emit "say $(qs "RESTACK_NEEDED: the PRs stacked on $head ($eol_children) still hold its original commits: the") \\"
    emit "  $(qs "series is restacked onto the new $FEAT_BRANCH before anything else; the next status shows them") \\"
    emit "  $(qs "RETARGET, and a sync plan (after the owner's yes) rebases them on both repositories.")"
  fi
  emit 'plan_done'
  PLAN_N_STEPS=$STEP_NO
  write_plan_file

  CONSENT="Merge plan $plan_id"
  local despite=""
  if [[ ${#warn[@]} -gt 0 ]]; then
    despite=" DESPITE $(printf '%s, ' "${warn[@]}" | sed 's/, $//')"
    CONSENT="$CONSENT$despite"
  fi
  CONSENT="$CONSENT: squash-merge origin PR #$m (eolivelli #$n, \"$title\") into $FEAT_BRANCH on $ORIGIN_REPO, pinned to"
  CONSENT="$CONSENT the head ${sha:0:10} of $ohead; $atext; $ctext; no conflicts; ${draft_text}squash commit subject"
  CONSENT="$CONSENT \"$subject\", with the body printed above (merge method squash, by the gh user $GH_LOGIN); then"
  CONSENT="$CONSENT verify the squash and fast-forward eolivelli $FEAT_BRANCH to it (no force); $children_text; no other"
  CONSENT_DETAIL="$CONSENT PR is merged, no force-push. Proceed? (yes / no)"
  CONSENT="yes, merge #$n at ${sha:0:10} into $FEAT_BRANCH as plan $PLAN_HASH$despite"
  [[ -z "$draft_text" ]] || CONSENT+="; marking it ready for review first"
  CONSENT+="; then fast-forward eolivelli $FEAT_BRANCH to the squash"
  plan_out "MERGE=READY ($PLAN_N_STEPS step(s), in this order; step 0 re-checks every SHA, base, review, review" \
    "thread and check read here"
  rate_note
  exit 0
}

# ── --check <n> ──────────────────────────────────────────────────────────────────────────────────────────────────────

evaluate_feat

if [[ "$MODE" == "merge" ]]; then
  merge_mode
fi

if [[ "$MODE" == "check" ]]; then
  if [[ -z "${P_JSON[$CHECK_PR]+set}" ]]; then
    PR=$(gh pr view "$CHECK_PR" --repo "$EOLIVELLI_REPO" --json "$EOL_FIELDS" 2>"$TMP/gh.err") ||
      die "cannot read $EOLIVELLI_REPO#$CHECK_PR: $(tr '\n' ' ' <"$TMP/gh.err")"
    [[ $(jq -r '.state' <<<"$PR") == "OPEN" ]] || die "$EOLIVELLI_REPO#$CHECK_PR is not open."
    die "$EOLIVELLI_REPO#$CHECK_PR does not carry the label $SOURCE_LABEL."
  fi
  # Evaluate the PR and its lower PRs, bottom first.
  CHAIN=("$CHECK_PR")
  declare -A SEEN=(["$CHECK_PR"]=1)
  c="$CHECK_PR"
  while :; do
    l=$(lower_of "$c")
    [[ -n "$l" && -z "${SEEN[$l]:-}" ]] || break
    CHAIN=("$l" "${CHAIN[@]}")
    SEEN[$l]=1
    c="$l"
  done
  # The rules of the preview branch look at every PR.
  if [[ -n "${BY_HEAD[$PREVIEW_BRANCH]:-}" ]]; then
    for n in "${TOPO[@]}"; do SEEN[$n]=1; done
  fi
  for n in "${TOPO[@]}"; do
    if [[ -n "${SEEN[$n]:-}" ]]; then evaluate "$n"; fi
  done
  # A RETARGET root moves its whole stack: evaluate the PRs above it too.
  INCLUDED=()
  if [[ "${P_GROUP[$CHECK_PR]:-}" == "$CHECK_PR" ]]; then
    declare -A ABOVE=(["$CHECK_PR"]=1)
    for n in "${TOPO[@]}"; do
      l=$(lower_of "$n")
      if [[ -n "$l" && -n "${ABOVE[$l]:-}" && -z "${ABOVE[$n]:-}" ]]; then
        ABOVE[$n]=1
        if [[ -z "${EVALUATED[$n]:-}" ]]; then evaluate "$n"; fi
      fi
    done
    for n in "${TOPO[@]}"; do
      if [[ "${P_GROUP[$n]:-}" == "$CHECK_PR" ]]; then INCLUDED+=("$n"); fi
    done
  fi

  post_rules
  N="$CHECK_PR"
  L=$(lower_of "$N")
  if [[ "${P_CLASS[$N]}" == "ACT" && -n "${P_GROUP[$N]:-}" && "${P_GROUP[$N]}" != "$N" ]]; then
    P_CLASS[$N]=WAIT
    P_TEXT[$N]="it moves with the RETARGET of #${P_GROUP[$N]}: run the check of #${P_GROUP[$N]} (it covers the PRs above"
    P_TEXT[$N]+=" it), or sync all."
  elif [[ "${P_CLASS[$N]}" == "ACT" && -n "$L" && -z "${P_GROUP[$N]:-}" ]] && origin_syncs "$L"; then
    P_CLASS[$N]=WAIT
    P_TEXT[$N]="its lower PR #$L must be synced first (NEXT $(next_of "$L")): run the check of #$L first, or sync"
    P_TEXT[$N]+=" all."
  fi
  [[ ${#INCLUDED[@]} -gt 0 ]] || INCLUDED=("$N")

  GIT_LOG="${P_GITLOG[$N]}"
  echo "PR=#$N $(jq -r .url <<<"${P_JSON[$N]}")"
  echo "TITLE=$(jq -r .title <<<"${P_JSON[$N]}")"
  echo "DRAFT=$(jq -r '.isDraft | if . then "yes" else "no" end' <<<"${P_JSON[$N]}")"
  echo "HEAD_BRANCH=${P_BRANCH[$N]}"
  echo "HEAD_SHA=${P_SHA[$N]}"
  echo "EOLIVELLI_BASE=${P_BASE[$N]}"
  echo "COMMITS (git log eolivelli/${P_BASE[$N]}..eolivelli/${P_BRANCH[$N]}):"
  print_log "$GIT_LOG"
  [[ -z "${P_AUTHOR_TEXT[$N]}" ]] || echo "${P_AUTHOR_TEXT[$N]}"
  echo "AUTHOR_CHECK=${P_AUTHOR[$N]} ($(cut -f1 <<<"$GIT_LOG" | sed '/^$/d' | wc -l) commit(s), every author email at $AUTHOR_DOMAIN, no co-authors)"
  O="${P_ORIGIN[$N]}"
  if [[ "$O" != "null" ]]; then
    echo "ORIGIN_PR=#$(jq -r .number <<<"$O") $(jq -r .state <<<"$O") base $(jq -r .base <<<"$O") head $(jq -r '.head_sha[0:10]' <<<"$O") (matched by $(jq -r '.origin_pr.matched_by' <<<"${P_EVAL[$N]}")) $(jq -r .url <<<"$O")"
    echo "ORIGIN_LABEL=$(jq -r --arg l "$ORIGIN_LABEL" 'if any(.labels[]; . == $l) then "yes" else "no" end' <<<"$O") ($ORIGIN_LABEL on the origin PR)"
  else
    echo "ORIGIN_PR=none (searched by branch and by title, open, merged and closed)"
  fi
  echo "ORIGIN_BRANCH_SHA=${P_OLEASE[$N]}"
  if [[ -n "${P_LOWER[$N]}" ]]; then
    echo "LOWER=$(jq -r '.lower | "\(.branch) eolivelli PR \(.eolivelli_pr // "none") origin PR \(if .origin_pr == null then "none" else "#\(.origin_pr.number) \(.origin_pr.state) base \(.origin_pr.base) head \(.origin_pr.head_sha[0:10])" end)"' <<<"${P_EVAL[$N]}")"
  fi
  echo "ORIGIN_BASE=${P_DBASE[$N]:-none}"
  echo "FEATURE=$FEAT_BRANCH $(jq -r .next <<<"$(feat_json)"): $F_TEXT"

  NEXT=$(next_of "$N")
  if [[ "${P_CLASS[$N]}" == "ACT" && "$ORIGIN_API" == "curl" ]]; then
    for n in "${INCLUDED[@]}"; do
      if origin_writes "$n"; then
        NEXT=STOP
        P_TEXT[$N]="$(next_of "$N") is blocked: gh cannot write to $ORIGIN_REPO (SAML). The user must authorize the gh token for the $ORIGIN_OWNER organization first: ${SSO_URL:-see gh auth status}. Then run the check again."
        break
      fi
    done
  fi
  echo "NEXT=$NEXT: ${P_TEXT[$N]}"
  if [[ -z "$VERBOSE" && " STOP OWNER SKIP WAIT " == *" $NEXT "* ]]; then
    echo "SEE=REFERENCE.md#$(row_anchor "$NEXT" "${P_TEXT[$N]}")"
  fi
  if [[ -n "${P_OWNER_CMD[$N]}" ]]; then
    echo "OWNER_COMMAND=${P_OWNER_CMD[$N]}"
    echo "  (for the owner only: tell it to the user; never run it in this skill)"
  fi
  if [[ -n "${P_OWNER_STEPS[$N]}" ]]; then
    echo "OWNER_STEPS=${P_OWNER_STEPS[$N]}"
    echo "  (for the owner only: tell them to the user; never do them in this skill)"
  fi
  old_layout_note
  if [[ "$NEXT" != "STOP" && "${P_CLASS[$N]}" == "ACT" ]]; then
    # The steps of the feature branch itself go with the PRs that need it on origin; its own PRs only with sync all.
    FMODE=none
    for n in "${INCLUDED[@]}"; do
      if needs_feat "$n" && [[ -n "$F_BRANCH_OK" && -n "$(feat_branch_tokens)" ]]; then FMODE=branch; fi
    done
    if [[ -z "$VERBOSE" ]]; then
      # The texts of this plan's PORT and BODY steps: every text in texts.txt, a short line each on stdout.
      open_run_dir
      body_diff >"$RUN_DIR/texts.txt"
      KEEP=()
      for st in ${BD_STATS[@]+"${BD_STATS[@]}"}; do
        n="${st%% *}"
        if [[ " ${INCLUDED[*]} " == *" ${n#\#} "* ]]; then KEEP+=("$st"); fi
      done
      BD_STATS=(${KEEP[@]+"${KEEP[@]}"})
      print_texts
    fi
    print_plan "$FMODE" "${INCLUDED[@]}"
  fi
  rate_note
  [[ "$NEXT" != "STOP" ]] || exit 1
  exit 0
fi

# ── status / --json / --plan: every PR ───────────────────────────────────────────────────────────────────────────────

for n in "${TOPO[@]}"; do
  evaluate "$n"
done
post_rules

# The feature branch's row first, then the PRs, base before upper.
RESULTS=$({ feat_json; for n in "${TOPO[@]}"; do echo "${P_EVAL[$n]}"; done; } | jq -cs '.')
PR_RESULTS=$(jq -c 'map(select(.kind != "feature"))' <<<"$RESULTS")

if [[ "$MODE" == "json" ]]; then
  jq '.' <<<"$RESULTS"
  old_layout_note stderr
  rate_note
  exit 0
fi

# Every other mode: the full table and every text to the run directory.
open_run_dir
print_table >"$RUN_DIR/status.txt"
body_diff >"$RUN_DIR/texts.txt"

if [[ "$MODE" == "bodydiff" ]]; then
  if [[ -n "$VERBOSE" ]]; then
    cat "$RUN_DIR/texts.txt"
  else
    echo "RUN_DIR=$RUN_DIR (texts.txt: every diff of a description, every text of a new PR)"
    print_texts
    grep '^BODY_REFUSED ' "$RUN_DIR/texts.txt" || true
    echo "$BD_SUMMARY"
  fi
  rate_note
  exit 0
fi

if [[ -n "$VERBOSE" ]]; then
  cat "$RUN_DIR/status.txt"
else
  print_summary
fi

if [[ "$MODE" == "plan" ]]; then
  ACTS=()
  for n in "${TOPO[@]}"; do
    if [[ "${P_CLASS[$n]}" == "ACT" ]]; then ACTS+=("$n"); fi
  done
  [[ -z "$VERBOSE" ]] || echo ""
  # A row that is a STOP for its PRs only (its branch part fine) still moves the branch: the PRs above need it.
  FMODE=none
  if [[ "$F_CLASS" == "ACT" ]]; then
    FMODE=all
  elif [[ -n "$(feat_branch_tokens)" ]]; then
    FMODE=branch
  fi
  print_plan "$FMODE" ${ACTS[@]+"${ACTS[@]}"}
  rate_note
  [[ "$PLAN_STATE" != "BLOCKED" ]] || exit 1
  exit 0
fi
rate_note
