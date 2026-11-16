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
#
# eolivelli/cassandra is the source of truth and datastax/cassandra (git remote origin) mirrors it: for every open PR
# of eolivelli/cassandra labelled dse6-split, the origin branch must hold the eolivelli head and the origin PR must
# have the eolivelli PR's base (main, or the origin branch of the lower PR for a stacked PR). For each PR it reads:
#   - the PR's own commits, from GitHub and from git (eolivelli <base>..<head>), and their authors: all must be
#     enrico.olivelli@ibm.com, without co-authors;
#   - its peer PR on datastax/cassandra (open, merged or closed), matched by head branch, then by title, and the
#     origin labels;
#   - for a stacked PR (base dse6/..., dse51/... or the preview branch), the lower PR, on both repositories;
#   - the dse6-ported-to-origin label of the eolivelli PR,
# and prints the next step (NEXT): one or more actions joined by "+" (RETARGET, PORT, UPDATE, RESTACK, BASE,
# ORIGIN_LABEL, LABEL), or one of DONE, WAIT, SKIP, OWNER, STOP (see SKILL.md).
#
# Read-only on GitHub: it never pushes, never edits a PR, never adds a label or a comment. It runs `git fetch`
# (remote-tracking refs and objects only; the working tree and the local branches are not touched). --plan and
# --check write the plan script under ~/.cache/dse6-pr-sync/; the plan script does the writes, and only when run.
#
# Exit codes: 0 done (--check: NEXT is not STOP; --plan: PLAN=READY or PLAN=EMPTY),
#             1 --check: NEXT is STOP (author check BAD among others); --plan: PLAN=BLOCKED,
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
# main-4.0. A branch named main-5.0 again, or an open PR with that base, is the old layout: STOP (see SKILL.md). A
# PR merged into main-5.0 before the rename counts as merged into main.
OLD_MAIN_BRANCH="main-5.0"
# The HCD 1.2 line: never a base, never pushed.
NEVER_BRANCH="main-4.0"
RENAME_NOTE="$OLD_MAIN_BRANCH was renamed $MAIN_BRANCH on both repositories on 2026-11-14"
RENAME_NOTE+=" (and the former $MAIN_BRANCH to $NEVER_BRANCH)"
# The text of a STOP for a base main-5.0.
OLD_BASE_TEXT="but $RENAME_NOTE: this is the old branch layout, so nothing is planned against it; tell the user."
REQUIRED_AUTHOR="enrico.olivelli@ibm.com"
REQUIRED_NAME="Enrico Olivelli"
SOURCE_LABEL="dse6-split"
PORTED_LABEL="dse6-ported-to-origin"
ORIGIN_LABEL="dse-to-hcd2"
WORK_DIR="$HOME/.cache/dse6-pr-sync"
PLAN_MAX_AGE=7200
# The preview branch: main plus merges of the tops of the server-side stacks, rebuilt often by the owner. Its
# eolivelli PR (draft, never merged) keeps the origin branch in sync; other PRs (the test-only P21 and P40, the
# preflight tool from P22) are stacked on it.
PREVIEW_BRANCH="dse-to-hcd-server-side-preview"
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
# The branches this skill pushes and accepts as bases (besides main).
BRANCH_RE="^(($STACK_ALT)/[A-Za-z0-9._/-]+|$PREVIEW_BRANCH)\$"
# The preview PR: a draft, with this title prefix.
PREVIEW_TITLE="HCD-608: [PREVIEW]"
# GitHub lists at most this many commits of a PR.
GH_COMMITS_MAX=250
# Actions that write to datastax/cassandra (blocked when gh cannot reach it).
ORIGIN_WRITES=" RETARGET PORT UPDATE RESTACK BASE ORIGIN_LABEL "
# Actions that change an origin branch or base (a PR stacked on it waits for them in --check).
ORIGIN_SYNCS=" RETARGET PORT UPDATE RESTACK BASE "

usage() {
  echo "Usage: bash .bob/skills/dse6-pr-sync/pr-sync-status.sh [--json | --check <eolivelli PR number> | --plan]" >&2
  exit 2
}

# is_stack <branch>: the branch is one of the stacked series (dse6/..., dse51/...).
is_stack() {
  [[ "$1" =~ $STACK_RE ]]
}

die() {
  echo "ERROR: $*" >&2
  exit 3
}

log() {
  echo "$*" >&2
}

MODE=table
CHECK_PR=""
case "${1:-}" in
  "") [[ $# -eq 0 ]] || usage ;;
  --json) [[ $# -eq 1 ]] || usage; MODE=json ;;
  --plan) [[ $# -eq 1 ]] || usage; MODE=plan ;;
  --check) [[ $# -eq 2 && "$2" =~ ^[0-9]+$ ]] || usage; MODE=check; CHECK_PR="$2" ;;
  *) usage ;;
esac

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

# The commits of a range with author and co-authors: <sha> TAB <author email> TAB <co-authors> TAB <subject>.
range_log() {
  git -C "$REPO_DIR" log --format='%H%x09%ae%x09%(trailers:key=Co-authored-by,valueonly,separator=%x2C)%x09%s' "$1"
}
print_log() {
  awk -F'\t' '$1 != "" { printf "  %s  %s%s  %s\n", substr($1, 1, 10), $2, ($3 == "" ? "" : " co-author " $3), $4 }' <<<"$1"
}
bad_in_log() {
  awk -F'\t' -v a="$REQUIRED_AUTHOR" '$1 != "" && ($2 != a || $3 != "") { print $2 ($3 == "" ? "" : " co-author " $3) }' \
    <<<"$1" | sort -u | paste -sd, -
}

# ── eolivelli/cassandra (gh, authenticated) ──────────────────────────────────────────────────────────────────────────

EOL_FIELDS="number,title,url,state,isDraft,headRefName,baseRefName,headRefOid,labels"

log "Reading the open $SOURCE_LABEL PRs of $EOLIVELLI_REPO..."
SOURCE_PRS=$(gh pr list --repo "$EOLIVELLI_REPO" --label "$SOURCE_LABEL" --state open --limit 500 \
  --json "$EOL_FIELDS" 2>"$TMP/gh.err") || die "cannot read $EOLIVELLI_REPO: $(tr '\n' ' ' <"$TMP/gh.err")"
SOURCE_PRS=$(jq -c 'sort_by(.number)' <<<"$SOURCE_PRS")

# pr_commits <n>: the PR's own commits as GitHub lists them, [{sha, emails: [author and co-authors]}].
pr_commits() {
  gh pr view "$1" --repo "$EOLIVELLI_REPO" --json commits \
    --jq '[.commits[] | {sha: .oid, emails: [.authors[].email]}]' 2>"$TMP/gh.err" ||
    die "cannot read the commits of $EOLIVELLI_REPO#$1: $(tr '\n' ' ' <"$TMP/gh.err")"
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

log "Probing read access to $ORIGIN_REPO..."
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

# The label every origin PR of the series carries. The owner creates it; this skill never does.
origin_fetch "repos/$ORIGIN_REPO/labels/$ORIGIN_LABEL"
ORIGIN_LABEL_EXISTS=no
if [[ "$OCODE" == "200" ]]; then ORIGIN_LABEL_EXISTS=yes; fi
ORIGIN_LABEL_CMD="gh label create $ORIGIN_LABEL --repo $ORIGIN_REPO --description \"DSE 6 to HCD 2.0 compatibility\""

# A REST pull request as {number, title, url, state: open|merged|closed, base, head, head_sha, author, head_repo,
# merge_commit, labels}.
NORM='{number, title, url: .html_url, state: (if .merged_at then "merged" else .state end),
       base: .base.ref, head: .head.ref, head_sha: .head.sha, author: (.user.login // null),
       head_repo: (.head.repo.full_name // null), merge_commit: (.merge_commit_sha // null),
       labels: [(.labels // [])[] | .name]}'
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
    all=$(jq -c --argjson p "$(jq -c "$NORM" <<<"$json")" '. + [$p]' <<<"$all")
  done
  R=$(jq -c "$PICK" <<<"$all")
}

# ── branches of both repositories (git) ──────────────────────────────────────────────────────────────────────────────

declare -A EOL_SHA_OF=() ORIGIN_SHA_OF=()
# OLD_SHA_OF[<remote>]: the SHA of a branch main-5.0 on that remote (the old layout), never fetched; kept out of the
# arrays of read_heads, so that a base main-5.0 is never read as a branch.
declare -A OLD_SHA_OF=()
# read_heads <remote> <array name>: <array>[<branch>] = sha, for main, every branch of the stacked series and the
# preview branch; and for main-5.0, only to tell that it exists (the old layout).
# shellcheck disable=SC2034  # arr is a name reference to the caller's array
read_heads() {
  local out sha ref b p
  local -a patterns=("refs/heads/$MAIN_BRANCH" "refs/heads/$OLD_MAIN_BRANCH" "refs/heads/$PREVIEW_BRANCH")
  for p in "${STACK_PREFIXES[@]}"; do patterns+=("refs/heads/$p/*"); done
  out=$(git -C "$REPO_DIR" ls-remote "$1" "${patterns[@]}" 2>"$TMP/git.err") ||
    die "git ls-remote $1 failed: $(tr '\n' ' ' <"$TMP/git.err")"
  local -n arr="$2"
  while read -r sha ref; do
    [[ -n "$sha" && "$ref" == refs/heads/* ]] || continue
    b="${ref#refs/heads/}"
    if [[ "$b" == "$OLD_MAIN_BRANCH" ]]; then
      OLD_SHA_OF["$1"]="$sha"
    elif [[ "$b" == "$MAIN_BRANCH" || "$b" == "$PREVIEW_BRANCH" ]] || is_stack "$b"; then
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
log "Fetching $MAIN_BRANCH, the $STACK_GLOBS branches and $PREVIEW_BRANCH of both repositories..."
# Only the branches named here are fetched, each forced into its own remote-tracking ref: in a clone made before the
# rename, origin/main and eolivelli/main (the HCD 1.2 line there) are overwritten with the new main, and
# origin/main-5.0, eolivelli/main-5.0 and the local main and main-5.0 are never read.
for remote in eolivelli origin; do
  # The preview branch is fetched with a pattern so that the fetch does not fail while it is missing on a remote
  # (branches whose name starts with it come too; they are ignored).
  refspecs=("+refs/heads/$MAIN_BRANCH:refs/remotes/$remote/$MAIN_BRANCH"
    "+refs/heads/$PREVIEW_BRANCH*:refs/remotes/$remote/$PREVIEW_BRANCH*")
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

# merged_into_main <origin PR JSON>: true when the origin PR is merged into main, or into main-5.0 before the rename
# (GitHub keeps that base on merged PRs): then its merge commit must be in the history of origin main.
merged_into_main() {
  local fields state base merge
  # One jq for the three fields, separated by the unit separator (not whitespace, so an empty field stays a field).
  fields=$(jq -r '[.state // "none", .base // "", .merge_commit // ""] | join("\u001f")' <<<"$1") ||
    die "jq cannot read an origin PR: $1"
  IFS=$'\x1f' read -r state base merge <<<"$fields"
  [[ "$state" == "merged" ]] || return 1
  [[ "$base" != "$MAIN_BRANCH" ]] || return 0
  [[ "$base" == "$OLD_MAIN_BRANCH" && -n "$merge" ]] || return 1
  git -C "$REPO_DIR" cat-file -e "$merge^{commit}" 2>/dev/null || return 1
  is_ancestor "$merge" "$ORIGIN_MAIN_SHA"
  [[ "$ANC" == "yes" ]]
}

# merged_head_in <sorted SHAs>: prints "#<m> (<branch>)" when one of the SHAs is the head of an origin PR merged into
# main (merged_into_main) that this run has read, else nothing.
merged_head_in() {
  local b j
  for b in "${!ORIGIN_BY_BRANCH[@]}"; do
    j="${ORIGIN_BY_BRANCH[$b]}"
    if [[ "$j" != "null" ]] && merged_into_main "$j" && grep -qxF -- "$(jq -r '.head_sha' <<<"$j")" <<<"$1"; then
      echo "#$(jq -r .number <<<"$j") ($b)"
      return 0
    fi
  done
}

# evaluate <n>: sets the P_* results of #n. Its lower PR must be evaluated first (topological order). Not called in
# $(...), so that the origin lookups stay cached (the unauthenticated REST budget is 60 requests per hour) and a failed
# read stops the script.
evaluate() {
  local num="$1" pr title head base sha labelled commits n_commits bad gh_shas base_sha git_log git_shas git_bad
  local origin match o_num o_state o_base o_head o_sha o_author o_repo o_labelled o_branch_sha
  local lower="" l_num="" lo="null" lo_state="none" lo_num="" lo_tip="" lo_base="" lo_merge="" lo_main=""
  local dbase="" group="" old_parent="" new_parent="" cls="" text="" owner_cmd="" owner_steps="" t
  local author_check="OK" author_text="" push="" half_retarget merged_pr preview_inside own_merges o_merges
  local preview_conflict=""
  local -a tokens=()
  pr="${P_JSON[$num]}"
  title=$(jq -r '.title' <<<"$pr")
  head="${P_BRANCH[$num]}"
  base="${P_BASE[$num]}"
  sha="${P_SHA[$num]}"
  labelled=$(jq --arg l "$PORTED_LABEL" 'any(.labels[]; .name == $l)' <<<"$pr")

  log "Checking #$num ($head)..."
  commits=$(pr_commits "$num")
  n_commits=$(jq 'length' <<<"$commits")
  bad=$(jq -r --arg a "$REQUIRED_AUTHOR" '[.[].emails[] | select(. != $a)] | unique | join(",")' <<<"$commits")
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
    o_merges=$(git -C "$REPO_DIR" rev-list --merges --count "$ORIGIN_MAIN_SHA..$o_sha")
  fi
  # A PR merged into the preview branch (a server-side stack) can never have the preview as base.
  preview_inside=""
  if [[ "$head" != "$PREVIEW_BRANCH" && -n "${EOL_SHA_OF[$PREVIEW_BRANCH]:-}" && "${EOL_SHA_OF[$head]:-}" == "$sha" ]]; then
    have_commit "${EOL_SHA_OF[$PREVIEW_BRANCH]}"
    is_ancestor "$sha" "${EOL_SHA_OF[$PREVIEW_BRANCH]}"
    [[ "$ANC" == "no" ]] || preview_inside=yes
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
    if merged_into_main "$lo"; then lo_main=yes; fi
  fi
  # A RETARGET that stopped between the eolivelli push and the eolivelli base change: the PR already sits on the
  # merged main but still has the merged branch as base (its commit list then holds main's commits too).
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

  if [[ -n "${CYCLIC[$num]:-}" ]]; then
    cls=STOP; text="its base $base is part of a cycle of bases among the dse6-split PRs; tell the user."
  elif ! [[ "$head" =~ $BRANCH_RE ]]; then
    cls=STOP; text="branch $head is neither a $STACK_TEXT branch nor $PREVIEW_BRANCH: this skill syncs only those; tell the user."
  elif [[ "$base" == "$OLD_MAIN_BRANCH" ]]; then
    cls=STOP; text="its base on $EOLIVELLI_REPO is $OLD_MAIN_BRANCH, $OLD_BASE_TEXT"
  elif [[ "$base" == "$NEVER_BRANCH" ]]; then
    cls=STOP
    text="its base on $EOLIVELLI_REPO is $NEVER_BRANCH, the HCD 1.2 line: this skill never targets it; tell the user."
  elif [[ -n "$half_retarget" ]]; then
    cls=OWNER
    text="#$num already sits on the merged $MAIN_BRANCH (a sync plan rebased it), but its base on $EOLIVELLI_REPO is still $lower, whose origin PR #$lo_num is merged: only its base is left; tell the user."
    owner_cmd="gh pr edit $num --repo $EOLIVELLI_REPO --base $MAIN_BRANCH"
  elif [[ "${EOL_SHA_OF[$head]:-}" != "$sha" ]]; then
    cls=STOP; text="eolivelli $head is at ${EOL_SHA_OF[$head]:-nothing} on git, GitHub says ${sha:0:10}: it moved while reading; run again."
  elif [[ "$base" != "$MAIN_BRANCH" && "$base" != "$PREVIEW_BRANCH" ]] && ! is_stack "$base"; then
    cls=STOP; text="unexpected base '$base' on $EOLIVELLI_REPO (expected $MAIN_BRANCH, $STACK_TEXT or $PREVIEW_BRANCH); tell the user."
  elif [[ "$head" == "$PREVIEW_BRANCH" && "$base" != "$MAIN_BRANCH" ]]; then
    cls=STOP; text="the preview PR #$num has base $base on $EOLIVELLI_REPO: it must have base $MAIN_BRANCH; tell the user."
  elif [[ "$head" == "$PREVIEW_BRANCH" && $(jq -r '.isDraft' <<<"$pr") != "true" ]]; then
    cls=STOP; text="the preview PR #$num is not a draft on $EOLIVELLI_REPO: it is never to be merged, so it must be a draft; tell the user."
  elif [[ "$head" == "$PREVIEW_BRANCH" && "$title" != "$PREVIEW_TITLE"* ]]; then
    cls=STOP; text="the preview PR #$num has a title that does not start with \"$PREVIEW_TITLE\"; tell the user."
  elif [[ -n "$preview_inside" && "$base" == "$PREVIEW_BRANCH" ]]; then
    cls=STOP; preview_conflict=yes
    text="#$num is merged into the preview branch $PREVIEW_BRANCH, so it cannot have it as base on $EOLIVELLI_REPO; tell the user."
  elif [[ "$n_commits" -ge "$GH_COMMITS_MAX" ]]; then
    cls=STOP; text="GitHub lists at most $GH_COMMITS_MAX commits of a PR and #$num has $n_commits or more, so its author check cannot be done; tell the user."
  elif [[ "$head" != "$PREVIEW_BRANCH" && "$own_merges" -gt 0 ]]; then
    cls=STOP; text="#$num has $own_merges merge commit(s) among its own commits (did it keep the preview's commits when its base changed?): only the preview PR may have them; tell the user."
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
  elif [[ "$o_state" == "merged" ]]; then
    [[ "$o_labelled" == "true" ]] || tokens+=(ORIGIN_LABEL)
    [[ "$labelled" == "true" ]] || tokens+=(LABEL)
    text="origin PR #$o_num is merged."
  else
    # The lower PR: the eolivelli base when it is dse6/..., dse51/... or the preview branch (never merged, never a
    # RETARGET).
    if [[ -n "$lower" ]]; then
      if [[ "$lo_state" == "merged" ]]; then
        if [[ -z "$lo_main" && "$lo_base" == "$OLD_MAIN_BRANCH" ]]; then
          cls=STOP; text="the origin PR #$lo_num of $lower is merged into $OLD_MAIN_BRANCH, but its merge commit"
          text+=" ${lo_merge:-(none)} is not in the history of origin $MAIN_BRANCH, and $RENAME_NOTE: was it merged"
          text+=" into a $OLD_MAIN_BRANCH of the old layout? Tell the user."
        elif [[ -z "$lo_main" ]]; then
          cls=STOP; text="the origin PR #$lo_num of $lower is merged into $lo_base, not $MAIN_BRANCH; tell the user."
        else
          ensure_commit origin "refs/pull/$lo_num/head" "$lo_tip"
          is_ancestor "$lo_tip" "$sha"
          if [[ "$ANC" == "no" ]]; then
            cls=OWNER
            text="the origin PR #$lo_num of $lower is merged into $MAIN_BRANCH, but #$num does not contain its head ${lo_tip:0:10}, so this skill cannot tell its own commits; tell the user."
            owner_steps="on $EOLIVELLI_REPO, rebase only the commits of #$num onto $MAIN_BRANCH (synced with origin $MAIN_BRANCH), push $head with --force-with-lease and retarget #$num to $MAIN_BRANCH"
          elif [[ "$(rev_set "$lo_tip..$sha")" != "$git_shas" ]]; then
            cls=STOP; text="the commits between the head ${lo_tip:0:10} of the merged origin PR #$lo_num and the head of #$num are not the PR's commits (eolivelli $lower moved after the merge); tell the user."
          else
            is_ancestor "$EOL_MAIN_SHA" "$ORIGIN_MAIN_SHA"
            if [[ "$ANC" == "no" ]]; then
              cls=STOP; text="eolivelli $MAIN_BRANCH has commits that origin $MAIN_BRANCH lacks, so it cannot be fast-forwarded before #$num gets base $MAIN_BRANCH; tell the user."
            else
              group="$num"; old_parent="$lo_tip"; new_parent="$ORIGIN_MAIN_SHA"; dbase="$MAIN_BRANCH"
            fi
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
    else
      dbase="$MAIN_BRANCH"
    fi

    if [[ -z "$cls" ]]; then
      if [[ -n "$group" ]]; then tokens+=(RETARGET); fi
      if [[ "$o_state" == "none" ]]; then
        if [[ "$labelled" == "true" ]]; then
          cls=STOP; text="labelled $PORTED_LABEL but no PR on $ORIGIN_REPO matches its branch or title; tell the user."
        elif [[ -n "$o_branch_sha" && ( -n "$group" || "$o_branch_sha" != "$sha" ) ]]; then
          cls=STOP; text="branch $head exists on $ORIGIN_REPO at ${o_branch_sha:0:10} without a PR, and differs from the head to push; tell the user."
        elif [[ -z "$group" && "$base" == "$MAIN_BRANCH" && "$(rev_set "$ORIGIN_MAIN_SHA..$sha")" != "$git_shas" ]]; then
          cls=STOP; text="origin/$MAIN_BRANCH..$head is not the PR's commits: eolivelli $MAIN_BRANCH and origin $MAIN_BRANCH differ under it; tell the user."
        else
          tokens+=(PORT LABEL)
          text="not on $ORIGIN_REPO yet: open a PR there with base $dbase."
        fi
      else
        # The origin PR is open. Before pushing to its branch: a dse6/* or dse51/* (or the preview) branch on
        # datastax/cassandra, known to git.
        if [[ "$o_sha" != "$sha" || -n "$group" ]]; then
          if ! [[ "$o_head" =~ $BRANCH_RE ]]; then
            cls=STOP; text="the head branch $o_head of origin PR #$o_num is neither a $STACK_TEXT branch nor $PREVIEW_BRANCH: this skill pushes only to those; tell the user."
          elif [[ "$o_repo" != "$ORIGIN_REPO" ]]; then
            cls=STOP; text="the head of origin PR #$o_num is on ${o_repo:-a deleted repository}, not on $ORIGIN_REPO; tell the user."
          elif [[ "$o_branch_sha" != "$o_sha" ]]; then
            cls=STOP; text="origin branch $o_head is at ${o_branch_sha:-nothing}, its PR #$o_num says ${o_sha:0:10}: GitHub has not caught up (normal for a minute after a push); run again in a minute."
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
        if [[ -z "$cls" && -z "$group" && -n "$push" && "$base" == "$MAIN_BRANCH" && "$(rev_set "$ORIGIN_MAIN_SHA..$sha")" != "$git_shas" ]]; then
          cls=STOP; text="origin/$MAIN_BRANCH..$head is not the PR's commits: eolivelli $MAIN_BRANCH and origin $MAIN_BRANCH differ under it; tell the user."
        fi
      fi
    fi
  fi

  # The commits to push must not hold the commits of an origin PR already merged (they are in main, squashed).
  # Not for the preview branch: it merges the stacks by design, and the owner rebuilds it after a merge.
  if [[ -z "$cls" && -z "$group" && "$head" != "$PREVIEW_BRANCH" ]] && [[ " ${tokens[*]} " == *" PORT "* || " ${tokens[*]} " == *" UPDATE "* || " ${tokens[*]} " == *" RESTACK "* || " ${tokens[*]} " == *" BASE "* ]]; then
    if [[ "$o_state" == "open" && "$o_base" != "$dbase" ]] && is_stack "$o_base"; then
      origin_pr_by_branch "$o_base"
    fi
    merged_pr=$(merged_head_in "$git_shas")
    if [[ -n "$merged_pr" ]]; then
      cls=OWNER
      text="#$num still holds the commits of the origin PR $merged_pr, already merged into $MAIN_BRANCH: pushing them would bring them back; tell the user."
      owner_steps="on $EOLIVELLI_REPO, either give #$num back the merged branch as base (this skill then rebases it, RETARGET), or rebase only its own commits onto $MAIN_BRANCH and push $head with --force-with-lease"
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
  if [[ -z "$cls" && "$ORIGIN_LABEL_EXISTS" == "no" ]] && [[ " ${tokens[*]} " == *" PORT "* || " ${tokens[*]} " == *" ORIGIN_LABEL "* ]]; then
    cls=STOP; text="the label $ORIGIN_LABEL does not exist on $ORIGIN_REPO: the owner creates it first ($ORIGIN_LABEL_CMD); this skill never creates it; tell the user."
  fi

  if [[ -z "$cls" ]]; then
    if [[ ${#tokens[@]} -eq 0 ]]; then
      cls=DONE
      if [[ "$o_state" == "merged" ]]; then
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
              text="$text RETARGET: the origin PR #$lo_num of $lower is merged into $MAIN_BRANCH: rebase $head onto $MAIN_BRANCH, push it to both repositories (force-with-lease) and give the PR base $MAIN_BRANCH on both."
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

  P_EVAL[$num]=$(jq -cn --argjson pr "$pr" --argjson commits "$commits" --arg bad "$bad" --argjson labelled "$labelled" \
    --argjson origin "$origin" --arg match "$match" --arg obsha "$o_branch_sha" --argjson olab "$o_labelled" \
    --arg lower "$lower" --arg lower_pr "$l_num" --argjson lower_origin "$lo" --arg dbase "$dbase" \
    --arg next "$(next_of "$num")" --arg text "$text" --arg owner_cmd "$owner_cmd" --arg owner_steps "$owner_steps" \
    --arg group "${P_GROUP[$num]:-}" --arg oldp "${P_OLDP[$num]:-}" --arg newp "${P_NEWP[$num]:-}" \
    --arg author "$author_check" --arg author_text "$author_text" \
    '{number: $pr.number, title: $pr.title, url: $pr.url, draft: $pr.isDraft,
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

# preview_rules: the rules of the preview branch that need every PR evaluated, then the SKIP of the PRs above a
# PR they stopped.
# - The origin preview PR shows merged: every server-side stack may be in main now; nothing is synced.
# - A PR merged into the preview has the preview as base: pushing the preview would mark that PR as merged on
#   GitHub, so the preview is not pushed.
preview_rules() {
  local pv="${BY_HEAD[$PREVIEW_BRANCH]:-}" n l why=""
  [[ -n "$pv" && -n "${EVALUATED[$pv]:-}" ]] || return 0
  if [[ $(jq -r '.state // "none"' <<<"${P_ORIGIN[$pv]}") == "merged" ]]; then
    for n in "${TOPO[@]}"; do
      if [[ -n "${EVALUATED[$n]:-}" && "$n" != "$pv" && "${P_CLASS[$n]}" == "ACT" ]]; then
        demote "$n" STOP "the preview PR #$pv shows merged on $ORIGIN_REPO: the server-side stacks may be in $MAIN_BRANCH now, so nothing is synced until the owner sorts it out; tell the user."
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
  for n in "${TOPO[@]}"; do
    l=$(lower_of "$n")
    if [[ -n "$l" && -n "${EVALUATED[$n]:-}" && "${P_CLASS[$n]}" == "ACT" ]] &&
       [[ "${P_CLASS[$l]:-}" == "STOP" || "${P_CLASS[$l]:-}" == "OWNER" || "${P_CLASS[$l]:-}" == "SKIP" ]]; then
      demote "$n" SKIP "its lower PR #$l (${P_BASE[$n]}) is ${P_CLASS[$l]}: it waits until #$l is fixed."
    fi
  done
}

rate_note() {
  if [[ "$ORIGIN_API" == "curl" ]]; then
    log "NOTE: $ORIGIN_REPO was read with unauthenticated REST ($(cat "$RATE_FILE" 2>/dev/null || echo "?") requests left this hour)."
    log "WARNING: ORIGIN_API=curl: gh cannot write to $ORIGIN_REPO either, so no action that writes there can be done now;"
    log "WARNING: the user must authorize the gh token for the $ORIGIN_OWNER organization (SSO) first: ${SSO_URL:-see gh auth status}"
  fi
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
end_step() { emit 'echo "STEP_OK $STEP"'; }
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
  if [[ "${P_DBASE[$1]}" != "$MAIN_BRANCH" && -n "$l" ]]; then
    emit "ref_at origin ${P_DBASE[$1]}"
    emit "[[ \"\$REF\" == $(src_of "$l") ]] || fail \"origin ${P_DBASE[$1]} is at \$REF, not at the head of #$l: its step did not run\""
  fi
}

# gen_plan <PR numbers, topological order>: writes the plan script and sets PLAN_FILE, CONSENT, PLAN_N_STEPS.
gen_plan() {
  local nums=("$@") n m b ob members root c comments label_line url_ref body_refs body l
  local -a force_list=() leases_eol=() leases_origin=() expect_prs=() ported=() skipped=() roots=()
  local n_port=0 n_update=0 n_restack=0 n_base=0 n_olabel=0 n_label=0 n_groups=0 n_group_prs=0 main_sync="" label_create=""
  local plan_id created hops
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
  if [[ ${#roots[@]} -gt 0 && "$EOL_MAIN_SHA" != "$ORIGIN_MAIN_SHA" ]]; then
    leases_eol+=("$MAIN_BRANCH $EOL_MAIN_SHA")
  fi

  emit '#!/usr/bin/env bash'
  emit "# Plan $plan_id of the dse6-pr-sync skill, written by pr-sync-status.sh on $(date '+%Y-%m-%d %H:%M')."
  emit '# Run it only once, only after the user answered yes to the CONSENT line printed with it.'
  emit '# It stops at the first failure.'
  emit 'set -eEuo pipefail'
  emit 'export GIT_TERMINAL_PROMPT=0'
  emit "PLAN_ID=$(qv "$plan_id")"
  emit "REPO=$(qv "$REPO_DIR")"
  emit "WT=$(qv "$WORK_DIR/rebase-$plan_id")"
  emit "MARK=$(qv "$PLAN_FILE.started")"
  emit "CREATED=$created"
  emit 'BODY_FILE=""'
  emit '# The rebases of a RETARGET: the required identity, no hooks, no signing, no update of local branches.'
  emit "GITX=(-c core.hooksPath=/dev/null -c commit.gpgSign=false -c rebase.updateRefs=false -c rebase.autoSquash=false -c $(qv "user.name=$REQUIRED_NAME") -c $(qv "user.email=$REQUIRED_AUTHOR"))"
  emit 'STEP="0. preflight"'
  emit 'cleanup() {'
  emit '  if [[ -d "$WT" ]]; then'
  emit '    git -C "$WT" rebase --abort >/dev/null 2>&1 || true'
  emit '    git -C "$REPO" worktree remove --force "$WT" >/dev/null 2>&1 || true'
  emit '  fi'
  emit '  git -C "$REPO" worktree prune >/dev/null 2>&1 || true'
  emit '  if [[ -n "$BODY_FILE" ]]; then rm -f "$BODY_FILE"; fi'
  emit '}'
  emit 'stopped() {'
  emit '  echo "STEP_FAIL $STEP: $*"'
  emit '  echo "PLAN_STOPPED $PLAN_ID: the steps after this one did not run."'
  emit '  cleanup'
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
  emit 'rebase_one() {'
  emit '  local old new who'
  emit '  git -C "$WT" "${GITX[@]}" checkout --quiet --detach "$2"'
  emit '  if ! git -C "$WT" "${GITX[@]}" rebase --quiet --onto "$3" "$4"; then'
  emit '    fail "REBASE_CONFLICT: the rebase of #$1 onto ${3:0:10} stopped on a conflict; it was aborted. Nothing was written by this plan."'
  emit '  fi'
  emit '  NEW=$(git -C "$WT" rev-parse HEAD)'
  emit "  old=\$(git -C \"\$REPO\" log --reverse --format='%ae %s' \"\$4..\$2\") || fail \"git log failed\""
  emit "  new=\$(git -C \"\$REPO\" log --reverse --format='%ae %s' \"\$3..\$NEW\") || fail \"git log failed\""
  emit "  who=\$(git -C \"\$REPO\" log --format='%ae %ce' \"\$3..\$NEW\" | sort -u) || fail \"git log failed\""
  emit '  [[ -n "$old" && "$old" == "$new" ]] || fail "REBASE_BAD: the rebased commits of #$1 differ from the original ones (authors or subjects). Nothing was written by this plan."'
  emit "  [[ \"\$who\" == $(qv "$REQUIRED_AUTHOR $REQUIRED_AUTHOR") ]] || fail \"REBASE_BAD: the rebased commits of #\$1 have author or committer \$who, not $REQUIRED_AUTHOR. Nothing was written by this plan.\""
  emit '  echo "REBASE_OK #$1: $(wc -l <<<"$new") commit(s), new head ${NEW:0:10}"'
  emit '}'
  emit ''
  emit "echo \"PLAN \$PLAN_ID\""
  emit 'echo "STEP $STEP"'
  emit "(( \$(date +%s) - CREATED <= $PLAN_MAX_AGE )) || { echo \"PLAN_EXPIRED \$PLAN_ID: the plan is older than $((PLAN_MAX_AGE / 3600)) hours; nothing was done. Make a new one.\"; exit 1; }"
  emit "[[ ! -e \"\$MARK\" ]] || { echo \"PLAN_ALREADY_RUN \$PLAN_ID: this plan was already run once; nothing was done. Make a new one.\"; exit 1; }"
  emit ': >"$MARK"'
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
  emit 'echo "STEP_OK $STEP"'

  # RETARGET rebases first, for every stack, before anything is written: a conflict writes nothing at all.
  for root in "${roots[@]}"; do
    members=""
    for c in "${nums[@]}"; do
      if [[ "${P_GROUP[$c]:-}" == "$root" ]]; then members="$members $c"; fi
    done
    members="${members# }"
    n_groups=$((n_groups + 1))
    new_step "#$root RETARGET: rebase #${members// / #} onto origin $MAIN_BRANCH ${ORIGIN_MAIN_SHA:0:10} (temporary worktree, nothing pushed yet)"
    emit "have $ORIGIN_MAIN_SHA"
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
      if [[ "$EOL_MAIN_SHA" != "$ORIGIN_MAIN_SHA" && -z "$main_sync" ]]; then
        main_sync=yes
        new_step "#$root RETARGET: fast-forward eolivelli $MAIN_BRANCH to origin $MAIN_BRANCH ${ORIGIN_MAIN_SHA:0:10} (no force)"
        emit "expect_ref eolivelli $MAIN_BRANCH $EOL_MAIN_SHA"
        emit "git -C \"\$REPO\" push eolivelli $ORIGIN_MAIN_SHA:refs/heads/$MAIN_BRANCH"
        end_step
      fi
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
      new_step "#$root RETARGET: give eolivelli PR #$root base $MAIN_BRANCH"
      emit "expect_pr $EOLIVELLI_REPO $root OPEN ${P_BASE[$root]}"
      emit "gh pr edit $root --repo $EOLIVELLI_REPO --base $MAIN_BRANCH"
      end_step
      if [[ -n "$o_list" ]]; then
        new_step "#$root RETARGET: push the rebased branches to origin in one atomic push (force-with-lease):$o_list"
        emit "git -C \"\$REPO\" push --atomic$o_lease_args origin$o_ref_args"
        end_step
      fi
      if [[ -n "$m" && "$(ofield "$root" .base)" != "$MAIN_BRANCH" ]]; then
        new_step "#$root RETARGET: give origin PR #$m base $MAIN_BRANCH"
        emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$root" .base)")"
        emit "gh pr edit $m --repo $ORIGIN_REPO --base $MAIN_BRANCH"
        end_step
      fi
    fi

    url_ref=$(ofield "$n" '.url // ""')
    if has_token "$n" PORT; then
      n_port=$((n_port + 1))
      ported+=("#$n")
      local draft_flag="" kind="PR"
      if [[ $(jq -r '.isDraft' <<<"${P_JSON[$n]}") == "true" ]]; then draft_flag=" --draft"; kind="draft PR"; fi
      body=$(gh pr view "$n" --repo "$EOLIVELLI_REPO" --json body --jq '.body' 2>"$TMP/gh.err") ||
        die "cannot read the body of $EOLIVELLI_REPO#$n: $(tr '\n' ' ' <"$TMP/gh.err")"
      body_refs=$(grep -oE '(^|[^A-Za-z0-9_/])#[0-9]+' <<<"$body" | grep -oE '#[0-9]+' | sort -u | paste -sd' ' - || true)
      local what="head ${P_SHA[$n]:0:10}" refs_note=""
      if [[ -n "${P_GROUP[$n]:-}" ]]; then what="as rebased in the RETARGET step"; fi
      if [[ -n "$body_refs" ]]; then refs_note="; the body references $body_refs become $EOLIVELLI_REPO#<n>"; fi
      new_step "#$n PORT: push $b ($(cut -f1 <<<"${P_GITLOG[$n]}" | sed '/^$/d' | wc -l) commit(s), $what) to origin and open a $kind with base ${P_DBASE[$n]} and label $ORIGIN_LABEL$refs_note"
      [[ -n "${P_GROUP[$n]:-}" ]] || emit "expect_ref eolivelli $b ${P_SHA[$n]}"
      emit "expect_ref origin $b ${P_OLEASE[$n]}"
      emit "no_origin_pr $b"
      emit_lower_check "$n"
      emit "git -C \"\$REPO\" push origin $(src_of "$n"):refs/heads/$b"
      emit "BODY_FILE=$(qv "$WORK_DIR/body-$plan_id-$n.md")"
      emit "gh pr view $n --repo $EOLIVELLI_REPO --json body --jq '.body | gsub(\"(?<p>^|[^A-Za-z0-9_/])#(?<n>[0-9]+)\"; \"\\(.p)eolivelli/cassandra#\\(.n)\")' >\"\$BODY_FILE\""
      emit "TITLE=\$(gh pr view $n --repo $EOLIVELLI_REPO --json title --jq .title)"
      emit "OUT=\$(gh pr create --repo $ORIGIN_REPO --head $b --base $(qv "${P_DBASE[$n]}")$draft_flag --label $ORIGIN_LABEL --title \"\$TITLE\" --body-file \"\$BODY_FILE\")"
      emit "URL_$n=\$(grep -oE '^https://github\\.com/datastax/cassandra/pull/[0-9]+\$' <<<\"\$OUT\" | tail -n 1 || true)"
      emit "[[ -n \"\$URL_$n\" ]] || fail \"gh pr create printed no PR URL: \$OUT\""
      emit 'rm -f "$BODY_FILE"; BODY_FILE=""'
      emit "echo \"ORIGIN_PR_CREATED #$n \$URL_$n\""
      end_step
      url_ref="\$URL_$n"
    fi
    if has_token "$n" UPDATE; then
      n_update=$((n_update + 1))
      new_step "#$n UPDATE: push $(git -C "$REPO_DIR" rev-list --count "${P_OLEASE[$n]}..${P_SHA[$n]}") new commit(s) of $b (head ${P_SHA[$n]:0:10}) to origin $ob, fast-forward (origin PR #$m)"
      emit "expect_ref eolivelli $b ${P_SHA[$n]}"
      emit "expect_ref origin $ob ${P_OLEASE[$n]}"
      emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$n" .base)")"
      emit "git -C \"\$REPO\" push origin ${P_SHA[$n]}:refs/heads/$ob"
      end_step
    fi
    if has_token "$n" RESTACK; then
      n_restack=$((n_restack + 1))
      force_list+=("origin $ob")
      new_step "#$n RESTACK: force-push the eolivelli head ${P_SHA[$n]:0:10} of $b to origin $ob (force-with-lease, origin read at ${P_OLEASE[$n]:0:10}; origin PR #$m)"
      emit "expect_ref eolivelli $b ${P_SHA[$n]}"
      emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$n" .base)")"
      emit "git -C \"\$REPO\" push --force-with-lease=refs/heads/$ob:${P_OLEASE[$n]} origin ${P_SHA[$n]}:refs/heads/$ob"
      end_step
    fi
    if has_token "$n" BASE; then
      n_base=$((n_base + 1))
      new_step "#$n BASE: change the base of origin PR #$m from $(ofield "$n" .base) to ${P_DBASE[$n]}"
      emit_lower_check "$n"
      emit "expect_pr $ORIGIN_REPO $m OPEN $(qv "$(ofield "$n" .base)")"
      emit "gh pr edit $m --repo $ORIGIN_REPO --base $(qv "${P_DBASE[$n]}")"
      end_step
    fi
    if has_token "$n" ORIGIN_LABEL; then
      n_olabel=$((n_olabel + 1))
      new_step "#$n ORIGIN_LABEL: add the label $ORIGIN_LABEL to origin PR #$m ($(ofield "$n" .state))"
      emit "expect_pr $ORIGIN_REPO $m $(ostate_of "$n") $(qv "$(ofield "$n" .base)")"
      emit "gh pr edit $m --repo $ORIGIN_REPO --add-label $ORIGIN_LABEL"
      end_step
    fi
    if has_token "$n" LABEL; then
      n_label=$((n_label + 1))
      if [[ -z "$label_create" ]]; then
        label_create=no
        if ! gh api "repos/$EOLIVELLI_REPO/labels/$PORTED_LABEL" >/dev/null 2>"$TMP/gh.err"; then
          grep -q 'HTTP 404' "$TMP/gh.err" || die "cannot read the labels of $EOLIVELLI_REPO: $(tr '\n' ' ' <"$TMP/gh.err")"
          label_create=yes
          new_step "create the label $PORTED_LABEL on $EOLIVELLI_REPO"
          emit "gh label create $PORTED_LABEL --repo $EOLIVELLI_REPO --color 0075ca --description \"This PR has been ported to datastax/cassandra\""
          end_step
        fi
      fi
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
  emit ''
  emit 'echo "PLAN_DONE $PLAN_ID"'
  PLAN_N_STEPS=$STEP_NO

  mkdir -p "$WORK_DIR"
  # Old plans (and their marks and body files) are of no use once expired.
  find "$WORK_DIR" -maxdepth 1 -type f \( -name 'plan-*' -o -name 'body-*' \) -mmin +$((PLAN_MAX_AGE / 60)) -delete 2>/dev/null || true
  printf '%s\n' "${PLAN_LINES[@]}" >"$PLAN_FILE"

  local parts=() s
  [[ $n_port -eq 0 ]] || parts+=("port $n_port (new PR(s) on $ORIGIN_REPO with label $ORIGIN_LABEL, drafts as drafts: ${ported[*]})")
  [[ $n_update -eq 0 ]] || parts+=("update $n_update (fast-forward)")
  [[ $n_restack -eq 0 ]] || parts+=("restack $n_restack")
  [[ $n_base -eq 0 ]] || parts+=("change the base of $n_base")
  [[ $n_groups -eq 0 ]] || parts+=("retarget $n_groups stack(s) onto $MAIN_BRANCH ($n_group_prs PR(s), on both repositories)")
  [[ $n_olabel -eq 0 ]] || parts+=("add label $ORIGIN_LABEL to $n_olabel existing origin PR(s)")
  [[ "$label_create" != "yes" ]] || parts+=("create the label $PORTED_LABEL on $EOLIVELLI_REPO")
  [[ $n_label -eq 0 ]] || parts+=("label $n_label eolivelli PR(s) $PORTED_LABEL")
  s=$(printf '%s; ' "${parts[@]}")
  s="${s%; }"
  CONSENT="Run sync plan $plan_id on ${#nums[@]} PR(s) ($(printf '#%s ' "${nums[@]}" | sed 's/ $//')): $s"
  if [[ ${#force_list[@]} -gt 0 ]]; then
    CONSENT="$CONSENT; ${#force_list[@]} force-push(es) with lease: $(printf '%s, ' "${force_list[@]}" | sed 's/, $//')"
  else
    CONSENT="$CONSENT; no force-push"
  fi
  [[ -z "$main_sync" ]] || CONSENT="$CONSENT; fast-forward eolivelli $MAIN_BRANCH to origin $MAIN_BRANCH (no force)"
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
  [[ ${#skipped[@]} -eq 0 ]] || CONSENT="$CONSENT; not touched: $(printf '%s, ' "${skipped[@]}" | sed 's/, $//')"
  CONSENT="$CONSENT. Proceed? (yes / no)"
}

# print_plan <PR numbers>: generates and prints the plan (PLAN=, the steps, CONSENT=, RUN=), sets PLAN_STATE.
print_plan() {
  local n blocked=()
  for n in "$@"; do
    if [[ "$ORIGIN_API" == "curl" ]] && origin_writes "$n"; then
      blocked+=("#$n")
    fi
  done
  if [[ $# -eq 0 ]]; then
    PLAN_STATE=EMPTY
    echo "PLAN=EMPTY: no PR has an action to run."
    return 0
  fi
  if [[ ${#blocked[@]} -gt 0 ]]; then
    PLAN_STATE=BLOCKED
    echo "PLAN=BLOCKED: ${blocked[*]} must write to $ORIGIN_REPO, and gh cannot (SAML). The user must authorize the gh token for the $ORIGIN_OWNER organization first: ${SSO_URL:-see gh auth status}. Then make the plan again."
    return 0
  fi
  gen_plan "$@"
  PLAN_STATE=READY
  echo "PLAN=READY ($PLAN_N_STEPS step(s), in this order; step 0 re-checks every SHA, base and state read here):"
  printf '%s\n' "${PLAN_STEPS[@]}"
  echo "CONSENT=$CONSENT"
  echo "RUN=bash $PLAN_FILE"
}

# ── --check <n> ──────────────────────────────────────────────────────────────────────────────────────────────────────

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

  preview_rules
  old_layout_rules
  N="$CHECK_PR"
  L=$(lower_of "$N")
  if [[ "${P_CLASS[$N]}" == "ACT" && -n "${P_GROUP[$N]:-}" && "${P_GROUP[$N]}" != "$N" ]]; then
    P_CLASS[$N]=WAIT
    P_TEXT[$N]="it moves with the RETARGET of #${P_GROUP[$N]}: run the check of #${P_GROUP[$N]} (it covers the PRs above it), or sync all (section 6)."
  elif [[ "${P_CLASS[$N]}" == "ACT" && -n "$L" && -z "${P_GROUP[$N]:-}" ]] && origin_syncs "$L"; then
    P_CLASS[$N]=WAIT
    P_TEXT[$N]="its lower PR #$L must be synced first (NEXT $(next_of "$L")): run the check of #$L first, or sync all (section 6)."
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
  echo "AUTHOR_CHECK=${P_AUTHOR[$N]} ($(cut -f1 <<<"$GIT_LOG" | sed '/^$/d' | wc -l) commit(s), required author $REQUIRED_AUTHOR, no co-authors)"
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
    print_plan "${INCLUDED[@]}"
  fi
  rate_note
  [[ "$NEXT" != "STOP" ]] || exit 1
  exit 0
fi

# ── status / --json / --plan: every PR ───────────────────────────────────────────────────────────────────────────────

for n in "${TOPO[@]}"; do
  evaluate "$n"
done
preview_rules
old_layout_rules

RESULTS=$(for n in "${TOPO[@]}"; do echo "${P_EVAL[$n]}"; done | jq -cs '.')

if [[ "$MODE" == "json" ]]; then
  jq '.' <<<"$RESULTS"
  old_layout_note stderr
  rate_note
  exit 0
fi

if [[ ${#TOPO[@]} -eq 0 ]]; then
  echo "No open PR of $EOLIVELLI_REPO carries the label $SOURCE_LABEL."
  old_layout_note
  rate_note
  [[ "$MODE" != "plan" ]] || echo "PLAN=EMPTY: no PR has an action to run."
  exit 0
fi

echo ""
echo "dse6-split PRs of $EOLIVELLI_REPO and their peers on $ORIGIN_REPO (origin read via: $ORIGIN_API; base before upper)"
echo "================================================================================================================"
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
  ""' <<<"$RESULTS"
echo "================================================================================================================"
jq -r '"Total \(length); ported (origin PR open or merged) \([.[] | select(.origin_pr.state == "open" or .origin_pr.state == "merged")] | length); author problems \([.[] | select(.author_ok | not)] | length)",
  (group_by(.next) | .[] | "NEXT \(.[0].next): \([.[] | "#\(.number)"] | join(" "))")' <<<"$RESULTS"
[[ "$ORIGIN_LABEL_EXISTS" == "yes" ]] || echo "ORIGIN_LABEL_MISSING: the label $ORIGIN_LABEL does not exist on $ORIGIN_REPO; the owner creates it: $ORIGIN_LABEL_CMD"
old_layout_note

if [[ "$MODE" == "plan" ]]; then
  ACTS=()
  for n in "${TOPO[@]}"; do
    if [[ "${P_CLASS[$n]}" == "ACT" ]]; then ACTS+=("$n"); fi
  done
  echo ""
  print_plan "${ACTS[@]}"
  rate_note
  [[ "$PLAN_STATE" != "BLOCKED" ]] || exit 1
  exit 0
fi
rate_note
