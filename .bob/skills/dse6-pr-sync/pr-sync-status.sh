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
#   bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>  checks one PR (git and GitHub), prints its commits,
#                                                                the values, the consent question and the exact
#                                                                commands of its next step
#
# For each open PR of eolivelli/cassandra labelled dse6-split, it reads:
#   - the PR's own commits (GitHub's list, against the PR's base) and their authors: all must be
#     enrico.olivelli@ibm.com, without co-authors;
#   - its peer PR on datastax/cassandra (open, merged or closed), matched by head branch, then by title;
#   - for a stacked PR (base dse6/...), the peer PR of the lower branch;
#   - the dse6-ported-to-origin label,
# and prints the next step (NEXT): PORT, UPDATE, LABEL, RETARGET, WAIT, OWNER, STOP or DONE (see SKILL.md).
#
# Read-only on GitHub: it never pushes, never edits a PR, never adds a label or a comment. It runs `git fetch`
# (remote-tracking refs and objects only; the working tree and the local branches are not touched).
#
# Exit codes: 0 done (--check: NEXT is not STOP), 1 --check: NEXT is STOP (author check BAD among others),
#             2 usage error, 3 a repository could not be read (nothing about it is reported then).
#
# Requires: gh (authenticated for github.com), jq, git, curl.

set -euo pipefail

EOLIVELLI_REPO="eolivelli/cassandra"
ORIGIN_REPO="datastax/cassandra"
ORIGIN_OWNER="datastax"
MAIN_BRANCH="main-5.0"
REQUIRED_AUTHOR="enrico.olivelli@ibm.com"
SOURCE_LABEL="dse6-split"
PORTED_LABEL="dse6-ported-to-origin"
WORK_DIR="$HOME/.cache/dse6-pr-sync"

usage() {
  echo "Usage: bash .bob/skills/dse6-pr-sync/pr-sync-status.sh [--json | --check <eolivelli PR number>]" >&2
  exit 2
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

# ── git helpers (fetch objects, test ancestry) ───────────────────────────────────────────────────────────────────────

# ensure_commit <remote> <refspec> <sha>: makes sure the commit is in the local object store, fetching it if needed.
ensure_commit() {
  if git -C "$REPO_DIR" cat-file -e "$3^{commit}" 2>/dev/null; then
    return 0
  fi
  git -C "$REPO_DIR" fetch --quiet --no-write-fetch-head "$1" "$2" 2>"$TMP/git.err" ||
    die "git fetch $1 $2 failed: $(tr '\n' ' ' <"$TMP/git.err")"
  git -C "$REPO_DIR" cat-file -e "$3^{commit}" 2>/dev/null ||
    die "commit $3 is not in $1 $2: the PR moved while checking; run the command again."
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

# fetch_branch <remote> <branch>: updates refs/remotes/<remote>/<branch>.
fetch_branch() {
  git -C "$REPO_DIR" fetch --quiet "$1" "+refs/heads/$2:refs/remotes/$1/$2" 2>"$TMP/git.err" ||
    die "git fetch $1 $2 failed: $(tr '\n' ' ' <"$TMP/git.err")"
}

# patch_ids <range>: sets PIDS to the stable patch-ids of the commits of the range, oldest first, one per line.
# A commit without patch-id (empty or merge commit) sets PIDS to "" and PID_BAD to that commit.
patch_ids() {
  local list c id
  list=$(git -C "$REPO_DIR" rev-list --reverse "$1")
  PIDS=""
  PID_BAD=""
  for c in $list; do
    id=$(git -C "$REPO_DIR" diff-tree -p --no-commit-id "$c" | git -C "$REPO_DIR" patch-id --stable | cut -d' ' -f1)
    if [[ -z "$id" ]]; then
      PIDS=""
      PID_BAD="$c"
      return 0
    fi
    PIDS="$PIDS$id"$'\n'
  done
}

# merge_base <a> <b>: sets MB to the merge-base of the two commits.
merge_base() {
  MB=$(git -C "$REPO_DIR" merge-base "$1" "$2" 2>"$TMP/git.err") ||
    die "no merge-base of $1 and $2: $(tr '\n' ' ' <"$TMP/git.err")"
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

# origin_get <REST path with query>: prints the JSON body; exits 3 (never prints "not found") when the read fails.
# Call it only as a plain assignment, x=$(origin_get ...), so that the exit stops the script.
origin_get() {
  local path="$1" code reset
  if [[ "$ORIGIN_API" == "gh" ]]; then
    gh api "$path" 2>"$TMP/origin.err" || die "cannot read $ORIGIN_REPO (gh api $path): $(tr '\n' ' ' <"$TMP/origin.err")"
    return 0
  fi
  code=$(curl -sS --max-time 60 -D "$TMP/origin.hdr" -o "$TMP/origin.body" -w '%{http_code}' \
    -H 'Accept: application/vnd.github+json' "https://api.github.com/$path" 2>"$TMP/origin.err") ||
    die "cannot read $ORIGIN_REPO (curl $path): $(tr '\n' ' ' <"$TMP/origin.err")"
  tr -d '\r' <"$TMP/origin.hdr" | awk 'tolower($1) == "x-ratelimit-remaining:" { print $2 }' >"$RATE_FILE"
  if [[ "$code" != "200" ]]; then
    reset=$(tr -d '\r' <"$TMP/origin.hdr" | awk 'tolower($1) == "x-ratelimit-reset:" { print $2 }')
    if [[ "$(cat "$RATE_FILE")" == "0" && -n "$reset" ]]; then
      die "cannot read $ORIGIN_REPO: the unauthenticated REST limit (60 requests per hour) is used up until $(date -d "@$reset" '+%H:%M'); run again after that time."
    fi
    die "cannot read $ORIGIN_REPO (unauthenticated REST $path): HTTP $code $(jq -r '.message // empty' "$TMP/origin.body" 2>/dev/null)"
  fi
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

# A REST pull request as {number, title, url, state: open|merged|closed, base, head, head_sha}.
NORM='{number, title, url: .html_url, state: (if .merged_at then "merged" else .state end),
       base: .base.ref, head: .head.ref, head_sha: .head.sha}'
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
  local login q page total json numbers n all
  if [[ -z "$OWN_PRS" ]]; then
    login=$(gh api user --jq .login 2>"$TMP/gh.err") || die "gh api user: $(tr '\n' ' ' <"$TMP/gh.err")"
    q=$(jq -rn --arg q "repo:$ORIGIN_REPO is:pr author:$login" '$q | @uri')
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

log "Reading the dse6/* branches of $ORIGIN_REPO (git ls-remote)..."
ORIGIN_HEADS=$(git -C "$REPO_DIR" ls-remote origin 'refs/heads/dse6/*' 2>"$TMP/git.err") ||
  die "git ls-remote origin failed: $(tr '\n' ' ' <"$TMP/git.err")"
declare -A ORIGIN_BRANCH_SHA=()
while read -r sha ref; do
  if [[ -n "$sha" ]]; then
    ORIGIN_BRANCH_SHA["${ref#refs/heads/}"]="$sha"
  fi
done <<<"$ORIGIN_HEADS"

# ── one PR: collect the facts and decide the next step ───────────────────────────────────────────────────────────────

# evaluate <PR JSON from gh>: sets EVAL to one result object (JSON). Not called in $(...), so that the origin lookups
# stay cached across PRs (the unauthenticated REST budget is 60 requests per hour) and a failed read stops the script.
evaluate() {
  local pr="$1" num title head base sha labelled commits bad n_commits
  local origin match origin_sha lower lower_pr lower_origin lower_origin_sha expected code text
  local lower_state lower_num lower_tip lower_base lower_name o_num o_state o_base o_sha has_lower fast_forward
  local same_commits eol_has_lower lower_eol_sha owner_cmd owner_steps origin_own origin_ids mb_origin mb_eol
  local retarget_pr retarget_tip old_tip assoc
  num=$(jq -r '.number' <<<"$pr")
  title=$(jq -r '.title' <<<"$pr")
  head=$(jq -r '.headRefName' <<<"$pr")
  base=$(jq -r '.baseRefName' <<<"$pr")
  sha=$(jq -r '.headRefOid' <<<"$pr")
  labelled=$(jq --arg l "$PORTED_LABEL" 'any(.labels[]; .name == $l)' <<<"$pr")

  log "Checking #$num ($head)..."
  commits=$(pr_commits "$num")
  n_commits=$(jq 'length' <<<"$commits")
  bad=$(jq -r --arg a "$REQUIRED_AUTHOR" '[.[].emails[] | select(. != $a)] | unique | join(",")' <<<"$commits")

  origin_pr_by_branch "$head"
  origin="$R"
  match="branch"
  if [[ "$origin" == "null" ]]; then
    origin_pr_by_title "$title"
    origin="$R"
    match="title"
  fi
  [[ "$origin" == "null" ]] && match=""
  origin_sha="${ORIGIN_BRANCH_SHA[$head]:-}"
  o_num=$(jq -r '.number // ""' <<<"$origin")
  o_state=$(jq -r '.state // "none"' <<<"$origin")
  o_base=$(jq -r '.base // ""' <<<"$origin")
  o_sha=$(jq -r '.head_sha // ""' <<<"$origin")

  # The lower branch: the eolivelli base when it is dse6/..., else the origin PR's base when that is dse6/...
  # (the owner rebased the eolivelli PR onto main-5.0 before section 5 ran).
  lower=""
  if [[ "$base" == dse6/* ]]; then
    lower="$base"
  elif [[ "$base" == "$MAIN_BRANCH" && "$o_state" == "open" && "$o_base" == dse6/* ]]; then
    lower="$o_base"
  fi
  lower_pr=""
  lower_eol_sha=""
  lower_origin="null"
  lower_origin_sha=""
  if [[ -n "$lower" ]]; then
    lower_pr=$(jq -r --arg b "$lower" '[.[] | select(.headRefName == $b) | .number][0] // ""' <<<"$SOURCE_PRS")
    lower_eol_sha=$(jq -r --arg b "$lower" '[.[] | select(.headRefName == $b) | .headRefOid][0] // ""' <<<"$SOURCE_PRS")
    origin_pr_by_branch "$lower"
    lower_origin="$R"
    lower_origin_sha="${ORIGIN_BRANCH_SHA[$lower]:-}"
  fi
  lower_state=$(jq -r '.state // "none"' <<<"$lower_origin")
  lower_num=$(jq -r '.number // ""' <<<"$lower_origin")
  lower_tip=$(jq -r '.head_sha // ""' <<<"$lower_origin")
  lower_base=$(jq -r '.base // ""' <<<"$lower_origin")
  lower_name="the PR of $lower"
  [[ -n "$lower_pr" ]] && lower_name="#$lower_pr ($lower)"

  # Facts from git, computed as plain statements (a failed fetch stops the script, it never feeds a decision).
  has_lower=""
  if [[ "$o_state" == "open" && -n "$lower_tip" && ( "$lower_state" == "open" || "$lower_state" == "merged" ) ]]; then
    ensure_commit origin "refs/pull/$o_num/head" "$o_sha"
    ensure_commit origin "refs/pull/$lower_num/head" "$lower_tip"
    is_ancestor "$lower_tip" "$o_sha"
    has_lower="$ANC"
  fi
  fast_forward=""
  if [[ "$o_state" == "open" && "$o_sha" != "$sha" ]]; then
    ensure_commit origin "refs/pull/$o_num/head" "$o_sha"
    ensure_commit eolivelli "+refs/heads/$head:refs/remotes/eolivelli/$head" "$sha"
    is_ancestor "$o_sha" "$sha"
    fast_forward="$ANC"
  fi
  # Does the eolivelli head contain the current head of the lower origin PR (stacked PR, lower open)?
  eol_has_lower=""
  if [[ ( "$lower_state" == "open" || "$lower_state" == "merged" ) && -n "$lower_tip" ]]; then
    ensure_commit origin "refs/pull/$lower_num/head" "$lower_tip"
    ensure_commit eolivelli "+refs/heads/$head:refs/remotes/eolivelli/$head" "$sha"
    is_ancestor "$lower_tip" "$sha"
    eol_has_lower="$ANC"
  fi
  owner_cmd=""
  owner_steps=""
  same_commits=""
  origin_own=""
  retarget_pr=""
  retarget_tip=""
  code=""
  text=""

  # The base the origin PR has (or gets): main-5.0, or the lower branch while its origin PR is open.
  expected=""
  if [[ "$base" == "$MAIN_BRANCH" && -z "$lower" ]]; then
    expected="$MAIN_BRANCH"
  elif [[ "$lower_state" == "open" ]]; then
    expected="$lower"
  elif [[ "$lower_state" == "merged" ]]; then
    expected="$MAIN_BRANCH"
  fi

  if [[ "$n_commits" -eq 0 ]]; then
    code=STOP; text="the PR has no commits; tell the user."
  elif [[ -n "$bad" ]]; then
    code=STOP; text="commits not authored by $REQUIRED_AUTHOR only: $bad. Do not port; tell the user."
  elif [[ "$base" != "$MAIN_BRANCH" && "$base" != dse6/* ]]; then
    code=STOP; text="unexpected base '$base' on $EOLIVELLI_REPO (expected $MAIN_BRANCH or dse6/...); tell the user."
  elif [[ "$lower_state" == "merged" && "$lower_base" != "$MAIN_BRANCH" ]]; then
    code=STOP; text="the origin PR #$lower_num of $lower is merged into $lower_base, not $MAIN_BRANCH; tell the user."
  elif [[ "$o_state" == "none" ]]; then
    if [[ "$labelled" == "true" ]]; then
      code=STOP; text="labelled $PORTED_LABEL but no PR on $ORIGIN_REPO matches its branch or title; tell the user."
    elif [[ -n "$origin_sha" && "$origin_sha" != "$sha" ]]; then
      code=STOP; text="branch $head exists on $ORIGIN_REPO at ${origin_sha:0:10} without a PR, and differs from eolivelli (${sha:0:10}); tell the user."
    elif [[ "$base" == "$MAIN_BRANCH" ]]; then
      code=PORT; text="port it (section 3), origin base $MAIN_BRANCH."
    elif [[ "$lower_state" == "none" ]]; then
      code=WAIT; text="port $lower_name first."
    elif [[ "$lower_state" == "closed" ]]; then
      code=STOP; text="the origin PR #$lower_num of $lower is closed without merge; tell the user."
    elif [[ "$lower_state" == "merged" ]]; then
      code=OWNER; text="origin PR #$lower_num ($lower) is merged into $MAIN_BRANCH, and #$num is not ported yet: the owner syncs eolivelli $MAIN_BRANCH with origin $MAIN_BRANCH, rebases $head onto $MAIN_BRANCH, pushes it to eolivelli and retargets #$num to $MAIN_BRANCH; tell the user."
      if [[ "$eol_has_lower" != "yes" ]]; then
        owner_steps="#$num does not contain the head ${lower_tip:0:10} of the merged origin PR #$lower_num: find the commits of #$num on its branch, rebase only them onto origin/$MAIN_BRANCH (git rebase --onto origin/$MAIN_BRANCH <last commit below them> $head), push with --force-with-lease and retarget #$num"
      else
        text="$text On a rebase conflict: git -C $WORK_DIR/owner-$num rebase --abort; git worktree remove --force $WORK_DIR/owner-$num."
        owner_cmd="mkdir -p $WORK_DIR && git fetch origin $MAIN_BRANCH && git fetch eolivelli $head && git push eolivelli refs/remotes/origin/$MAIN_BRANCH:refs/heads/$MAIN_BRANCH && git worktree add --detach $WORK_DIR/owner-$num refs/remotes/eolivelli/$head && git -C $WORK_DIR/owner-$num rebase --onto origin/$MAIN_BRANCH $lower_tip && git -C $WORK_DIR/owner-$num push --force-with-lease=refs/heads/$head:$sha eolivelli HEAD:refs/heads/$head && git worktree remove --force $WORK_DIR/owner-$num && gh pr edit $num --repo $EOLIVELLI_REPO --base $MAIN_BRANCH"
      fi
    elif [[ "$lower_origin_sha" != "$lower_tip" ]]; then
      code=STOP; text="branch $lower on $ORIGIN_REPO (${lower_origin_sha:-missing}) is not the head of its PR #$lower_num (${lower_tip:0:10}); tell the user."
    elif [[ "$eol_has_lower" != "yes" ]]; then
      code=OWNER; text="#$num does not contain the current head ${lower_tip:0:10} of $lower (origin PR #$lower_num): the owner rebases $head onto it on $EOLIVELLI_REPO first (patches.md section 4); tell the user."
    else
      code=PORT; text="port it (section 3), origin base $lower (stacked on origin PR #$lower_num)."
    fi
  elif [[ "$o_state" == "closed" ]]; then
    code=STOP; text="origin PR #$o_num is closed without merge; tell the user."
  elif [[ "$o_state" == "merged" ]]; then
    if [[ "$labelled" == "true" ]]; then
      code=DONE; text="merged on $ORIGIN_REPO as #$o_num, labelled."
    else
      code=LABEL; text="add the link comment and the label (section 4): origin PR #$o_num is merged."
    fi
  elif [[ "$lower_state" == "merged" && "$has_lower" == "yes" ]]; then
    code=RETARGET; text="origin PR #$lower_num ($lower) is merged into $MAIN_BRANCH: rebase the branch of origin PR #$o_num onto $MAIN_BRANCH and retarget it (section 5)."
    retarget_pr="$lower_num"
    retarget_tip="$lower_tip"
  elif [[ -n "$lower" && "$lower_state" != "open" && "$lower_state" != "merged" ]]; then
    code=STOP; text="origin PR #$o_num is open but $lower has no open or merged origin PR; tell the user."
  elif [[ "$o_base" != "$expected" ]]; then
    code=STOP; text="origin PR #$o_num has base $o_base, expected $expected; tell the user."
  elif [[ "$lower_state" == "open" && "$has_lower" != "yes" ]]; then
    code=OWNER; text="origin PR #$o_num does not contain the current head ${lower_tip:0:10} of $lower (origin PR #$lower_num): its origin branch must be rebased onto that head, which this skill does not do (the only force-push it does is section 5); tell the user."
    if [[ "$eol_has_lower" == "yes" && "$lower_eol_sha" == "$lower_tip" ]]; then
      owner_cmd="git fetch eolivelli $head && git push --force-with-lease=refs/heads/$head:$o_sha origin $sha:refs/heads/$head"
    else
      owner_steps="first rebase $head onto $lower on $EOLIVELLI_REPO (patches.md section 4), with eolivelli $lower equal to origin $lower (${lower_tip:0:10}); then push it to origin $head with --force-with-lease=refs/heads/$head:$o_sha"
    fi
  elif [[ "$labelled" != "true" ]]; then
    code=LABEL; text="add the link comment and the label (section 4): origin PR #$o_num is open."
  elif [[ "$o_sha" == "$sha" ]]; then
    code=DONE; text="open on $ORIGIN_REPO as #$o_num, same head, labelled."
  elif [[ "$fast_forward" == "yes" ]]; then
    code=UPDATE; text="eolivelli has new commits on top of origin PR #$o_num: push them (section 3f, fast-forward)."
  else
    # Heads differ, not a fast-forward: are they the same commits, rebased? (Computed here: only this path needs it.)
    fetch_branch origin "$o_base"
    fetch_branch eolivelli "$base"
    origin_own=$(git -C "$REPO_DIR" rev-list --count "refs/remotes/origin/$o_base..$o_sha")
    patch_ids "refs/remotes/eolivelli/$base..$sha"
    local eol_ids="$PIDS" eol_bad="$PID_BAD"
    if [[ -n "$eol_bad" ]]; then
      code=STOP; text="commit ${eol_bad:0:10} of #$num has no patch-id (empty or merge commit), so its origin PR #$o_num cannot be compared; tell the user."
    elif [[ "$origin_own" -gt "$n_commits" ]]; then
      # The origin PR may still hold a merged lower PR below its own commits: its old tip is o_sha~k.
      old_tip=$(git -C "$REPO_DIR" rev-parse "$o_sha~$n_commits")
      patch_ids "$old_tip..$o_sha"
      assoc="[]"
      local n_merges
      n_merges=$(git -C "$REPO_DIR" rev-list --merges --count "$old_tip..$o_sha")
      if [[ "$PIDS" == "$eol_ids" && "$n_merges" -eq 0 ]]; then
        assoc=$(origin_get "repos/$ORIGIN_REPO/commits/$old_tip/pulls")
        assoc=$(jq -c --arg t "$old_tip" --arg m "$MAIN_BRANCH" \
          '[.[] | select(.merged_at != null and .base.ref == $m and .head.sha == $t) | .number]' <<<"$assoc")
      fi
      if [[ $(jq 'length' <<<"$assoc") -gt 0 ]]; then
        retarget_pr=$(jq -r '.[0]' <<<"$assoc")
        retarget_tip="$old_tip"
        code=RETARGET; text="origin PR #$o_num still holds the commits of origin PR #$retarget_pr, merged into $MAIN_BRANCH, below its own: rebase its branch onto $MAIN_BRANCH (section 5)."
      else
        code=STOP; text="origin PR #$o_num has $origin_own commit(s) of its own above $o_base, #$num has $n_commits, and the commits below them are not the head of a merged origin PR; tell the user."
        owner_steps="rebase only the $n_commits commit(s) of #$num on origin $head onto origin/$o_base (git rebase --onto origin/$o_base $old_tip), then push with --force-with-lease=refs/heads/$head:$o_sha"
      fi
    elif [[ "$origin_own" -lt "$n_commits" ]]; then
      code=STOP; text="origin PR #$o_num has $origin_own commit(s) of its own above $o_base, #$num has $n_commits; tell the user."
    else
      patch_ids "refs/remotes/origin/$o_base..$o_sha"
      if [[ -n "$PID_BAD" || "$PIDS" != "$eol_ids" ]]; then
        code=STOP; text="origin PR #$o_num head ${o_sha:0:10} differs from eolivelli head ${sha:0:10}: not a fast-forward and not the same commits; tell the user."
      else
        merge_base "refs/remotes/origin/$o_base" "$o_sha"
        mb_origin="$MB"
        merge_base "refs/remotes/origin/$o_base" "$sha"
        mb_eol="$MB"
        is_ancestor "$mb_eol" "$mb_origin"
        if [[ "$ANC" == "yes" ]]; then
          code=OWNER; text="origin PR #$o_num holds the same commits as #$num, rebased onto a newer $o_base (origin head ${o_sha:0:10}): the owner sets eolivelli $head to the origin commit"
          if [[ "$o_base" == "$MAIN_BRANCH" ]]; then
            text="$text, after syncing eolivelli $MAIN_BRANCH with origin $MAIN_BRANCH"
            owner_cmd="git fetch origin $MAIN_BRANCH refs/pull/$o_num/head && git push eolivelli refs/remotes/origin/$MAIN_BRANCH:refs/heads/$MAIN_BRANCH && git push --force-with-lease=refs/heads/$head:$sha eolivelli $o_sha:refs/heads/$head"
          else
            owner_cmd="git fetch origin refs/pull/$o_num/head && git push --force-with-lease=refs/heads/$head:$sha eolivelli $o_sha:refs/heads/$head"
          fi
          if [[ "$base" != "$o_base" ]]; then
            text="$text, and retargets #$num to $o_base"
            owner_cmd="$owner_cmd && gh pr edit $num --repo $EOLIVELLI_REPO --base $o_base"
          fi
          text="$text; tell the user."
        else
          code=OWNER; text="#$num holds the same commits as origin PR #$o_num, rebased onto a newer $o_base: the origin branch must be force-pushed, which this skill does not do (the only force-push it does is section 5); tell the user."
          if [[ "$base" == "$o_base" ]]; then
            owner_cmd="git fetch eolivelli $head && git push --force-with-lease=refs/heads/$head:$o_sha origin $sha:refs/heads/$head"
          else
            owner_steps="first retarget #$num to $o_base on $EOLIVELLI_REPO (its base is $base), then push eolivelli $head to origin $head with --force-with-lease=refs/heads/$head:$o_sha"
          fi
        fi
      fi
    fi
  fi

  if [[ "$ORIGIN_API" == "curl" && ( "$code" == PORT || "$code" == UPDATE || "$code" == RETARGET ) ]]; then
    text="$text BLOCKED now: gh cannot write to $ORIGIN_REPO (see the WARNING at the end)."
  fi

  EVAL=$(jq -cn --argjson pr "$pr" --argjson commits "$commits" --arg bad "$bad" --argjson labelled "$labelled" \
    --argjson origin "$origin" --arg match "$match" --arg origin_sha "$origin_sha" \
    --arg lower "$lower" --arg lower_pr "$lower_pr" --argjson lower_origin "$lower_origin" \
    --arg lower_origin_sha "$lower_origin_sha" --arg expected "$expected" --arg code "$code" --arg text "$text" \
    --arg owner_cmd "$owner_cmd" --arg owner_steps "$owner_steps" \
    --arg retarget_pr "$retarget_pr" --arg retarget_tip "$retarget_tip" \
    '{number: $pr.number, title: $pr.title, url: $pr.url, draft: $pr.isDraft,
      branch: $pr.headRefName, base: $pr.baseRefName, head_sha: $pr.headRefOid,
      commits: $commits, author_ok: ($bad == "" and ($commits | length) > 0),
      bad_authors: (if $bad == "" then null else $bad end),
      labelled: $labelled,
      origin_pr: (if $origin == null then null else $origin + {matched_by: $match} end),
      origin_branch_sha: (if $origin_sha == "" then null else $origin_sha end),
      lower: (if $lower == "" then null else
        {branch: $lower, eolivelli_pr: (if $lower_pr == "" then null else ($lower_pr | tonumber) end),
         origin_pr: $lower_origin,
         origin_branch_sha: (if $lower_origin_sha == "" then null else $lower_origin_sha end)} end),
      origin_base: (if $expected == "" then null else $expected end),
      next: $code, next_text: $text, owner_command: (if $owner_cmd == "" then null else $owner_cmd end),
      owner_steps: (if $owner_steps == "" then null else $owner_steps end),
      retarget: (if $retarget_pr == "" then null else {lower_pr: ($retarget_pr | tonumber), lower_tip: $retarget_tip} end)}')
}

rate_note() {
  if [[ "$ORIGIN_API" == "curl" ]]; then
    log "NOTE: $ORIGIN_REPO was read with unauthenticated REST ($(cat "$RATE_FILE" 2>/dev/null || echo "?") requests left this hour)."
    log "WARNING: ORIGIN_API=curl: gh cannot write to $ORIGIN_REPO either, so PORT, UPDATE and RETARGET cannot be done now;"
    log "WARNING: the user must authorize the gh token for the $ORIGIN_OWNER organization (SSO) first: ${SSO_URL:-see gh auth status}"
  fi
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

# ── --check <n> ──────────────────────────────────────────────────────────────────────────────────────────────────────

if [[ "$MODE" == "check" ]]; then
  PR=$(gh pr view "$CHECK_PR" --repo "$EOLIVELLI_REPO" --json "$EOL_FIELDS" 2>"$TMP/gh.err") ||
    die "cannot read $EOLIVELLI_REPO#$CHECK_PR: $(tr '\n' ' ' <"$TMP/gh.err")"
  [[ $(jq -r '.state' <<<"$PR") == "OPEN" ]] || die "$EOLIVELLI_REPO#$CHECK_PR is not open."
  jq -e --arg l "$SOURCE_LABEL" 'any(.labels[]; .name == $l)' <<<"$PR" >/dev/null ||
    die "$EOLIVELLI_REPO#$CHECK_PR does not carry the label $SOURCE_LABEL."
  evaluate "$PR"
  RES="$EVAL"
  get() { jq -r "$1" <<<"$RES"; }
  stop() { NEXT=STOP; RES=$(jq -c --arg t "$1" '.next = "STOP" | .next_text = $t' <<<"$RES"); }
  HEAD_BRANCH=$(get .branch)
  EOL_BASE=$(get .base)
  HEAD_SHA=$(get .head_sha)
  TITLE=$(get .title)
  NEXT=$(get .next)

  log "Fetching $EOL_BASE and $HEAD_BRANCH from eolivelli..."
  git -C "$REPO_DIR" fetch --quiet eolivelli "+refs/heads/$EOL_BASE:refs/remotes/eolivelli/$EOL_BASE" \
    "+refs/heads/$HEAD_BRANCH:refs/remotes/eolivelli/$HEAD_BRANCH" 2>"$TMP/git.err" ||
    die "git fetch eolivelli failed: $(tr '\n' ' ' <"$TMP/git.err")"
  [[ $(git -C "$REPO_DIR" rev-parse "refs/remotes/eolivelli/$HEAD_BRANCH") == "$HEAD_SHA" ]] ||
    die "eolivelli/$HEAD_BRANCH moved while checking (GitHub says ${HEAD_SHA:0:10}); run the check again."

  # The PR's own commits, from git: eolivelli/<base>..eolivelli/<head>.
  GIT_LOG=$(range_log "refs/remotes/eolivelli/$EOL_BASE..refs/remotes/eolivelli/$HEAD_BRANCH")
  GIT_SHAS=$(cut -f1 <<<"$GIT_LOG" | sed '/^$/d' | sort)
  GH_SHAS=$(get '.commits[].sha' | sort)
  GIT_BAD=$(bad_in_log "$GIT_LOG")
  N_GIT=$(wc -w <<<"$GIT_SHAS")

  echo "PR=#$CHECK_PR $(get .url)"
  echo "TITLE=$TITLE"
  echo "DRAFT=$(get '.draft | if . then "yes" else "no" end')"
  echo "HEAD_BRANCH=$HEAD_BRANCH"
  echo "HEAD_SHA=$HEAD_SHA"
  echo "EOLIVELLI_BASE=$EOL_BASE"
  echo "COMMITS (git log eolivelli/$EOL_BASE..eolivelli/$HEAD_BRANCH):"
  print_log "$GIT_LOG"

  AUTHOR_CHECK=OK
  if [[ "$GIT_SHAS" != "$GH_SHAS" ]]; then
    AUTHOR_CHECK=BAD
    echo "MISMATCH: git and GitHub list different commits for the PR (GitHub: $(wc -w <<<"$GH_SHAS"), git: $N_GIT)."
  fi
  if [[ -n "$GIT_BAD" || $(get .author_ok) != "true" ]]; then
    AUTHOR_CHECK=BAD
    echo "BAD AUTHORS: git: ${GIT_BAD:-none}; GitHub: $(get '.bad_authors // "none"')"
  fi
  echo "AUTHOR_CHECK=$AUTHOR_CHECK ($N_GIT commit(s), required author $REQUIRED_AUTHOR, no co-authors)"

  ORIGIN_PR=$(get '.origin_pr.number // ""')
  if [[ -n "$ORIGIN_PR" ]]; then
    echo "ORIGIN_PR=#$ORIGIN_PR $(get .origin_pr.state) base $(get .origin_pr.base) head $(get '.origin_pr.head_sha[0:10]') (matched by $(get .origin_pr.matched_by)) $(get .origin_pr.url)"
  else
    echo "ORIGIN_PR=none (searched by branch and by title, open, merged and closed)"
  fi
  echo "ORIGIN_BRANCH_SHA=$(get '.origin_branch_sha // "none"')"
  if [[ $(get '.lower // ""') != "" ]]; then
    echo "LOWER=$(get .lower.branch) eolivelli PR $(get '.lower.eolivelli_pr // "none" | tostring') origin PR $(get '.lower.origin_pr | if . == null then "none" else "#\(.number) \(.state) base \(.base) head \(.head_sha[0:10])" end')"
  fi
  echo "ORIGIN_BASE=$(get '.origin_base // "none"')"

  if [[ "$AUTHOR_CHECK" == "BAD" ]]; then
    stop "the check of the PR's commits failed (above); do not port; tell the user."
  fi

  if [[ "$NEXT" == "PORT" ]]; then
    ORIGIN_BASE=$(get .origin_base)
    log "Fetching $ORIGIN_BASE from origin..."
    git -C "$REPO_DIR" fetch --quiet origin "+refs/heads/$ORIGIN_BASE:refs/remotes/origin/$ORIGIN_BASE" 2>"$TMP/git.err" ||
      die "git fetch origin $ORIGIN_BASE failed: $(tr '\n' ' ' <"$TMP/git.err")"
    PUSH_SHAS=$(git -C "$REPO_DIR" rev-list "refs/remotes/origin/$ORIGIN_BASE..$HEAD_SHA" | sort)
    if [[ "$PUSH_SHAS" != "$GIT_SHAS" ]]; then
      echo "MISMATCH: origin/$ORIGIN_BASE..$HEAD_BRANCH has $(wc -w <<<"$PUSH_SHAS") commit(s), the PR $N_GIT: eolivelli/$EOL_BASE and origin/$ORIGIN_BASE differ."
      stop "the origin PR would not show the same commits (origin/$ORIGIN_BASE differs from the eolivelli base); tell the user."
    else
      echo "COMMITS_TO_PUSH=$N_GIT (origin/$ORIGIN_BASE..$HEAD_BRANCH, the same as the PR's)"
    fi
    BODY=$(gh pr view "$CHECK_PR" --repo "$EOLIVELLI_REPO" --json body --jq '.body' 2>"$TMP/gh.err") ||
      die "cannot read the body of $EOLIVELLI_REPO#$CHECK_PR: $(tr '\n' ' ' <"$TMP/gh.err")"
    BODY_REFS=$(grep -oE '(^|[^A-Za-z0-9_/])#[0-9]+' <<<"$BODY" | grep -oE '#[0-9]+' | sort -u | paste -sd' ' - || true)
    if [[ -n "$BODY_REFS" ]]; then
      echo "BODY_REFS=$BODY_REFS (written as $EOLIVELLI_REPO#<n> in the origin PR body)"
    fi
  fi

  if [[ "$NEXT" == "UPDATE" ]]; then
    O_SHA=$(get .origin_pr.head_sha)
    UPDATE_LOG=$(range_log "$O_SHA..$HEAD_SHA")
    N_UPDATE=$(cut -f1 <<<"$UPDATE_LOG" | sed '/^$/d' | wc -l)
    echo "ORIGIN_HEAD_SHA=$O_SHA"
    echo "COMMITS_TO_PUSH=$N_UPDATE (git log ORIGIN_HEAD_SHA..HEAD_SHA):"
    print_log "$UPDATE_LOG"
    if [[ -n "$(bad_in_log "$UPDATE_LOG")" ]]; then
      echo "BAD AUTHORS in the commits to push: $(bad_in_log "$UPDATE_LOG")"
      stop "commits to push not authored by $REQUIRED_AUTHOR only; tell the user."
    fi
  fi

  if [[ "$NEXT" == "RETARGET" ]]; then
    O_SHA=$(get .origin_pr.head_sha)
    LOWER_PR=$(get .retarget.lower_pr)
    LOWER_TIP=$(get .retarget.lower_tip)
    log "Fetching $MAIN_BRANCH from origin..."
    git -C "$REPO_DIR" fetch --quiet origin "+refs/heads/$MAIN_BRANCH:refs/remotes/origin/$MAIN_BRANCH" 2>"$TMP/git.err" ||
      die "git fetch origin $MAIN_BRANCH failed: $(tr '\n' ' ' <"$TMP/git.err")"
    REPLAY=$(range_log "$LOWER_TIP..$O_SHA")
    N_REPLAY=$(cut -f1 <<<"$REPLAY" | sed '/^$/d' | wc -l)
    echo "ORIGIN_HEAD_SHA=$O_SHA"
    echo "LOWER_OLD_TIP=$LOWER_TIP (head of the merged origin PR #$LOWER_PR)"
    echo "COMMITS_TO_REPLAY=$N_REPLAY (git log LOWER_OLD_TIP..ORIGIN_HEAD_SHA):"
    print_log "$REPLAY"
    if [[ -n "$(bad_in_log "$REPLAY")" ]]; then
      echo "BAD AUTHORS in the commits to replay: $(bad_in_log "$REPLAY")"
      stop "commits to replay not authored by $REQUIRED_AUTHOR only; tell the user."
    elif [[ "$N_REPLAY" -eq 0 ]]; then
      stop "no commit to replay; tell the user."
    fi
  fi

  if [[ "$ORIGIN_API" == "curl" && ( "$NEXT" == PORT || "$NEXT" == UPDATE || "$NEXT" == RETARGET ) ]]; then
    stop "$NEXT is blocked: gh cannot write to $ORIGIN_REPO (SAML). The user must authorize the gh token for the $ORIGIN_OWNER organization first: ${SSO_URL:-see gh auth status}. Then run the check again."
  fi

  echo "NEXT=$NEXT: $(get .next_text)"
  if [[ $(get '.owner_command // ""') != "" ]]; then
    echo "OWNER_COMMAND=$(get .owner_command)"
    echo "  (for the owner only: tell it to the user; never run it in this skill)"
  fi
  if [[ $(get '.owner_steps // ""') != "" ]]; then
    echo "OWNER_STEPS=$(get .owner_steps)"
    echo "  (for the owner only: tell them to the user; never do them in this skill)"
  fi

  case "$NEXT" in
    PORT)
      ORIGIN_BASE=$(get .origin_base)
      BODY_FILE="$WORK_DIR/body-$CHECK_PR.md"
      DRAFT_FLAG=""
      [[ $(get .draft) == "true" ]] && DRAFT_FLAG=" --draft"
      # Bare #<n> references of the eolivelli body would link to unrelated PRs on datastax/cassandra.
      BODY_JQ='.body | gsub("(?<p>^|[^A-Za-z0-9_/])#(?<n>[0-9]+)"; "\(.p)eolivelli/cassandra#\(.n)")'
      PR_KIND="PR"
      [[ -n "$DRAFT_FLAG" ]] && PR_KIND="draft PR"
      echo "CONSENT=Ready to push branch $HEAD_BRANCH ($N_GIT commit(s), head ${HEAD_SHA:0:10}) to $ORIGIN_REPO and open a $PR_KIND titled \"$TITLE\" with base $ORIGIN_BASE. Proceed? (yes / no)"
      echo "COMMANDS (section 3e, only after the user said yes in section 3d; run them one by one, in this order):"
      echo "  mkdir -p $WORK_DIR"
      echo "  git push origin $HEAD_SHA:refs/heads/$HEAD_BRANCH"
      printf '  gh pr view %s --repo %s --json body --jq %s > %s\n' "$CHECK_PR" "$EOLIVELLI_REPO" "'$BODY_JQ'" "$BODY_FILE"
      echo "  gh pr create --repo $ORIGIN_REPO --head $HEAD_BRANCH --base $ORIGIN_BASE$DRAFT_FLAG --title \"\$(gh pr view $CHECK_PR --repo $EOLIVELLI_REPO --json title --jq .title)\" --body-file $BODY_FILE"
      echo "  rm -f $BODY_FILE"
      ;;
    UPDATE)
      echo "CONSENT=Push $N_UPDATE new commit(s) of $HEAD_BRANCH (head ${HEAD_SHA:0:10}) to $ORIGIN_REPO, fast-forward, updating origin PR #$ORIGIN_PR? (yes / no)"
      echo "COMMANDS (section 3f, only after the user said yes; one command):"
      echo "  git push origin $HEAD_SHA:refs/heads/$HEAD_BRANCH"
      ;;
    LABEL)
      ORIGIN_URL=$(get .origin_pr.url)
      COMMENTS=$(gh api --paginate "repos/$EOLIVELLI_REPO/issues/$CHECK_PR/comments" --jq '.[].body' 2>"$TMP/gh.err") ||
        die "cannot read the comments of $EOLIVELLI_REPO#$CHECK_PR: $(tr '\n' ' ' <"$TMP/gh.err")"
      LABEL_EXISTS=yes
      if ! gh api "repos/$EOLIVELLI_REPO/labels/$PORTED_LABEL" >/dev/null 2>"$TMP/gh.err"; then
        grep -q 'HTTP 404' "$TMP/gh.err" || die "cannot read the labels of $EOLIVELLI_REPO: $(tr '\n' ' ' <"$TMP/gh.err")"
        LABEL_EXISTS=no
      fi
      COMMENT_LINE="Ported to datastax/cassandra: $ORIGIN_URL"
      if grep -qxF "$COMMENT_LINE" <<<"$COMMENTS"; then
        echo "COMMENT=already posted ($COMMENT_LINE)"
        echo "CONSENT=Add label $PORTED_LABEL to PR #$CHECK_PR in $EOLIVELLI_REPO (the link comment is already there)? (yes / no)"
      else
        echo "CONSENT=Add label $PORTED_LABEL and a link comment to PR #$CHECK_PR in $EOLIVELLI_REPO? (yes / no)"
      fi
      echo "COMMANDS (section 4, only after the user said yes; run them one by one, in this order):"
      if [[ "$LABEL_EXISTS" == "no" ]]; then
        echo "  gh label create $PORTED_LABEL --repo $EOLIVELLI_REPO --color 0075ca --description \"This PR has been ported to datastax/cassandra\""
      fi
      if ! grep -qxF "$COMMENT_LINE" <<<"$COMMENTS"; then
        echo "  gh pr comment $CHECK_PR --repo $EOLIVELLI_REPO --body \"$COMMENT_LINE\""
      fi
      echo "  gh pr edit $CHECK_PR --repo $EOLIVELLI_REPO --add-label $PORTED_LABEL"
      ;;
    RETARGET)
      WT="$WORK_DIR/rebase-$CHECK_PR"
      RETARGET_NOTE=""
      if [[ $(get .origin_pr.base) == "$MAIN_BRANCH" ]]; then
        RETARGET_NOTE=" (it already has base $MAIN_BRANCH: the retarget changes nothing)"
      fi
      echo "CONSENT=Rebase branch $HEAD_BRANCH of origin PR #$ORIGIN_PR onto origin/$MAIN_BRANCH (replaying the $N_REPLAY commit(s) above), force-push it to $ORIGIN_REPO with --force-with-lease, and retarget origin PR #$ORIGIN_PR to $MAIN_BRANCH$RETARGET_NOTE? (yes / no)"
      echo "COMMANDS (section 5d, only after the user said yes in section 5c; run them one by one, in this order):"
      echo "  mkdir -p $WORK_DIR"
      echo "  git worktree remove --force $WT 2>/dev/null; git worktree prune"
      echo "  git fetch origin $MAIN_BRANCH"
      echo "  git worktree add --detach $WT $O_SHA"
      echo "  git -C $WT rebase --onto origin/$MAIN_BRANCH $LOWER_TIP"
      echo "  test \"\$(git -C $WT log --format='%ae %s' origin/$MAIN_BRANCH..HEAD)\" = \"\$(git log --format='%ae %s' $LOWER_TIP..$O_SHA)\" && echo REBASE_OK || echo REBASE_BAD"
      echo "  git -C $WT push --force-with-lease=refs/heads/$HEAD_BRANCH:$O_SHA origin HEAD:refs/heads/$HEAD_BRANCH"
      echo "  gh pr edit $ORIGIN_PR --repo $ORIGIN_REPO --base $MAIN_BRANCH"
      echo "  git worktree remove --force $WT"
      ;;
  esac
  rate_note
  [[ "$NEXT" != "STOP" ]] || exit 1
  exit 0
fi

# ── status of every PR ───────────────────────────────────────────────────────────────────────────────────────────────

RESULTS="[]"
while IFS= read -r pr; do
  [[ -n "$pr" ]] || continue
  evaluate "$pr"
  RESULTS=$(jq -c --argjson r "$EVAL" '. + [$r]' <<<"$RESULTS")
done < <(jq -c '.[]' <<<"$SOURCE_PRS")

if [[ "$MODE" == "json" ]]; then
  jq '.' <<<"$RESULTS"
  rate_note
  exit 0
fi

if [[ $(jq 'length' <<<"$RESULTS") -eq 0 ]]; then
  echo "No open PR of $EOLIVELLI_REPO carries the label $SOURCE_LABEL."
  rate_note
  exit 0
fi

echo ""
echo "dse6-split PRs of $EOLIVELLI_REPO and their peers on $ORIGIN_REPO (origin read via: $ORIGIN_API)"
echo "================================================================================================================"
jq -r '.[] |
  "#\(.number)  \(.title)",
  "    branch  \(.branch) (\(.head_sha[0:10]))  base \(.base)\(if .draft then "  draft" else "" end)",
  "    author  \(if .author_ok then "OK" else "BAD: \(.bad_authors // "no commits")" end) (\(.commits | length) commit(s))",
  "    origin  \(if .origin_pr == null then "none" else
       "#\(.origin_pr.number) \(.origin_pr.state), base \(.origin_pr.base), head \(.origin_pr.head_sha[0:10]), matched by \(.origin_pr.matched_by), \(.origin_pr.url)" end)",
  "    label   \(if .labelled then "yes" else "no" end)",
  "    NEXT    \(.next): \(.next_text)",
  (if .owner_command then "    owner   (for the owner only, never run by this skill) \(.owner_command)" else empty end),
  (if .owner_steps then "    owner   (steps for the owner only, never done by this skill) \(.owner_steps)" else empty end),
  ""' <<<"$RESULTS"
echo "================================================================================================================"
jq -r '"Total \(length); ported (origin PR open or merged) \([.[] | select(.origin_pr.state == "open" or .origin_pr.state == "merged")] | length); author problems \([.[] | select(.author_ok | not)] | length)",
  (group_by(.next) | .[] | "NEXT \(.[0].next): \([.[] | "#\(.number)"] | join(" "))")' <<<"$RESULTS"
rate_note
