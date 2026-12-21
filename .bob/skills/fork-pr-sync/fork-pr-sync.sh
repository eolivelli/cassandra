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

# fork-pr-sync.sh: mirrors ONE pull request of eolivelli/cassandra (the fork) to datastax/cassandra.
#
# Usage (from the root of the checkout):
#   bash .bob/skills/fork-pr-sync/fork-pr-sync.sh plan <n> [--branch <upstream branch>]
#       read-only: prints the state, the actions, the texts, PLAN_ID= and CONSENT= (or PLAN=EMPTY)
#   bash .bob/skills/fork-pr-sync/fork-pr-sync.sh apply <n> --consent '<CONSENT text>' [--branch <upstream branch>]
#       recomputes the plan and runs it only when the consent equals the recomputed CONSENT text exactly
#
# What it may write, and only in apply: a push of the fork PR head to one branch of datastax/cassandra (plain, or with
# a lease on the sha seen by the plan), a new PR there against main, and the title and description of that PR.
# It never writes to the fork and has no way to merge, close, approve, review, comment on or delete anything.
#
# Environment (for the tests; the defaults are the real setup):
#   FPS_REPO_DIR (the checkout; default: the one holding this script), FPS_FORK_REMOTE (default eolivelli),
#   FPS_UPSTREAM_REMOTE (default origin), FPS_GH (the gh binary; default gh), FPS_SETTLE_TRIES (default 6: re-reads
#   of the upstream PR after apply, 5 s apart, until GitHub shows the planned state).
#
# Exit codes: 0 plan ready, empty or merged / apply done; 1 STOP or consent refused (nothing written);
#             2 usage error; 3 ERROR reading a repository (nothing written); 4 apply failed part-way (see DONE=).
#
# Requires: gh (authenticated for github.com), git 2.29+, jq, sha256sum.

set -euo pipefail

FORK_REPO="eolivelli/cassandra"
FORK_OWNER="eolivelli"
UPSTREAM_REPO="datastax/cassandra"
UPSTREAM_OWNER="datastax"
MAIN="main"
SELF=".bob/skills/fork-pr-sync/fork-pr-sync.sh"
FORK_REMOTE="${FPS_FORK_REMOTE:-eolivelli}"
UPSTREAM_REMOTE="${FPS_UPSTREAM_REMOTE:-origin}"
GH="${FPS_GH:-gh}"
SETTLE_TRIES="${FPS_SETTLE_TRIES:-6}"

# The words that never go to datastax/cassandra (grep -E, case-insensitive): fork-only names and the words of
# PUBLIC_DENY_RE of the older sync skill.
PUBLIC_DENY_RE='eolivelli|dse-to-cc5|claude|anthropic|co-authored[- ]?by|generated[[:space:]]+with|ai[- ]?assistant'
PUBLIC_DENY_RE+='|(^|[^[:alnum:]_])llms?([^[:alnum:]_]|$)'
# A bare PR or issue reference (#123) of a fork text points to another PR on datastax/cassandra: refused.
# A qualified one (datastax/cassandra#123) is fine.
FORK_REF_RE='(^|[^[:alnum:]_/.#-])#[0-9]+'

usage() {
  echo "Usage: bash $SELF plan <fork PR number> [--branch <upstream branch>]" >&2
  echo "       bash $SELF apply <fork PR number> --consent '<CONSENT text>' [--branch <upstream branch>]" >&2
  exit 2
}

stop() {
  echo "STOP: $*"
  exit 1
}

die() {
  echo "ERROR: $*"
  exit 3
}

# ── arguments ─────────────────────────────────────────────────────────────────────────────────────────────────────

[[ $# -ge 2 ]] || usage
CMD="$1"
N="$2"
shift 2
[[ "$CMD" == plan || "$CMD" == apply ]] || usage
[[ "$N" =~ ^[1-9][0-9]*$ ]] || usage
BRANCH_ARG=""
CONSENT_ARG=""
HAVE_CONSENT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --branch) [[ $# -ge 2 && -z "$BRANCH_ARG" ]] || usage; BRANCH_ARG="$2"; [[ -n "$BRANCH_ARG" ]] || usage; shift 2 ;;
    --consent) [[ $# -ge 2 && -z "$HAVE_CONSENT" ]] || usage; CONSENT_ARG="$2"; HAVE_CONSENT=yes; shift 2 ;;
    *) usage ;;
  esac
done
if [[ "$CMD" == plan && -n "$HAVE_CONSENT" ]] || [[ "$CMD" == apply && -z "$HAVE_CONSENT" ]]; then usage; fi

for t in git jq sha256sum "$GH"; do
  command -v "$t" >/dev/null 2>&1 || die "$t is required but not found"
done

REPO_DIR="${FPS_REPO_DIR:-$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel 2>/dev/null || true)}"
if [[ -z "$REPO_DIR" ]] || ! git -C "$REPO_DIR" rev-parse --git-dir >/dev/null 2>&1; then
  die "no git checkout found"
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

g() {
  git -C "$REPO_DIR" "$@"
}

# remote_check <remote> <owner/repo>: both URLs of the remote (fetch and push) must name that repository.
remote_check() {
  local u
  for u in "$(g remote get-url "$1" 2>/dev/null || true)" "$(g remote get-url --push "$1" 2>/dev/null || true)"; do
    [[ "$u" =~ [/:]$2(\.git)?/?$ ]] || die "git remote '$1' must point to $2 (it is '${u:-missing}')"
  done
}
remote_check "$FORK_REMOTE" "$FORK_REPO"
remote_check "$UPSTREAM_REMOTE" "$UPSTREAM_REPO"
[[ "$FORK_REMOTE" != "$UPSTREAM_REMOTE" ]] || die "the fork and upstream remotes are the same"

# gh_fail <what>: reports a failed gh call (its stderr in $TMP/gh.err) and exits 3.
gh_fail() {
  local sso
  if grep -qi 'saml' "$TMP/gh.err"; then
    sso=$(grep -o 'https://github\.com/orgs/[^ ]*/sso[^ ]*' "$TMP/gh.err" | head -n 1 || true)
    die "gh cannot $1 (SAML): the user must authorize the gh token for the organization first:" \
      "${sso:-see gh auth status}. Nothing was written."
  fi
  die "gh cannot $1: $(tr '\n' ' ' <"$TMP/gh.err")"
}

# ls_remote <remote> <branch>: the sha of the branch, or "" when it does not exist.
ls_remote() {
  local out
  out=$(g ls-remote "$1" "refs/heads/$2" 2>"$TMP/git.err") ||
    die "git ls-remote $1 failed: $(tr '\n' ' ' <"$TMP/git.err")"
  awk -v r="refs/heads/$2" '$2 == r { print $1 }' <<<"$out"
}

# fetch_sha <remote> <branch> <sha>: makes the commit available locally (no local branch is touched).
fetch_sha() {
  g cat-file -e "$3^{commit}" 2>/dev/null && return 0
  g fetch --quiet --no-write-fetch-head "$1" "refs/heads/$2" 2>"$TMP/git.err" ||
    die "git fetch $1 $2 failed: $(tr '\n' ' ' <"$TMP/git.err")"
  g cat-file -e "$3^{commit}" 2>/dev/null || stop "$1/$2 moved while reading (it is no longer at ${3:0:10}); run again."
}

# guard <what> <file>: STOP when a line of the text must not go to datastax/cassandra.
guard() {
  local i w line why=""
  i=$(grep -n -i -m 1 -E -e "$PUBLIC_DENY_RE" "$2" | cut -d: -f1 || true)
  if [[ -n "$i" ]]; then
    w=$(sed -n "${i}p" "$2" | grep -o -i -E -e "$PUBLIC_DENY_RE" | head -n 1 |
      sed -E 's/^[^[:alnum:]]+//; s/[^[:alnum:]]+$//' || true)
    why="holds \"$w\", never written to $UPSTREAM_REPO"
  else
    i=$(grep -n -m 1 -E -e "$FORK_REF_RE" "$2" | cut -d: -f1 || true)
    [[ -z "$i" ]] || why="has a bare PR or issue reference, which would point to another PR on $UPSTREAM_REPO"
  fi
  if [[ -z "$i" ]]; then
    # A phrase of the list split by a line break: the lines joined.
    w=$(tr '\n' ' ' <"$2" | grep -o -i -E -e "$PUBLIC_DENY_RE" | head -n 1 || true)
    [[ -n "$w" ]] || return 0
    line=$(awk -v re="$PUBLIC_DENY_RE" \
      'NR > 1 && tolower(prev " " $0) ~ re { print prev " / " $0; exit } { prev = $0 }' "$2")
    stop "$1 holds \"$(tr -s ' ' <<<"$w" | sed -E 's/^[^[:alnum:]]+//; s/[^[:alnum:]]+$//')\" across a line break," \
      "never written to $UPSTREAM_REPO: \"${line:-(two lines joined)}\". The owner rewords it on the fork."
  fi
  line=$(sed -n "${i}p" "$2")
  if [[ ${#line} -gt 160 ]]; then line="${line:0:160}..."; fi
  stop "$1, line $i, $why: \"$line\". The owner rewords it on the fork."
}

# ── 1. the fork PR ─────────────────────────────────────────────────────────────────────────────────────────────────

FORK_FIELDS="number,state,isDraft,baseRefName,headRefName,headRefOid,headRepositoryOwner,title,body,commits"
if ! fpr=$("$GH" pr view "$N" --repo "$FORK_REPO" --json "$FORK_FIELDS" 2>"$TMP/gh.err"); then
  grep -q 'Could not resolve to a PullRequest' "$TMP/gh.err" && stop "$FORK_REPO has no PR #$N."
  gh_fail "read $FORK_REPO#$N"
fi
f_state=$(jq -r '.state' <<<"$fpr")
f_base=$(jq -r '.baseRefName' <<<"$fpr")
f_head=$(jq -r '.headRefName' <<<"$fpr")
f_sha=$(jq -r '.headRefOid' <<<"$fpr")
f_owner=$(jq -r '.headRepositoryOwner.login // ""' <<<"$fpr")
f_draft=$(jq -r '.isDraft' <<<"$fpr")
TITLE=$(jq -r '.title' <<<"$fpr")
jq -j '.body // ""' <<<"$fpr" >"$TMP/body"
[[ "$f_state" == OPEN ]] || stop "$FORK_REPO#$N is $f_state, not open."
[[ "$f_base" == "$MAIN" ]] || stop "$FORK_REPO#$N has base $f_base, not $MAIN: only PRs against $MAIN are mirrored."
[[ "$f_owner" == "$FORK_OWNER" ]] ||
  stop "$FORK_REPO#$N has its head on ${f_owner:-a deleted repository}, not $FORK_REPO."
[[ "$f_sha" =~ ^[0-9a-f]{40}$ ]] || die "$FORK_REPO#$N has no head sha"

# ── 2. its commits ─────────────────────────────────────────────────────────────────────────────────────────────────

git_sha=$(ls_remote "$FORK_REMOTE" "$f_head")
[[ "$git_sha" == "$f_sha" ]] ||
  stop "$FORK_REPO branch $f_head is at ${git_sha:-nothing} in git but GitHub says ${f_sha:0:10}:" \
    "run again in a minute."
fetch_sha "$FORK_REMOTE" "$f_head" "$f_sha"
main_sha=$(ls_remote "$UPSTREAM_REMOTE" "$MAIN")
[[ -n "$main_sha" ]] || die "$UPSTREAM_REPO has no branch $MAIN"
fetch_sha "$UPSTREAM_REMOTE" "$MAIN" "$main_sha"
mb=$(g merge-base "$f_sha" "$main_sha" 2>/dev/null) ||
  stop "the head ${f_sha:0:10} has no history in common with $MAIN."
g merge-base --is-ancestor "$mb" "$main_sha" || stop "the merge base ${mb:0:10} is not on the history of $MAIN."
g rev-list --reverse "$f_sha" "^$mb" >"$TMP/commits"
[[ -s "$TMP/commits" ]] || stop "$FORK_REPO#$N has no commit that $UPSTREAM_REPO $MAIN lacks."
merge=$(g rev-list --merges -n 1 "$f_sha" "^$mb")
[[ -z "$merge" ]] || stop "$FORK_REPO#$N holds the merge commit ${merge:0:10}: only linear PRs are mirrored."
jq -r '.commits[].oid' <<<"$fpr" | sort >"$TMP/gh.commits"
sort "$TMP/commits" >"$TMP/git.commits"
cmp -s "$TMP/gh.commits" "$TMP/git.commits" ||
  stop "GitHub lists $(wc -l <"$TMP/gh.commits") commit(s) for $FORK_REPO#$N, but $MAIN of $UPSTREAM_REPO" \
    "(${main_sha:0:10}) gives $(wc -l <"$TMP/git.commits"): the fork's $MAIN differs from $UPSTREAM_REPO's; the owner" \
    "syncs it first."
n_commits=$(wc -l <"$TMP/commits")

# ── 3. the upstream branch name ────────────────────────────────────────────────────────────────────────────────────

UB="${BRANCH_ARG:-$f_head}"
lb="${UB,,}"
[[ "$lb" != *eolivelli* && "$lb" != *dse-to-cc5* ]] ||
  stop "the branch name $UB names the fork: never on $UPSTREAM_REPO."
case "$lb" in
  main | main-* | hcd-*-release | cc-* | ds-trunk | master | trunk)
    stop "the branch name $UB is protected on $UPSTREAM_REPO: this skill never pushes to it." ;;
esac
if ! [[ "$UB" =~ ^[A-Za-z0-9._][A-Za-z0-9._/-]*$ ]] || ! g check-ref-format "refs/heads/$UB"; then
  stop "the branch name $UB is not a plain branch name."
fi
# Every branch on the upstream repository starts with its ticket: CNDB-<number> or HCD-<number>, in any case.
if ! [[ "$lb" =~ ^(cndb|hcd)-[0-9]+([^0-9]|$) ]]; then
  stop "the branch name $UB does not start with CNDB-<number> or HCD-<number>, as every branch on $UPSTREAM_REPO" \
    "must: ask the user for a name and give it with --branch."
fi
printf '%s\n' "$UB" >"$TMP/ub"
guard "the branch name" "$TMP/ub"

# ── 4. the texts that go upstream ──────────────────────────────────────────────────────────────────────────────────

printf '%s\n' "$TITLE" >"$TMP/title"
guard "the title of $FORK_REPO#$N" "$TMP/title"
guard "the description of $FORK_REPO#$N" "$TMP/body"
while read -r c; do
  g log -1 --format=%B "$c" >"$TMP/msg"
  guard "the message of commit ${c:0:10}" "$TMP/msg"
done <"$TMP/commits"

# ── 5. the state on datastax/cassandra ─────────────────────────────────────────────────────────────────────────────

UP_FIELDS="number,state,isDraft,baseRefName,headRefName,headRefOid,headRepositoryOwner,title,body,url,mergeCommit"
if ! ups=$("$GH" pr list --repo "$UPSTREAM_REPO" --head "$UB" --state all --limit 100 --json "$UP_FIELDS" \
  2>"$TMP/gh.err"); then
  gh_fail "read $UPSTREAM_REPO"
fi
ups=$(jq -c --arg b "$UB" --arg o "$UPSTREAM_OWNER" \
  '[.[] | select(.headRefName == $b and (.headRepositoryOwner.login // "") == $o)]' <<<"$ups")
u_sha=$(ls_remote "$UPSTREAM_REMOTE" "$UB")
open=$(jq -c '[.[] | select(.state == "OPEN")]' <<<"$ups")
merged=$(jq -c '[.[] | select(.state == "MERGED")] | sort_by(.number) | last // empty' <<<"$ups")
closed=$(jq -c '[.[] | select(.state == "CLOSED")] | sort_by(.number) | last // empty' <<<"$ups")

ACTIONS=()
FORCE=0
REWRITE=0
NEW=0
PUSH=""
UP_NUM=""
TEXT_WHAT=""
short="${f_sha:0:10}"
if [[ $(jq length <<<"$open") -gt 1 ]]; then
  stop "$UPSTREAM_REPO has $(jq length <<<"$open") open PRs on $UB: the owner closes the extra ones."
elif [[ $(jq length <<<"$open") -eq 1 ]]; then
  UP_NUM=$(jq -r '.[0].number' <<<"$open")
  u_url=$(jq -r '.[0].url' <<<"$open")
  u_base=$(jq -r '.[0].baseRefName' <<<"$open")
  u_ghsha=$(jq -r '.[0].headRefOid' <<<"$open")
  [[ "$u_base" == "$MAIN" ]] ||
    stop "$UPSTREAM_REPO#$UP_NUM ($u_url) has base $u_base, not $MAIN: this skill never changes a base."
  [[ -n "$u_sha" ]] || stop "$UPSTREAM_REPO#$UP_NUM is open but its branch $UB is gone: the owner checks it."
  [[ "$u_sha" == "$u_ghsha" ]] ||
    stop "$UPSTREAM_REPO branch $UB is at ${u_sha:0:10} in git but GitHub says ${u_ghsha:0:10}: run again in a minute."
  if [[ "$u_sha" == "$f_sha" ]]; then
    head_state="in sync at $short"
  else
    fetch_sha "$UPSTREAM_REMOTE" "$UB" "$u_sha"
    if g merge-base --is-ancestor "$u_sha" "$f_sha"; then
      PUSH=ff
      head_state="behind: ${u_sha:0:10} -> $short (fast-forward)"
      ACTIONS+=("PUSH_FAST_FORWARD $UB ${u_sha:0:10} -> $short")
    else
      PUSH=force
      FORCE=1
      head_state="diverged: ${u_sha:0:10} -> $short (force-push with lease)"
      ACTIONS+=("PUSH_FORCE_WITH_LEASE $UB ${u_sha:0:10} -> $short")
    fi
  fi
  jq -j '.[0].body // ""' <<<"$open" >"$TMP/up.body"
  [[ "$(jq -r '.[0].title' <<<"$open")" == "$TITLE" ]] || TEXT_WHAT="title"
  cmp -s "$TMP/up.body" "$TMP/body" || TEXT_WHAT="${TEXT_WHAT:+$TEXT_WHAT and }description"
  if [[ -n "$TEXT_WHAT" ]]; then
    REWRITE=1
    ACTIONS+=("PR_TEXT_REWRITE #$UP_NUM ($TEXT_WHAT)")
  fi
  STATE="STATE=OPEN $UPSTREAM_REPO#$UP_NUM $u_url: head $head_state; texts ${TEXT_WHAT:+differ ($TEXT_WHAT)}"
  [[ -n "$TEXT_WHAT" ]] || STATE+="same"
elif [[ -n "$merged" ]]; then
  STATE="STATE=MERGED $UPSTREAM_REPO#$(jq -r '.number' <<<"$merged") ($(jq -r '.url' <<<"$merged")) merged as"
  STATE+=" $(jq -r '.mergeCommit.oid // "unknown"' <<<"$merged"); nothing to do (use --branch for a new PR)"
elif [[ -n "$closed" ]]; then
  stop "$UPSTREAM_REPO#$(jq -r '.number' <<<"$closed") on $UB is closed without merge: the owner decides" \
    "(reopen there, or another --branch)."
elif [[ -n "$u_sha" ]]; then
  stop "$UPSTREAM_REPO has a branch $UB at ${u_sha:0:10} without a PR: the owner decides (or another --branch)."
else
  PUSH=new
  NEW=1
  STATE="STATE=NEW no branch $UB and no PR on $UPSTREAM_REPO"
  ACTIONS+=("PUSH_NEW $UB at $short ($n_commits commit(s) on $MAIN ${mb:0:10})")
  ACTIONS+=("PR_CREATE $UB -> $MAIN$([[ "$f_draft" != true ]] || echo ' (draft)')")
fi

# ── 6. the plan ────────────────────────────────────────────────────────────────────────────────────────────────────

PLAN_ID=$({
  printf '%s\0' "$N" "$f_sha" "$UB" "$u_sha" "$TITLE"
  cat "$TMP/body"
  printf '\0'
  printf '%s\0' "${ACTIONS[@]}"
} | sha256sum | cut -c1-8)
CONSENT="yes, run sync plan $PLAN_ID: $FORCE force-push(es), 0 base change(s), $REWRITE description rewrite(s),"
CONSENT+=" $NEW new PR(s) on $UPSTREAM_REPO"

print_plan() {
  echo "FORK_PR=$FORK_REPO#$N head $f_head at $short ($n_commits commit(s) on $MAIN ${mb:0:10}), draft $f_draft"
  echo "UPSTREAM_BRANCH=$UB"
  echo "$STATE"
  if [[ ${#ACTIONS[@]} -eq 0 ]]; then
    echo "PLAN=EMPTY"
    return
  fi
  echo "ACTIONS:"
  printf '  %s\n' "${ACTIONS[@]}"
  if [[ $NEW -eq 1 || "$TEXT_WHAT" == *title* ]]; then echo "TITLE=$TITLE"; else echo "TITLE=unchanged"; fi
  if [[ $NEW -eq 1 || "$TEXT_WHAT" == *description* ]]; then
    echo "DESCRIPTION_BEGIN"
    cat "$TMP/body"
    echo
    echo "DESCRIPTION_END"
  else
    echo "DESCRIPTION=unchanged"
  fi
  echo "PLAN=READY"
  echo "PLAN_ID=$PLAN_ID"
  echo "CONSENT=$CONSENT"
}

if [[ "$CMD" == plan ]]; then
  print_plan
  exit 0
fi

# ── apply ──────────────────────────────────────────────────────────────────────────────────────────────────────────

if [[ "$CONSENT_ARG" != "$CONSENT" ]]; then
  echo "REFUSED: the consent does not match the current plan of $FORK_REPO#$N (it changed, or the text differs)."
  echo "Nothing was done. Make a new plan and ask the owner again."
  exit 1
fi
if [[ ${#ACTIONS[@]} -eq 0 ]]; then
  echo "$STATE"
  echo "PLAN=EMPTY: nothing to do."
  exit 0
fi

DONE=()
# fail <step> <error file>: stops at once, saying what was and was not done.
fail() {
  echo "FAILED: $1: $(tr '\n' ' ' <"$2")"
  echo "DONE: ${DONE[*]:-nothing}"
  echo "NOT_DONE: everything after '$1'. Do not retry: report to the owner and make a new plan when asked."
  exit 4
}

case "$PUSH" in
  new | ff)
    g push --porcelain "$UPSTREAM_REMOTE" "$f_sha:refs/heads/$UB" >"$TMP/push.out" 2>&1 ||
      fail "push $UB" "$TMP/push.out"
    DONE+=("pushed $short to $UB")
    ;;
  force)
    g push --porcelain --force-with-lease="refs/heads/$UB:$u_sha" "$UPSTREAM_REMOTE" "$f_sha:refs/heads/$UB" \
      >"$TMP/push.out" 2>&1 || fail "push with lease $UB (expected ${u_sha:0:10})" "$TMP/push.out"
    DONE+=("pushed $short to $UB with lease on ${u_sha:0:10}")
    ;;
esac
if [[ -n "$PUSH" ]]; then
  now=$(ls_remote "$UPSTREAM_REMOTE" "$UB")
  echo "after the push $UB is at ${now:-nothing}" >"$TMP/verify.err"
  [[ "$now" == "$f_sha" ]] || fail "verify push" "$TMP/verify.err"
fi

if [[ $NEW -eq 1 ]]; then
  draft=()
  [[ "$f_draft" != true ]] || draft=(--draft)
  "$GH" pr create --repo "$UPSTREAM_REPO" --base "$MAIN" --head "$UB" --title "$TITLE" --body-file "$TMP/body" \
    "${draft[@]}" >"$TMP/create.out" 2>"$TMP/gh.err" || fail "create PR $UB -> $MAIN" "$TMP/gh.err"
  DONE+=("created PR $(tail -n 1 "$TMP/create.out")")
elif [[ $REWRITE -eq 1 ]]; then
  "$GH" pr edit "$UP_NUM" --repo "$UPSTREAM_REPO" --title "$TITLE" --body-file "$TMP/body" \
    >/dev/null 2>"$TMP/gh.err" || fail "rewrite $TEXT_WHAT of #$UP_NUM" "$TMP/gh.err"
  DONE+=("rewrote $TEXT_WHAT of #$UP_NUM")
fi

echo "DONE: ${DONE[*]}"
# The upstream PR as GitHub shows it now.
match=no
for ((i = 1; i <= SETTLE_TRIES; i++)); do
  if ! res=$("$GH" pr list --repo "$UPSTREAM_REPO" --head "$UB" --state open --limit 100 --json "$UP_FIELDS" \
    2>"$TMP/gh.err"); then
    echo "WARNING: cannot re-read $UPSTREAM_REPO: $(tr '\n' ' ' <"$TMP/gh.err")"
    break
  fi
  res=$(jq -c --arg b "$UB" --arg o "$UPSTREAM_OWNER" \
    '[.[] | select(.headRefName == $b and (.headRepositoryOwner.login // "") == $o)] | first // empty' <<<"$res")
  if [[ -n "$res" ]]; then
    jq -j '.body // ""' <<<"$res" >"$TMP/up.body"
    if [[ "$(jq -r '.headRefOid' <<<"$res")" == "$f_sha" && "$(jq -r '.title' <<<"$res")" == "$TITLE" ]] &&
      cmp -s "$TMP/up.body" "$TMP/body"; then
      match=yes
      break
    fi
  fi
  [[ $i -eq $SETTLE_TRIES ]] || sleep 5
done
if [[ -n "${res:-}" ]]; then
  echo "UPSTREAM_PR=$(jq -r '.url' <<<"$res") head $(jq -r '.headRefOid' <<<"$res") MATCH=$match"
else
  echo "UPSTREAM_PR=not found MATCH=no"
fi
if [[ "$match" != yes ]]; then
  echo "WARNING: $UPSTREAM_REPO does not show the planned state yet: report it to the owner."
  exit 4
fi
