#!/usr/bin/env bash
# Collects review data (reviews, inline comments, conversation, commits, thread
# resolution) of the last N PRs merged into the BASE branches of REPO, for the reviewer-hints
# synthesis. Requires gh authenticated with access to REPO (SAML-authorized for datastax) and jq.
set -euo pipefail

REPO=${REPO:-datastax/cassandra}
# main was main-5.0 until 2026-11; PRs merged before the rename keep their old base name.
BASE=${BASE:-main main-5.0 main-4.0}
COUNT=${COUNT:-30}
OUT=${OUT:-reviewer-hints/source-data}
# Optional file of PR numbers (one per line): fetch exactly these instead of selecting by BASE/COUNT.
PR_LIST=${PR_LIST:-}

OWNER=${REPO%/*}
NAME=${REPO#*/}

gh api "repos/$REPO" -q .full_name >/dev/null || { echo "gh cannot read $REPO (SAML?)" >&2; exit 1; }

mkdir -p "$OUT/prs"

# Runs "$@" (a command writing JSON to stdout) into file $1, retrying transient GitHub errors (502...).
# The file is replaced only when the command succeeds and its output is valid JSON.
fetch_to() {
  local out=$1 i; shift
  for i in 1 2 3 4 5 6; do
    if "$@" > "$out.tmp" && jq -e . "$out.tmp" >/dev/null 2>&1; then mv "$out.tmp" "$out"; return 0; fi
    echo "  attempt $i failed: $*; retrying in $((i * 20))s" >&2
    sleep $((i * 20))
  done
  rm -f "$out.tmp"
  echo "giving up: $*" >&2
  return 1
}

paginate() { gh api --paginate "$1" | jq -s 'add // []'; }

# REST pages of closed PRs into BASE $1, most recently updated first, until $2 merged PRs are seen.
# Every PR merged after time T has updated_at >= T, so this window holds the most recently merged ones.
merged_window() {
  local base=$1 want=$2 page=1 got=0 batch
  while [ "$got" -lt "$want" ]; do
    batch=$(gh api "repos/$REPO/pulls?state=closed&base=$base&sort=updated&direction=desc&per_page=100&page=$page") || return 1
    [ "$(jq length <<<"$batch")" -eq 0 ] && break
    jq 'map(select(.merged_at != null))' <<<"$batch"
    got=$(( got + $(jq 'map(select(.merged_at != null)) | length' <<<"$batch") ))
    page=$(( page + 1 ))
  done
}

list_merged() {
  local b
  for b in $BASE; do
    merged_window "$b" "$COUNT" || return 1
  done | jq -s --argjson n "$COUNT" 'add // [] | unique_by(.number) | sort_by(.merged_at) | reverse | .[:$n]
      | map({number, title, author: .user.login, createdAt: .created_at, mergedAt: .merged_at,
             url: .html_url, labels: [.labels[].name], baseRefName: .base.ref})'
}

# BASE is a space-separated list of base branches. The selection is kept across reruns, so an
# interrupted run resumes with the same PRs: delete merged-prs.json to select again.
if [ -n "$PR_LIST" ]; then
  PR_NUMBERS=$(grep -Eo '^[0-9]+' "$PR_LIST")
else
  if [ ! -s "$OUT/merged-prs.json" ] || [ "$(jq length "$OUT/merged-prs.json")" -ne "$COUNT" ]; then
    fetch_to "$OUT/merged-prs.json" list_merged
  fi
  PR_NUMBERS=$(jq -r '.[].number' "$OUT/merged-prs.json")
fi

THREADS_QUERY='
query($owner:String!, $name:String!, $number:Int!, $endCursor:String) {
  repository(owner:$owner, name:$name) {
    pullRequest(number:$number) {
      reviewThreads(first:100, after:$endCursor) {
        pageInfo { hasNextPage endCursor }
        nodes {
          isResolved isOutdated path line
          resolvedBy { login }
          comments(first:100) { nodes { databaseId author { login } createdAt } }
        }
      }
    }
  }
}'

get_pr() {
  gh api "repos/$REPO/pulls/$1" | jq '{number, title, body, html_url, user: .user.login,
      created_at, merged_at, merged_by: .merged_by.login, base: .base.ref,
      head_sha: .head.sha, merge_commit_sha, additions, deletions, changed_files, commits,
      review_comments, comments}'
}
get_reviews() {
  paginate "repos/$REPO/pulls/$1/reviews" | jq 'map({id, user: .user.login, user_type: .user.type,
      association: .author_association, state, submitted_at, commit_id, body})'
}
get_review_comments() {
  paginate "repos/$REPO/pulls/$1/comments" | jq 'map({id, in_reply_to_id, pull_request_review_id,
      user: .user.login, user_type: .user.type, association: .author_association, created_at,
      updated_at, path, line, original_line, side, outdated: (.line == null), commit_id,
      original_commit_id, diff_hunk, body})'
}
get_conversation() {
  paginate "repos/$REPO/issues/$1/comments" | jq 'map({id, user: .user.login, user_type: .user.type,
      association: .author_association, created_at, body})'
}
get_commits() {
  paginate "repos/$REPO/pulls/$1/commits" | jq 'map({sha, author: .author.login,
      date: .commit.committer.date, message: .commit.message})'
}
get_threads() {
  gh api graphql --paginate -F owner="$OWNER" -F name="$NAME" -F number="$1" -f query="$THREADS_QUERY" \
    | jq -s '[.[].data.repository.pullRequest.reviewThreads.nodes[]
        | {isResolved, isOutdated, path, line, resolvedBy: .resolvedBy.login,
           comment_ids: [.comments.nodes[].databaseId],
           authors: [.comments.nodes[].author.login] | unique}]'
}

FILES="pr reviews review-comments conversation commits threads"
for n in $PR_NUMBERS; do
  d="$OUT/prs/$n"
  if [ -n "$PR_LIST" ] && [ ! -s "$d/pr.json" ]; then
    # a number in a commit title may not be a PR of REPO (e.g. a ported upstream PR)
    probe=$(gh api "repos/$REPO/pulls/$n" -q .number 2>&1 || true)
    if [[ "$probe" == *"HTTP 404"* ]]; then
      echo "PR #$n: not a PR of $REPO, skipped" >&2
      continue
    fi
  fi
  mkdir -p "$d"
  echo "PR #$n" >&2
  for f in $FILES; do
    [ -s "$d/$f.json" ] && continue # fetched by an earlier run
    fetch_to "$d/$f.json" "get_${f//-/_}" "$n"
  done
done

if [ -n "$PR_LIST" ]; then
  jq -s 'map(select(.merged_at != null)
      | {number, title, author: .user, createdAt: .created_at, mergedAt: .merged_at, url: .html_url,
         labels: [], baseRefName: .base}) | sort_by(.mergedAt) | reverse' "$OUT"/prs/*/pr.json > "$OUT/merged-prs.json"
fi

# Drop folders of PRs no longer selected (from an earlier selection).
for d in "$OUT"/prs/*/; do
  jq -e --argjson n "$(basename "$d")" 'any(.[]; .number == $n)' "$OUT/merged-prs.json" >/dev/null || rm -rf "$d"
done

# Activity per login, to map reviewers (bots, Sonar and bot-like service accounts excluded).
IGNORED_LOGINS='["plpesvc-ds", "cassci-bot"]'
jq -rs --argjson ignored "$IGNORED_LOGINS" '[.[][] | select(.user_type != "Bot" and (.user | IN($ignored[]) | not) and (.user | test("sonar"; "i") | not)) | .user] | group_by(.) | map([.[0], length])
        | sort_by(-.[1]) | .[] | @tsv' \
  "$OUT"/prs/*/reviews.json "$OUT"/prs/*/review-comments.json "$OUT"/prs/*/conversation.json \
  > "$OUT/logins.tsv"

echo "done: $(jq length "$OUT/merged-prs.json") PRs in $OUT" >&2
