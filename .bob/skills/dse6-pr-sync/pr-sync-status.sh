#!/usr/bin/env bash
# pr-sync-status.sh — Query PR sync state between eolivelli/cassandra and datastax/cassandra.
#
# Usage: bash pr-sync-status.sh [--json]
#
# Prints a human-readable table (default) or JSON (--json) of:
#   - Open PRs in eolivelli/cassandra that carry the "dse6-split" label
#   - For each, whether a peer PR exists in datastax/cassandra (matched by branch name or title)
#   - Whether the "dse6-ported-to-origin" label is already set in eolivelli
#   - Author check: all commits must be from enrico.olivelli@ibm.com
#
# Requires: gh (GitHub CLI), jq, git

set -euo pipefail

JSON_MODE=0
[[ "${1:-}" == "--json" ]] && JSON_MODE=1

EOLIVELLI_REPO="eolivelli/cassandra"
ORIGIN_REPO="datastax/cassandra"
REQUIRED_AUTHOR="enrico.olivelli@ibm.com"
SOURCE_LABEL="dse6-split"
PORTED_LABEL="dse6-ported-to-origin"

# ── helpers ──────────────────────────────────────────────────────────────────

check_deps() {
  for cmd in gh jq git; do
    if ! command -v "$cmd" &>/dev/null; then
      echo "ERROR: '$cmd' is required but not found in PATH." >&2
      exit 1
    fi
  done
}

# Fetch all open PRs from a repo that carry a given label.
# Output: JSON array (raw gh API response items).
# Note: 'commits' is NOT fetched here to avoid the GraphQL 500k-node limit;
# author checking is done per-PR via check_authors().
fetch_labeled_prs() {
  local repo="$1" label="$2"
  gh pr list \
    --repo "$repo" \
    --label "$label" \
    --state open \
    --json number,title,headRefName,labels,url \
    --limit 200
}

# Fetch all open PRs from origin repo (no label filter needed for lookup).
fetch_origin_prs() {
  gh pr list \
    --repo "$ORIGIN_REPO" \
    --state open \
    --json number,title,headRefName,url \
    --limit 200
}

# For a given PR (eolivelli repo), check that every commit author email is the required one.
# Returns: "ok" or "bad:<author1>,<author2>..."
check_authors() {
  local pr_number="$1"
  local bad_authors
  bad_authors=$(gh pr view "$pr_number" \
    --repo "$EOLIVELLI_REPO" \
    --json commits \
    --jq \
    '[.commits[].authors[].email | select(. != "'"$REQUIRED_AUTHOR"'")] | unique | join(",")')
  if [[ -z "$bad_authors" ]]; then
    echo "ok"
  else
    echo "bad:$bad_authors"
  fi
}

# ── main ─────────────────────────────────────────────────────────────────────

check_deps

echo "Fetching PRs from $EOLIVELLI_REPO (label: $SOURCE_LABEL)..." >&2
SOURCE_PRS=$(fetch_labeled_prs "$EOLIVELLI_REPO" "$SOURCE_LABEL")

SOURCE_COUNT=$(echo "$SOURCE_PRS" | jq 'length')
if [[ "$SOURCE_COUNT" -eq 0 ]]; then
  echo "No open PRs found in $EOLIVELLI_REPO with label '$SOURCE_LABEL'." >&2
  if [[ "$JSON_MODE" -eq 1 ]]; then echo "[]"; fi
  exit 0
fi

echo "Fetching open PRs from $ORIGIN_REPO..." >&2
ORIGIN_PRS=$(fetch_origin_prs)

# Build a lookup: branch → origin PR number+url, and title → origin PR number+url
ORIGIN_BRANCH_MAP=$(echo "$ORIGIN_PRS" | jq -r '.[] | "\(.headRefName)\t\(.number)\t\(.url)"')
ORIGIN_TITLE_MAP=$(echo "$ORIGIN_PRS"  | jq -r '.[] | "\(.title)\t\(.number)\t\(.url)"')

# Associative maps
declare -A BRANCH_TO_ORIGIN_NUM BRANCH_TO_ORIGIN_URL TITLE_TO_ORIGIN_NUM TITLE_TO_ORIGIN_URL

while IFS=$'\t' read -r branch num url; do
  BRANCH_TO_ORIGIN_NUM["$branch"]="$num"
  BRANCH_TO_ORIGIN_URL["$branch"]="$url"
done <<< "$ORIGIN_BRANCH_MAP"

while IFS=$'\t' read -r title num url; do
  TITLE_TO_ORIGIN_NUM["$title"]="$num"
  TITLE_TO_ORIGIN_URL["$title"]="$url"
done <<< "$ORIGIN_TITLE_MAP"

# ── process each source PR ───────────────────────────────────────────────────

RESULTS=()

while IFS= read -r pr_json; do
  NUMBER=$(echo "$pr_json"   | jq -r '.number')
  TITLE=$(echo "$pr_json"    | jq -r '.title')
  BRANCH=$(echo "$pr_json"   | jq -r '.headRefName')
  URL=$(echo "$pr_json"      | jq -r '.url')
  ALREADY_PORTED=$(echo "$pr_json" | jq -r --arg l "$PORTED_LABEL" \
    '[.labels[].name] | contains([$l]) | tostring')

  echo "Checking PR #$NUMBER: $TITLE..." >&2
  AUTHOR_CHECK=$(check_authors "$NUMBER")

  # Match by branch name first, then by title
  ORIGIN_NUM=""
  ORIGIN_URL=""
  if [[ -n "${BRANCH_TO_ORIGIN_NUM[$BRANCH]:-}" ]]; then
    ORIGIN_NUM="${BRANCH_TO_ORIGIN_NUM[$BRANCH]}"
    ORIGIN_URL="${BRANCH_TO_ORIGIN_URL[$BRANCH]}"
  elif [[ -n "${TITLE_TO_ORIGIN_NUM[$TITLE]:-}" ]]; then
    ORIGIN_NUM="${TITLE_TO_ORIGIN_NUM[$TITLE]}"
    ORIGIN_URL="${TITLE_TO_ORIGIN_URL[$TITLE]}"
  fi

  RESULTS+=("$(jq -cn \
    --argjson  num         "$NUMBER" \
    --arg      title       "$TITLE" \
    --arg      branch      "$BRANCH" \
    --arg      url         "$URL" \
    --arg      author_check "$AUTHOR_CHECK" \
    --arg      already_ported "$ALREADY_PORTED" \
    --arg      origin_num  "$ORIGIN_NUM" \
    --arg      origin_url  "$ORIGIN_URL" \
    '{number:$num, title:$title, branch:$branch, url:$url,
      author_check:$author_check, already_ported:($already_ported=="true"),
      origin_pr_number:(if $origin_num=="" then null else ($origin_num|tonumber) end),
      origin_pr_url:(if $origin_url=="" then null else $origin_url end)}')")
done < <(echo "$SOURCE_PRS" | jq -c '.[]')

JSON_OUT=$(printf '%s\n' "${RESULTS[@]}" | jq -s '.')

if [[ "$JSON_MODE" -eq 1 ]]; then
  echo "$JSON_OUT"
  exit 0
fi

# ── human-readable table ─────────────────────────────────────────────────────

echo ""
echo "═══════════════════════════════════════════════════════════════════════════"
printf "%-6s  %-45s  %-12s  %-12s  %s\n" "PR#" "Title (truncated)" "Author OK?" "Ported?" "Origin PR"
echo "───────────────────────────────────────────────────────────────────────────"

echo "$JSON_OUT" | jq -r '.[] |
  [
    (.number|tostring),
    (.title | .[0:45]),
    (if .author_check == "ok" then "✓" else "✗ "+.author_check end),
    (if .already_ported then "✓ labelled" else "–" end),
    (if .origin_pr_number then ("#"+(.origin_pr_number|tostring)+" "+.origin_pr_url) else "not found" end)
  ] | @tsv' | while IFS=$'\t' read -r num title auth ported origin; do
    printf "%-6s  %-45s  %-12s  %-12s  %s\n" "$num" "$title" "$auth" "$ported" "$origin"
  done

echo "═══════════════════════════════════════════════════════════════════════════"
echo ""
