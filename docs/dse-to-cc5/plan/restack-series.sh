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

# restack-series.sh: the pure restack of the series after one patch was squash-merged into the feature branch.
#
# Usage (from any directory of the checkout):
#   bash docs/dse-to-cc5/plan/restack-series.sh [--dry-run|--push] [<new feature head>]
#
# The stack comes from restack-series.txt, next to this script. The new feature head defaults to the fork's feature
# branch; it must be a squash (one parent) whose tree is the tree of one branch based on the feature branch: that
# branch is the merged one. Every other branch is replayed bottom-up onto its new parent, commit by commit, in the
# object database only (nothing is checked out, no ref is changed locally); the merged branch's children go onto the
# new feature head. Checks, per branch: the new tree is the old one with the squash merged in (the old tree when the
# branch already held the merged patch), `git range-diff` "=" for every commit (a commit that differs by its context
# only, the squash having touched lines next to its own, is accepted when the tree check passes, on a WARN line), the
# identities and messages copied, no Claude reference in messages or paths. One line per branch (OK, WARN or FAIL),
# then OK or FAIL. No build, no test.
# --dry-run (the default) prints the pushes and gh calls; --push, only when every check passes: pushes the feature
# branch if the fork lags, the new bottom(s), changes their PRs' base to the feature branch, closes the merged PR
# (its branch kept), pushes the rest in one atomic push, every push with leases on the fetched heads, and rewrites
# restack-series.txt (commit it). A rerun recomputes the commits (new committer dates) and checks them again.
set -euo pipefail

die() { echo "ERROR: $*" >&2; exit 2; }
PUSH=no; NEWF_ARG=""
for a in "$@"; do
  case "$a" in
    --push) PUSH=yes ;;
    --dry-run) PUSH=no ;;
    -*) die "usage: $0 [--dry-run|--push] [<new feature head>]" ;;
    *) NEWF_ARG="$a" ;;
  esac
done
DATA="$(cd "$(dirname "$0")" && pwd)/restack-series.txt"
DENY='claude|anthropic|co-authored-by|generated with|ai assistant'

declare -A PARENT=() PRN=() MERGES=() OLD=() NEW=() OBASE=() NBASE=()
ORDER=(); REMOTE=""; REPO=""; FEAT=""; ORIGIN_REPO=""
while read -a w; do   # no -r: a trailing backslash continues a line
  [[ ${#w[@]} -gt 0 && "${w[0]}" != \#* ]] || continue
  case "${w[0]}" in
    remote) REMOTE="${w[1]}" ;;
    repo) REPO="${w[1]}" ;;
    origin-repo) ORIGIN_REPO="${w[1]}" ;;
    feature) FEAT="${w[1]}" ;;
    *) ORDER+=("${w[0]}"); PARENT[${w[0]}]="${w[1]}"; PRN[${w[0]}]="${w[2]}"
       [[ "${w[3]:-}" != merge ]] || MERGES[${w[0]}]="${w[*]:4}" ;;
  esac
done <"$DATA"
[[ -n "$REMOTE" && -n "$REPO" && -n "$FEAT" && -n "$ORIGIN_REPO" ]] || die "remote, repo, origin-repo, feature missing"

TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
specs=("+refs/heads/$FEAT:refs/remotes/$REMOTE/$FEAT")
for b in "${ORDER[@]}"; do specs+=("+refs/heads/$b:refs/remotes/$REMOTE/$b"); done
git -c submodule.recurse=false fetch -q "$REMOTE" "${specs[@]}"
tip() { git rev-parse --verify -q "refs/remotes/$REMOTE/$1^{commit}" || die "no $REMOTE/$1"; }
tree() { git rev-parse "$1^{tree}"; }
FEATR=$(tip "$FEAT")
NEWF=$(git rev-parse --verify "${NEWF_ARG:-$FEATR}^{commit}")
for b in "${ORDER[@]}"; do OLD[$b]=$(tip "$b"); done
[[ $(git rev-list --no-walk --parents "$NEWF" | wc -w) -eq 2 ]] || die "${NEWF:0:10} is not a commit with one parent"
OLDF=$(git rev-parse "$NEWF^")
git merge-base --is-ancestor "$FEATR" "$NEWF" || die "$REMOTE/$FEAT is not an ancestor of ${NEWF:0:10}"

M=""; up=yes
for b in "${ORDER[@]}"; do
  [[ "${PARENT[$b]}" != "$FEAT" ]] || git merge-base --is-ancestor "$NEWF" "${OLD[$b]}" || up=no
done
[[ $up == no ]] || { echo "OK: every branch on $FEAT is based on ${NEWF:0:10}, nothing to restack"; exit 0; }
for b in "${ORDER[@]}"; do
  [[ "${PARENT[$b]}" == "$FEAT" ]] || continue
  [[ $(git merge-base "${OLD[$b]}" "$NEWF") == "$OLDF" ]] ||
    die "$b is not based on ${OLDF:0:10}, the parent of the new feature head: nothing to restack, or not a squash"
  [[ -z "${MERGES[$b]:-}" && $(tree "${OLD[$b]}") == $(tree "$NEWF") ]] && M="$b"
done
[[ -n "$M" ]] || die "no branch on $FEAT has the tree of ${NEWF:0:10}: the squash is not one patch of the series"
echo "feature $FEAT ${OLDF:0:10} -> ${NEWF:0:10}: merged $M (#${PRN[$M]})"

# pick <commit> <onto> <keep author date: yes|no>: prints the commit made from <commit> on <onto> with its tree
# <tree> (or, when no tree is given, <commit>'s changes merged onto <onto>); fails on a conflict.
pick() {
  local c="$1" onto="$2" t="${4:-}" f
  if [[ -z "$t" ]]; then t=$(git merge-tree --write-tree --merge-base="$c^" "$onto" "$c" | head -n 1) || return 1; fi
  git cat-file commit "$c" | sed '1,/^$/d' >"$TMP/msg"
  mapfile -t f < <(git log -1 --format='%an%n%ae%n%ad%n%cn%n%ce' --date=raw "$c")
  local -a parents=(-p "$onto"); [[ -z "${5:-}" ]] || parents+=(-p "$5")
  if [[ "$3" == yes ]]; then export GIT_AUTHOR_DATE="${f[2]}"; else unset GIT_AUTHOR_DATE; fi
  GIT_AUTHOR_NAME="${f[0]}" GIT_AUTHOR_EMAIL="${f[1]}" GIT_COMMITTER_NAME="${f[3]}" GIT_COMMITTER_EMAIL="${f[4]}" \
    git commit-tree "$t" "${parents[@]}" -F "$TMP/msg"
}

# expected <old commit>: sets EXP to the tree its new commit must have: its own when it holds the merged branch, else
# the squash merged into it (a conflict is a failure).
expected() {
  if git merge-base --is-ancestor "${OLD[$M]}" "$1"; then EXP=$(tree "$1"); return 0; fi
  EXP=$(git merge-tree --write-tree --merge-base="$OLDF" "$1" "$NEWF" | head -n 1) ||
    { WHY="the squash does not merge cleanly into ${1:0:10}"; return 1; }
}

# rebuild_merges <branch>: the branch as its new base plus a merge of each listed branch's new head, the conflicted
# paths taken from the old merge.
rebuild_merges() {
  local b="$1" cur="${NBASE[$1]}" i=0 out t m p e
  local -a lst olds; read -r -a lst <<<"${MERGES[$b]}"
  mapfile -t olds < <(git rev-list --first-parent --reverse "${OBASE[$b]}..${OLD[$b]}")
  [[ ${#olds[@]} -eq ${#lst[@]} ]] || { WHY="${#olds[@]} commits above the base, ${#lst[@]} merges listed"; return 1; }
  for m in "${olds[@]}"; do
    [[ $(git rev-parse -q --verify "$m^2") == "${OLD[${lst[$i]}]}" ]] ||
      { WHY="${m:0:10} is not the merge of the old ${lst[$i]}"; return 1; }
    [[ "${NEW[${lst[$i]}]:-none}" != none ]] || { WHY="${lst[$i]} failed or comes later"; return 1; }
    out=$(git merge-tree --write-tree --name-only "$cur" "${NEW[${lst[$i]}]}") || true
    t=$(head -n 1 <<<"$out")
    rm -f "$TMP/idx"; GIT_INDEX_FILE="$TMP/idx" git read-tree "$t"
    while IFS= read -r p; do
      [[ -n "$p" ]] || break
      e=$(git ls-tree "$m" -- "$p")
      if [[ -n "$e" ]]; then GIT_INDEX_FILE="$TMP/idx" git update-index --index-info <<<"$e"
      else GIT_INDEX_FILE="$TMP/idx" git update-index --force-remove -- "$p"; fi
    done < <(tail -n +2 <<<"$out")
    t=$(GIT_INDEX_FILE="$TMP/idx" git write-tree)
    expected "$m" || return 1
    [[ "$t" == "$EXP" ]] || { WHY="the merge of ${lst[$i]} differs from the old one"; return 1; }
    cur=$(pick "$m" "$cur" no "$t" "${NEW[${lst[$i]}]}"); i=$((i + 1))
  done
  NEW[$b]="$cur"; INFO="merges=$i/${#lst[@]}"
}

FAIL=0
for b in "${ORDER[@]}"; do
  [[ "$b" != "$M" ]] || continue
  p="${PARENT[$b]}"
  if [[ "$p" == "$M" || "$p" == "$FEAT" ]]; then
    NBASE[$b]="$NEWF"; [[ "$p" == "$M" ]] && OBASE[$b]="${OLD[$M]}" || OBASE[$b]="$OLDF"
  else
    NBASE[$b]="${NEW[$p]}"; OBASE[$b]="${OLD[$p]}"
  fi
  WHY=""; INFO=""; st=OK
  if [[ "${NBASE[$b]}" == none ]]; then
    st=FAIL; WHY="its parent failed"; NEW[$b]=none
  elif [[ -n "${MERGES[$b]:-}" ]]; then
    rebuild_merges "$b" || st=FAIL
  elif [[ -n $(git rev-list --min-parents=2 "${OBASE[$b]}..${OLD[$b]}") ]]; then
    st=FAIL; WHY="a merge commit above its parent"
  elif [[ "${OBASE[$b]}" == "${NBASE[$b]}" ]]; then
    NEW[$b]="${OLD[$b]}"; INFO="unchanged"
  else
    cur="${NBASE[$b]}"
    for c in $(git rev-list --reverse --topo-order "${OBASE[$b]}..${OLD[$b]}"); do
      cur=$(pick "$c" "$cur" yes) || { st=FAIL; WHY="conflict at ${c:0:10}"; break; }
    done
    NEW[$b]="$cur"
    if [[ $st == OK ]]; then
      n=$(git rev-list --count "${OBASE[$b]}..${OLD[$b]}")
      eq=$(git range-diff --no-color "${OBASE[$b]}..${OLD[$b]}" "${NBASE[$b]}..$cur" |
        grep -c '^ *[0-9]*: *[0-9a-f]* = ') || true
      # a commit that is not "=" (its context changed: the squash touched lines next to its own) is accepted when the
      # branch's tree is the old one with the squash merged in (checked below); a conflict has failed above
      INFO="range-diff=$eq/$n"
      [[ "$eq" -eq "$n" ]] || { st=WARN; WHY="range-diff not \"=\" for every commit; accepted on the tree check"; }
    fi
  fi
  if [[ $st == OK || $st == WARN ]]; then
    if ! expected "${OLD[$b]}"; then st=FAIL
    elif [[ $(tree "${NEW[$b]}") != "$EXP" ]]; then st=FAIL; WHY="tree differs from the old one with the squash"
    elif [[ $(tree "${NEW[$b]}") == $(tree "${OLD[$b]}") ]]; then INFO="tree=old $INFO"
    else INFO="tree=old+squash $INFO"; fi
    if git log --format='%B' "${NBASE[$b]}..${NEW[$b]}" | grep -qiE "$DENY" ||
       git ls-tree -r --name-only "${NEW[$b]}" | grep -qi claude; then st=FAIL; WHY="a Claude reference"; fi
  fi
  [[ $st == OK || $st == WARN ]] || { FAIL=1; NEW[$b]=none; }
  printf '%-4s %-44s %.10s -> %.10s %s%s\n' "$st" "$b" "${OLD[$b]}" "${NEW[$b]}" "$INFO" "${WHY:+ ($WHY)}"
done
[[ $FAIL -eq 0 ]] || { echo "FAIL: nothing pushed"; exit 1; }
echo OK

run() { echo "+ $*"; [[ $PUSH == no ]] || "$@"; }
lease() { echo "--force-with-lease=refs/heads/$1:$2"; }
bottom=(); rest=()
for b in "${ORDER[@]}"; do
  [[ "$b" != "$M" && "${NEW[$b]}" != "${OLD[$b]}" ]] || continue
  if [[ "${PARENT[$b]}" == "$M" ]]; then bottom+=("$b"); else rest+=("$b"); fi
done
args() {
  for b in "$@"; do lease "$b" "${OLD[$b]}"; done
  echo "$REMOTE"; for b in "$@"; do echo "${NEW[$b]}:refs/heads/$b"; done
}
[[ "$FEATR" == "$NEWF" ]] || run git push "$(lease "$FEAT" "$FEATR")" "$REMOTE" "$NEWF:refs/heads/$FEAT"
[[ ${#bottom[@]} -eq 0 ]] || { mapfile -t a < <(args "${bottom[@]}"); run git push --atomic "${a[@]}"; }
for b in "${bottom[@]}"; do run gh pr edit "${PRN[$b]}" -R "$REPO" --base "$FEAT"; done
on=$(git log -1 --format=%s "$NEWF" | sed -nE 's/.*\(#([0-9]+)\)$/ ('"${ORIGIN_REPO//\//\\/}"'#\1)/p')
run gh pr close "${PRN[$M]}" -R "$REPO" --comment "Merged on $ORIGIN_REPO$on into $FEAT. This branch is kept."
[[ ${#rest[@]} -eq 0 ]] || { mapfile -t a < <(args "${rest[@]}"); run git push --atomic "${a[@]}"; }
if [[ $PUSH == yes ]]; then
  awk -v m="$M" -v f="$FEAT" '$1 == m { next } $2 == m { sub(" " m " ", " " f " ") } { print }' "$DATA" >"$TMP/data"
  cat "$TMP/data" >"$DATA"
  echo "restack-series.txt: $M dropped, its children on $FEAT; commit it"
fi
