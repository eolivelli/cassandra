---
name: dse6-pr-sync
description: Use when the user wants to sync, port, or mirror PRs from eolivelli/cassandra that carry the dse6-split label to datastax/cassandra; or when the user wants to list the current PR status and mapping between the two repos; or when the user wants to add the dse6-ported-to-origin label and link comment after a PR lands in datastax/cassandra.
metadata:
  argument-hint: "[list | sync | status]"
---

# dse6-pr-sync — Keep eolivelli/cassandra PRs in sync with datastax/cassandra

This skill manages the lifecycle of PRs that carry the **`dse6-split`** label in
`eolivelli/cassandra` and need to be ported to `datastax/cassandra` (remote `origin`).

**Repos**
| Short name | GitHub slug | Git remote |
|------------|-------------|------------|
| eolivelli  | `eolivelli/cassandra`  | `eolivelli` |
| origin     | `datastax/cassandra`   | `origin`    |

**Key constraint:** Every commit on a PR branch must have author email `enrico.olivelli@ibm.com`.
If any commit has a different author, stop and report — do not push.

**Never push to origin without explicit user consent** (see § 4 below).

---

## § 0 — Prerequisites check

Run these checks at the start of every session. Stop and report if any fail.

```bash
# 1. gh is authenticated
gh auth status

# 2. Both remotes exist
git remote get-url eolivelli
git remote get-url origin

# 3. Working tree is clean (no uncommitted changes)
git status --short
```

Expected:
- `gh auth status` shows `✓ Logged in`.
- `eolivelli` → `https://github.com/eolivelli/cassandra`
- `origin`    → `https://github.com/datastax/cassandra`
- `git status --short` output is empty.

---

## § 1 — List / status

Run the status script to show all open `dse6-split` PRs and their mapping:

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh
```

The table columns are:
- **PR#** — PR number in eolivelli/cassandra
- **Title** — PR title (truncated to 45 chars)
- **Author OK?** — `✓` if all commits are from `enrico.olivelli@ibm.com`; `✗ bad:<email>` otherwise
- **Ported?** — `✓ labelled` if `dse6-ported-to-origin` label is already on the eolivelli PR
- **Origin PR** — `#<n> <url>` if a matching PR was found in datastax/cassandra, else `not found`

Matching logic (in order):
1. Branch name in eolivelli == branch name in origin.
2. PR title in eolivelli == PR title in origin.

If neither matches, the PR is considered unported.

Also report counts: total `dse6-split` PRs, how many are ported, how many have author issues.

---

## § 2 — Author check

Before any push, verify every commit on the branch is authored by `enrico.olivelli@ibm.com`.

```bash
# Replace <branch> with the actual branch name from the status table
git log origin/main..<branch> --format="%ae" | sort -u
```

If the output contains any email other than `enrico.olivelli@ibm.com`, **stop and report** the
offending emails. Do not proceed with that PR.

---

## § 3 — Port a PR to datastax/cassandra

Do this section for **one PR at a time**. Identify the source PR number from the status table (§ 1).

### 3a. Fetch the branch

```bash
# Replace <branch> with the branch name from the eolivelli PR
git fetch eolivelli <branch>
git checkout -b <branch> eolivelli/<branch>
```

If the branch already exists locally, reset it:

```bash
git checkout <branch>
git reset --hard eolivelli/<branch>
```

### 3b. Re-run author check (mandatory)

```bash
git log origin/main..<branch> --format="%ae %an" | sort -u
```

All lines must show `enrico.olivelli@ibm.com`. If any other email appears, stop and report.

### 3c. Show the user the commits to be pushed

```bash
git log origin/main..<branch> --oneline
```

Report the commit list to the user. Confirm the PR title and target branch (`main` unless the source
PR targets a different base).

### 3d. Ask for consent — MANDATORY

Present the user with:
- Source PR: `#<n>` in eolivelli/cassandra — title, URL
- Branch: `<branch>`
- Commits: the one-line list from 3c
- Target: `origin` (`datastax/cassandra`), branch `main` (or the detected base)

Ask explicitly:

> "Ready to push branch `<branch>` to `datastax/cassandra` and open a PR titled `<title>`.
> Proceed? (yes / no)"

**Do not push** until the user answers yes. If the user says no, stop.

### 3e. Push and open the PR (only after consent)

```bash
git push origin <branch>
```

Then open the PR with `gh`. Copy the **body** from the eolivelli PR:

```bash
# Capture the original PR body
BODY=$(gh pr view <eolivelli_pr_number> --repo eolivelli/cassandra --json body --jq '.body')

gh pr create \
  --repo datastax/cassandra \
  --head <branch> \
  --base main \
  --title "<title>" \
  --body "$BODY"
```

Capture the URL of the newly created origin PR from the `gh pr create` output.

---

## § 4 — Label and comment on the eolivelli PR

After a peer PR exists in datastax/cassandra (whether just created in § 3, or found by the status
script in § 1), add the label and comment to the eolivelli PR.

**This section requires user consent too.** Present:
- eolivelli PR: `#<n>` — title, URL
- Action: add label `dse6-ported-to-origin` and post a comment linking to the origin PR

Ask:

> "Add label `dse6-ported-to-origin` and a link comment to PR #<n> in eolivelli/cassandra? (yes / no)"

If yes:

```bash
# Add label (create it first if it does not exist)
gh label create dse6-ported-to-origin \
  --repo eolivelli/cassandra \
  --color "0075ca" \
  --description "This PR has been ported to datastax/cassandra" \
  2>/dev/null || true

gh pr edit <eolivelli_pr_number> \
  --repo eolivelli/cassandra \
  --add-label dse6-ported-to-origin

# Post the comment
gh pr comment <eolivelli_pr_number> \
  --repo eolivelli/cassandra \
  --body "Ported to datastax/cassandra: <origin_pr_url>"
```

After success, run the status script again (§ 1) and confirm the PR now shows `✓ labelled`.

---

## § 5 — Sync multiple PRs (batch)

To process all unported, author-clean `dse6-split` PRs in one session:

1. Run § 1 (status). Note all PRs where **Author OK? = ✓** and **Ported? = –** and **Origin PR = not found**.
2. For each such PR, in order, run §§ 3–4. Each PR needs its own consent prompt (§ 3d and § 4).
3. If any PR has **Author OK? = ✗**, skip it and list it in the final report.
4. For PRs where **Origin PR** is already set but **Ported? = –**, run only § 4 (label + comment).
5. After all PRs, run § 1 again and report the final table.

---

## § 6 — Error handling

| Situation | Action |
|-----------|--------|
| Non-`enrico.olivelli@ibm.com` author on any commit | Stop, report the PR number and offending emails. Do not push. |
| `git push` rejected (non-fast-forward) | Stop, report. Do not force-push. |
| `gh pr create` fails | Report the error verbatim. Do not retry without user instruction. |
| Label or comment `gh` call fails | Report the error. The PR is partially done; tell the user which step succeeded. |
| `pr-sync-status.sh` exits non-zero | Report the exit code and last lines of stderr. |

---

## § 7 — What this skill never does

- Never force-pushes (`--force`) to any remote.
- Never modifies commits (no rebase, no amend) on a branch without explicit user instruction.
- Never pushes to `eolivelli/cassandra` (read-only from this skill's perspective).
- Never acts on PRs that do **not** carry the `dse6-split` label.
- Never skips the consent prompt in §§ 3d and 4.
