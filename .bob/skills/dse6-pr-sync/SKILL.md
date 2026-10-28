---
name: dse6-pr-sync
description: Use when the user wants to sync, port, or mirror PRs from eolivelli/cassandra that carry the dse6-split label to datastax/cassandra; or when the user wants to list the current PR status and mapping between the two repos; or when the user wants to add the dse6-ported-to-origin label and link comment after a PR lands in datastax/cassandra; or when a lower PR of the series was merged on datastax/cassandra and the PR above it must be retargeted to main-5.0.
metadata:
  argument-hint: "[list | sync | status | retarget]"
---

# dse6-pr-sync — Keep eolivelli/cassandra PRs in sync with datastax/cassandra

This skill manages the lifecycle of PRs that carry the **`dse6-split`** label in
`eolivelli/cassandra` and need to be ported to `datastax/cassandra` (remote `origin`).

**Repos**
| Short name | GitHub slug | Git remote |
|------------|-------------|------------|
| eolivelli  | `eolivelli/cassandra`  | `eolivelli` |
| origin     | `datastax/cassandra`   | `origin`    |

**Target branch: `main-5.0`** (HCD 2.0). Never `main`: `main` is the HCD 1.2 line, thousands of commits away.

**Stacked PRs.** Some PRs have as base another PR's branch, not `main-5.0`. Examples: #78 (`dse6/p02-flag`) has
base `dse6/p01-fixtures` (#77); #80 (`dse6/p04-nodes-import`) has base `dse6/p02-flag` (#78). On `datastax/cassandra`
the stack is mirrored: the PR of `dse6/p02-flag` gets base `dse6/p01-fixtures`, so it shows only its own commits. A
stacked PR waits (`WAIT`) until the PR below it is ported, and is then ported while that PR is open on origin. If
it does not contain the lower PR's current head, or the lower PR is already merged on origin before the upper one
is ported, the owner first rebases the upper one on eolivelli (`OWNER`); a lower PR closed without merge, or merged
anywhere but `main-5.0`, is a `STOP`.

**Out of scope, on purpose: restacking an origin branch.** When a lower origin branch changes (an `UPDATE` of § 3f,
or the rebase of § 5), the origin PRs stacked directly on it no longer contain its head and must be rebased onto
it. That is a force-push to origin, and the owner allows this skill only one force-push, the one of § 5. So the
status shows `OWNER` for those PRs, with the owner's commands; the owner does the restack by hand.

**Key constraint:** Every commit of the PR (its own commits, against its base) must have author email
`enrico.olivelli@ibm.com`, and no `Co-authored-by` trailer. If any commit differs, stop and report — do not push.

**Never push to origin without explicit user consent** (see § 3d, § 3f and § 5c below).

**Rules for Bob**

* **The script does the logic.** `pr-sync-status.sh` reads both repositories, matches the PRs, checks the authors
  and decides the next step of each PR (the `NEXT` line). Its `--check` mode also prints the consent question
  (`CONSENT=` line) and the exact commands of that step. Do not decide anything it has not printed, do not compute
  branch names, SHAs, bases or questions yourself, and do not change the commands it prints.
* **Use the shell blocks as written.** Run every command with `execute_command`, in bash, from the root of the
  checkout. The only placeholder you replace is `<n>`, with the eolivelli PR number from the status table.
* **Stop on anything unexpected.** Every step lists what it expects. If the output differs (an error, a different
  `NEXT`, a missing line), stop and tell the user the step and the lines you saw. Do not retry, recover or improvise.
* **Asking the user.** Where this skill says to ask the user, use `ask_followup_question` when your tools have it;
  else stop and ask in your reply. Ask the `CONSENT=` text of the script, word for word. Only the answer `yes` is
  consent.
* **One PR at a time**, lowest PR number first.

---

## § 0 — Prerequisites check

Run these checks at the start of every session. Stop and report if any fail.

```bash
# 1. gh is authenticated
gh auth status

# 2. Both remotes exist
git remote get-url eolivelli
git remote get-url origin

# 3. No uncommitted changes to tracked files (tools/bin/analyzecompactionlog excluded)
git status --short --untracked-files=no -- . ':!tools/bin/analyzecompactionlog'
```

Expected:
- `gh auth status` shows `Logged in to github.com`.
- `eolivelli` → `https://github.com/eolivelli/cassandra` (a trailing `.git`, or `git@github.com:eolivelli/cassandra.git`, is fine too)
- `origin`    → `https://github.com/datastax/cassandra` (same forms)
- The `git status` output is empty. The build always rewrites the line ends of `tools/bin/analyzecompactionlog`,
  so that file is left out of the check; never touch it. Any line: stop and ask the user. Do not stash, commit or
  discard their changes.

The skill never checks out a branch in this working tree and never creates a local branch: it pushes commits by
SHA, and § 5 rebases in a separate temporary worktree under `~/.cache/dse6-pr-sync/`.

---

## § 1 — List / status

Run the status script to show all open `dse6-split` PRs and their mapping:

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh
```

It takes 10 to 60 seconds (it may run `git fetch` for stacked PRs). Progress lines go to stderr; the table to
stdout. For each PR it prints:

```
#78  DSE 6 compatibility: the `internode_compatibility_mode` flag and the on-disk output DSE reads
    branch  dse6/p02-flag (995026f296)  base dse6/p01-fixtures  draft
    author  OK (1 commit(s))
    origin  none
    label   no
    NEXT    WAIT: port #77 (dse6/p01-fixtures) first.
```

- **branch / base** — the PR's head branch (and head SHA), its base on eolivelli/cassandra, `draft` for a draft PR.
- **author** — `OK` if every commit of the PR is by `enrico.olivelli@ibm.com` without co-authors; `BAD: <emails>` otherwise.
- **origin** — the peer PR on datastax/cassandra: `#<m> <open|merged|closed>, base <branch>, head <sha>, matched by <branch|title>, <url>`, or `none`.
- **label** — `yes` if the eolivelli PR already has the label `dse6-ported-to-origin`.
- **owner** — only with `NEXT OWNER` or `STOP`, and not always: the commands (or the steps) for the owner.
  **Never run or do them**: tell them to the user. (`--check` prints them as `OWNER_COMMAND=` or `OWNER_STEPS=`.)
- **NEXT** — the next step, one of:

| NEXT | Meaning | What you do |
|------|---------|-------------|
| `PORT` | Not on origin yet; ready to port (base `main-5.0`, or the lower branch, open on origin) | § 3 |
| `LABEL` | The origin PR is open or merged; the eolivelli PR lacks the label | § 4 |
| `UPDATE` | The eolivelli PR has new commits on top of its open origin PR (a fast-forward) | § 3f |
| `RETARGET` | The origin PR of the lower branch was merged into `main-5.0`; this PR's origin PR still holds the lower commits | § 5 |
| `WAIT` | The lower PR must be ported first | nothing; it becomes `PORT` after the lower PR is ported |
| `OWNER` | The owner must do something by hand first (rebase or reset an eolivelli branch, restack an origin branch) | tell the user the `NEXT` line and the `owner` line |
| `STOP` | Something is wrong (authors, bases, an origin PR closed, stale or different) | tell the user the `NEXT` line; do nothing on that PR |
| `DONE` | Ported and labelled | nothing |

Matching logic (in order), on origin PRs in any state (open, merged, closed):
1. Head branch on origin == head branch on eolivelli (head `datastax:<branch>`).
2. PR title on origin == PR title on eolivelli (PRs of the gh user only).

If neither matches, the PR is considered unported. A **merged** origin PR counts as ported.

The last lines give the counts (total, ported, author problems) and the PR numbers per `NEXT`. Report them.

**Reading datastax/cassandra.** gh may be blocked on datastax/cassandra by the organization's SAML single sign-on.
Then the script says `NOTE: gh cannot read datastax/cassandra` and reads it with unauthenticated GitHub REST, then
ends with two `WARNING: ORIGIN_API=curl` lines, the second one with the SSO URL to open. The table header says
`origin read via: curl`, and the `NEXT` text of `PORT`, `UPDATE` and `RETARGET` ends with `BLOCKED now`. In that case:
- § 1 and § 4 work normally;
- § 3 and § 5 cannot be done: gh cannot create or edit PRs on datastax/cassandra, and `--check` answers `NEXT=STOP`
  for them. Tell the user to authorize the gh token for the datastax organization (the SSO URL of the `WARNING`
  line) and stop.

The unauthenticated REST budget is 60 requests per hour, per IP address, shared with every other session on the
machine. A status run takes 1 request, plus 1 per PR, plus 1 or 2 for the title search, plus 1 per PR found by
title: about 8 for 5 PRs, about 30 for 26. A `--check` takes about 4. When the budget is used up, the script says
`ERROR: … used up until <time>`.

If the script ends with `ERROR: cannot read …` (exit code 3), nothing it would say about that repository is known:
report the line and stop. Never treat that as "not found".

Machine-readable output, for the same data: `bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --json`.

---

## § 2 — Author check

Before any push, verify every commit of the PR is authored by `enrico.olivelli@ibm.com`:

```bash
# Replace <n> with the eolivelli PR number from the status table
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

It fetches the PR's base and head branches from `eolivelli`, lists the PR's own commits with
`git log eolivelli/<base>..eolivelli/<head>`, compares them with GitHub's list of the PR's commits, and prints:

```
COMMITS (git log eolivelli/dse6/p01-fixtures..eolivelli/dse6/p02-flag):
  995026f296  enrico.olivelli@ibm.com  DSE 6 compatibility: the `internode_compatibility_mode` flag and …
AUTHOR_CHECK=OK (1 commit(s), required author enrico.olivelli@ibm.com, no co-authors)
```

If the line is `AUTHOR_CHECK=BAD`, or a `BAD AUTHORS:` or `MISMATCH:` line appears, **stop and report** those
lines. Do not proceed with that PR.

Exit code of `--check`: 0 when `NEXT` is not `STOP`; 1 when `NEXT` is `STOP` (a failed author check among others);
3 when a repository could not be read.

---

## § 3 — Port a PR to datastax/cassandra

Do this section for **one PR at a time**, only for a PR whose `NEXT` is `PORT` in § 1.

### 3a. Fetch the branch

```bash
# Replace <n> with the eolivelli PR number
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

This fetches the branches itself (into `eolivelli/<branch>` and `origin/<base>`; no checkout, no local branch).

### 3b. Re-run author check (mandatory)

The `--check` of 3a is the author check of § 2. In its output, expect all of these:
- `AUTHOR_CHECK=OK`, and no `BAD AUTHORS:` or `MISMATCH:` line;
- `COMMITS_TO_PUSH=<k> (origin/<base>..<branch>, the same as the PR's)`;
- `NEXT=PORT: …`, a `CONSENT=` line, then a `COMMANDS` block of five lines.

Anything else: stop and report the output. (`NEXT=STOP` here, with the reason, is a stop too.)

### 3c. Show the user the commits to be pushed

Report to the user the `PR=`, `TITLE=`, `DRAFT=`, `HEAD_BRANCH=` and `ORIGIN_BASE=` lines and the `COMMITS` list
of 3a. `ORIGIN_BASE` is the target branch of the origin PR: `main-5.0`, or for a stacked PR the lower branch (for
example `dse6/p01-fixtures`), already on origin. A draft eolivelli PR gives a draft origin PR. If a `BODY_REFS=`
line is there, say that those references to other PRs are written as `eolivelli/cassandra#<n>` in the origin PR's
body (a bare `#<n>` would link to an unrelated PR of datastax/cassandra).

### 3d. Ask for consent — MANDATORY

Ask the user the text of the `CONSENT=` line, word for word. It has this form:

> "Ready to push branch `<branch>` (<k> commit(s), head `<sha>`) to `datastax/cassandra` and open a [draft] PR
> titled `<title>` with base `<ORIGIN_BASE>`. Proceed? (yes / no)"

**Do not push** until the user answers yes. If the user says no, stop.

### 3e. Push and open the PR (only after consent)

Run the five lines of the `COMMANDS` block of 3a, one by one, in order, exactly as printed. They have this form
(the script fills in the values; do not type them yourself):

```bash
mkdir -p ~/.cache/dse6-pr-sync
git push origin <HEAD_SHA>:refs/heads/<HEAD_BRANCH>
gh pr view <n> --repo eolivelli/cassandra --json body --jq '<filter that rewrites #<n> references>' > ~/.cache/dse6-pr-sync/body-<n>.md
gh pr create --repo datastax/cassandra --head <HEAD_BRANCH> --base <ORIGIN_BASE> [--draft] --title "$(gh pr view <n> --repo eolivelli/cassandra --json title --jq .title)" --body-file ~/.cache/dse6-pr-sync/body-<n>.md
rm -f ~/.cache/dse6-pr-sync/body-<n>.md
```

Expected:
- `git push` prints `* [new branch]  <sha> -> <branch>` (or `Everything up-to-date` when the branch is already there
  at that SHA). Anything else (`rejected`, `error`): stop and report; do not force-push.
- `gh pr create` prints the URL of the new PR, `https://github.com/datastax/cassandra/pull/<m>`. Capture it.
  The title comes from the eolivelli PR through `$(…)`, so its backticks are safe; keep the command as printed.

Then run § 1 again: the PR now shows `origin  #<m> open, base <ORIGIN_BASE>, …` and `NEXT    LABEL`. Continue
with § 4.

### 3f. Update an open origin PR (`NEXT` is `UPDATE`)

The eolivelli PR got new commits (for example review fixes) on top of the head of its open origin PR. They are
pushed as a fast-forward: no force.

```bash
# Replace <n> with the eolivelli PR number
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

Expect `AUTHOR_CHECK=OK`, `COMMITS_TO_PUSH=<k> (git log ORIGIN_HEAD_SHA..HEAD_SHA):` with the new commits,
`NEXT=UPDATE: …`, a `CONSENT=` line and a `COMMANDS` block of one line. Anything else: stop and report.

Report the new commits, ask the `CONSENT=` text word for word, and only after yes run the one command:

```bash
git push origin <HEAD_SHA>:refs/heads/<HEAD_BRANCH>
```

Expected: `<old>..<new>  <sha> -> <branch>`. A `rejected` line: stop and report; do not force-push. Then run § 1
again: PRs stacked on this one may now show `OWNER` (their origin branch must be rebased onto the new head, by the
owner); tell the user.

---

## § 4 — Label and comment on the eolivelli PR

After a peer PR exists in datastax/cassandra (whether just created in § 3, or found by the status
script in § 1), add the label and comment to the eolivelli PR. Do it for a PR whose `NEXT` is `LABEL`.

```bash
# Replace <n> with the eolivelli PR number
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

Expect `NEXT=LABEL: …`, a `CONSENT=` line and a `COMMANDS` block of one to three lines (`gh label create` only when
the label does not exist yet; `gh pr comment` only when the eolivelli PR has no comment with the link yet, else the
script prints `COMMENT=already posted (…)` before the block). Anything else: stop and report.

**This section requires user consent too.** Present:
- eolivelli PR: `#<n>` — title, URL (the `PR=` and `TITLE=` lines)
- Action: add label `dse6-ported-to-origin` and post a comment linking to the origin PR (the `ORIGIN_PR=` line)

Ask the `CONSENT=` text word for word. It is:

> "Add label dse6-ported-to-origin and a link comment to PR #<n> in eolivelli/cassandra? (yes / no)"

or, when the comment is already there, "Add label dse6-ported-to-origin to PR #<n> in eolivelli/cassandra (the link
comment is already there)? (yes / no)".

If yes, run the `COMMANDS` lines one by one, in order, exactly as printed. They have this form:

```bash
gh label create dse6-ported-to-origin --repo eolivelli/cassandra --color 0075ca --description "This PR has been ported to datastax/cassandra"
gh pr comment <n> --repo eolivelli/cassandra --body "Ported to datastax/cassandra: <origin_pr_url>"
gh pr edit <n> --repo eolivelli/cassandra --add-label dse6-ported-to-origin
```

Expected: `gh label create` prints nothing or `✓ Label "dse6-ported-to-origin" created`; `gh pr comment` prints the
comment's URL; `gh pr edit` prints the PR URL. The comment comes before the label, so a PR with the label always has
its comment; a rerun after a failed label does not post the comment again.

After success, run the status script again (§ 1) and confirm the PR now shows `label   yes`.

---

## § 5 — Retarget after a lower PR was merged

When the origin PR of a lower branch (for example `dse6/p01-fixtures`) is merged into `main-5.0` (squash), the
origin PR above it (for example `dse6/p02-flag`) still holds the lower branch's original commits, and still has the
lower branch as base. Its branch must be rebased with `git rebase --onto origin/main-5.0 <old tip of the lower
branch>`, which replays only its own commits, and the PR must get base `main-5.0`. The same holds when GitHub
already retargeted the origin PR to `main-5.0` by itself: the script finds the merged origin PR whose head sits
right below the PR's own commits.

**This rewrites the commits of a branch on origin. It is the only place where this skill force-pushes**: with
`--force-with-lease`, to the one branch on origin, expecting the SHA the script read, and only after the user's
consent. Nowhere else (§ 8). It never rewrites or pushes an eolivelli branch.

Do this section for a PR whose `NEXT` is `RETARGET` in § 1.

### 5a. Check

```bash
# Replace <n> with the eolivelli PR number
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

Expect `AUTHOR_CHECK=OK`, the lines `ORIGIN_PR=`, `ORIGIN_HEAD_SHA=`, `LOWER_OLD_TIP=` and
`COMMITS_TO_REPLAY=<k>` with its list, then `NEXT=RETARGET: …`, a `CONSENT=` line and a `COMMANDS` block of nine
lines. Anything else: stop and report.

### 5b. Show the user

Report the `ORIGIN_PR=` line, the `LOWER_OLD_TIP=` line (it names the merged origin PR) and the
`COMMITS_TO_REPLAY` list.

### 5c. Ask for consent — MANDATORY

Ask the `CONSENT=` text word for word. It has this form:

> "Rebase branch `<branch>` of origin PR #<m> onto origin/main-5.0 (replaying the <k> commit(s) above), force-push
> it to datastax/cassandra with --force-with-lease, and retarget origin PR #<m> to main-5.0? (yes / no)"

**Do not run anything** until the user answers yes. If the user says no, stop.

### 5d. Rebase, push and retarget (only after consent)

Run the nine `COMMANDS` lines one by one, in order, exactly as printed. They have this form:

```bash
mkdir -p ~/.cache/dse6-pr-sync
git worktree remove --force ~/.cache/dse6-pr-sync/rebase-<n> 2>/dev/null; git worktree prune
git fetch origin main-5.0
git worktree add --detach ~/.cache/dse6-pr-sync/rebase-<n> <ORIGIN_HEAD_SHA>
git -C ~/.cache/dse6-pr-sync/rebase-<n> rebase --onto origin/main-5.0 <LOWER_OLD_TIP>
test "$(git -C ~/.cache/dse6-pr-sync/rebase-<n> log --format='%ae %s' origin/main-5.0..HEAD)" = "$(git log --format='%ae %s' <LOWER_OLD_TIP>..<ORIGIN_HEAD_SHA>)" && echo REBASE_OK || echo REBASE_BAD
git -C ~/.cache/dse6-pr-sync/rebase-<n> push --force-with-lease=refs/heads/<branch>:<ORIGIN_HEAD_SHA> origin HEAD:refs/heads/<branch>
gh pr edit <m> --repo datastax/cassandra --base main-5.0
git worktree remove --force ~/.cache/dse6-pr-sync/rebase-<n>
```

Expected:
- the second line may print nothing (no leftover worktree); `git worktree add` prints `HEAD is now at …`;
- `git rebase` ends with `Successfully rebased and updated detached HEAD.` If it stops on a conflict instead, run
  `git -C ~/.cache/dse6-pr-sync/rebase-<n> rebase --abort` and the last line (`git worktree remove …`), then stop
  and report the conflict. Do not resolve it, do not push. Nothing has changed on GitHub yet;
- the `test` line prints `REBASE_OK`. `REBASE_BAD`: run the last line, stop and report; do not push;
- `git push` prints `+ <old>...<new> HEAD -> <branch> (forced update)`. A `stale info` or `rejected` line means the
  branch moved on origin: run the last line, stop and report; do not retry;
- `gh pr edit` prints the URL of the origin PR (when the PR already had base `main-5.0`, as the `CONSENT=` line then
  says, it changes nothing). If it fails, report it and run the last line: the branch is
  already rebased onto `main-5.0` but the PR still has the old lower branch as base, so it shows every change of
  `main-5.0` since the patches were cut (and may ask reviews from code owners). The next § 1 shows a `STOP` with the
  wrong base. Recovery: after a new yes from the user, run the printed `gh pr edit` line again.

Then run § 1 again and tell the user:
- **the eolivelli PR #<n> must follow** (the owner does that side; this skill does not touch eolivelli branches):
  the owner sets the eolivelli branch to the rebased origin commit and retargets #<n> to `main-5.0`. § 1 shows the
  commands in the `owner` line of `NEXT    OWNER`, once the PR is labelled (until then it shows `LABEL`). The owner
  should not rebase an already ported PR on eolivelli on their own before § 5: setting it to the origin commit
  afterwards keeps the two SHAs equal;
- the PRs stacked on this one, if any, now show `OWNER` (their origin branch must be restacked by the owner, see
  "Out of scope" at the top).

---

## § 6 — Sync multiple PRs (batch)

To process all `dse6-split` PRs in one session:

1. Run § 1 (status).
2. Take the PR with the lowest number whose `NEXT` is `PORT`, `UPDATE`, `LABEL` or `RETARGET`, and run its section
   (§ 3, § 3f, § 4 or § 5). Each PR needs its own consent prompt (§ 3d, § 3f, § 4, § 5c).
3. Run § 1 again (a port changes the `NEXT` of the PRs stacked on it, from `WAIT` to `PORT`), and repeat step 2
   until no PR has `NEXT` `PORT`, `UPDATE`, `LABEL` or `RETARGET`, or the user says stop.
4. Never act on a PR whose `NEXT` is `WAIT`, `OWNER`, `STOP` or `DONE`. List the `OWNER` and `STOP` ones, with
   their `NEXT` lines (and `owner` lines), in the final report.
5. After all PRs, run § 1 again and report the final table.

---

## § 7 — Error handling

| Situation | Action |
|-----------|--------|
| Non-`enrico.olivelli@ibm.com` author, or a co-author, on any commit | Stop, report the PR number and offending emails. Do not push. |
| `pr-sync-status.sh` prints `ERROR: …` (exit code 3) | Report the line verbatim. Stop: the state of that repository is unknown, not "not found". |
| `ERROR: … unauthenticated REST limit … used up until <time>` | Tell the user; run again after that time. |
| Status ends with `WARNING: ORIGIN_API=curl` | § 3, § 3f and § 5 cannot be done; the user must authorize the gh token for the datastax organization (SSO URL in the `WARNING` line). |
| `git push` rejected (non-fast-forward) | Stop, report. Do not force-push. |
| `gh pr create` fails | Report the error verbatim. Do not retry without user instruction. If the push of 3e succeeded, say so: the next § 1 shows `NEXT PORT` again, and the push is then a no-op. The body file left in `~/.cache/dse6-pr-sync/` is overwritten by the next port. |
| Label or comment `gh` call fails | Report the error. The PR is partially done; tell the user which step succeeded. |
| `git rebase` conflict, or `REBASE_BAD`, in § 5 | Abort the rebase, remove the worktree, report. Do not push. |
| `pr-sync-status.sh` exits non-zero | Report the exit code and last lines of stderr. |

---

## § 8 — What this skill never does

- Never force-pushes (`--force`, `--force-with-lease`, `+refspec`) to any remote. **One exception**: § 5d pushes the
  rebased branch to origin with `--force-with-lease=refs/heads/<branch>:<sha>`, after the user's consent in § 5c.
- Never modifies commits (no rebase, no amend) on a branch without explicit user instruction. The rebase of § 5
  happens in a temporary worktree, on a detached HEAD, after the consent of § 5c.
- Never pushes to `eolivelli/cassandra` (read-only from this skill's perspective; only the comment and the label of
  § 4 change its PRs).
- Never checks out a branch, creates a local branch or changes a file in the user's working tree.
- Never targets `main` on datastax/cassandra: the base is `main-5.0`, or the lower `dse6/…` branch for a stacked PR.
- Never acts on PRs that do **not** carry the `dse6-split` label.
- Never skips the consent prompt in §§ 3d, 3f, 4 and 5c.
