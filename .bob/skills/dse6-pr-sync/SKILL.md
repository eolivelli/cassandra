---
name: dse6-pr-sync
description: Use when the user wants to sync, port, or mirror PRs from eolivelli/cassandra that carry the dse6-split label (the DSE 6 PRs on dse6/* branches and the DSE 5.1 PRs on dse51/* branches) to datastax/cassandra, one PR or the whole series at once (sync all); or when the user wants to list the current PR status and mapping between the two repos; or when eolivelli branches were rewritten or restacked and the datastax/cassandra branches must follow; or when the user wants to add the dse6-ported-to-origin label and link comment after a PR lands in datastax/cassandra, or the dse-to-hcd2 label on the datastax/cassandra PRs; or when the preview branch dse-to-hcd-server-side-preview was rebuilt and must follow on datastax/cassandra; or when a lower PR of the series was merged on datastax/cassandra and the PRs above it must be rebased and retargeted to main.
metadata:
  argument-hint: "[list | status | sync-all | sync <n> | retarget]"
---

# dse6-pr-sync — Keep eolivelli/cassandra PRs in sync with datastax/cassandra

This skill manages the lifecycle of PRs that carry the **`dse6-split`** label in
`eolivelli/cassandra` and need to be ported to `datastax/cassandra` (remote `origin`).

**Repos**
| Short name | GitHub slug | Git remote |
|------------|-------------|------------|
| eolivelli  | `eolivelli/cassandra`  | `eolivelli` |
| origin     | `datastax/cassandra`   | `origin`    |

**Target branch: `main`** (HCD 2.0). Never `main-4.0`: `main-4.0` is the HCD 1.2 line (the 4.0 line), thousands of
commits away.

**Branch rename (2026-11-14).** On both repositories `main-5.0` was renamed `main`, and the former `main` (HCD 1.2)
to `main-4.0`; GitHub retargeted the open PRs. PR comments, plans and notes from before that date say `main-5.0` for
today's `main`, and `main` for today's `main-4.0`. There is no `main-5.0` branch any more (see **The old layout**).

**eolivelli is the source of truth; origin mirrors it.** For every open `dse6-split` PR of eolivelli/cassandra:
- the origin PR exists (opened by this skill as a draft when the eolivelli PR is a draft), with the label
  **`dse-to-hcd2`**;
- the origin branch holds exactly the eolivelli head (same SHA);
- the origin PR has the same base as the eolivelli PR: `main`, or for a stacked PR the lower PR's branch;
- the eolivelli PR has the label `dse6-ported-to-origin` and a comment with the link to the origin PR.

The owner rewrites (force-pushes) and restacks the eolivelli branches; the skill brings origin to the same state.

**Stacked PRs.** Some PRs have as base another PR's branch, not `main`, and the stacks form a tree. Example:
#77 (`dse6/p01-fixtures`, base `main`) ← #78 (`dse6/p02-flag`) ← #80 (`dse6/p04-nodes-import`) and
#82 (`dse6/p06-auth-index`). The script orders the PRs base before upper (ties: lower PR number first) and syncs
them in that order, so a lower branch is always on origin, at the right SHA, before the PR above it is pushed or
retargeted.

**The two series: `dse6/*` and `dse51/*`.** The DSE 6 PRs have head branches `dse6/…` (P00 to P26, P39 and P40). The DSE
5.1 PRs (P27 to P38, #112 and up, not numbered in P order) have head branches `dse51/…` and the same label `dse6-split`.
The DSE 5.1 PRs form one stack on top of the preflight stack: `dse51/p27-fixtures` has base the `dse6/p25-…` branch (P25
sits on P24, P23 and P22, and P22 on the preview branch below), and each next DSE 5.1 PR has the previous `dse51/…`
branch as base. The skill treats both prefixes alike: the same author check, the same stacking rules (`WAIT`, `SKIP`,
`OWNER`, `UPDATE`, `RESTACK`, `BASE`, and a `RETARGET` when a DSE 5.1 origin PR below is merged into `main`), and the
same flow on origin: a `PORT` opens the DSE 5.1 origin PR exactly like a DSE 6 one (the eolivelli title, the body with
its references rewritten, the label `dse-to-hcd2`, a draft for a draft), with base its lower branch. The `dse51/…`
branches are not merged into the preview; they are stacked on it through P22 to P25, so they follow it like P22 does.
When the owner rebuilds the preview from `main`, P22 is a `STOP` (its own commits, against the new preview, still hold
the old preview's merge commits); when the owner only adds commits on top of it, P22 is an `OWNER`. Either way
everything above P22, the DSE 5.1 PRs included, is a `SKIP` until the owner restacks P22 to P25 and the `dse51/…`
branches on eolivelli; then all of them are a `RESTACK`. A `RETARGET` after a DSE 6 merge below the preview never
reaches them. A head other than `dse6/…`, `dse51/…` or the preview branch, or a base other than those or `main`, is a
`STOP`.

**The documentation PR, P39** (`dse6/p39-operator-docs`). It holds the operator documents only, of the upgrade from
DSE 5.1, 6.8 and 6.9 (six files, `RUNBOOK-DSE51.md` among them, although its head is a `dse6/` branch): like P00 and
P01 it has base `main` and no PR below it, and no PR has it as base. When the documents change, the owner rebuilds its one
commit on the same commit of `main` (rebased onto a newer `main` only when `main` changes one of its files) and
force-pushes it on eolivelli; the skill mirrors that with a `RESTACK`, and a `RETARGET` never touches it.

**The preview branch `dse-to-hcd-server-side-preview`.** It is `main` plus merges of the tops of the
server-side stacks, rebuilt often by the owner on eolivelli. Its eolivelli PR (a draft with the `dse6-split` label,
base `main`, title starting `HCD-608: [PREVIEW]`) is never merged: it only keeps the branch in sync on origin.
Some PRs (the test-only P21 and P40, and the preflight tool from P22) have it as base. The skill treats it like a
`dse6/*` or `dse51/*` branch, with these rules:
- after a rebuild its `NEXT` is `RESTACK` (a force-push with lease, in the plan like any other), and the PRs stacked
  on it follow once the owner has restacked them on eolivelli;
- it is never rebased by a `RETARGET`, and never treated as a merged lower PR: when a real lower PR is merged on
  origin, the owner rebuilds the preview on eolivelli and the skill restacks it;
- a PR stacked on it keeps it as base until the owner rebases it and changes that base on eolivelli; then the skill
  mirrors the change (`BASE`). A base changed without the rebase is a `STOP`: the PR's own commits would still hold
  the preview's merge commits, which only the preview PR may have;
- the merge commits of the preview are checked like any other commit: the owner makes them with the author
  `enrico.olivelli@ibm.com` (for example `git -c user.email=enrico.olivelli@ibm.com merge …`), else the preview is a
  `STOP` (`BAD AUTHORS`);
- `STOP` when the preview PR is not a draft, its title does not start with `HCD-608: [PREVIEW]`, or its base is not
  `main`; when a PR that the preview merges has the preview as base, on eolivelli or on origin (the preview is
  then not pushed either: GitHub would mark that PR as merged); and when an origin PR has the preview as base while
  its eolivelli PR does not, and its origin branch never held the preview (someone else retargeted it there);
- when the origin preview PR shows merged, every PR with an action is a `STOP`: the server-side stacks may be in
  `main` then, and the owner sorts it out by hand.

**A lower PR merged on origin.** When datastax squash-merges the origin PR of a lower branch into `main`, the
PRs above it still hold its original commits. The skill rebases the whole stack above it (`RETARGET`, § 5) on both
repositories and gives the first PR above it base `main` on both. GitHub keeps the base `main-5.0` on a PR merged
before the rename: such a PR counts as merged into `main` when its merge commit is in the history of origin `main`;
otherwise the PR above it is a `STOP`.

**The old layout.** The script reads with `git ls-remote` (without fetching it) whether a branch named exactly
`main-5.0` exists on either repository, for example pushed back from a clone made before the rename. In the old
layout `main` was the HCD 1.2 line, so nothing may be planned then:
- a branch `main-5.0` on eolivelli/cassandra or on datastax/cassandra: every PR with an action, and every `OWNER`,
  is a `STOP` whose text starts `the branch main-5.0 exists on …`; the `DONE` PRs stay `DONE`. The status (and
  `--plan`, `--check`) prints the line `OLD_LAYOUT: …` (`--json` prints it on stderr), and `--plan` gives
  `PLAN=EMPTY`. Tell the user the `OLD_LAYOUT` line; the owner sorts it out by hand (this skill never deletes or
  pushes a branch `main-5.0`);
- an eolivelli PR, or an open origin PR, with base `main-5.0`: that PR is a `STOP` (`its base on … is main-5.0` or
  `origin PR #… has base main-5.0`), and the PRs above it are a `SKIP`;
- a base `main-4.0`, on eolivelli or on an open origin PR: a `STOP` too (`the HCD 1.2 line: this skill never
  targets it`);
- a branch `main-5.0` while `main` is missing on a repository: the script ends with `ERROR: … has no branch main.
  Also: the branch main-5.0 exists on …` (exit code 3). Report the `ERROR` line word for word and stop.

**Key constraint:** Every commit of the PR (its own commits, against its base) must have author email
`enrico.olivelli@ibm.com`, and no `Co-authored-by` trailer. A PR that fails this is a `STOP`: nothing is pushed for
it, and the PRs above it are skipped (`SKIP`).

**Never write to GitHub without explicit user consent.** Every write is done by a plan script that the status
script generates; the user answers one consent question for the whole plan (§ 3, § 6).

**Rules for Bob**

* **The script does the logic.** `pr-sync-status.sh` reads both repositories, matches the PRs, checks the authors,
  decides the next step of each PR (the `NEXT` line) and writes the plan script with the exact commands. Do not
  decide anything it has not printed, do not compute branch names, SHAs, bases or questions yourself, never type
  git or gh commands that write, and never edit the plan script.
* **Use the shell blocks as written.** Run every command with `execute_command`, in bash, from the root of the
  checkout. The only values you replace are `<n>` (the eolivelli PR number from the status table) and the plan
  script path, copied from the `RUN=` line.
* **Stop on anything unexpected.** Every step lists what it expects. If the output differs (an error, a different
  `NEXT`, a missing line), stop and tell the user the step and the lines you saw. Do not retry, recover or improvise.
* **Asking the user.** Where this skill says to ask the user, use `ask_followup_question` when your tools have it;
  else stop and ask in your reply. Ask the `CONSENT=` text of the script, word for word. Only the answer `yes` is
  consent.
* **One plan at a time.** Run a plan script only once, right after the user's yes. After it ends (done or stopped),
  run § 1 again before anything else.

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
SHA, and the rebases of § 5 happen in a separate temporary worktree under `~/.cache/dse6-pr-sync/`.

**A clone made before the rename** needs no step for this skill: the script fetches only the branches it names, each
forced into its own remote-tracking ref, and reads every SHA with `git ls-remote`. Its first run moves `origin/main`
and `eolivelli/main` from the HCD 1.2 line to the new `main` (HCD 2.0). The other stale refs of the clone
(`origin/main-5.0`, `eolivelli/main-5.0`, the local branches `main` and `main-5.0`) are never read, and the skill
does not change them. A local `main` made before the rename is the HCD 1.2 line and now has the HCD 2.0 `main` as its
upstream: never check it out or pull it. The owner may tidy such a clone once, by hand (this skill never runs these
commands, and Bob does not either), each line only where that local branch or ref exists:

```bash
git fetch origin main-4.0
git branch -m main main-4.0 && git branch -u origin/main-4.0 main-4.0
git branch -m main-5.0 main && git branch -u origin/main main
git update-ref -d refs/remotes/origin/main-5.0; git update-ref -d refs/remotes/eolivelli/main-5.0
git remote set-head origin -a
```

---

## § 1 — List / status

Run the status script to show all open `dse6-split` PRs and their mapping:

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh
```

It takes 10 to 60 seconds (it runs `git fetch` of `main`, the `dse6/*` and `dse51/*` branches and the preview
branch of both repositories, each into its own remote-tracking ref).
Progress lines go to stderr; the table to stdout, base before upper. For each PR it prints:

```
#78  DSE 6 compatibility: the `internode_compatibility_mode` flag and the on-disk output DSE reads
    branch  dse6/p02-flag (995026f296)  base dse6/p01-fixtures  draft
    author  OK (1 commit(s))
    origin  #2737 open, base dse6/p01-fixtures, head 3f8cc78756, matched by branch, https://github.com/datastax/cassandra/pull/2737
    olabel  no
    label   yes
    NEXT    RESTACK+ORIGIN_LABEL: origin PR #2737 is open. RESTACK: … ORIGIN_LABEL: …
```

- **branch / base** — the PR's head branch (and head SHA), its base on eolivelli/cassandra, `draft` for a draft PR.
- **author** — `OK` if every commit of the PR is by `enrico.olivelli@ibm.com` without co-authors, and git and GitHub
  list the same commits; otherwise the problem: `BAD AUTHORS: …` and/or `MISMATCH: …`.
- **origin** — the peer PR on datastax/cassandra: `#<m> <open|merged|closed>, base <branch>, head <sha>, matched by <branch|title>, <url>`, or `none`.
- **olabel** — the origin label: `yes` if the origin PR has the label `dse-to-hcd2`, `no` if not, `-` without origin PR.
- **label** — `yes` if the eolivelli PR already has the label `dse6-ported-to-origin`.
- **owner** — only with `NEXT OWNER`, and not always: the command (or the steps) for the owner.
  **Never run or do them**: tell them to the user. (`--check` prints them as `OWNER_COMMAND=` or `OWNER_STEPS=`.)
- **NEXT** — the next step: one or more actions joined by `+` (for example `PORT+LABEL`, `RESTACK+BASE`), or one
  word (`DONE`, `WAIT`, `SKIP`, `OWNER`, `STOP`), then the explanation.

| NEXT | Meaning | What you do |
|------|---------|-------------|
| `PORT` | Not on origin yet: push the branch, open the origin PR (draft if the eolivelli PR is a draft) with the eolivelli base and the label `dse-to-hcd2`. Always comes with `LABEL` | § 6 (or § 3) |
| `UPDATE` | The eolivelli PR has new commits on top of the origin branch: push them (fast-forward, no force) | § 6 (or § 3) |
| `RESTACK` | The origin branch is not in the history of the eolivelli head (the owner rewrote or restacked the eolivelli branch): force-push the eolivelli head to origin, with a lease | § 6 (or § 3) |
| `BASE` | The origin PR has another base than the eolivelli PR: change the origin PR's base | § 6 (or § 3) |
| `RETARGET` | A lower PR was merged on origin into `main`: rebase the stack above it on both repositories (§ 5) | § 6 (or § 3 on the first PR of the stack) |
| `ORIGIN_LABEL` | The origin PR (open or merged) lacks the label `dse-to-hcd2`: add it | § 6 (or § 3) |
| `LABEL` | The eolivelli PR lacks the label `dse6-ported-to-origin` (and the link comment): add them | § 6 (or § 3) |
| `DONE` | In sync and labelled on both repositories | nothing |
| `WAIT` | Only from `--check`: a lower PR must be synced first, or the PR moves with the `RETARGET` of a lower PR | the check of the PR the text names, or § 6 |
| `SKIP` | A lower PR is `STOP`, `OWNER` or `SKIP`: nothing is done until that one is fixed | nothing; report it |
| `OWNER` | The owner must do something by hand first (restack the eolivelli branch onto its base, or finish a retarget on eolivelli) | tell the user the `NEXT` line and the `owner` line |
| `STOP` | Something is wrong (authors, bases, a head branch that is not `dse6/…`, `dse51/…` or the preview, an origin PR closed or by someone else, the origin label missing, the old layout with `main-5.0`, …) | tell the user the `NEXT` line; do nothing on that PR |

Matching logic (in order), on origin PRs in any state (open, merged, closed):
1. Head branch on origin == head branch on eolivelli (head `datastax:<branch>`).
2. PR title on origin == PR title on eolivelli (PRs of the gh user only).

If neither matches, the PR is considered unported. A **merged** origin PR counts as ported.

The last lines give the counts (total, ported, author problems) and the PR numbers per `NEXT`. Report them. If a
line `ORIGIN_LABEL_MISSING: …` is printed, the label `dse-to-hcd2` does not exist on datastax/cassandra: tell the
user (the line has the owner's `gh label create` command); this skill never creates it, and every `PORT` and
`ORIGIN_LABEL` is a `STOP` until the owner does. If a line `OLD_LAYOUT: …` is printed, a branch `main-5.0` exists
again: tell the user the line (see **The old layout**).

**Reading datastax/cassandra.** gh may be blocked on datastax/cassandra by the organization's SAML single sign-on.
Then the script says `NOTE: gh cannot read datastax/cassandra` and reads it with unauthenticated GitHub REST, then
ends with two `WARNING: ORIGIN_API=curl` lines, the second one with the SSO URL to open. The table header says
`origin read via: curl`, and the `NEXT` text of every PR whose actions write to datastax/cassandra (`PORT`,
`UPDATE`, `RESTACK`, `BASE`, `RETARGET`, `ORIGIN_LABEL`) ends with `BLOCKED now`. In that case:
- § 1 and § 2 work normally, and § 3 works for a PR whose `NEXT` is only `LABEL`;
- every other action cannot be done: gh cannot push PRs, edit them or add labels on datastax/cassandra. `--plan`
  prints `PLAN=BLOCKED`, `--check` answers `NEXT=STOP`. Tell the user to authorize the gh token for the datastax
  organization (the SSO URL of the `WARNING` line) and stop.

The unauthenticated REST budget is 60 requests per hour, per IP address, shared with every other session on the
machine. A status (or `--plan`) run takes 2 requests, plus 1 per PR, plus 1 or 2 for the title search when a PR is
not found by branch, plus 1 per PR found by title: about 15 for 11 PRs, about 30 for 26. A `--check` takes about
3, plus 1 per PR below the checked one, plus 1 per PR above it when it is the first PR of a `RETARGET` stack; while
a preview PR is open, a `--check` reads every PR, like a status run. When the budget is used up, the script says
`ERROR: … used up until <time>`.

If the script ends with `ERROR: …` (exit code 3), nothing it would say about that repository is known: report the
line and stop. Never treat that as "not found".

Machine-readable output, for the same data: `bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --json`.

---

## § 2 — Author check

To see one PR's commits and the author check:

```bash
# Replace <n> with the eolivelli PR number from the status table
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

It lists the PR's own commits with `git log eolivelli/<base>..eolivelli/<head>`, compares them with GitHub's list
of the PR's commits, and prints:

```
COMMITS (git log eolivelli/dse6/p01-fixtures..eolivelli/dse6/p02-flag):
  995026f296  enrico.olivelli@ibm.com  DSE 6 compatibility: the `internode_compatibility_mode` flag and …
AUTHOR_CHECK=OK (1 commit(s), required author enrico.olivelli@ibm.com, no co-authors)
```

If the line is `AUTHOR_CHECK=BAD`, or a `BAD AUTHORS:` or `MISMATCH:` line appears, **stop and report** those
lines. Nothing is done for that PR, nor for the PRs above it.

The same output may go on with `PLAN=READY`, the numbered steps, `CONSENT=` and `RUN=` lines. In § 2 ignore them:
do not ask the consent question and do not run anything. Those lines are for § 3.

The status (§ 1) and the plan (§ 6) run the same check on every PR before deciding anything.

Exit code of `--check`: 0 when `NEXT` is not `STOP`; 1 when `NEXT` is `STOP` (a failed author check among others);
3 when a repository could not be read.

---

## § 3 — Sync one PR (`--check <n>`)

Use this when the user asks for one PR only. For the whole series, use § 6. Do it for a PR whose `NEXT` in § 1 is
made of actions (`PORT`, `UPDATE`, `RESTACK`, `BASE`, `RETARGET`, `ORIGIN_LABEL`, `LABEL`).

### 3a. Check

```bash
# Replace <n> with the eolivelli PR number
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

Expect, in this order: `PR=`, `TITLE=`, `DRAFT=`, `HEAD_BRANCH=`, `HEAD_SHA=`, `EOLIVELLI_BASE=`, the `COMMITS`
list, `AUTHOR_CHECK=OK`, `ORIGIN_PR=` (and `ORIGIN_LABEL=` when there is an origin PR), `ORIGIN_BRANCH_SHA=`,
`LOWER=` (stacked PR only), `ORIGIN_BASE=`, `NEXT=<actions>: …`, then the plan: a line `PLAN=READY (<k> step(s) …):`,
the numbered steps, a `CONSENT=` line and a `RUN=` line.

- `NEXT=WAIT: …`: a lower PR must be synced first, or the PR moves with the `RETARGET` of a lower PR. Tell the user
  the line. The text names the PR to check instead; or use § 6.
- `NEXT=DONE`, `SKIP` or `OWNER`: tell the user the `NEXT` line (and the `OWNER_COMMAND=` or `OWNER_STEPS=` line);
  nothing to run.
- `NEXT=STOP: …` (exit code 1): tell the user the line (and the `OLD_LAYOUT: …` line after it, when there is
  one); stop.
- Anything else missing (no `PLAN=READY`, no `CONSENT=` or no `RUN=` with `NEXT` made of actions): stop and report.

For the first PR of a `RETARGET` stack, the plan covers that PR and every PR of the stack above it (§ 5).

### 3b. Show the user

Report the `PR=`, `TITLE=`, `DRAFT=`, `HEAD_BRANCH=` and `ORIGIN_BASE=` lines, the `COMMITS` list, the `NEXT` line
and the numbered steps of the plan. `ORIGIN_BASE` is the base the origin PR has or gets: `main`, or for a
stacked PR the lower branch. A `PORT` step that says `the body references #… become eolivelli/cassandra#<n>` means
those references are written that way in the origin PR's body (a bare `#<n>` would link to an unrelated PR of
datastax/cassandra).

### 3c. Ask for consent — MANDATORY

Ask the user the text of the `CONSENT=` line, word for word. **Run nothing** until the user answers yes. If the user
says no, stop.

### 3d. Run the plan (only after consent)

Run the `RUN=` line exactly as printed (one command), for example:

```bash
bash /home/<user>/.cache/dse6-pr-sync/plan-20261029-101500.sh
```

Then read its output as described in § 4, and run § 1 again.

---

## § 4 — The plan script and its output

The plan script (`~/.cache/dse6-pr-sync/plan-<id>.sh`, written by `--plan` or `--check`) does every write of the
plan, in the order of its numbered steps, and stops at the first failure. Its output:

- `PLAN <id>` first; then for each step `STEP <k>. <what>`, the command output, and `STEP_OK <k>. <what>`;
- step `0. preflight` first re-reads every SHA, base and state the plan relies on (a lease): if a branch moved or a
  PR changed since the plan was made, it prints `STEP_FAIL 0. preflight: LEASE: …` and nothing is written;
- a `PORT` step prints `ORIGIN_PR_CREATED #<n> https://github.com/datastax/cassandra/pull/<m>`;
- a `RETARGET` rebase prints `REBASE_OK #<n>: <k> commit(s), new head <sha>` for each PR of the stack;
- the last line is `PLAN_DONE <id>` when every step ran. Exit code 0.

On a failure the script prints `STEP_FAIL <k>. <what>: <reason>` and `PLAN_STOPPED <id>: the steps after this one
did not run.`, removes its temporary worktree, and exits 1. Then:
1. Do not run the plan script again, and do not run any command of it by hand.
2. Tell the user the `STEP_FAIL` line and which steps had `STEP_OK` before it (those are done).
3. Run § 1 again and report the table. The status shows what is left; a new plan (§ 6) continues from there, once
   the user asks for it. The status may also show:
   - `STOP` with `GitHub has not caught up` for a PR just pushed: normal for a minute after a push; run § 1 again
     a minute later;
   - `OWNER` with `only its base is left` and the owner's `gh pr edit … --base main` command, when the plan
     stopped between the eolivelli push and the eolivelli base change of a `RETARGET`: tell the user the command;
     after the owner ran it, a new plan finishes the sync.

The reasons you may see:

| `STEP_FAIL` reason | Meaning |
|--------------------|---------|
| `LEASE: <remote> <branch> is at …, the plan read …` | The branch moved since the plan was made (someone pushed). Nothing after it was done. |
| `LEASE: <repo>#<m> is now …, the plan read …` | The PR changed state or base since the plan was made. |
| `LEASE: datastax/cassandra already has a PR with head …` | Someone opened the origin PR meanwhile. |
| `REBASE_CONFLICT: …` | A `RETARGET` rebase stopped on a conflict; it was aborted. The rebases run right after step 0, so nothing at all was written. The owner resolves it by hand. |
| `REBASE_BAD: …` | The rebased commits differ from the original ones (authors, committer or subjects); nothing at all was written. |
| `the command above failed (exit …)` | A git or gh command failed; its error is printed just above (for example a push `rejected` or `stale info`, which is a lease failure too). |
| `interrupted` | The plan was stopped (Ctrl-C or killed). |

Two lines come instead of `STEP 0`'s checks, with exit code 1, when the plan does not start at all (nothing is
written; there is no `STEP_FAIL` line then):
- `PLAN_EXPIRED <id>: …`: the plan is older than 2 hours. Make a new one (§ 6, or § 3) and ask the consent again.
- `PLAN_ALREADY_RUN <id>: …`: this plan was already run once. Run § 1 and report; make a new plan only if the user
  asks.

---

## § 5 — Retarget after a lower PR was merged

When the origin PR of a lower branch (for example `dse6/p01-fixtures`) is merged into `main` (squash), the PR
above it (for example `dse6/p02-flag`, the first PR of the stack) and every PR above that one still hold the lower
branch's original commits. The `NEXT` of those PRs is `RETARGET` (with `PORT` too for a PR of the stack not on
origin yet). The plan does, for the whole stack at once:

1. In a temporary worktree, rebase the first PR's own commits onto origin `main` (`git rebase --onto
   <origin main> <head of the merged origin PR>`), then each PR above onto its rebased lower PR, replaying only
   its own commits (`git rebase --onto <rebased lower> <old lower head>`). Each rebase must print `REBASE_OK`: the
   same authors and subjects as before, and author and committer `enrico.olivelli@ibm.com` (the rebase runs with
   that identity, whatever the git configuration says). These rebases run right after step 0, before any write of
   the plan: a conflict stops the plan with nothing written at all.
2. Fast-forward eolivelli `main` to origin `main` (a normal push, no force), when it is behind, so that the
   eolivelli PR shows only its own commits once its base is `main`.
3. Push the rebased branches to eolivelli in one atomic push, each with `--force-with-lease` to the SHA the plan read.
4. Give the first eolivelli PR base `main`.
5. Push the rebased branches that have an open origin PR to origin in one atomic push, same leases.
6. Give the first origin PR base `main` (skipped when GitHub already retargeted it).
7. Then, as usual, open the origin PRs of the stack that were not ported yet, and add the labels.

So eolivelli and origin stay equal: the owner has nothing to do on eolivelli. The owner should not rebase the stack
on eolivelli by hand before this runs (nor retarget it to `main` there: a PR that still holds the commits of a
merged origin PR is an `OWNER`, so that they are not pushed again), and should close the eolivelli PR of the merged
lower branch (or delete its branch) only after the stack above it shows no `RETARGET`.

A PR of the stack that is `STOP` (for example its origin PR is by someone else) is not rebased: the `CONSENT=` line
names it as `(above the rebased #<n>: the owner restacks it after this plan)`. Tell the user.

The `--check` of a PR above the first one says `WAIT` (it moves with the first PR); the `--check` of the first PR
plans the whole stack (§ 3).

---

## § 6 — Sync all (batch, one consent)

To bring the whole series in sync in one go:

### 6a. Make the plan

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --plan
```

It prints the status table of § 1, then one of:

- `PLAN=READY (<k> step(s), in this order; …):`, the numbered steps, a `CONSENT=` line and a `RUN=` line (exit
  code 0). Go to 6b.
- `PLAN=EMPTY: no PR has an action to run.` (exit code 0): report the table (and every `SKIP`, `OWNER` and `STOP`
  PR with its `NEXT` line); you are done.
- `PLAN=BLOCKED: …` (exit code 1): gh cannot write to datastax/cassandra. Tell the user the line (it has the SSO URL
  to open); stop.

The plan holds, base before upper, every action of every PR whose `NEXT` is made of actions. A PR that is `STOP`,
`OWNER` or `SKIP` is not in it, and neither are the PRs above it; the other PRs are.

### 6b. Show the user

Report the numbered steps and, from the table, every PR whose `NEXT` is `SKIP`, `OWNER` or `STOP` with its `NEXT`
line (and `owner` line).

### 6c. Ask for consent — MANDATORY

Ask the user the text of the `CONSENT=` line, word for word. It has this form:

> "Run sync plan <id> on <k> PR(s) (#…): port <k> (new PR(s) on datastax/cassandra with label dse-to-hcd2, drafts
> as drafts: #…); update <k> (fast-forward); restack <k>; change the base of <k>; retarget <k> stack(s) onto
> main (<k> PR(s), on both repositories); add label dse-to-hcd2 to <k> existing origin PR(s); create the
> label dse6-ported-to-origin on eolivelli/cassandra; label <k> eolivelli PR(s) dse6-ported-to-origin;
> <k> force-push(es) with lease: origin dse6/…, origin dse51/…, origin dse-to-hcd-server-side-preview, eolivelli
> dse6/…, eolivelli dse51/…;
> fast-forward eolivelli main to origin main (no force); not touched: #… STOP. Proceed? (yes / no)"

(only the parts that apply). **Run nothing** until the user answers yes. If the user says no, stop.

### 6d. Run the plan (only after consent)

Run the `RUN=` line exactly as printed (one command):

```bash
bash /home/<user>/.cache/dse6-pr-sync/plan-<id>.sh
```

It takes from a few seconds to a few minutes. Read its output as in § 4. Expected: `STEP_OK` for every step, and
`PLAN_DONE <id>` as the last line.

### 6e. Report

Run § 1 again. Expected: every PR of the plan now `DONE` (a `PORT` creates the origin PR with both labels in the same
plan). Right after a push GitHub may still report the old head for a minute: a `STOP` with `GitHub has not caught up`
then; run § 1 again a minute later, once. Report the final table, the origin PR URLs of the `ORIGIN_PR_CREATED` lines, and the `SKIP`, `OWNER` and
`STOP` PRs with their `NEXT` lines.

If the plan stopped (§ 4), report as § 4 says, then, only if the user asks, make a new plan (6a).

---

## § 7 — Error handling

| Situation | Action |
|-----------|--------|
| Non-`enrico.olivelli@ibm.com` author, or a co-author, on any commit | That PR is `STOP`, the PRs above it `SKIP`. Report the PR number and offending emails. Nothing is pushed for them. |
| `pr-sync-status.sh` prints `ERROR: …` (exit code 3) | Report the line verbatim. Stop: the state of that repository is unknown, not "not found". |
| `ERROR: … unauthenticated REST limit … used up until <time>` | Tell the user; run again after that time. |
| Status ends with `WARNING: ORIGIN_API=curl`, or `PLAN=BLOCKED` | No action that writes to datastax/cassandra can be done; the user must authorize the gh token for the datastax organization (SSO URL in the `WARNING` line). |
| `ORIGIN_LABEL_MISSING: …` | The label `dse-to-hcd2` is missing on datastax/cassandra. Tell the user the line (the owner's command is in it). Never create it. |
| `OLD_LAYOUT: …`, or a `STOP` about `main-5.0` or `main-4.0` | The old branch layout (**The old layout**). Tell the user the line. Never delete, push or retarget anything for it. |
| `NEXT OWNER` | Tell the user the `NEXT` line and the `owner` line. Never run the owner's commands. |
| The plan script prints `STEP_FAIL …` | § 4: do not rerun it or any of its commands; report the line and the steps done; run § 1. |
| `PLAN_EXPIRED …` | Make a new plan (§ 6a) and ask the consent again. |
| `PLAN_ALREADY_RUN …` | The plan ran already. Run § 1 and report. Do not make a new plan unless the user asks. |
| `pr-sync-status.sh` exits non-zero otherwise | Report the exit code and last lines of stderr. |

---

## § 8 — What this skill never does

- Never force-pushes (`--force`, `--force-with-lease`, `+refspec`), except in these two cases, always with
  `--force-with-lease=refs/heads/<branch>:<the SHA the plan read>` and only after the user's yes to the plan:
  - (a) `RESTACK`: the eolivelli head to the origin `dse6/*` or `dse51/*` branch, or the preview branch
    `dse-to-hcd-server-side-preview`, of an open origin PR authored by the gh user,
    after the author check of the eolivelli commits passed;
  - (b) `RETARGET`: the rebased stack to the `dse6/*` and `dse51/*` branches on origin and on eolivelli.
- Never force-pushes `main`, `main-4.0`, any branch other than `dse6/*`, `dse51/*` and
  `dse-to-hcd-server-side-preview`, or the branch of a PR without the `dse6-split` label. The only push to `main`
  is the fast-forward of eolivelli `main` to origin `main` in a `RETARGET` (a normal push, refused by git if it is
  not a fast-forward). Never pushes to `main-4.0` or to a branch `main-5.0`, and never deletes a branch.
- Never writes to GitHub outside a plan script the user said yes to.
- Never edits, creates or closes an origin PR authored by someone else, and never pushes to an origin branch whose
  PR is merged or closed.
- Never modifies commits (no rebase, no amend) outside the `RETARGET` steps, which rebase in a temporary worktree,
  on a detached HEAD.
- Never checks out a branch, creates a local branch or changes a file in the user's working tree.
- Never targets `main-4.0` (the HCD 1.2 line) or `main-5.0` (the old name of `main`) on either repository: the base
  is `main`, or the lower `dse6/…` or `dse51/…` branch (or the preview branch) for a stacked PR.
- Never rebases the preview branch, and never merges its PR.
- Never acts on PRs that do **not** carry the `dse6-split` label.
- Never creates the label `dse-to-hcd2` on datastax/cassandra (the owner does).
- Never turns a draft into a ready PR: a draft eolivelli PR gives a draft origin PR.
- Never runs `test/`: the mock tests of `pr-sync-status.sh` are for its maintainers only (`test/README.md`).
