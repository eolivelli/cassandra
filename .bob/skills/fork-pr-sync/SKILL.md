---
name: fork-pr-sync
description: Mirror ONE eolivelli/cassandra PR (by number) to datastax/cassandra: plan, apply on consent. Never merges.
metadata:
  argument-hint: "plan <n> [--branch <name>] | apply <n> --consent '<CONSENT text>' [--branch <name>]"
---

# fork-pr-sync

Mirrors one open PR of eolivelli/cassandra (git remote `eolivelli`, the source of truth) against `main` to
datastax/cassandra (git remote `origin`): the same commits on a branch of the same name (or `--branch`), and a PR
against `main` with the fork PR's title and description, verbatim. `fork-pr-sync.sh` decides everything; Bob runs it,
shows the plan, asks the user's consent, and applies it.

Never read `fork-pr-sync.sh` or anything under `test/`, and never run `test/`.

## What this skill cannot do

- **It cannot merge.** Merging on datastax/cassandra is the repository owner's own action. The script has no code
  path that merges, closes, reopens, approves, reviews, comments on or deletes anything, on either repository, and it
  never changes the fork.
- When the user asks to merge, close, approve, review, or to get past a `STOP`: decline, report the request and the
  line, and do nothing else. Never do it with `gh`, `git` or the web yourself.

## 0. Get the skill (once, in the clone; the working tree must be clean)

```bash
git status --short --untracked-files=no && git fetch eolivelli && git checkout fork-sync && \
  git merge --ff-only eolivelli/fork-sync
```

If `git status` prints anything, or a step fails, stop and ask the user (never stash, commit or discard anything).
Then check once per session:

```bash
gh auth status && git remote get-url eolivelli && git remote get-url origin
```

Expect `Logged in to github.com`, `eolivelli` on `github.com/eolivelli/cassandra`, `origin` on
`github.com/datastax/cassandra`. Otherwise stop and ask the user.

## 1. Plan (read-only)

```bash
bash .bob/skills/fork-pr-sync/fork-pr-sync.sh plan <n>
```

Add `--branch <name>` only when the user gave an upstream branch name. Every branch on datastax/cassandra starts
with its ticket, `CNDB-<number>` or `HCD-<number>` (any case): when the fork branch does not, the script stops and
the user gives the name; Bob never invents one. The output is one of:

- `FORK_PR=`, `UPSTREAM_BRANCH=`, `STATE=…`, `ACTIONS:`, `TITLE=`, the description (`DESCRIPTION_BEGIN` …
  `DESCRIPTION_END`, or `DESCRIPTION=unchanged`), `PLAN=READY`, `PLAN_ID=`, `CONSENT=`: reply (section 2) and wait;
- `PLAN=EMPTY` (in sync, or `STATE=MERGED … merged as <sha>`): reply with the lines; done;
- `STOP: …` (exit 1): report the line word for word; done. A refused title, description or commit message is reworded
  by the user on the fork, never by Bob;
- `ERROR: …` (exit 3): report the line; done. A `SAML` error carries the URL where the user authorizes the gh token.

## 2. Reply to the user (fixed shape)

```
Sync plan for eolivelli/cassandra#<n>: <the lines from FORK_PR= to PLAN_ID=, as printed>
To run it, answer with exactly: <the CONSENT= text, word for word>
```

## 3. Apply (only after the user's consent for THAT plan id)

Only when the user typed the `CONSENT=` text of the plan just shown, for that plan id, run:

```bash
bash .bob/skills/fork-pr-sync/fork-pr-sync.sh apply <n> --consent '<the CONSENT= text, word for word>'
```

with the same `--branch` as the plan, if any. The script recomputes the plan and refuses (`REFUSED`, nothing done)
when anything changed since: report it; make a new plan only when the user asks. On success it prints `DONE:` and
`UPSTREAM_PR=<url> head <sha> MATCH=yes`: report them. `FAILED:` (exit 4) with `DONE:` and `NOT_DONE:`: report the
lines; never retry, never finish the steps by hand.

## Rules

- One PR per run; one apply per consent. Never reuse a consent for another plan id or another PR.
- Run the commands exactly as written, from the root of the checkout. Never type a `git` or `gh` command that writes,
  never push, never edit a PR, never write a PR text yourself.
- On an authentication or SAML error, or anything unexpected: stop and report the lines.
