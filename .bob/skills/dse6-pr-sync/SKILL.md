---
name: dse6-pr-sync
description: Use when the user wants to sync, port or mirror the eolivelli/cassandra PRs labelled dse6-split (dse6/*, dse51/*, the preview and integration branches) to datastax/cassandra, one PR or the whole series; to see their status; to follow a restack or a rebuild of those branches; to retarget the PRs above one merged into main; or to refresh the titles and descriptions on datastax/cassandra. Layout of 2026-12-17: the feature branch HCD-608-dse-to-hcd2-feat is retired, the series targets main, and the maintainers merge (the skill's merge is refused).
metadata:
  argument-hint: "[status | sync-all | sync <n> | merge <n> | descriptions]"
---

# dse6-pr-sync

Keeps the `dse6-split` PRs of eolivelli/cassandra (remote `eolivelli`, the source of truth) mirrored on
datastax/cassandra (remote `origin`): same heads, same bases (`main`, or a branch of the series), translated titles
and descriptions, labels. Since 2026-12-17 the feature branch is retired (`REFERENCE.md#main-layout`).
`pr-sync-status.sh` decides everything and writes a plan script; Bob runs it, shows the summary, asks the owner's
consent, and runs the plan.

**Read as little as possible.** Never read `pr-sync-status.sh` or anything under `test/` (and never run `test/`). Open
`REFERENCE.md` only when a line of output names a section (`see REFERENCE.md#<id>`, `SEE=REFERENCE.md#<id>`) or a word
you do not understand, and then only that section:

```bash
sed -n '/<a id="<id>"><\/a>/,/<a id=/p' .bob/skills/dse6-pr-sync/REFERENCE.md
```

The files of a run (`status.txt`, `texts.txt`, `plan.txt`, `plan-run.log`) are for the owner: open one only when
asked, or to report a failure.

## Rules

- **Consent.** Nothing is written to GitHub but by a plan script the owner said yes to. Ask the `CONSENT=` text word
  for word, once per plan; it is the only text you quote verbatim. Only `yes` (or the `CONSENT=` text itself) is
  consent. Use `ask_followup_question` when you have it, else ask in your reply and stop.
- **The script decides.** Do not compute branch names, SHAs, bases or questions; never type git or gh commands that
  write; never edit a plan script; run every command as written, from the root of the checkout, in bash.
- **One plan at a time.** Run a plan only once, with its `RUN=` line exactly as printed. After it ends, run the status
  before anything else.
- **Stop on anything unexpected** (an error, a missing line, a different outcome): report the lines, do not retry or
  improvise.
- **Never on your own:** `--merge` (only when the owner asks to merge a PR, naming it), `--verbose` (only when the
  owner asks for the full output). Never `--feat-leader` (the feature branch is retired: refused). Never run an owner's command or step (`owner command`, `OWNER_COMMAND=`).

## 0. Prerequisites (once per session)

```bash
gh auth status && git remote get-url eolivelli && git remote get-url origin && \
  git status --short --untracked-files=no -- . ':!tools/bin/analyzecompactionlog'
```

Expect `Logged in to github.com`, `eolivelli` on `github.com/eolivelli/cassandra`, `origin` on
`github.com/datastax/cassandra`, and no `git status` line. Otherwise stop and ask the owner (never stash, commit or
discard anything; never touch `tools/bin/analyzecompactionlog`).

## 1. Sync (the usual request): one command

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --plan
```

It takes up to a minute and prints a short summary: `RUN_DIR=`, the feature branch's row, `PRS`; then the lines that
need attention (`READ_ONLY`, `OLD_LAYOUT`, `ORIGIN_LABEL_MISSING`, one line per `STOP` or `OWNER` PR with the owner's
command, `SKIP <k> (above #81, STOP; …): …`); then one line per group of PRs with the same actions (`RESTACK 37: #81
#82 …`), `DONE <count>`, `TEXTS` (the titles and descriptions the plan writes on datastax/cassandra, with line counts)
and `TEXTS_CHANGES` (the changed lines themselves when they are few); then one of:

- `PLAN=READY (…)`, `CONSENT=…`, `RUN=…`: reply (section 2) and wait for the answer;
- `PLAN=EMPTY: …`: reply with the summary; done;
- `PLAN=BLOCKED: …` (gh cannot write to datastax/cassandra): reply with the line (it has the SSO URL); stop;
- `ERROR: …` (exit code 3): report the line; stop. Never read it as "not found".

## 2. Reply to the owner (fixed shape)

```
Sync status: <the summary lines as printed, from FEATURE to TEXTS_CHANGES, and any WARNING line of stderr>
Details: <RUN_DIR> (status.txt: every PR; texts.txt: every text; plan.txt: every step)
<the CONSENT= text, word for word>?
```

Copy every line that needs attention and every `TEXTS`/`TEXTS_CHANGES` line; only the group lines of PRs with actions
may be cut (keep the first 10, then `… (all in <RUN_DIR>/status.txt)`). When `TEXTS_CHANGES` says the changes are too
many to show, tell the owner to read `texts.txt` before answering. Do not explain the tokens, do not repeat lines, do
not restate the plan's steps. If the owner asks what something means, read that section of `REFERENCE.md` and answer
briefly.

## 3. Run the plan (only after yes)

Run the `RUN=` line exactly as printed (`bash ~/.cache/dse6-pr-sync/plan-<…>.sh <id>`). It prints a few lines:

- `PLAN_DONE …` (with the new PRs, if any): run the status (`bash .bob/skills/dse6-pr-sync/pr-sync-status.sh`) and
  reply with its summary. A `STOP` saying `GitHub has not caught up` right after a push: run the status once more a
  minute later.
- `STEP_FAIL …` and `PLAN_STOPPED …`: never rerun the plan or any of its commands. Report the two lines, run the
  status and report it; a new plan only when the owner asks.
- `PLAN_CHANGED`, `PLAN_EXPIRED` or `PLAN_ALREADY_RUN`: nothing was done; report the line; a new plan (and a new
  consent) only when the owner asks.

## 4. Other commands (only when asked)

All `bash .bob/skills/dse6-pr-sync/pr-sync-status.sh …`:

- the status, no plan: no argument;
- one PR only: `--check <n>`; reply with its `TITLE=`, `HEAD_BRANCH=`, `ORIGIN_BASE=`, `NEXT=`, `SEE=`, `TEXTS*`,
  `OWNER_*`, `OLD_LAYOUT` and author-check (`AUTHOR_CHECK=BAD`, `BAD AUTHORS`, `MISMATCH`) lines and the `CONSENT=`
  text, then as in section 3;
- the texts the sync writes: `--body-diff` (a summary; every diff in its `texts.txt`);
- the full output: add `--verbose`.

## 5. Merge one PR (only when the owner asks: "merge #80")

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --merge <n>
```

Since 2026-12-17 it is always `MERGE=REFUSED: …` (the maintainers merge into `main`): report the line word for word;
stop. In the old layout: add `--merge-message <file>` only when the owner gave a message file; on `MERGE=REFUSED`, stop. Else show the lines from `TITLE=` to `SQUASH_BODY_END` (the body word for word), ask the `CONSENT=` text
(`yes, merge #<n> at <sha> into … as plan <id>…`, with `DESPITE <reasons>` when there are any), and after yes run the
`RUN=` line. Report its lines (`MERGED`, `SQUASH_OK`, `CHILD`, `RESTACK_NEEDED`, `PLAN_DONE`),
then run the status: the PRs that were stacked on the merged one are now `RETARGET`, which the next sync does after
the owner's yes. One PR per consent; never as part of a sync.

## 6. Report and stop

Report the line word for word and do nothing else for it on: `STOP` (and the PRs it holds back, `SKIP`), `OWNER`
(with the owner's command or steps: never run them), `ORIGIN_LABEL_MISSING`, `OLD_LAYOUT`, `READ_ONLY` and
`WARNING: ORIGIN_API=curl`, a refused title or description (the owner rewords the eolivelli PR; never edit a PR text
yourself), `MERGE=REFUSED`, `STEP_FAIL`. Each such line names its section of `REFERENCE.md`. After a `STEP_FAIL …
MERGE_VERIFY` (the PR is merged, but not as agreed), make no sync until the owner says so.

## 7. Never

- Never push, open, retarget, merge or label anything on GitHub yourself, nor write a PR title, description or comment;
  never touch a `dse-to-cc5*` branch on datastax/cassandra; never create the label `dse-to-hcd2`.
- Never force-push, rebase, check out, create a local branch, or edit a file of the working tree.
- Never act on a PR without the `dse6-split` label. The full list: `REFERENCE.md#never`.
