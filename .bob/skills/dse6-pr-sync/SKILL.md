---
name: dse6-pr-sync
description: Use when the user wants to sync, port, or mirror PRs from eolivelli/cassandra that carry the dse6-split label (the DSE 6 PRs on dse6/* branches, the DSE 5.1 PRs on dse51/* branches, and the integration branch HCD-608-integration) to datastax/cassandra, one PR or the whole series at once (sync all); or when the user wants to list the current PR status and mapping between the two repos; or when eolivelli branches were rewritten or restacked and the datastax/cassandra branches must follow; or when the user wants to add the dse6-ported-to-origin label and link comment after a PR lands in datastax/cassandra, or the dse-to-hcd2 label on the datastax/cassandra PRs; or when the preview branch dse-to-hcd-server-side-preview or the integration branch was rebuilt and must follow on datastax/cassandra; or when the feature branch HCD-608-dse-to-hcd2-feat (the target of the series) must be created on datastax/cassandra, followed on eolivelli/cassandra after a merge there, or get its PR against main; or when a lower PR of the series was merged into the feature branch on datastax/cassandra and the PRs above it must be rebased and retargeted to the feature branch; or when origin PRs still on main must move to the feature branch; or when the owner asks to merge one PR of the series into the feature branch on datastax/cassandra (one PR per consent, squash merge, after the owner's yes); or when the titles and descriptions of the datastax/cassandra PRs must be refreshed from those of eolivelli/cassandra, or shown against them.
metadata:
  argument-hint: "[list | status | sync-all | sync <n> | retarget | merge <n> | descriptions]"
---

# dse6-pr-sync — Keep eolivelli/cassandra PRs in sync with datastax/cassandra

This skill manages the lifecycle of PRs that carry the **`dse6-split`** label in
`eolivelli/cassandra` and need to be ported to `datastax/cassandra` (remote `origin`).

**Repos**
| Short name | GitHub slug | Git remote |
|------------|-------------|------------|
| eolivelli  | `eolivelli/cassandra`  | `eolivelli` |
| origin     | `datastax/cassandra`   | `origin`    |

**Target branch: `HCD-608-dse-to-hcd2-feat`** (the feature branch, on `main`, HCD 2.0). The branch layout since
2026-11-18:

| Branch | What it is | Its PR |
|--------|------------|--------|
| `HCD-608-dse-to-hcd2-feat` | The feature branch: the reviewed patches are merged into it on datastax/cassandra (squash merge), one PR at a time. It grows until it has the same tree as the integration branch; at the very end it is merged into `main`. | Against `main`, on both repositories, opened as a draft and kept open; GitHub refuses a PR without commits, so it exists only once the first patch is merged (**The feature branch**) |
| `HCD-608-integration` | Every patch, reviewed or not, for end-to-end tests: generated, force-pushed at each refresh, never merged | Against `main`, a draft, label `dse6-split` on eolivelli (**The integration branch**) |
| `dse6/…`, `dse51/…`, `dse-to-hcd-server-side-preview` | The PRs of the series and the preview | Against the feature branch, or stacked on a lower branch of the series |
| `dse-to-cc5`, `dse-to-cc5-integration`, `dse-to-cc5-split-fixes`, any `dse-to-cc5*` | The project's own branches (its notes, its skills, the test runs) | None on datastax/cassandra: they stay on eolivelli/cassandra only (**The project's own branches**) |

So `main` is the base of the two `HCD-608-*` PRs only. Never `main-4.0`: `main-4.0` is the HCD 1.2 line (the 4.0
line), thousands of commits away. Both `HCD-608-*` branches are rebased onto `main` now and then, on demand: the
integration branch at each refresh, the feature branch only when the owner explicitly asks.

**Branch rename (2026-11-14).** On both repositories `main-5.0` was renamed `main`, and the former `main` (HCD 1.2)
to `main-4.0`; GitHub retargeted the open PRs. PR comments, plans and notes from before that date say `main-5.0` for
today's `main`, and `main` for today's `main-4.0`. There is no `main-5.0` branch any more (see **The old layout**).

**eolivelli is the source of truth of the PR branches; origin mirrors it.** For every open `dse6-split` PR of
eolivelli/cassandra:
- the origin PR exists (opened by this skill as a draft when the eolivelli PR is a draft), with the label
  **`dse-to-hcd2`**;
- the origin branch holds exactly the eolivelli head (same SHA);
- the origin PR has the same base as the eolivelli PR: `HCD-608-dse-to-hcd2-feat`, or for a stacked PR the lower
  PR's branch (`main` for the integration PR only);
- the origin PR has the eolivelli PR's title and description, translated for datastax/cassandra (**Titles and
  descriptions**);
- the eolivelli PR has the label `dse6-ported-to-origin` and a comment with the link to the origin PR.

The owner rewrites (force-pushes) and restacks the eolivelli branches; the skill brings origin to the same state. The
one exception is the feature branch itself, where the merges happen on datastax/cassandra: there origin leads and
eolivelli follows (**The feature branch**).

**Origin PRs still on `main`.** On 2026-11-18 the owner moved every eolivelli PR of the series whose base was `main` to
the feature branch (#77 P01, #94 the preview, #130 P39; the PRs above them stay stacked on their parent branches). Their
origin PRs (P01's #2736, the preview's #2754, P39's #2807, and any other the status finds) still have base `main`: each
is a `BASE` (the plan changes the base of the same PR through the API, no close and reopen, so its review comments
stay), after the step that creates the feature branch on datastax/cassandra. The consent line counts them as `move <k>
origin PR(s) from main to HCD-608-dse-to-hcd2-feat (a base change, no close)`. A PR of the series whose eolivelli base
is still `main` is an `OWNER`, with the owner's `gh pr edit <n> --base HCD-608-dse-to-hcd2-feat` command; the preview PR
on `main` is a `STOP` instead (its own rules, below), and P00's #75, still open on `main` on eolivelli but merged on
datastax/cassandra, stays `DONE` (or `ORIGIN_LABEL`, `LABEL`) like any merged PR.

**Stacked PRs.** Some PRs have as base another PR's branch, not the feature branch, and the stacks form a tree. Example
(the stack as of 2026-11-20): #137 (`dse6/p03b-dse-local-keyspaces`, base `HCD-608-dse-to-hcd2-feat`) ← #80
(`dse6/p04-nodes-import`) ← #81 (`dse6/p05-startup-checks`) ← #85 (`dse6/p09-sai-pin`) ← #84
(`dse6/p08-commitlog-hints`) ← …, with #90 (`dse6/p18-tls-ports`) beside #89 on #88 (`dse6/p11-handshake`). The script
orders the PRs base before upper (ties: lower PR number first) and syncs them in that order, so a lower branch is always
on origin, at the right SHA, before the PR above it is pushed or retargeted.

**A PR moved down a stack.** When the owner moves a PR lower in its stack on eolivelli (P03, from above #89 to the
bottom, on 2026-11-20: the branches restacked and the eolivelli bases of the moved PR, of the PR it now sits under and
of the PR that was above it changed), those three PRs are a `RESTACK+BASE` and every other PR whose branch moved a
`RESTACK`; no `STOP`. The order above is what makes it safe: the moved PR is pushed and given its new base before its
old base branch, which now holds it, is pushed, so no origin PR ever has its head in its base (GitHub would mark such a
PR merged). Other branches that hold it (the preview, a lower PR number on the feature branch) may be pushed before it:
the moved PR never has them as base. For the same reason, on eolivelli the moved PR's branch is pushed and its base changed before
its old base branch is pushed.

**The two series: `dse6/*` and `dse51/*`.** The DSE 6 PRs have head branches `dse6/…` (P00 to P26, P39 and P40). The DSE
5.1 PRs (P27 to P38, #112 and up, not numbered in P order) have head branches `dse51/…` and the same label `dse6-split`.
The DSE 5.1 PRs form one stack on top of the preflight stack: `dse51/p27-fixtures` has base the `dse6/p25-…` branch (P25
sits on P24, P23 and P22, and P22 on the preview branch below), and each next DSE 5.1 PR has the previous `dse51/…`
branch as base. The skill treats both prefixes alike: the same author check, the same stacking rules (`WAIT`, `SKIP`,
`OWNER`, `UPDATE`, `RESTACK`, `BASE`, and a `RETARGET` when a DSE 5.1 origin PR below is merged into the feature
branch), and the same flow on origin: a `PORT` opens the DSE 5.1 origin PR exactly like a DSE 6 one (the eolivelli
title and description translated, the label `dse-to-hcd2`, a draft for a draft), with base its lower
branch. The `dse51/…` branches are not merged into the preview; they are stacked on it through P22 to P25, so they
follow it like P22 does. When the owner rebuilds the preview, P22 is a `STOP` (its own commits, against the new preview,
still hold the old preview's merge commits); when the owner only adds commits on top of it, P22 is an `OWNER`. Either
way everything above P22, the DSE 5.1 PRs included, is a `SKIP` until the owner restacks P22 to P25 and the `dse51/…`
branches on eolivelli; then all of them are a `RESTACK`. A `RETARGET` after a DSE 6 merge below the preview never
reaches them. A head other than `dse6/…`, `dse51/…`, the preview branch or `HCD-608-integration`, or a base other than
the feature branch, `dse6/…`, `dse51/…` or the preview branch (`main` for the integration PR), is a `STOP`.

**The documentation PR, P39** (`dse6/p39-operator-docs`). It holds the operator documents only, of the upgrade from
DSE 5.1, 6.8 and 6.9 (six files, `RUNBOOK-DSE51.md` among them, although its head is a `dse6/` branch): like P00 and
P01 it has base the feature branch and no PR below it, and no PR has it as base. When the documents change, the owner
rebuilds its one commit on the same base (rebased onto a newer feature branch only when that changes one of its
files) and force-pushes it on eolivelli; the skill mirrors that with a `RESTACK`, and a `RETARGET` never touches it.

**The preview branch `dse-to-hcd-server-side-preview`.** It is `main` plus merges of the tops of the
server-side stacks, rebuilt often by the owner on eolivelli. Its eolivelli PR (a draft with the `dse6-split` label,
base `HCD-608-dse-to-hcd2-feat`, title starting `HCD-608: [PREVIEW]`) is never merged: it only keeps the branch in
sync on origin.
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
  `HCD-608-dse-to-hcd2-feat`; when a PR that the preview merges has the preview as base, on eolivelli or on origin (the
  preview is then not pushed either: GitHub would mark that PR as merged); and when an origin PR has the preview as base
  while its eolivelli PR does not, and its origin branch never held the preview (someone else retargeted it there);
- when the origin preview PR shows merged, every PR with an action is a `STOP`: the server-side stacks may be in
  the feature branch then, and the owner sorts it out by hand.

**A lower PR merged on origin.** When a teammate squash-merges the origin PR of a lower branch into the feature
branch, the PRs above it still hold its original commits. The skill rebases the whole stack above it (`RETARGET`,
§ 5) on both repositories and gives the first PR above it base `HCD-608-dse-to-hcd2-feat` on both. A lower PR merged
into `main` (P00, merged before the feature branch was cut) counts the same way when its merge commit is in the
history of the feature branch; one merged into `main` later is a `STOP` for the PR above it, until the owner rebases
the feature branch onto `main`. GitHub keeps the base `main-5.0` on a PR merged before the rename: such a PR counts as
merged into `main` when its merge commit is in the history of origin `main`; otherwise the PR above it is a `STOP`.

**The feature branch `HCD-608-dse-to-hcd2-feat`.** It has a row of its own at the top of the status table
(`FEATURE …`), with its own actions:

| Action | When | What the plan does |
|--------|------|--------------------|
| `FEAT_CREATE` | It exists on eolivelli only, at a commit of origin `main` | Creates it on datastax/cassandra at that same commit (a normal push: nothing new is published) |
| `FEAT_FF` | Origin is ahead (PRs were merged there) | Fast-forwards eolivelli's branch to origin's (a normal push, no force) |
| `FEAT_PUSH` | Eolivelli is ahead with commits of origin `main` only (moved onto a newer `main` before any merge) | Fast-forwards origin's branch to eolivelli's (a normal push, no force) |
| `FEAT_FORCE_ORIGIN`, `FEAT_FORCE_EOL` | The branches differ after a rebase onto `main`, and the owner said which side leads (`--feat-leader`) | Force-pushes the leading side's commit to the other side, with a lease |
| `FEAT_ORIGIN_PR`, `FEAT_PR` | The branch is ahead of `main` and has no PR on datastax/cassandra, on eolivelli | Opens its draft PR against `main` there (title `HCD-608: DSE 6.8/6.9 and DSE 5.1 to HCD 2.0 in-place upgrade`, a short public body; label `dse-to-hcd2` on datastax/cassandra, `dse6-split` on eolivelli) |
| `MAIN_FF` | With `FEAT_PR`, when eolivelli `main` is behind origin `main`; or when the integration branch is built on origin `main` and eolivelli `main` is behind it | Fast-forwards eolivelli `main` (no force), so that the eolivelli PR lists only the branch's own commits |
| `ORIGIN_LABEL`, `LABEL` | As for the PRs of the series | The label `dse-to-hcd2` on its origin PR; the link comment and `dse6-ported-to-origin` on its eolivelli PR |

The **direction rule**, which the script enforces:
1. The skill creates the origin branch once, at the commit eolivelli has, and only when that commit is in origin
   `main`.
2. From then on the merges happen on datastax/cassandra, so origin leads: eolivelli follows by fast-forward only
   (`FEAT_FF`). Eolivelli may lead only while its branch holds nothing but commits of origin `main` (`FEAT_PUSH`).
   A commit of eolivelli's branch that origin lacks and that is not in origin `main` is a `STOP`: the skill never
   pushes it.
3. A rebase onto `main` (only on the owner's explicit request) is done by the owner on one side; the two branches then
   differ, and the row is a `STOP` naming `--feat-leader`. Only when the owner says which side leads, the status,
   `--json`, `--plan` and `--body-diff` take `--feat-leader eolivelli` (or `origin`), as the last argument. The plan
   then checks that the leader contains the current origin `main` and holds, on top of it, the same commits (by author
   and subject, in order) as the other side holds on top of `main` (a merge made meanwhile on one side makes it a
   `STOP`; so the leader publishes no commit of a new author or subject), and force-pushes the leader to the other side
   with a lease. The PRs
   that need the feature branch (`PORT`, `BASE` or `RETARGET` onto it) wait (`SKIP`) until the next plan. A PR on the
   feature branch that still holds a commit of the old one (the squash of a PR merged before the rebase, found by its
   change, `git patch-id`) is an `OWNER` with the owner's restack steps (the preview aside, which the owner rebuilds).
   `--feat-leader` when the branches have not diverged is a `STOP` of the row; with `--check` it is a usage error. Never
   pass `--feat-leader` on your own: only when the user (the owner) says which side leads, in those words.
4. Anything else (the branch missing on eolivelli, more than one eolivelli PR with that head, its PR on a base other
   than `main`, closed, or by someone else) is a `STOP` of the row.

While the row's branch part is a `STOP`, every PR whose actions need the origin feature branch is a `SKIP` (`it
waits: the feature branch … is STOP`), and the PRs above it too. A `STOP` about its PRs only (the branch part fine)
leaves the branch's own steps in a sync all, so the PRs above go on; the consent then names `the PRs of
HCD-608-dse-to-hcd2-feat against main STOP` as not touched.

**The empty PR.** GitHub refuses a PR without commits, so while the feature branch is level with `main` (no patch
merged yet) its row is `DONE` with `No PR yet: not yet possible, level with main`. Expected; nothing to do. The first
plan after the first merge fast-forwards eolivelli and opens both PRs (`FEAT_FF+FEAT_ORIGIN_PR+…+FEAT_PR+LABEL`).

**The integration branch `HCD-608-integration`.** Every patch, for end-to-end tests, generated and force-pushed on
eolivelli at each refresh by the owner. Its eolivelli PR (a draft against `main`, label `dse6-split`) is mirrored like a
PR of the series: `PORT` (a draft against `main`, the eolivelli title and description translated, label
`dse-to-hcd2`), then `UPDATE` or, after a regeneration, `RESTACK` (force-push with lease), and `BODY` like any PR. It is
never merged and never retargeted, is never a lower PR (a PR with it as base is a `STOP`), and a `RETARGET` never
touches it. `STOP` when its
eolivelli PR is not a draft or not on `main`, when its origin PR has another base or shows merged, and when it changes a
path outside what it may carry: a path whose top-level entry is not in origin `main`'s tree (such as the project's
skills, its local configuration or the lab submodule), or a file of `docs/dse-to-cc5/` other than the six reader
documents; those never reach datastax/cassandra. The check goes by top-level entry: inside an entry of `main` (`src/`,
`test/`, `tools/`, `.gitignore`, …) no path is refused. When it is built on a commit of origin `main` newer than
eolivelli's `main`, its eolivelli PR lists `main`'s newer commits too: it is a `STOP` saying so, and the feature
branch's row has `MAIN_FF` (run by a sync all even when the row stops for its PRs); the sync after that plan ports it.

**The project's own branches (`dse-to-cc5*`).** `dse-to-cc5`, `dse-to-cc5-integration`, `dse-to-cc5-split-fixes` and
every other branch whose name starts with `dse-to-cc5` hold the project's notes and skills and the branches the test
runs use: they stay on eolivelli/cassandra only. A `dse6-split` PR with such a head or base is a `STOP`, and so is a
PR whose title or description, translated, names one (a path such as `docs/dse-to-cc5/` is fine; **Titles and
descriptions**); the script never reads them, and the plan script refuses (`STEP_FAIL … PRIVATE: …`, nothing
written) any push to datastax/cassandra, and any PR head or base there, that names one.

**Titles and descriptions.** The origin PR carries the eolivelli PR's title and description, translated for
datastax/cassandra: a `PORT` writes them, and when they change on eolivelli afterwards (a new stack order, a follow-up
commit, a better wording) the PR's `NEXT` gets the action `BODY`, which rewrites both on the origin PR. The script
translates, the same way for a `PORT` and a `BODY`:
- `#80` and `eolivelli/cassandra#80`, for a PR of the series (fork PR #80), become `#<m>`, its origin PR (open or
  merged; for a fork PR closed after its origin PR was merged, such as P00 to P02 and the first P03, that merged PR);
  `https://github.com/eolivelli/cassandra/pull/80` (also `/files`, `/commits`) becomes the URL of that origin PR;
- an open PR of the series with no origin PR yet becomes the words `a later PR` (`PR #80`, `the PR #80` and `the #80`
  too); in a plan that ports it, its number is filled in at the end of that plan; a text written with `a later PR` gets
  the number at the first sync after that PR is on datastax/cassandra (a `BODY`);
- the phrases `, ported from #79` and ` (ported from #79)` are removed, and `fork PR #80` becomes `#<m>`;
- a URL of a branch, a file at a branch or a comparison (`tree/`, `blob/`, `commits/`, `compare/`) of
  `github.com/eolivelli/cassandra` becomes the same URL on `github.com/datastax/cassandra` when its branches are among
  those the script reads there (`main`, the feature, preview and integration branches, the `dse6/` and `dse51/`
  branches); else, as the target of an inline Markdown link `[text](url)`, the link becomes its text;
- nothing else is changed: no other word, line or sentence. Numbers in code spans and code blocks are translated too.

The text is **refused** (the PR is a `STOP` naming the line, and nothing at all is written for it: no push, no base, no
label, no text; the PRs above it are a `SKIP` as usual) when a line:
- names a fork PR the translation cannot map: a number that is not a PR of the series (an issue of the fork, a list item
  `#1`, a datastax/cassandra number written bare), a closed fork PR whose origin PR is not merged, a PR whose origin PR
  was closed without merge;
- says that a closed fork PR is closed (the word `closed` in the same sentence, up to 60 characters after the reference
  or 30 before it: `#79 is closed`, `Closed: #79`; the word anywhere there counts, so a line such as `I closed nothing;
  #79 is P03` is refused too): on datastax/cassandra its number is a merged PR;
- glues a PR number to a word or to another number (`PR#80`, `#80#81`, also `file.md#12`), which the translation would
  not see (`datastax/cassandra#2738` and a URL's fragment are fine);
- links to a PR with no origin PR yet (write `#80` instead, which becomes `a later PR`), or to a branch of the fork that
  is not on datastax/cassandra outside an inline Markdown link (a plain, angle-bracket or reference-style URL, a link to
  a commit);
- still says `ported from` before a fork PR, or `fork PR`;
- or, after the translation, names a `dse-to-cc5*` branch (the path `docs/dse-to-cc5/` is fine) or holds a word of the
  guard list (`PUBLIC_DENY_RE` in the script: the fork owner's name and a list of tool and vendor names and attribution
  phrases, in any case, also a phrase split by a line break); or when the title could be longer than 256 characters,
  or the description than 65536 (GitHub's limits; measured with a PR not on origin yet written as a nine-digit number).

The same guard applies to everything else the skill writes on datastax/cassandra: the messages of the commits it pushes
for a PR (a `STOP` too) and the squash message of § 9 (`MERGE=REFUSED`); the labels it adds there and the feature
branch's PR text are fixed, and it writes no comment there. The feature branch itself is pushed there only with commits
that are already on datastax/cassandra (**The feature branch**), so its messages are not checked. The plan script
checks the texts again before it writes them (`STEP_FAIL … PRIVATE: …` or `PUBLIC: …`, nothing written).

`BODY` compares the translation with the origin title and description ignoring carriage returns, blanks at the ends of
lines and blank lines at the end (GitHub keeps what its web page sends), so an edit there that changes only those is no
`BODY`; any other edit made on datastax/cassandra is overwritten by the next `BODY` (the consent says how many). It is
planned only for an open origin PR, of a PR that is an action or `DONE` (never a merged or closed origin PR, never the
feature branch's PR against `main`, which is not a row of the table, never a PR outside the series), after every push
and base change of the plan; the plan reads both texts again first and stops (`LEASE`) if one changed since the plan was
made (its author too). A PR above a `STOP`, `OWNER` or `SKIP` PR gets no `BODY` (it stays `DONE`, as the PRs above such
a PR get no action). An open origin PR by someone else (or with its head elsewhere) whose text no longer matches is a
`STOP`: the skill never writes it (when the only difference is the number of a PR the same plan opens, it stays `DONE`,
and the next status stops it). A re-landed PR (§ 5) gets the title of its own eolivelli PR; a merged origin PR of the
old branch with the same title is never touched, nor is any merged origin PR: their texts, and the squash commits made
from them, stay as they were merged. To see the change before the consent:

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --body-diff
```

It reads like a status run (the same REST budget), writes nothing, and prints for each PR with a `BODY` a block
`BODY_DIFF #<n> -> datastax/cassandra#<m> (<what>)`, the title now and new when it changes (`TITLE now:`, `TITLE new:`),
the unified diff of the description (current origin text against the new one, both in the comparison form), and
`BODY_DIFF_END #<n>`; for each `PORT` a block `BODY_PORT #<n> (a new origin PR)` with the title and the description it
writes, up to `BODY_PORT_END #<n>`; then, after the blocks, a line `BODY_REFUSED #<n>: <why>` for each refused PR, and
`BODY_DIFF_SUMMARY: <k> origin PR(s) to rewrite (#…); <j> refused (#…); <p> PR(s) to port, …`.
It covers the whole series, like `--plan`.

*For the owner.* Write the eolivelli descriptions as before, naming the other PRs of the series `#80`: the skill writes
the origin numbers. Every bare `#<n>` must be a PR of the series (an issue of the fork, a numbered item written `#1` or
a datastax/cassandra number written bare is refused: write `datastax/cassandra#<m>` for the latter); do not say that a
closed fork PR is closed. Name neither the fork nor its owner (say "the repository where it is built"), nor the
project's own branches (say "the integration branch"), and no word of the guard list, even in ordinary prose (such as
"fixtures generated with DSE", refused: say "made with DSE"). A refused PR waits until its eolivelli title or
description is reworded, and the next sync copies it.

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
script generates; the user answers one consent question for the whole plan (§ 3, § 6). A merge has a plan and a
consent of its own, one PR at a time, only when the owner asks for it (§ 9).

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
* **Merging is the owner's call.** Run `--merge` (§ 9) only when the user asks to merge a PR, naming it; never as part
  of a sync, never on your own initiative, never for more than one PR per consent.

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

It takes 10 to 60 seconds (it runs `git fetch` of `main`, the `dse6/*` and `dse51/*` branches, the preview branch and
the `HCD-608-*` branches of both repositories, each into its own remote-tracking ref; never a `dse-to-cc5*` branch).
Progress lines go to stderr; the table to stdout. First the row of the feature branch:

```
FEATURE HCD-608-dse-to-hcd2-feat  the target of the series: its PRs are merged into it on datastax/cassandra; …
    branch  eolivelli 26b505b7b1, origin none, origin main 26b505b7b1, level with main
    PR      eolivelli none; origin none
    NEXT    FEAT_CREATE: Not on datastax/cassandra yet: create it there at 26b505b7b1, the commit eolivelli has (…)
```

- **branch** — its commit on each repository, origin `main`'s, and whether it is ahead of `main` (`unknown against
  main` while its branch part is a `STOP`).
- **PR** — its PR against `main` on each repository, or `none`.
- **NEXT** — its actions joined by `+` (**The feature branch**), or `DONE` or `STOP`, then the explanation.

Then, base before upper, for each PR (the integration PR among them):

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
| `BASE` | The origin PR has another base than the eolivelli PR (for example `main`, before the layout of 2026-11-18): change the origin PR's base | § 6 (or § 3) |
| `RETARGET` | A lower PR was merged on origin into the feature branch: rebase the stack above it on both repositories (§ 5) | § 6 (or § 3 on the first PR of the stack) |
| `ORIGIN_LABEL` | The origin PR (open or merged) lacks the label `dse-to-hcd2`: add it | § 6 (or § 3) |
| `LABEL` | The eolivelli PR lacks the label `dse6-ported-to-origin` (and the link comment): add them | § 6 (or § 3) |
| `BODY` | The origin PR's title or description differs from the eolivelli PR's, translated (**Titles and descriptions**): rewrite both, at the end of the plan | § 6 (or § 3), with `--body-diff` |
| `DONE` | In sync and labelled on both repositories | nothing |
| `WAIT` | Only from `--check`: a lower PR must be synced first, or the PR moves with the `RETARGET` of a lower PR | the check of the PR the text names, or § 6 |
| `SKIP` | A lower PR is `STOP`, `OWNER` or `SKIP`: nothing is done until that one is fixed | nothing; report it |
| `OWNER` | The owner must do something by hand first (restack the eolivelli branch onto its base, finish a retarget on eolivelli, or move a PR from `main` to the feature branch there) | tell the user the `NEXT` line and the `owner` line |
| `STOP` | Something is wrong (authors, bases, a head branch that is not `dse6/…`, `dse51/…`, the preview or the integration branch, a `dse-to-cc5*` branch, an origin PR closed or by someone else, the origin label missing, the old layout with `main-5.0`, a title, description or commit message refused by the guard, …) | tell the user the `NEXT` line; do nothing on that PR |

Matching logic (in order), on origin PRs in any state (open, merged, closed):
1. Head branch on origin == head branch on eolivelli (head `datastax:<branch>`).
2. PR title on origin == PR title on eolivelli (PRs of the gh user only).

If neither matches, the PR is considered unported. A **merged** origin PR counts as ported.

The last lines give the counts (total, ported, author problems), the PR numbers per `NEXT` and the line
`FEATURE HCD-608-dse-to-hcd2-feat: <NEXT>`. Report them. If a
line `ORIGIN_LABEL_MISSING: …` is printed, the label `dse-to-hcd2` does not exist on datastax/cassandra: tell the
user (the line has the owner's `gh label create` command); this skill never creates it, and every `PORT` and
`ORIGIN_LABEL` is a `STOP` until the owner does. If a line `OLD_LAYOUT: …` is printed, a branch `main-5.0` exists
again: tell the user the line (see **The old layout**).

**Reading datastax/cassandra.** gh may be blocked on datastax/cassandra by the organization's SAML single sign-on.
Then the script says `NOTE: gh cannot read datastax/cassandra` and reads it with unauthenticated GitHub REST, then
ends with two `WARNING: ORIGIN_API=curl` lines, the second one with the SSO URL to open. The table header says
`origin read via: curl`, and the `NEXT` text of every PR whose actions write to datastax/cassandra (`PORT`,
`UPDATE`, `RESTACK`, `BASE`, `RETARGET`, `ORIGIN_LABEL`, `BODY`; for the feature branch also `FEAT_CREATE`, `FEAT_PUSH`,
`FEAT_FORCE_ORIGIN`, `FEAT_ORIGIN_PR`) ends with `BLOCKED now`. In that case:
- § 1 and § 2 work normally, and § 3 works for a PR whose `NEXT` is only `LABEL`;
- every other action cannot be done: gh cannot push PRs, edit them or add labels on datastax/cassandra. `--plan`
  prints `PLAN=BLOCKED`, `--check` answers `NEXT=STOP`. Tell the user to authorize the gh token for the datastax
  organization (the SSO URL of the `WARNING` line) and stop.

The unauthenticated REST budget is 60 requests per hour, per IP address, shared with every other session on the machine.
Besides the counts below, a force-push over an origin branch (`RESTACK`, a `RETARGET` member) whose origin head holds a
commit made by GitHub that eolivelli lacks (a squash) reads, once per branch, the PRs merged into it (1 request); and a
fork PR that a description names and that is not an open PR of the series (a closed one, such as P00 to P02 and the
first P03) costs 1 request per run, for its origin PR (4 today). A status (or `--plan`, or `--body-diff`) run takes 3
requests (one for the feature branch's PR), plus 1 per PR, plus 1 or 2 for the title search when a PR is not found by
branch, plus 1 per PR found by title, plus those closed fork PRs: about 15 for 11 PRs, about 30 for 26, about 50 for
the 40 or so PRs of the series today. A `--check` takes about 4, plus 1 per PR below the checked one, plus 1 per PR
above it when it is the first PR of a `RETARGET` stack, plus 1 for each open PR of the series that the descriptions
of those PRs name and that the check does not read otherwise (2 or 3 when it is found only by its title); while a
preview PR is open, a `--check` reads every PR, like a status run. With the whole series, a status, a plan and the
status after it take more than the budget of one hour: run them an hour apart, or, better, have the gh token authorized
(below). When the budget is used up, the script says `ERROR: … used up until <time>`.

If the script ends with `ERROR: …` (exit code 3), nothing it would say about that repository is known: report the
line and stop. Never treat that as "not found".

Machine-readable output, for the same data: `bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --json` (an array:
the feature branch's row first, with `kind` `feature`, then the PRs, with `kind` `pr` or `integration`).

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
`LOWER=` (stacked PR only), `ORIGIN_BASE=`, `FEATURE=` (the feature branch's `NEXT` and text), `NEXT=<actions>: …`,
then the plan: a line `PLAN=READY (<k> step(s) …):`, the numbered steps, a `CONSENT=` line and a `RUN=` line. When the
PR goes onto the feature branch on origin (`PORT`, `BASE` or `RETARGET` onto it), the plan also holds the steps that
create or fast-forward the feature branch itself; its PRs against `main`, and a feature branch row with actions but no
PR that needs them (for example a `FEAT_FF` alone after a merge), are done only by a sync all (§ 6).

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
and the numbered steps of the plan. `ORIGIN_BASE` is the base the origin PR has or gets: `HCD-608-dse-to-hcd2-feat`, or
for a stacked PR the lower branch (`main` for the integration PR). A `PORT` or `BODY` step writes the title and the
description translated (**Titles and descriptions**); when the plan has a `PORT` or a `BODY`, also run `--body-diff`
(§ 6, 6b) and show the blocks of the PRs of this plan before asking (`--body-diff` covers the whole series: the
blocks of other PRs are not part of this plan).

### 3c. Ask for consent — MANDATORY

Ask the user the text of the `CONSENT=` line, word for word. **Run nothing** until the user answers yes. If the user
says no, stop.

### 3d. Run the plan (only after consent)

Run the `RUN=` line exactly as printed (one command), for example:

```bash
bash ~/.cache/dse6-pr-sync/plan-20261029-101500.sh
```

Then read its output as described in § 4, and run § 1 again.

---

## § 4 — The plan script and its output

The plan script (`~/.cache/dse6-pr-sync/plan-<id>.sh`, written by `--plan` or `--check`) does every write of the
plan, in the order of its numbered steps, and stops at the first failure. Its output:

- `PLAN <id>` first; then for each step `STEP <k>. <what>`, the command output, and `STEP_OK <k>. <what>`;
- step `0. preflight` first re-reads every SHA, base and state the plan relies on (a lease): if a branch moved or a
  PR changed since the plan was made, it prints `STEP_FAIL 0. preflight: LEASE: …` and nothing is written;
- a `PORT` step prints `ORIGIN_PR_CREATED #<n> https://github.com/datastax/cassandra/pull/<m>` (and, when its
  description names another PR this plan opens, a step `#<n> PORT (end)` at the end writes that number in); a
  `FEAT_ORIGIN_PR` step `ORIGIN_PR_CREATED HCD-608-dse-to-hcd2-feat <url>`, a `FEAT_PR` step `EOLIVELLI_PR_CREATED
  HCD-608-dse-to-hcd2-feat #<n>`;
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
   - `OWNER` with `only its base is left` and the owner's `gh pr edit … --base HCD-608-dse-to-hcd2-feat` command,
     when the plan stopped between the eolivelli push and the eolivelli base change of a `RETARGET`: tell the user
     the command; after the owner ran it, a new plan finishes the sync.

The reasons you may see:

| `STEP_FAIL` reason | Meaning |
|--------------------|---------|
| `LEASE: <remote> <branch> is at …, the plan read …` | The branch moved since the plan was made (someone pushed). Nothing after it was done. |
| `LEASE: <repo>#<m> is now …, the plan read …` | The PR changed state or base since the plan was made. |
| `LEASE: datastax/cassandra already has a PR with head …` | Someone opened the origin PR meanwhile. |
| `REBASE_CONFLICT: …` | A `RETARGET` rebase stopped on a conflict; it was aborted. The rebases run right after step 0, so nothing at all was written. The owner resolves it by hand. |
| `REBASE_BAD: …` | The rebased commits differ from the original ones (authors, committer or subjects); nothing at all was written. |
| `PRIVATE: …` | A push to datastax/cassandra, or a PR head or base, title or description there, named a `dse-to-cc5*` branch; refused before it ran. Never expected: tell the user. |
| `PUBLIC: …` | A title or description to write on datastax/cassandra holds a word of the guard (**Titles and descriptions**); refused before it was written. Never expected: tell the user. |
| `LEASE: the title or the description of eolivelli/cassandra#… changed since the plan was made` | The owner edited the eolivelli PR after the plan (a `PORT` or `BODY` writes the text the consent covered); nothing of that step was written. |
| `LEASE: the state, author, head repository, title or description of datastax/cassandra#… changed since the plan was made` | Someone edited the origin PR (or closed or merged it) after the plan; its text was not overwritten. |
| `the command above failed (exit …)` | A git or gh command failed; its error is printed just above (for example a push `rejected` or `stale info`, which is a lease failure too). |
| `interrupted` | The plan was stopped (Ctrl-C or killed). |
| `LEASE: the state, reviews, review threads or checks of datastax/cassandra#… changed since the consent …` | A merge plan (§ 9): a review, a thread, a check or the PR changed after the consent; nothing was merged. Make a new merge check and ask again, only if the user asks. |
| `NOT_MERGEABLE: …` | A merge plan: right before the merge GitHub said the PR cannot be merged (conflicts, a rule of the branch); nothing was merged. |
| `MERGE_REFUSED: GitHub did not merge …` | A merge plan: GitHub refused the merge (for example `Head branch was modified`: someone pushed after the consent, and the merge is pinned to the head SHA of the consent); nothing was merged. |
| `MERGE_UNKNOWN: …` | A merge plan: GitHub's answer to the merge is not what was expected. Tell the user: the owner looks at the PR by hand. |
| `MERGE_VERIFY: …` | A merge plan: the PR **is merged** on datastax/cassandra, but the squash on the feature branch is not what was agreed (another parent, another tree, another subject, an attribution line); nothing after it was done (eolivelli's feature branch not fast-forwarded). Tell the user the line word for word: the owner sorts it out by hand. |

Two lines come instead of `STEP 0`'s checks, with exit code 1, when the plan does not start at all (nothing is
written; there is no `STEP_FAIL` line then):
- `PLAN_EXPIRED <id>: …`: the plan is older than 2 hours. Make a new one (§ 6, or § 3) and ask the consent again.
- `PLAN_ALREADY_RUN <id>: …`: this plan was already run once. Run § 1 and report; make a new plan only if the user
  asks.

---

## § 5 — Retarget after a lower PR was merged

The teammates review a PR on datastax/cassandra, iterate on it, then merge it into the feature branch
`HCD-608-dse-to-hcd2-feat` (squash merge, as for P00 into `main` before). Then the PR above it (for example
`dse6/p02-flag` above `dse6/p01-fixtures`, the first PR of the stack) and every PR above that one still hold the lower
branch's original commits. The `NEXT` of those PRs is `RETARGET` (with `PORT` too for a PR of the stack not on origin
yet), and the feature branch's row is `FEAT_FF` (origin has the merge, eolivelli not yet). The plan does, for the
whole stack at once:

1. In a temporary worktree, rebase the first PR's own commits onto origin's feature branch (`git rebase --onto
   <origin feature branch> <head of the merged origin PR>`), then each PR above onto its rebased lower PR, replaying
   only its own commits (`git rebase --onto <rebased lower> <old lower head>`). Each rebase must print `REBASE_OK`:
   the same authors and subjects as before, and author and committer `enrico.olivelli@ibm.com` (the rebase runs with
   that identity, whatever the git configuration says). These rebases run right after step 0, before any write of
   the plan: a conflict stops the plan with nothing written at all.
2. Fast-forward eolivelli's feature branch to origin's (`FEAT_FF`, a normal push, no force), so that the eolivelli PR
   shows only its own commits once its base is the feature branch.
3. Push the rebased branches to eolivelli in one atomic push, each with `--force-with-lease` to the SHA the plan read.
4. Give the first eolivelli PR base `HCD-608-dse-to-hcd2-feat`.
5. Push the rebased branches that have an open origin PR to origin in one atomic push, same leases.
6. Give the first origin PR base `HCD-608-dse-to-hcd2-feat` (skipped when GitHub already retargeted it, which it
   does when the merged branch is deleted).
7. Then, as usual, open the origin PRs of the stack that were not ported yet, and add the labels; the merged PR's
   own row is `ORIGIN_LABEL` or `LABEL` when a label is missing, else `DONE` (`origin PR #… is merged`). With the
   first merge the feature branch gets ahead of `main`, so a sync all also opens its PRs against `main` (`FEAT_PR`,
   `FEAT_ORIGIN_PR`).

So eolivelli and origin stay equal: the owner has nothing to do on eolivelli. The owner should not rebase the stack
on eolivelli by hand before this runs (nor retarget it to the feature branch there: a PR that still holds the commits
of a merged origin PR is an `OWNER`, so that they are not pushed again), and should close the eolivelli PR of the
merged lower branch (or delete its branch) only after the stack above it shows no `RETARGET`. The safety checks stay:
the merged origin PR's head must be in the history of the PR above it (else `OWNER`), the commits between them must be
the PR's own commits (else `STOP`), and the feature branch's row must not be a `STOP` (else the stack is a `SKIP`).

The merge itself is done by a teammate on datastax/cassandra, or by this skill when the owner asks (§ 9); either
way the PRs above the merged one are a `RETARGET` in the next status, and a sync plan rebases them (this section).

**Only a PR whose base is the feature branch may be merged on datastax/cassandra.** § 9 refuses any other. A PR higher
in a stack is merged after its parent, once GitHub (or this section's plan) has given it base
`HCD-608-dse-to-hcd2-feat`. A PR merged while its base was its parent's branch lands its squash on that branch, not in
the feature branch. Then: its fork PR is a `STOP` ("merged into `<branch>`, not `HCD-608-dse-to-hcd2-feat`: its squash
is in no feature branch"); the PRs above it are a `STOP` too ("is merged into `<branch>`, not
`HCD-608-dse-to-hcd2-feat`"); and the script refuses any force-push over that origin branch (`RESTACK`, or the rebased
head of a `RETARGET`) while its head holds the merge: a `STOP` that names the merged origin PR, which it finds on origin
by its base, whether its fork PR is open or closed. Tell the user: the owner re-lands the merged PR on eolivelli under a
new branch (`<prefix>/pNNb-…`, the same commits; its fork PR may keep the old title: a merged or closed origin PR of
another branch is never taken for it), opens its fork PR on the parent branch, retargets the PRs above it there, closes
the old fork PR (its branch kept), and decides whether the merge may be dropped from the origin branch (by hand: this
skill never does it). Once the origin branch no longer holds the merge, the next status shows the old fork PR absent,
the parent as usual, the new PR `PORT+LABEL` and the PRs above it `BASE`.

A PR of the stack that is `STOP` (for example its origin PR is by someone else) is not rebased: the `CONSENT=` line
names it as `(above the rebased #<n>: the owner restacks it after this plan)`. Tell the user.

The `--check` of a PR above the first one says `WAIT` (it moves with the first PR); the `--check` of the first PR
plans the whole stack, with the fast-forward of the feature branch (§ 3).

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

The plan holds, base before upper, every action of every PR whose `NEXT` is made of actions, and the actions of the
feature branch's row: the steps that move the branch itself first (right after the rebases of a `RETARGET`), its PRs
against `main` last. A PR that is `STOP`, `OWNER` or `SKIP` is not in it, and neither are the PRs above it; the other
PRs are. A feature branch row that is `STOP` is not in it either, and the PRs that need the branch wait (`SKIP`).

Only when the owner said which side of a rebased feature branch leads (**The feature branch**, rule 3), the plan is
made with that side as the last argument, for example:

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --plan --feat-leader origin
```

### 6b. Show the user

Report the numbered steps and, from the table, every PR whose `NEXT` is `SKIP`, `OWNER` or `STOP` with its `NEXT`
line (and `owner` line). When a step is a `BODY` or a `PORT` (a title and description written on
datastax/cassandra), run

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --body-diff
```

and show the user its `BODY_DIFF` and `BODY_PORT` blocks (from `BODY_DIFF #…` to `BODY_DIFF_END #…`, from
`BODY_PORT #…` to `BODY_PORT_END #…`), its `BODY_REFUSED` lines and its `BODY_DIFF_SUMMARY` line, word for word,
before asking: the owner sees what each description becomes, and what each `PORT` writes. Expect the same PRs with a
`BODY` and a `PORT` as in the plan; if they differ (an eolivelli PR was edited meanwhile), make the plan again (6a).
With the unauthenticated REST mode the plan is `PLAN=BLOCKED` anyway: do not run `--body-diff` then.

### 6c. Ask for consent — MANDATORY

Ask the user the text of the `CONSENT=` line, word for word. It has this form:

> "Run sync plan <id> on <k> PR(s) (#…) and the feature branch HCD-608-dse-to-hcd2-feat: create the branch
> HCD-608-dse-to-hcd2-feat on datastax/cassandra at <sha> (a commit of main, no force); fast-forward eolivelli
> HCD-608-dse-to-hcd2-feat to origin's <sha> (no force); open the PR of HCD-608-dse-to-hcd2-feat against main on
> datastax/cassandra (draft, label dse-to-hcd2); fast-forward eolivelli main to origin main (no force); open the PR of
> HCD-608-dse-to-hcd2-feat against main on eolivelli/cassandra (draft, label dse6-split); label the PR of
> HCD-608-dse-to-hcd2-feat on eolivelli/cassandra dse6-ported-to-origin; port <k> (new PR(s) on datastax/cassandra
> with label dse-to-hcd2, drafts as drafts: #…); update <k> (fast-forward); restack <k>; change the base of <k>; move
> <k> origin PR(s) from main to HCD-608-dse-to-hcd2-feat (a base change, no close); retarget <k> stack(s) onto
> HCD-608-dse-to-hcd2-feat (<k> PR(s), on both repositories); add label dse-to-hcd2 to <k> existing origin PR(s);
> create the label dse6-ported-to-origin on eolivelli/cassandra; label <k> eolivelli PR(s) dse6-ported-to-origin;
> then rewrite the description and the title of <k> existing origin PR(s) from their eolivelli PR(s), translated for
> datastax/cassandra: #<m>, #<m> (with the number(s) of the origin PR(s) of #<n>), …; then write the numbers of the
> origin PRs this plan opens into the description(s) of <k> of them (those of #…); <k> force-push(es) with lease:
> origin dse6/…, origin dse51/…, origin dse-to-hcd-server-side-preview, origin HCD-608-integration, eolivelli
> dse6/…, eolivelli dse51/…; not touched: #… STOP. Proceed? (yes / no)"

(only the parts that apply). **Run nothing** until the user answers yes. If the user says no, stop.

### 6d. Run the plan (only after consent)

Run the `RUN=` line exactly as printed (one command):

```bash
bash ~/.cache/dse6-pr-sync/plan-<id>.sh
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
| The feature branch's row is `STOP` | Tell the user its `NEXT` line. Never push, create or rebase the feature branch by hand; pass `--feat-leader` only on the owner's word. |
| `DONE` with `not yet possible, level with main` on the feature branch's row | Expected until the first patch is merged into it; nothing to do. |
| A `STOP` about a `dse-to-cc5*` branch, or `STEP_FAIL … PRIVATE: …` | Tell the user. Those branches never go to datastax/cassandra. |
| A `STOP` whose text names a line of the title or description (`its title or body holds "…"`, `line <k> of its description: …`), a `BODY_REFUSED` line, or `STEP_FAIL … PUBLIC: …` | Tell the user the line word for word: the owner rewords that eolivelli PR. Never edit a PR text yourself, on either repository. |
| `NEXT OWNER` | Tell the user the `NEXT` line and the `owner` line. Never run the owner's commands. |
| The plan script prints `STEP_FAIL …` | § 4: do not rerun it or any of its commands; report the line and the steps done; run § 1. |
| `PLAN_EXPIRED …` | Make a new plan (§ 6a) and ask the consent again. |
| `PLAN_ALREADY_RUN …` | The plan ran already. Run § 1 and report. Do not make a new plan unless the user asks. |
| `MERGE=REFUSED: …` (`--merge`, exit code 1) | Tell the user the line word for word; nothing was planned. Never work around it. |
| A merge plan prints `STEP_FAIL … MERGE_VERIFY: …` | The PR is merged, but not as agreed: tell the user the line; the owner sorts it out. Do not sync until the owner says so. |
| `pr-sync-status.sh` exits non-zero otherwise | Report the exit code and last lines of stderr. |

---

## § 8 — What this skill never does

- Never pushes a `dse-to-cc5*` branch (`dse-to-cc5`, `dse-to-cc5-integration`, `dse-to-cc5-split-fixes` or any other)
  to datastax/cassandra, and never opens or retargets a PR there with such a head or base: those branches hold the
  project's notes and skills and stay on eolivelli/cassandra only. The script refuses a PR with such a head or base
  (`STOP`), and the plan script refuses any such push or PR (`PRIVATE`).
- Never pushes, through the integration branch, a path outside the top-level entries of `main` and the six reader
  documents (such as the project's skills, its local configuration, the lab submodule), and never pushes a commit,
  writes a title, a description or a squash message, that names a `dse-to-cc5*` branch or holds a word of the guard
  (**Titles and descriptions**): no text on datastax/cassandra names the fork or its owner.
- Never writes the title or description of a merged or closed origin PR, of the feature branch's PR against `main`, of
  a PR by someone else, or of a PR outside the series; never edits a PR text on eolivelli/cassandra (there it only
  opens the feature branch's PR, with a fixed text, and adds the link comment and the labels); never comments on
  datastax/cassandra.
- Never force-pushes (`--force`, `--force-with-lease`, `+refspec`), except in these cases, always with
  `--force-with-lease=refs/heads/<branch>:<the SHA the plan read>` and only after the user's yes to the plan:
  - (a) `RESTACK`: the eolivelli head to the origin `dse6/*` or `dse51/*` branch, the preview branch
    `dse-to-hcd-server-side-preview`, or the integration branch `HCD-608-integration`, of an open origin PR authored
    by the gh user, after the author check of the eolivelli commits passed;
  - (b) `RETARGET`: the rebased stack to the `dse6/*` and `dse51/*` branches on origin and on eolivelli;
  - (c) `FEAT_FORCE_ORIGIN` or `FEAT_FORCE_EOL`: the feature branch `HCD-608-dse-to-hcd2-feat`, rebased onto `main`
    by the owner on one side, to the other side, only with `--feat-leader` given on the owner's word and after the
    checks of **The feature branch**.
- Never force-pushes `main`, `main-4.0`, any branch other than those, or the branch of a PR without the `dse6-split`
  label (the feature branch, under (c), aside). Never pushes the feature branch from eolivelli to datastax/cassandra,
  but to create it at a commit of `main` or to fast-forward it to a commit of `main` (`FEAT_CREATE`, `FEAT_PUSH`), or,
  with `--feat-leader eolivelli` on the owner's word, to force it after the owner's rebase (`FEAT_FORCE_ORIGIN`, (c)):
  once it holds merges, datastax/cassandra leads and eolivelli only follows. The only push to `main` is the fast-forward
  of eolivelli `main` to origin `main` (`MAIN_FF`, a normal push, refused by git if it is not a fast-forward); never to
  datastax/cassandra's `main`. Never pushes to `main-4.0` or to a branch `main-5.0`, and never deletes a branch
  (after a merge of § 9, GitHub deletes the merged head branch itself when the repository is set up so).
- Never merges a PR, but one way: `--merge <n>` (§ 9), on the owner's request, one PR per consent, with a squash
  merge into `HCD-608-dse-to-hcd2-feat` on datastax/cassandra of an origin PR whose base is exactly that branch, pinned
  to the head SHA the owner agreed to. Never a merge commit or a rebase merge, never into `main` (the feature branch's
  PR against `main` is merged by hand at the very end), never a PR stacked on another PR's branch, never the preview or
  the integration PR, never a PR on eolivelli/cassandra, never more than one PR per plan. Otherwise the PRs of the
  series are merged by the teammates on datastax/cassandra.
- Never opens a PR without commits: the feature branch's PRs wait until it is ahead of `main`.
- Never writes to GitHub outside a plan script the user said yes to.
- Never edits, creates or closes an origin PR authored by someone else, and never pushes to an origin branch whose
  PR is merged or closed.
- Never modifies commits (no rebase, no amend) outside the `RETARGET` steps, which rebase in a temporary worktree,
  on a detached HEAD.
- Never checks out a branch, creates a local branch or changes a file in the user's working tree.
- Never targets `main-4.0` (the HCD 1.2 line) or `main-5.0` (the old name of `main`) on either repository: the base
  is the feature branch, or the lower `dse6/…` or `dse51/…` branch (or the preview branch) for a stacked PR; `main`
  only for the feature and integration branches' PRs.
- Never rebases the preview or the integration branch, and never merges their PRs; never retargets the integration
  PR.
- Never acts on PRs that do **not** carry the `dse6-split` label.
- Never creates the label `dse-to-hcd2` on datastax/cassandra (the owner does).
- Never turns a draft into a ready PR (a draft eolivelli PR gives a draft origin PR), but the origin PR of a merge
  plan the owner said yes to, right before its merge (§ 9).
- Never runs `test/`: the mock tests of `pr-sync-status.sh` are for its maintainers only (`test/README.md`).

---

## § 9 — Merge one PR into the feature branch (`--merge <n>`, after the owner's consent)

Only when the user (the owner) asks to merge a PR, naming it. One PR per consent: the origin peer of the eolivelli PR
`#<n>` is squash-merged into `HCD-608-dse-to-hcd2-feat` on datastax/cassandra, then eolivelli's feature branch is
fast-forwarded to the squash. Never part of a sync plan (§ 3, § 6), and a sync plan never merges.

**The rule: only a PR whose base is the feature branch may be merged** (§ 5). A PR stacked on another PR's branch is
merged after its parent, once a sync has moved it onto the feature branch (`RETARGET`).

**Owner's how-to.** "Merge #80" → Bob runs the check below, shows its lines, asks the `CONSENT=` line word for word,
and runs the plan only after `yes`. To give the squash commit your own message, write it to a file (first line the
subject, then a blank line and the body) and say so: Bob adds `--merge-message <file>`. Afterwards say "sync all"
(§ 6) to rebase the PRs that were stacked on the merged one.

### 9a. Check

```bash
# Replace <n> with the eolivelli PR number; add --merge-message <file> only when the owner gave a message file
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --merge <n>
```

Like a status run, it reads both repositories and writes nothing on GitHub. Every precondition below is checked; the
first that fails gives `MERGE=REFUSED: <the reason>` (exit code 1) and no plan:

1. gh can read datastax/cassandra (not the read-only REST mode of SAML: GitHub itself refuses the merge if the gh user
   cannot write there), and the old layout is not there.
2. `#<n>` is an open `dse6-split` PR of the series (head `dse6/…` or `dse51/…`): not the integration PR, not the
   preview PR, not the feature branch's PR against `main` (never merged by this skill).
3. Its origin PR is open, by the gh user, with its head on datastax/cassandra, and its base is exactly
   `HCD-608-dse-to-hcd2-feat`. Base a branch of the series: `merge its parent first`. Base `main`: refused, the skill
   never merges into `main`.
4. The PR's row is `DONE` (the origin branch holds the eolivelli head, same base, both labels, the same title and
   description translated): else sync it first.
   The feature branch is at the same commit on both repositories, and the PR's head contains it (so the squash has
   exactly the tree of the PR head).
5. GitHub says it can be merged: no conflicts (`mergeable`, state `clean`, `unstable`, `has_hooks` or, for a draft, `draft`);
   still computing: run the check again in a minute.
6. At least one approving review by someone else than the gh user (of each reviewer, the last review that approves,
   requests changes or is dismissed counts). None at all: refused.
7. The squash message passes the guard of **Titles and descriptions**: `MERGE=REFUSED: the squash message holds "…"`
   (or `names one of the project's own branches`) `(in the line "…")` otherwise.

The output, when nothing is refused:

```
MERGE_PR=#80 https://github.com/eolivelli/cassandra/pull/80
ORIGIN_PR=#2739 https://github.com/datastax/cassandra/pull/2739
TITLE=…
DRAFT=yes (on origin: the plan marks it ready for review first)
BASE=HCD-608-dse-to-hcd2-feat
HEAD_BRANCH=dse6/p04-nodes-import
HEAD_SHA=<sha>
FEATURE_HEAD=<sha> (the same on both repositories, contained in the head)
APPROVALS=at the head: <users>; at an older commit only: <user at sha>|none; changes requested: <users>|none
REVIEW_THREADS=<k> unresolved of <t>
CHECKS=<green|failing|pending|none> (<k>): failing …; pending …
MERGEABLE=yes (<state>)
CHILDREN=origin PR(s) with base dse6/p04-nodes-import: #…|none; eolivelli PR(s) stacked on it: #…|none
SQUASH_SUBJECT=<subject>
SQUASH_BODY_BEGIN
<body>
SQUASH_BODY_END
MERGE=READY (<k> step(s), in this order; step 0 re-checks every SHA, base, review, review thread and check read here):
  1. …
CONSENT=Merge plan <id>: …
RUN=bash ~/.cache/dse6-pr-sync/plan-<id>.sh
```

The squash message: by default the subject is the origin PR title with ` (#<origin PR number>)`, as GitHub writes
it, and the body the summary of the PR description (its first section when it starts with a heading, else its first
paragraph), not the list of commit messages. With `--merge-message <file>`: the file's first line, and the rest. Lines
such as `Co-authored-by:`, `Signed-off-by:` or `Generated with …` are always left out; the rest must pass the guard
(precondition 7). The squash's author is the gh user (GitHub sets it); the skill never changes it.

### 9b. Show the user, and ask

Report the lines from `TITLE=` to `SQUASH_BODY_END` (the body word for word) and the numbered steps, then ask the
`CONSENT=` line word for word. Only `yes` is consent. Its variants:

- everything in order:
  > Merge plan <id>: squash-merge origin PR #<m> (eolivelli #<n>, "<title>") into HCD-608-dse-to-hcd2-feat on
  > datastax/cassandra, pinned to the head <sha> of <branch>; approved at the head commit by <users>; no changes
  > requested, no unresolved review thread; checks green (<k>); no conflicts; [mark it ready for review first (it is
  > a draft); ]squash commit subject "<subject>", with the body printed above (merge method squash, by the gh user
  > <login>); then verify the squash and fast-forward eolivelli HCD-608-dse-to-hcd2-feat to it (no force); <the PRs
  > stacked on <branch> (#…) are not rebased by this plan: the next sync rebases them onto the new
  > HCD-608-dse-to-hcd2-feat (RETARGET) | no PR is stacked on <branch>>; no other PR is merged, no force-push.
  > Proceed? (yes / no)
- with a reason for caution, the line starts `Merge plan <id> DESPITE <reasons>:` (`the approval is only at an older
  commit`, `changes requested`, `<k> unresolved review thread(s)`, `failing checks`, `pending checks`) and says it in
  place: `NOT approved at the head commit: approved only at an older commit (<user> at <sha>)`, `changes requested by
  <users>, not dismissed`, `<k> unresolved review thread(s)`, `checks FAILING (<names>)`, `checks PENDING (<names>)`;
- no check at all on the head: `no checks reported on the head` (not a reason for caution by itself).

Never answer for the owner, and never make the plan again to get another wording.

### 9c. Run the plan (only after yes)

Run the `RUN=` line exactly as printed. Its steps (§ 4 for the output format and the failures):

0. preflight: the plan's age and single run, both feature branches, both head branches, both PRs (open, base the
   feature branch), and the facts of the consent again (state, title, head, reviews, review threads, checks, and the
   origin PRs with base the merged branch): any change is a `LEASE` and nothing is done;
1. for a draft origin PR: mark it ready for review (it stays so if a later step fails);
2. the merge: GitHub must say again that the PR can be merged at the same head and base, then
   `PUT repos/datastax/cassandra/pulls/<m>/merge` with `merge_method=squash`, `sha=<the head of the consent>` and the
   agreed subject and body: a push after the consent makes GitHub refuse it (`MERGE_REFUSED`, nothing merged). Prints
   `MERGED datastax/cassandra#<m> squash <sha>`;
3. the verification: origin's feature branch is the squash, its only parent the previous feature head, its tree the
   PR head's tree, its subject the agreed one, no attribution line (`SQUASH_OK …`). On a mismatch: `MERGE_VERIFY`, and
   nothing after it is done;
4. fast-forward eolivelli's feature branch to the squash (a normal push, never forced; `FEAT_FF_OK …`);
5. the report: whether GitHub deleted the merged head branch (`HEAD_BRANCH_DELETED` or `HEAD_BRANCH_KEPT`), and the
   base of every origin PR that had it as base (`CHILD #<m> base HCD-608-dse-to-hcd2-feat: retargeted by GitHub`, or
   `CHILD #<m> OPEN <branch>: not retargeted (yet)`; the skill never changes them here).

Then `MERGE_DONE …`, and when PRs were stacked on the merged one `RESTACK_NEEDED: …`, and `PLAN_DONE <id>`.

### 9d. Tell the owner, then § 1

Report the `MERGED`, `SQUASH_OK`, `CHILD` and `RESTACK_NEEDED` lines, then run § 1. Expected: the merged PR `DONE`
(`origin PR #… is merged`); every PR stacked on it, and the PRs above them, `RETARGET` (§ 5: not a `STOP`); the
feature branch's row `DONE`, or with its PRs against `main` to open after the first merge (`FEAT_ORIGIN_PR`,
`FEAT_PR`, `LABEL`). The skill does not rebase the series in the merge plan: tell the owner that the fork's PRs above
the merged one must be restacked onto the new feature branch head before anything else, which the next sync plan does
with `RETARGET` on both repositories (§ 6, after the owner's yes). The eolivelli PR of the merged branch stays open
until the stack above it shows no `RETARGET` (§ 5); the owner closes it.
