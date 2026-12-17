<!-- Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the
License. You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific
language governing permissions and limitations under the License. -->

# dse6-pr-sync: reference

This file holds everything SKILL.md leaves out: the rules the script applies, the meaning of every line it prints, and
the history behind them. Bob does not read it whole. A line of output that needs explaining names its section
(`see REFERENCE.md#<id>`); read only that section:

```bash
sed -n '/<a id="<id>"><\/a>/,/<a id=/p' .bob/skills/dse6-pr-sync/REFERENCE.md
```

Sections (by id): `main-layout`, `layout`, `stacks`, `feature-branch`, `stop-feature`, `stop-preview`, `stop-integration`,
`stop-private`, `stop-old-layout`, `stop-text`, `output`, `next`, `owner`, `skip`, `wait`, `stop`, `stop-authors`,
`stop-foreign`, `stop-foreign-squash`, `stop-catching-up`, `stop-label`, `stop-stack`, `stop-branch-names`, `saml`,
`errors`, `check`, `sync`, `consent`, `plan-run`, `plan-changed`, `plan-expired`, `step-fail-lease`, `step-fail-rebase`,
`step-fail-private`, `step-fail-merge`, `step-fail-command`, `retarget`, `merge`, `merge-refused`, `prerequisites`,
`never`, `tests`.

<a id="main-layout"></a>
## The layout of 2026-12-17: the feature branch is retired, the series targets `main`

On 2026-12-17 the feature branch `HCD-608-dse-to-hcd2-feat` was merged into `main` on datastax/cassandra (a rebase
merge) and deleted there. It is **retired**: the series targets `main`, and the rest of this file, written for the
layout of 2026-11-18, reads with `main` where it says "the feature branch" as the target of the series. Concretely:

- A new patch is an eolivelli PR with base `main` (label `dse6-split`), one or more commits on a commit of origin `main`;
  or stacked on another branch of the series, as before. It is ported with base `main` (`PORT+LABEL`: the branch pushed
  to datastax/cassandra without force, the PR opened with the label `dse-to-hcd2`, its title and description translated;
  the link comment and `dse6-ported-to-origin` on the eolivelli PR); then followed like any PR: `UPDATE` (fast-forward),
  `RESTACK` (rewritten history, force-push with lease, named in the consent), `BASE`, `BODY`, `DONE`. A stacked PR keeps
  its parent's branch as base on both repositories.
- The feature branch's row is `FEATURE HCD-608-dse-to-hcd2-feat: RETIRED (…)`: information only, whether or not
  eolivelli/cassandra still has the branch (it is left alone there). The skill never creates, pushes, forces or targets
  it (the plan script refuses any write naming it on datastax/cassandra, `STEP_FAIL … RETIRED`); `--feat-leader` is
  refused (exit code 2). A branch of that name back on datastax/cassandra makes the row a `STOP` (section
  `#stop-feature`); the PRs on `main` are still synced.
- An eolivelli PR whose base is still the retired feature branch is an `OWNER`: the owner retargets it to `main`
  (`gh pr edit <n> --repo eolivelli/cassandra --base main`, and rebases it onto `main` when it holds commits `main`
  lacks); nothing is done for it until then, and the other PRs are planned as usual. One whose origin PR is merged
  (its merge in origin `main`) is a merged PR like any other: `DONE`, and the PRs above it a `RETARGET` onto `main`.
- A PR whose commits hold a change already in origin `main` under another SHA (a leftover of the feature branch
  retargeted without a rebase, a commit landed upstream by other means) is an `OWNER`: the owner restacks it onto
  `main`, dropping those commits; pushing them would publish them again.
- `MAIN_FF` (on the row: `RETIRED (…); MAIN_FF`): eolivelli `main` is behind origin `main` (a fast-forward), and either a
  PR of the series on `main` (or the integration branch) is built on the newer origin `main`, a `RETARGET` onto `main`
  is in the plan, or a PR of the series merged into `main` on datastax/cassandra is not in eolivelli `main` yet. The
  plan fast-forwards eolivelli `main` to origin `main` (no force), as its first push. A PR built on a newer origin
  `main` than eolivelli's is a `STOP` until then (`eolivelli main is behind origin main, on which #<n> is built …
  (MAIN_FF)`: its eolivelli PR would list `main`'s newer commits, by other authors): run the sync, then the next one
  ports or restacks it (`--check` never plans that `MAIN_FF`: a sync of the whole series does). A PR behind origin `main` (built on an older commit of it) is fine: it is ported as it is.
  `origin main lacks`: eolivelli `main` has commits datastax/cassandra lacks, so a `RETARGET` onto `main` is a `STOP`;
  tell the user.
- Merging into `main` on datastax/cassandra is done by the repository's maintainers, never by this skill: `--merge` is
  refused for every PR (section `#merge-refused`). Once they merge an origin PR, its row is `DONE` (`merged into main on
  datastax/cassandra as #<m>, …; closing #<n> on eolivelli/cassandra is the owner's`), the PRs stacked on it are a
  `RETARGET` onto `main` (section `#retarget`), and `MAIN_FF` brings eolivelli `main` level. The skill never closes the
  eolivelli PR.

The constant `FEAT_RETIRED` of the script selects this layout (empty: the layout of 2026-11-18).

<a id="layout"></a>
## The repositories, the branches and the PRs of the series

This skill manages the lifecycle of PRs that carry the **`dse6-split`** label in `eolivelli/cassandra` and need to be
ported to `datastax/cassandra` (remote `origin`).

**Repos**
| Short name | GitHub slug | Git remote |
|------------|-------------|------------|
| eolivelli  | `eolivelli/cassandra`  | `eolivelli` |
| origin     | `datastax/cassandra`   | `origin`    |

**Target branch: `main`** since 2026-12-17 (section `#main-layout`). Before that,
**`HCD-608-dse-to-hcd2-feat`** (the feature branch, on `main`, HCD 2.0): the branch layout of 2026-11-18, which the rest
of this section describes:

| Branch | What it is | Its PR |
|--------|------------|--------|
| `HCD-608-dse-to-hcd2-feat` | The feature branch: the reviewed patches are merged into it on datastax/cassandra (squash merge), one PR at a time. It grows until it has the same tree as the integration branch; at the very end it is merged into `main`. | Against `main`, on both repositories, opened as a draft and kept open; GitHub refuses a PR without commits, so it exists only once the first patch is merged (section `#feature-branch`) |
| `HCD-608-integration` | Every patch, reviewed or not, for end-to-end tests: generated, force-pushed at each refresh, never merged | Against `main`, a draft, label `dse6-split` on eolivelli (section `#stop-integration`) |
| `dse6/…`, `dse51/…`, `dse-to-hcd-server-side-preview` | The PRs of the series and the preview | Against the feature branch, or stacked on a lower branch of the series |
| `dse-to-cc5`, `dse-to-cc5-integration`, `dse-to-cc5-split-fixes`, any `dse-to-cc5*` | The project's own branches (its notes, its skills, the test runs) | None on datastax/cassandra: they stay on eolivelli/cassandra only (section `#stop-private`) |

So `main` is the base of the two `HCD-608-*` PRs only. Never `main-4.0`: `main-4.0` is the HCD 1.2 line (the 4.0 line),
thousands of commits away. Both `HCD-608-*` branches are rebased onto `main` now and then, on demand: the integration
branch at each refresh, the feature branch only when the owner explicitly asks.

**Branch rename (2026-11-14).** On both repositories `main-5.0` was renamed `main`, and the former `main` (HCD 1.2) to
`main-4.0`; GitHub retargeted the open PRs. PR comments, plans and notes from before that date say `main-5.0` for
today's `main`, and `main` for today's `main-4.0`. There is no `main-5.0` branch any more (see section
`#stop-old-layout`).

**eolivelli is the source of truth of the PR branches; origin mirrors it.** For every open `dse6-split` PR of
eolivelli/cassandra:
- the origin PR exists (opened by this skill as a draft when the eolivelli PR is a draft), with the label
  **`dse-to-hcd2`**;
- the origin branch holds exactly the eolivelli head (same SHA);
- the origin PR has the same base as the eolivelli PR: `HCD-608-dse-to-hcd2-feat`, or for a stacked PR the lower PR's
  branch (`main` for the integration PR only);
- the origin PR has the eolivelli PR's title and description, translated for datastax/cassandra (section `#stop-text`);
- the eolivelli PR has the label `dse6-ported-to-origin` and a comment with the link to the origin PR.

The owner rewrites (force-pushes) and restacks the eolivelli branches; the skill brings origin to the same state. The
one exception is the feature branch itself, where the merges happen on datastax/cassandra: there origin leads and
eolivelli follows (section `#feature-branch`).

**Origin PRs still on `main`.** On 2026-11-18 the owner moved every eolivelli PR of the series whose base was `main` to
the feature branch (#77 P01, #94 the preview, #130 P39; the PRs above them stay stacked on their parent branches). Their
origin PRs (P01's #2736, the preview's #2754, P39's #2807, and any other the status finds) still have base `main`: each
is a `BASE` (the plan changes the base of the same PR through the API, no close and reopen, so its review comments
stay), after the step that creates the feature branch on datastax/cassandra. The long consent (`CONSENT_DETAIL=`) counts
them as `move <k> origin PR(s) from main to HCD-608-dse-to-hcd2-feat (a base change, no close)`. A PR of the series
whose eolivelli base is still `main` is an `OWNER`, with the owner's `gh pr edit <n> --base HCD-608-dse-to-hcd2-feat`
command; the preview PR on `main` is a `STOP` instead (its own rules, below), and P00's #75, still open on `main` on
eolivelli but merged on datastax/cassandra, stays `DONE` (or `ORIGIN_LABEL`, `LABEL`) like any merged PR.

**The two series: `dse6/*` and `dse51/*`.** The DSE 6 PRs have head branches `dse6/…` (P00 to P26, P39 and P40). The DSE
5.1 PRs (P27 to P38, #112 and up, not numbered in P order) have head branches `dse51/…` and the same label `dse6-split`.
The DSE 5.1 PRs form one stack on top of the preflight stack: `dse51/p27-fixtures` has base the `dse6/p25-…` branch (P25
sits on P24, P23 and P22, and P22 on the preview branch below), and each next DSE 5.1 PR has the previous `dse51/…`
branch as base. The skill treats both prefixes alike: the same author check, the same stacking rules (`WAIT`, `SKIP`,
`OWNER`, `UPDATE`, `RESTACK`, `BASE`, and a `RETARGET` when a DSE 5.1 origin PR below is merged into the feature
branch), and the same flow on origin: a `PORT` opens the DSE 5.1 origin PR exactly like a DSE 6 one (the eolivelli title
and description translated, the label `dse-to-hcd2`, a draft for a draft), with base its lower branch. The `dse51/…`
branches are not merged into the preview; they are stacked on it through P22 to P25, so they follow it like P22 does.
When the owner rebuilds the preview, P22 is a `STOP` (its own commits, against the new preview, still hold the old
preview's merge commits); when the owner only adds commits on top of it, P22 is an `OWNER`. Either way everything above
P22, the DSE 5.1 PRs included, is a `SKIP` until the owner restacks P22 to P25 and the `dse51/…` branches on eolivelli;
then all of them are a `RESTACK`. A `RETARGET` after a DSE 6 merge below the preview never reaches them. A head other
than `dse6/…`, `dse51/…`, the preview branch or `HCD-608-integration`, or a base other than the feature branch,
`dse6/…`, `dse51/…` or the preview branch (`main` for the integration PR), is a `STOP`.

**The documentation PR, P39** (`dse6/p39-operator-docs`). It holds the operator documents only, of the upgrade from DSE
5.1, 6.8 and 6.9 (six files, `RUNBOOK-DSE51.md` among them, although its head is a `dse6/` branch): like P00 and P01 it
has base the feature branch and no PR below it, and no PR has it as base. When the documents change, the owner rebuilds
its one commit on the same base (rebased onto a newer feature branch only when that changes one of its files) and
force-pushes it on eolivelli; the skill mirrors that with a `RESTACK`, and a `RETARGET` never touches it.

**A lower PR merged on origin.** When a teammate squash-merges the origin PR of a lower branch into the feature branch,
the PRs above it still hold its original commits. The skill rebases the whole stack above it (`RETARGET`, section
`#retarget`) on both repositories and gives the first PR above it base `HCD-608-dse-to-hcd2-feat` on both. A lower PR
merged into `main` (P00, merged before the feature branch was cut) counts the same way when its merge commit is in the
history of the feature branch; one merged into `main` later is a `STOP` for the PR above it, until the owner rebases the
feature branch onto `main`. GitHub keeps the base `main-5.0` on a PR merged before the rename: such a PR counts as
merged into `main` when its merge commit is in the history of origin `main`; otherwise the PR above it is a `STOP`.

Every commit of a PR must have an author email at `ibm.com`, without co-authors: section `#stop-authors`.

<a id="stacks"></a>
## Stacked PRs, and a PR moved down a stack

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
the moved PR never has them as base. For the same reason, on eolivelli the moved PR's branch is pushed and its base
changed before its old base branch is pushed.

<a id="feature-branch"></a>
## The feature branch `HCD-608-dse-to-hcd2-feat`

**Retired on 2026-12-17** (section `#main-layout`): its row is `RETIRED`, none of the actions below is ever planned,
and `--feat-leader` is refused (`ERROR: --feat-leader refused: the feature branch … is retired`, exit code 2): run the
command again without it. The rest of this section is the layout of 2026-11-18.

It has a row of its own at the top of the status table (`FEATURE …`), with its own actions:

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
1. The skill creates the origin branch once, at the commit eolivelli has, and only when that commit is in origin `main`.
2. From then on the merges happen on datastax/cassandra, so origin leads: eolivelli follows by fast-forward only
   (`FEAT_FF`). Eolivelli may lead only while its branch holds nothing but commits of origin `main` (`FEAT_PUSH`). A
   commit of eolivelli's branch that origin lacks and that is not in origin `main` is a `STOP`: the skill never pushes
   it.
3. A rebase onto `main` (only on the owner's explicit request) is done by the owner on one side; the two branches then
   differ, and the row is a `STOP` naming `--feat-leader`. Only when the owner says which side leads, the status,
   `--json`, `--plan` and `--body-diff` take `--feat-leader eolivelli` (or `origin`), as the last argument. The plan
   then checks that the leader contains the current origin `main` and holds, on top of it, the same commits (by author
   and subject, in order) as the other side holds on top of `main` (a merge made meanwhile on one side makes it a
   `STOP`; so the leader publishes no commit of a new author or subject), and force-pushes the leader to the other side
   with a lease. The PRs that need the feature branch (`PORT`, `BASE` or `RETARGET` onto it) wait (`SKIP`) until the
   next plan. A PR on the feature branch that still holds a commit of the old one (the squash of a PR merged before the
   rebase, found by its change, `git patch-id`) is an `OWNER` with the owner's restack steps (the preview aside, which
   the owner rebuilds). `--feat-leader` when the branches have not diverged is a `STOP` of the row; with `--check` it is
   a usage error. Never pass `--feat-leader` on your own: only when the user (the owner) says which side leads, in those
   words.
4. Anything else (the branch missing on eolivelli, more than one eolivelli PR with that head, its PR on a base other
   than `main`, closed, or by someone else) is a `STOP` of the row.

While the row's branch part is a `STOP`, every PR whose actions need the origin feature branch is a `SKIP`
(`it waits: the feature branch … is STOP`), and the PRs above it too. A `STOP` about its PRs only (the branch part fine)
leaves the branch's own steps in a sync all, so the PRs above go on; the long consent then names `the PRs of
HCD-608-dse-to-hcd2-feat against main STOP` as not touched.

**The empty PR.** GitHub refuses a PR without commits, so while the feature branch is level with `main` (no patch merged
yet) its row is `DONE` with `No PR yet: not yet possible, level with main`. Expected; nothing to do. The first plan
after the first merge fast-forwards eolivelli and opens both PRs (`FEAT_FF+FEAT_ORIGIN_PR+…+FEAT_PR+LABEL`).

<a id="stop-feature"></a>
## A STOP of the feature branch's row

**Since 2026-12-17** (the branch retired, section `#main-layout`): the row is a `STOP` only when datastax/cassandra has
a branch `HCD-608-dse-to-hcd2-feat` again (`… has a branch HCD-608-dse-to-hcd2-feat again, at <sha>: …`). Tell the user
the line; the skill never pushes, forces or targets it, and the PRs on `main` are still synced (the long consent names
the row as not touched). Before 2026-12-17:

The row `FEATURE HCD-608-dse-to-hcd2-feat: STOP: …` follows the direction rule of section `#feature-branch`: the skill
never pushes a commit of the feature branch that datastax/cassandra lacks unless it is a commit of `main`, and after a
rebase onto `main` (the two sides then differ) it waits for the owner to say which side leads. Tell the user the line.
Never push, create or rebase the feature branch by hand; pass `--feat-leader eolivelli` or `--feat-leader origin` (as
the last argument of the status, `--json`, `--plan` or `--body-diff`) only when the owner says which side leads, in
those words. While the branch part of the row is a `STOP`, the PRs that need the feature branch are a `SKIP`
(`it waits: the feature branch … is STOP`).

<a id="stop-preview"></a>
## The preview branch `dse-to-hcd-server-side-preview`

It is `main` plus merges of the tops of the server-side stacks, rebuilt often by the owner on eolivelli. Its eolivelli
PR (a draft with the `dse6-split` label, base `HCD-608-dse-to-hcd2-feat`, title starting `HCD-608: [PREVIEW]`) is never
merged: it only keeps the branch in sync on origin. Some PRs (the test-only P21 and P40, and the preflight tool from
P22) have it as base. The skill treats it like a `dse6/*` or `dse51/*` branch, with these rules:
- after a rebuild its `NEXT` is `RESTACK` (a force-push with lease, in the plan like any other), and the PRs stacked on
  it follow once the owner has restacked them on eolivelli;
- it is never rebased by a `RETARGET`, and never treated as a merged lower PR: when a real lower PR is merged on origin,
  the owner rebuilds the preview on eolivelli and the skill restacks it;
- a PR stacked on it keeps it as base until the owner rebases it and changes that base on eolivelli; then the skill
  mirrors the change (`BASE`). A base changed without the rebase is a `STOP`: the PR's own commits would still hold the
  preview's merge commits, which only the preview PR may have;
- the merge commits of the preview are checked like any other commit: the owner makes them with an author email at
  `ibm.com` (for example `git -c user.email=enrico.olivelli@ibm.com merge …`), else the preview is a `STOP`
  (`BAD AUTHORS`);
- `STOP` when the preview PR is not a draft, its title does not start with `HCD-608: [PREVIEW]`, or its base is not
  `HCD-608-dse-to-hcd2-feat`; when a PR that the preview merges has the preview as base, on eolivelli or on origin (the
  preview is then not pushed either: GitHub would mark that PR as merged); and when an origin PR has the preview as base
  while its eolivelli PR does not, and its origin branch never held the preview (someone else retargeted it there);
- when the origin preview PR shows merged, every PR with an action is a `STOP`: the server-side stacks may be in the
  feature branch then, and the owner sorts it out by hand.

<a id="stop-integration"></a>
## The integration branch `HCD-608-integration`

Every patch, for end-to-end tests, generated and force-pushed on eolivelli at each refresh by the owner. Its eolivelli
PR (a draft against `main`, label `dse6-split`) is mirrored like a PR of the series: `PORT` (a draft against `main`, the
eolivelli title and description translated, label `dse-to-hcd2`), then `UPDATE` or, after a regeneration, `RESTACK`
(force-push with lease), and `BODY` like any PR. It is never merged and never retargeted, is never a lower PR (a PR with
it as base is a `STOP`), and a `RETARGET` never touches it. `STOP` when its eolivelli PR is not a draft or not on
`main`, when its origin PR has another base or shows merged, and when it changes a path outside what it may carry: a
path whose top-level entry is not in origin `main`'s tree (such as the project's skills, its local configuration or the
lab submodule), or a file of `docs/dse-to-cc5/` other than the six reader documents; those never reach
datastax/cassandra. The check goes by top-level entry: inside an entry of `main` (`src/`, `test/`, `tools/`,
`.gitignore`, …) no path is refused. When it is built on a commit of origin `main` newer than eolivelli's `main`, its
eolivelli PR lists `main`'s newer commits too: it is a `STOP` saying so, and the feature branch's row has `MAIN_FF` (run
by a sync all even when the row stops for its PRs); the sync after that plan ports it.

<a id="stop-private"></a>
## The project's own branches (`dse-to-cc5*`)

`dse-to-cc5`, `dse-to-cc5-integration`, `dse-to-cc5-split-fixes` and every other branch whose name starts with
`dse-to-cc5` hold the project's notes and skills and the branches the test runs use: they stay on eolivelli/cassandra
only. A `dse6-split` PR with such a head or base is a `STOP`, and so is a PR whose title or description, translated,
names one (a path such as `docs/dse-to-cc5/` is fine; section `#stop-text`); the script never reads them, and the plan
script refuses (`STEP_FAIL … PRIVATE: …`, nothing written) any push to datastax/cassandra, and any PR head or base
there, that names one.

A `STOP` about such a branch, or `STEP_FAIL … PRIVATE: …`: tell the user. Those branches never go to datastax/cassandra.

<a id="stop-old-layout"></a>
## The old layout (`main-5.0`, `main-4.0`)

The rename of 2026-11-14 (`main-5.0` became `main`, the former `main` became `main-4.0`): section `#layout`.

The script reads with `git ls-remote` (without fetching it) whether a branch named exactly `main-5.0` exists on either
repository, for example pushed back from a clone made before the rename. In the old layout `main` was the HCD 1.2 line,
so nothing may be planned then:
- a branch `main-5.0` on eolivelli/cassandra or on datastax/cassandra: every PR with an action, and every `OWNER`, is a
  `STOP` whose text starts `the branch main-5.0 exists on …`; the `DONE` PRs stay `DONE`. The status (and `--plan`,
  `--check`) prints the line `OLD_LAYOUT: …` (`--json` prints it on stderr), and `--plan` gives `PLAN=EMPTY`. Tell the
  user the `OLD_LAYOUT` line; the owner sorts it out by hand (this skill never deletes or pushes a branch `main-5.0`);
- an eolivelli PR, or an open origin PR, with base `main-5.0`: that PR is a `STOP` (`its base on … is main-5.0` or
  `origin PR #… has base main-5.0`), and the PRs above it are a `SKIP`;
- a base `main-4.0`, on eolivelli or on an open origin PR: a `STOP` too
  (`the HCD 1.2 line: this skill never targets it`);
- a branch `main-5.0` while `main` is missing on a repository: the script ends with `ERROR: … has no branch main. Also:
  the branch main-5.0 exists on …` (exit code 3). Report the `ERROR` line word for word and stop.

<a id="stop-text"></a>
## Titles and descriptions on datastax/cassandra (`BODY`, `PORT`, refused texts)

The origin PR carries the eolivelli PR's title and description, translated for datastax/cassandra: a `PORT` writes them,
and when they change on eolivelli afterwards (a new stack order, a follow-up commit, a better wording) the PR's `NEXT`
gets the action `BODY`, which rewrites both on the origin PR. The script translates, the same way for a `PORT` and a
`BODY`:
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
  or 30 before it: `#79 is closed`, `Closed: #79`; the word anywhere there counts, so a line such as
  `I closed nothing; #79 is P03` is refused too): on datastax/cassandra its number is a merged PR;
- glues a PR number to a word or to another number (`PR#80`, `#80#81`, also `file.md#12`), which the translation would
  not see (`datastax/cassandra#2738` and a URL's fragment are fine);
- links to a PR with no origin PR yet (write `#80` instead, which becomes `a later PR`), or to a branch of the fork that
  is not on datastax/cassandra outside an inline Markdown link (a plain, angle-bracket or reference-style URL, a link to
  a commit);
- still says `ported from` before a fork PR, or `fork PR`;
- or, after the translation, names a `dse-to-cc5*` branch (the path `docs/dse-to-cc5/` is fine) or holds a word of the
  guard list (`PUBLIC_DENY_RE` in the script: the fork owner's name and a list of tool and vendor names and attribution
  phrases, in any case, also a phrase split by a line break); or when the title could be longer than 256 characters, or
  the description than 65536 (GitHub's limits; measured with a PR not on origin yet written as a nine-digit number).

The same guard applies to everything else the skill writes on datastax/cassandra: the messages of the commits it pushes
for a PR (a `STOP` too) and the squash message of section `#merge` (`MERGE=REFUSED`); the labels it adds there and the
feature branch's PR text are fixed, and it writes no comment there. The feature branch itself is pushed there only with
commits that are already on datastax/cassandra (section `#feature-branch`), so its messages are not checked. The plan
script checks the texts again before it writes them (`STEP_FAIL … PRIVATE: …` or `PUBLIC: …`, nothing written).

`BODY` compares the translation with the origin title and description ignoring carriage returns, blanks at the ends of
lines and blank lines at the end (GitHub keeps what its web page sends), so an edit there that changes only those is no
`BODY`; any other edit made on datastax/cassandra is overwritten by the next `BODY` (the consent says how many). It is
planned only for an open origin PR, of a PR that is an action or `DONE` (never a merged or closed origin PR, never the
feature branch's PR against `main`, which is not a row of the table, never a PR outside the series), after every push
and base change of the plan; the plan reads both texts again first and stops (`LEASE`) if one changed since the plan was
made (its author too). A PR above a `STOP`, `OWNER` or `SKIP` PR gets no `BODY` (it stays `DONE`, as the PRs above such
a PR get no action). An open origin PR by someone else (or with its head elsewhere) whose text no longer matches is a
`STOP`: the skill never writes it (when the only difference is the number of a PR the same plan opens, it stays `DONE`,
and the next status stops it). A re-landed PR (section `#retarget`) gets the title of its own eolivelli PR; a merged
origin PR of the old branch with the same title is never touched, nor is any merged origin PR: their texts, and the
squash commits made from them, stay as they were merged.

The full texts are always in `texts.txt` of the run directory (a status, `--plan` or `--body-diff` writes it): for each
PR with a `BODY` a block `BODY_DIFF #<n> -> datastax/cassandra#<m> (<what>)`, the title now and new when it changes
(`TITLE now:`, `TITLE new:`), the unified diff of the description (current origin text against the new one, both in the
comparison form), and `BODY_DIFF_END #<n>`; for each `PORT` a block `BODY_PORT #<n> (a new origin PR)` with the title
and the description it writes, up to `BODY_PORT_END #<n>`; then a line `BODY_REFUSED #<n>: <why>` for each refused PR,
and `BODY_DIFF_SUMMARY: <k> origin PR(s) to rewrite (#…); <j> refused (#…); <p> PR(s) to port, …`. On stdout the summary
has one line per text instead (`TEXTS <k> (…):`, then `#<n> -> #<m> [title,] +<added>/-<removed>` or
`#<n> new PR, <k> line(s)`, on one line when there are more than five). `--body-diff` alone (read-only, the same REST
budget as a status) prints that summary, the `BODY_REFUSED` lines and `BODY_DIFF_SUMMARY`; with `--verbose` it prints
the whole file. It covers the whole series, like `--plan`.

*For the owner.* Write the eolivelli descriptions as before, naming the other PRs of the series `#80`: the skill writes
the origin numbers. Every bare `#<n>` must be a PR of the series (an issue of the fork, a numbered item written `#1` or
a datastax/cassandra number written bare is refused: write `datastax/cassandra#<m>` for the latter); do not say that a
closed fork PR is closed. Name neither the fork nor its owner (say "the repository where it is built"), nor the
project's own branches (say "the integration branch"), and no word of the guard list, even in ordinary prose (such as
"fixtures generated with DSE", refused: say "made with DSE"). A refused PR waits until its eolivelli title or
description is reworded, and the next sync copies it.

A `STOP` whose text names a line of the title or description (`its title: …`, `line <k> of its description: …`,
`its title or body holds "…"`), a `BODY_REFUSED` line, or `STEP_FAIL … PUBLIC: …`: tell the user the line word for word:
the owner rewords that eolivelli PR. Never edit a PR text yourself, on either repository.

<a id="output"></a>
## The output: the summary, the run directory, `--verbose`

Every mode but `--json` writes its full detail to a run directory, `~/.cache/dse6-pr-sync/run-<time>-<pid>/`, kept for a
day, and prints a short summary on stdout. Add `--verbose` (anywhere among the arguments) for the full output on stdout,
as before 2026-11-20: only when the owner asks for it. It differs from the earlier output only in the consent
(`CONSENT_DETAIL=`, the long text, before the short `CONSENT=`), the plan id of the `RUN=` line, the sections named by
`ERROR`, `MERGE=REFUSED`, `PLAN_CHANGED`, `PLAN_EXPIRED` and `PLAN_ALREADY_RUN` lines, the references to SKILL.md's
sections that the `MERGE=REFUSED` reasons and the `WAIT` texts of `--check` no longer make (`(section 3 or 6)`,
`(section 6)`), and a refusal inside a command substitution of the plan script, which its `STEP_FAIL` now names
(`PRIVATE: …`) instead of `the command above failed`.

| File | What it holds |
|------|---------------|
| `status.txt` | The full table: the feature branch's row, then every PR with its fields and its `NEXT` text (below) |
| `texts.txt` | Every title and description a plan would write on datastax/cassandra (section `#stop-text`) |
| `plan.txt` | `--plan`, `--check`, `--merge`: every numbered step, `CONSENT_DETAIL=` (the long consent, which names every write), `CONSENT=` and `RUN=` |
| `plan-run.log` | Written by the plan script: every step, every command's output |

The summary of a status or a plan, in this order (only the lines that apply): the lines that need attention (`READ_ONLY`
to `SKIP`), every one of which Bob reports, come before the groups of PRs with actions:

```
RUN_DIR=<dir> (…)
FEATURE HCD-608-dse-to-hcd2-feat: <DONE | its actions | STOP: <text> (see REFERENCE.md#<id>)>
PRS <total> (ported <k>, author problems <j>)
READ_ONLY: gh cannot write to datastax/cassandra (SAML): … <SSO URL> (see REFERENCE.md#saml)
OLD_LAYOUT: …
ORIGIN_LABEL_MISSING: … (see REFERENCE.md#stop-label)
STOP #<n>: <text> (see REFERENCE.md#<id>)                one line per STOP
OWNER #<n>: <text> (see REFERENCE.md#owner)               then the owner's command or steps
SKIP <count> (above #<n>, <class>; see REFERENCE.md#skip): #<n> …   the PRs waiting for the same PR
<NEXT> <count>: #<n> #<n> …              one line per distinct NEXT made of actions, such as RESTACK+BODY
DONE <count>
TEXTS <k> (…; every diff and text in <dir>/texts.txt):    then the texts' lines (section #stop-text)
TEXTS_CHANGES (…): the changed lines, when 40 or fewer (section #consent)
PLAN=READY (<k> step(s), …; every step and the full text of the consent in <dir>/plan.txt)
PLAN=EMPTY: …   or   PLAN=BLOCKED: …
CONSENT=yes, run sync plan <id>: …
RUN=bash ~/.cache/dse6-pr-sync/plan-<time>-<pid>.sh <id>
```

The table of `status.txt` (and of `--verbose`): first the row of the feature branch:

```
FEATURE HCD-608-dse-to-hcd2-feat  the target of the series: its PRs are merged into it on datastax/cassandra; …
    branch  eolivelli 26b505b7b1, origin none, origin main 26b505b7b1, level with main
    PR      eolivelli none; origin none
    NEXT    FEAT_CREATE: Not on datastax/cassandra yet: create it there at 26b505b7b1, the commit eolivelli has (…)
```

- **branch**: its commit on each repository, origin `main`'s, and whether it is ahead of `main` (`unknown against main`
  while its branch part is a `STOP`).
- **PR**: its PR against `main` on each repository, or `none`.
- **NEXT**: its actions joined by `+` (section `#feature-branch`), or `DONE` or `STOP`, then the explanation.

Then, base before upper, for each PR (the integration PR among them):

```
#78  DSE 6 compatibility: the `internode_compatibility_mode` flag and the on-disk output DSE reads
    branch  dse6/p02-flag (995026f296)  base dse6/p01-fixtures  draft
    author  OK (1 commit(s))
    origin  #2737 open, base dse6/p01-fixtures, head 3f8cc78756, matched by branch, <url>
    olabel  no
    label   yes
    NEXT    RESTACK+ORIGIN_LABEL: origin PR #2737 is open. RESTACK: … ORIGIN_LABEL: …
```

- **branch / base**: the PR's head branch (and head SHA), its base on eolivelli/cassandra, `draft` for a draft PR.
- **author**: `OK` if every commit of the PR has an author email at `ibm.com` and no co-authors, and git and GitHub
  list the same commits; otherwise the problem: `BAD AUTHORS: …` and/or `MISMATCH: …`.
- **origin**: the peer PR on datastax/cassandra: `#<m> <open|merged|closed>, base <branch>, head <sha>, matched by
  <branch|title>, <url>`, or `none`.
- **olabel**: `yes` if the origin PR has the label `dse-to-hcd2`, `no` if not, `-` without origin PR.
- **label**: `yes` if the eolivelli PR already has the label `dse6-ported-to-origin`.
- **owner**: only with `NEXT OWNER`, and not always: the command (or the steps) for the owner. **Never run or do them**:
  tell them to the user. (`--check` prints them as `OWNER_COMMAND=` or `OWNER_STEPS=`.)
- **NEXT**: the next step: one or more actions joined by `+` (for example `PORT+LABEL`, `RESTACK+BASE`), or one word
  (`DONE`, `WAIT`, `SKIP`, `OWNER`, `STOP`), then the explanation.

The last lines of the table give the counts (total, ported, author problems), the PR numbers per `NEXT` and the line
`FEATURE HCD-608-dse-to-hcd2-feat: <NEXT>`.

Matching logic (in order), on origin PRs in any state (open, merged, closed):
1. Head branch on origin == head branch on eolivelli (head `datastax:<branch>`).
2. PR title on origin == PR title on eolivelli (PRs of the gh user only).

If neither matches, the PR is considered unported. A **merged** origin PR counts as ported.

Machine-readable output, for the same data: `bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --json` (an array: the
feature branch's row first, with `kind` `feature`, then the PRs, with `kind` `pr` or `integration`); it writes no run
directory.

<a id="next"></a>
## The values of NEXT

| NEXT | Meaning | What you do |
|------|---------|-------------|
| `PORT` | Not on origin yet: push the branch, open the origin PR (draft if the eolivelli PR is a draft) with the eolivelli base and the label `dse-to-hcd2`. Always comes with `LABEL` | section `#sync` (or section `#check`) |
| `UPDATE` | The eolivelli PR has new commits on top of the origin branch: push them (fast-forward, no force) | section `#sync` (or section `#check`) |
| `RESTACK` | The origin branch is not in the history of the eolivelli head (the owner rewrote or restacked the eolivelli branch): force-push the eolivelli head to origin, with a lease | section `#sync` (or section `#check`) |
| `BASE` | The origin PR has another base than the eolivelli PR (for example `main`, before the layout of 2026-11-18): change the origin PR's base | section `#sync` (or section `#check`) |
| `RETARGET` | A lower PR was merged on origin into the target (`main` since 2026-12-17, before that the feature branch): rebase the stack above it on both repositories (section `#retarget`) | section `#sync` (or section `#check` on the first PR of the stack) |
| `ORIGIN_LABEL` | The origin PR (open or merged) lacks the label `dse-to-hcd2`: add it | section `#sync` (or section `#check`) |
| `LABEL` | The eolivelli PR lacks the label `dse6-ported-to-origin` (and the link comment): add them | section `#sync` (or section `#check`) |
| `BODY` | The origin PR's title or description differs from the eolivelli PR's, translated (section `#stop-text`): rewrite both, at the end of the plan | section `#sync` (or section `#check`); the texts in `texts.txt` |
| `DONE` | In sync and labelled on both repositories | nothing |
| `WAIT` | Only from `--check`: a lower PR must be synced first, or the PR moves with the `RETARGET` of a lower PR | the check of the PR the text names, or section `#sync` |
| `SKIP` | A lower PR is `STOP`, `OWNER` or `SKIP`: nothing is done until that one is fixed | nothing; report it |
| `OWNER` | The owner must do something by hand first (restack the eolivelli branch onto its base, finish a retarget on eolivelli, or move a PR from the retired feature branch to `main` there) | tell the user the `NEXT` line and the `owner` line |
| `STOP` | Something is wrong (authors, bases, a head branch that is not `dse6/…`, `dse51/…`, the preview or the integration branch, a `dse-to-cc5*` branch, an origin PR closed or by someone else, the origin label missing, the old layout with `main-5.0`, a title, description or commit message refused by the guard, …) | tell the user the `NEXT` line; do nothing on that PR |

The actions of the feature branch's row: since 2026-12-17 only `MAIN_FF` (section `#main-layout`); before,
`FEAT_*` and `MAIN_FF` (section `#feature-branch`).

<a id="owner"></a>
## OWNER: the owner does something by hand first

`OWNER #<n>: <text>`, with the owner's command or steps on the next line (`--check`: `OWNER_COMMAND=` or
`OWNER_STEPS=`): the owner must restack the eolivelli branch onto its base, finish a retarget on eolivelli
(`only its base is left`, after a plan stopped between the eolivelli push and the eolivelli base change of a
`RETARGET`), or, since 2026-12-17, move a PR from the retired feature branch to `main` there (`its base on
eolivelli/cassandra is HCD-608-dse-to-hcd2-feat, retired on 2026-12-17 …`, command `gh pr edit <n> --repo
eolivelli/cassandra --base main`; section `#main-layout`). In the layout of 2026-11-18 it was the reverse: a PR on
`main` was moved to the feature branch. Tell the user the line and the command or steps.
Never run or do them; after the owner did, a new plan finishes the sync. A PR on the feature branch that still holds a
commit of a merged origin PR (the squash of a PR merged before a rebase, found by its change) is an `OWNER` with the
owner's restack steps.

<a id="skip"></a>
## SKIP: a PR waiting for a lower PR

`SKIP <count> (above #<n>, <class>; …): #…`: a lower PR is `STOP`, `OWNER` or `SKIP`, so nothing is done for these PRs
until that one is fixed (the line names the lowest one). `SKIP … (it waits: the feature branch … is STOP)`: the PRs
whose actions need the origin feature branch wait while its row is a `STOP` (section `#stop-feature`), or while the plan
force-pushes a rebased feature branch (they follow in the next plan). Nothing to run: report the line. A PR above a
`STOP`, `OWNER` or `SKIP` gets no `BODY` either.

<a id="wait"></a>
## WAIT (only from `--check`)

`NEXT=WAIT: …`: a lower PR must be synced first (`its lower PR #<n> must be synced first`), or the PR moves with the
`RETARGET` of a lower PR (`it moves with the RETARGET of #<n>`). Tell the user the line: the text names the PR to check
instead; or make a sync of the whole series.

<a id="stop"></a>
## STOP: something is wrong with a PR

`STOP #<n>: <text> (see REFERENCE.md#<id>)`: nothing is done for that PR, and the PRs above it are a `SKIP`. Tell the
user the line word for word; do nothing on that PR. The section named explains the kind of `STOP`; the text says what is
wrong. A `STOP` can be: the authors, the bases, a head branch that is not `dse6/…`, `dse51/…`, the preview or the
integration branch, a `dse-to-cc5*` branch, an origin PR closed or by someone else, the origin label missing, the old
layout with `main-5.0`, a title, description or commit message refused by the guard, and more.

<a id="stop-authors"></a>
## STOP: the author check

**Key constraint:** Every commit of the PR (its own commits, against its base) must have an author email at `ibm.com`,
and no `Co-authored-by` trailer. A PR that fails this is a `STOP`: nothing is pushed for it, and the PRs above it are
skipped (`SKIP`).

An email at `ibm.com` is a local part of ASCII letters, digits and `.` `_` `%` `+` `-`, one `@`, and the domain
`ibm.com` exactly, in any case: `enrico.olivelli@ibm.com` and `a.reviewer@IBM.com` pass; `x@us.ibm.com`,
`x@ibm.com.example.org`, `x@notibm.com`, `@ibm.com`, `a@b@ibm.com`, an email with a space or a tab and an empty email do
not. The rule is the same for the author git records and for the email GitHub lists for the commit (GitHub gives the
commit's own email, whether or not it belongs to a GitHub account; a commit GitHub lists with no author, or with more
than one, from a `Co-authored-by` trailer, fails). Several authors in one PR are fine. In the lines, an empty email is
`(no email)`, a tab `<TAB>` and a newline (in an email GitHub lists) `<LF>`.

`--check <n>` (section `#check`) lists the PR's own commits with `git log eolivelli/<base>..eolivelli/<head>`, compares
them with GitHub's list of the PR's commits, and prints:

```
COMMITS (git log eolivelli/dse6/p01-fixtures..eolivelli/dse6/p02-flag):
  995026f296  enrico.olivelli@ibm.com  DSE 6 compatibility: the `internode_compatibility_mode` flag and …
AUTHOR_CHECK=OK (1 commit(s), every author email at ibm.com, no co-authors)
```

If the line is `AUTHOR_CHECK=BAD`, or a `BAD AUTHORS:` or `MISMATCH:` line appears, **stop and report** those lines.
Nothing is done for that PR, nor for the PRs above it.

The status and a plan run the same check on every PR.

Other texts of this kind: `GitHub lists <k> of the <t> commits of #<n> …` (the check cannot be done), `#<n> has <k>
merge commit(s) among its own commits` (only the preview and integration PRs may have them: did it keep the preview's
commits when its base changed?), `the PR has no commits`. Report the line and the offending e-mails; nothing is pushed for that
PR or the PRs above it.

<a id="stop-foreign"></a>
## STOP: an origin PR of someone else, or a base set by someone else

`origin PR #<m> is by <user>, not by the gh user …`, `the head of origin PR #<m> is on <repository>, not on
datastax/cassandra`, `… and its title or description no longer matches …, translated` (an open origin PR by someone else
whose text differs: the skill never writes it), `… someone else retargeted it there`: the skill changes only the gh
user's own PRs, with their head on datastax/cassandra. Tell the user the line; the owner sorts it out by hand.

<a id="stop-foreign-squash"></a>
## STOP: an origin PR merged into another PR's branch, not the feature branch

**Only a PR whose base is the feature branch may be merged on datastax/cassandra.** `--merge` (section `#merge`) refuses
any other. A PR higher in a stack is merged after its parent, once GitHub (or the plan of a `RETARGET`) has given it
base `HCD-608-dse-to-hcd2-feat`. A PR merged while its base was its parent's branch lands its squash on that branch, not
in the feature branch. Then: its fork PR is a `STOP` ("merged into `<branch>`, not `HCD-608-dse-to-hcd2-feat`: its
squash is in no feature branch"); the PRs above it are a `STOP` too ("is merged into `<branch>`, not
`HCD-608-dse-to-hcd2-feat`"); and the script refuses any force-push over that origin branch (`RESTACK`, or the rebased
head of a `RETARGET`) while its head holds the merge: a `STOP` that names the merged origin PR, which it finds on origin
by its base, whether its fork PR is open or closed. Tell the user: the owner re-lands the merged PR on eolivelli under a
new branch (`<prefix>/pNNb-…`, the same commits; its fork PR may keep the old title: a merged or closed origin PR of
another branch is never taken for it), opens its fork PR on the parent branch, retargets the PRs above it there, closes
the old fork PR (its branch kept), and decides whether the merge may be dropped from the origin branch (by hand: this
skill never does it). Once the origin branch no longer holds the merge, the next status shows the old fork PR absent,
the parent as usual, the new PR `PORT+LABEL` and the PRs above it `BASE`.

<a id="stop-catching-up"></a>
## STOP: GitHub has not caught up

`GitHub has not caught up (normal for a minute after a push); run again in a minute`, or
`it moved while reading; run again`: right after a push GitHub may still report the old head. Run the status again a
minute later, once; if it stays, report it.

<a id="stop-label"></a>
## STOP: the label `dse-to-hcd2` is missing on datastax/cassandra

`ORIGIN_LABEL_MISSING: …` (with the owner's `gh label create` command), or a `STOP` saying that the label `dse-to-hcd2`
does not exist on datastax/cassandra: tell the user the line. This skill never creates that label; every `PORT` and
`ORIGIN_LABEL` is a `STOP` until the owner does.

<a id="stop-stack"></a>
## STOP: a lower PR closed, merged elsewhere, or not of the series

A lower PR merged into the feature branch is no `STOP` but a `RETARGET` of the PRs above it (sections `#layout`, "A
lower PR merged on origin", and `#retarget`); a lower PR merged into `main` after the feature branch was cut, or into
`main-5.0` with a merge commit that is not in origin `main`, is a `STOP` for the PR above it, until the owner rebases
the feature branch onto `main`. Texts of this kind: `the origin PR #<m> of <branch> is closed without merge`, `its base
<branch> is not the branch of an open dse6-split PR of eolivelli/cassandra, and has no merged origin PR`, `the commits
between the head … of the merged origin PR #<m> and the head of #<n> are not the PR's commits (eolivelli <branch> moved
after the merge)`, `origin PR #<m> is closed without merge`, `its base … is part of a cycle of bases`. Tell the user the
line; the owner fixes the stack on eolivelli.

<a id="stop-branch-names"></a>
## STOP: a branch the skill does not sync

`branch <b> is neither a dse6/..., dse51/... branch nor dse-to-hcd-server-side-preview nor HCD-608-integration`,
`unexpected base '<b>' on eolivelli/cassandra`, `the base branch <b> does not exist on eolivelli/cassandra`, and the
texts saying that a branch on datastax/cassandra differs from what would be pushed (`branch <b> exists on
datastax/cassandra at … without a PR`, `origin/<base>..<head> is not the PR's commits`, `labelled dse6-ported-to-origin
but no PR on datastax/cassandra matches`): this skill syncs only the heads `dse6/…`, `dse51/…`, the preview and the
integration branch, on the bases of section `#layout`. Tell the user the line.

<a id="saml"></a>
## Reading datastax/cassandra without gh (SAML), and the REST budget

gh may be blocked on datastax/cassandra by the organization's SAML single sign-on. Then the script says
`NOTE: gh cannot read datastax/cassandra` and reads it with unauthenticated GitHub REST, then ends with two
`WARNING: ORIGIN_API=curl` lines, the second one with the SSO URL to open. The table header says
`origin read via: curl`, and the `NEXT` text of every PR whose actions write to datastax/cassandra (`PORT`, `UPDATE`,
`RESTACK`, `BASE`, `RETARGET`, `ORIGIN_LABEL`, `BODY`; for the feature branch also `FEAT_CREATE`, `FEAT_PUSH`,
`FEAT_FORCE_ORIGIN`, `FEAT_ORIGIN_PR`) ends with `BLOCKED now`. In that case:
- the status and `--check` work normally, and a plan works for a PR whose `NEXT` is only `LABEL`;
- every other action cannot be done: gh cannot push PRs, edit them or add labels on datastax/cassandra. `--plan` prints
  `PLAN=BLOCKED`, `--check` answers `NEXT=STOP`. Tell the user to authorize the gh token for the datastax organization
  (the SSO URL of the `WARNING` line) and stop.

The unauthenticated REST budget is 60 requests per hour, per IP address, shared with every other session on the machine.
Besides the counts below, a force-push over an origin branch (`RESTACK`, a `RETARGET` member) whose origin head holds a
commit made by GitHub that eolivelli lacks (a squash) reads, once per branch, the PRs merged into it (1 request); and a
fork PR that a description names and that is not an open PR of the series (a closed one, such as P00 to P02 and the
first P03) costs 1 request per run, for its origin PR (4 today). A status (or `--plan`, or `--body-diff`) run takes 3
requests (one for the feature branch's PR), plus 1 per PR, plus 1 or 2 for the title search when a PR is not found by
branch, plus 1 per PR found by title, plus those closed fork PRs: about 15 for 11 PRs, about 30 for 26, about 50 for the
40 or so PRs of the series today. A `--check` takes about 4, plus 1 per PR below the checked one, plus 1 per PR above it
when it is the first PR of a `RETARGET` stack, plus 1 for each open PR of the series that the descriptions of those PRs
name and that the check does not read otherwise (2 or 3 when it is found only by its title); while a preview PR is open,
a `--check` reads every PR, like a status run. With the whole series, a status, a plan and the status after it take more
than the budget of one hour: run them an hour apart, or, better, have the gh token authorized (below). When the budget
is used up, the script says `ERROR: … used up until <time>`.

<a id="errors"></a>
## Errors and other situations

`ERROR: … (see REFERENCE.md#errors)` on stderr, exit code 3: a repository could not be read, so nothing the script would
say about it is known. Report the line word for word and stop. Never treat that as "not found". A status or a plan also
ends so when `git diff` fails on a description it compares (`git diff --no-index failed on the description of …`):
report it the same way.

| Situation | Action |
|-----------|--------|
| An author email not at `ibm.com`, or a co-author, on any commit | That PR is `STOP`, the PRs above it `SKIP`. Report the PR number and offending emails. Nothing is pushed for them. |
| `ERROR: … unauthenticated REST limit … used up until <time>` | Tell the user; run again after that time. |
| Status ends with `WARNING: ORIGIN_API=curl`, or `PLAN=BLOCKED` | No action that writes to datastax/cassandra can be done; the user must authorize the gh token for the datastax organization (SSO URL in the `WARNING` line). |
| `ORIGIN_LABEL_MISSING: …` | The label `dse-to-hcd2` is missing on datastax/cassandra. Tell the user the line (the owner's command is in it). Never create it. |
| `OLD_LAYOUT: …`, or a `STOP` about `main-5.0` or `main-4.0` | The old branch layout (section `#stop-old-layout`). Tell the user the line. Never delete, push or retarget anything for it. |
| The feature branch's row is `STOP` | Tell the user its `NEXT` line. Never push, create or rebase the feature branch by hand; pass `--feat-leader` only on the owner's word. |
| `DONE` with `not yet possible, level with main` on the feature branch's row | Expected until the first patch is merged into it; nothing to do. |
| A `STOP` about a `dse-to-cc5*` branch, or `STEP_FAIL … PRIVATE: …` | Tell the user. Those branches never go to datastax/cassandra. |
| A `STOP` whose text names a line of the title or description (`its title or body holds "…"`, `line <k> of its description: …`), a `BODY_REFUSED` line, or `STEP_FAIL … PUBLIC: …` | Tell the user the line word for word: the owner rewords that eolivelli PR. Never edit a PR text yourself, on either repository. |
| `NEXT OWNER` | Tell the user the `NEXT` line and the `owner` line. Never run the owner's commands. |
| The plan script prints `STEP_FAIL …` | section `#plan-run`: do not rerun it or any of its commands; report the line and the steps done; run the status. |
| `PLAN_EXPIRED …` | Report the line; a new plan, and a new consent, only if the user asks. |
| `PLAN_ALREADY_RUN …` | The plan ran already. Run the status and report. Do not make a new plan unless the user asks. |
| `MERGE=REFUSED: …` (`--merge`, exit code 1) | Tell the user the line word for word; nothing was planned. Never work around it. |
| A merge plan prints `STEP_FAIL … MERGE_VERIFY: …` | The PR is merged, but not as agreed: tell the user the line; the owner sorts it out. Do not sync until the owner says so. |
| `pr-sync-status.sh` exits non-zero otherwise | Report the exit code and last lines of stderr. |

<a id="check"></a>
## One PR: `--check <n>` (the author check, and the sync of that PR only)

Use this when the user asks for one PR only. For the whole series, use section `#sync`. Do it for a PR whose `NEXT` in
the status is made of actions (`PORT`, `UPDATE`, `RESTACK`, `BASE`, `RETARGET`, `ORIGIN_LABEL`, `LABEL`).

```bash
# Replace <n> with the eolivelli PR number
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --check <n>
```

Expect, in this order: `PR=`, `TITLE=`, `DRAFT=`, `HEAD_BRANCH=`, `HEAD_SHA=`, `EOLIVELLI_BASE=`, the `COMMITS` list,
`AUTHOR_CHECK=OK`, `ORIGIN_PR=` (and `ORIGIN_LABEL=` when there is an origin PR), `ORIGIN_BRANCH_SHA=`, `LOWER=`
(stacked PR only), `ORIGIN_BASE=`, `FEATURE=` (the feature branch's `NEXT` and text), `NEXT=<actions>: …`, then, without
`--verbose`, `SEE=REFERENCE.md#<id>` after a `NEXT` that is `STOP`, `OWNER`, `SKIP` or `WAIT`, and for a plan the
`TEXTS` lines, `PLAN=READY (…; every step … in <dir>/plan.txt)`, `CONSENT=` and `RUN=` (with `--verbose`, the numbered
steps and `CONSENT_DETAIL=` instead of the path). When the PR goes onto the feature branch on origin (`PORT`, `BASE` or
`RETARGET` onto it), the plan also holds the steps that create or fast-forward the feature branch itself; its PRs
against `main`, and a feature branch row with actions but no PR that needs them (for example a `FEAT_FF` alone after a
merge), are done only by a sync all (section `#sync`).

- `NEXT=WAIT: …`: a lower PR must be synced first, or the PR moves with the `RETARGET` of a lower PR. Tell the user the
  line. The text names the PR to check instead; or use section `#sync`.
- `NEXT=DONE`, `SKIP` or `OWNER`: tell the user the `NEXT` line (and the `OWNER_COMMAND=` or `OWNER_STEPS=` line);
  nothing to run.
- `NEXT=STOP: …` (exit code 1): tell the user the line (and the `OLD_LAYOUT: …` line after it, when there is one); stop.
- Anything else missing (no `PLAN=READY`, no `CONSENT=` or no `RUN=` with `NEXT` made of actions): stop and report.

For the first PR of a `RETARGET` stack, the plan covers that PR and every PR of the stack above it (section
`#retarget`).

The author check and its `COMMITS` list: section `#stop-authors`. Exit code of `--check`: 0 when `NEXT` is not `STOP`; 1
when `NEXT` is `STOP` (a failed author check among others); 3 when a repository could not be read.

**Show the user** (SKILL.md, section 4): the `TITLE=`, `HEAD_BRANCH=`, `ORIGIN_BASE=` and `NEXT=` lines (and `SEE=`),
the `TEXTS` lines (only the PRs of this plan; `texts.txt` holds the texts of every PR the check read), then the
`CONSENT=` text (section `#consent`); run the `RUN=` line only after the yes.

<a id="sync"></a>
## Sync all: `--plan`

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --plan
```

It reads both repositories (10 to 60 seconds: it runs `git fetch` of `main`, the `dse6/*` and `dse51/*` branches, the
preview branch and the `HCD-608-*` branches of both repositories, each into its own remote-tracking ref; never a
`dse-to-cc5*` branch), decides the `NEXT` of every PR, writes the run directory (section `#output`) and the plan script,
and prints the summary, then one of:

- `PLAN=READY (…)`, `CONSENT=` and `RUN=` (exit code 0);
- `PLAN=EMPTY: no PR has an action to run.` (exit code 0): report the summary; done;
- `PLAN=BLOCKED: …` (exit code 1): gh cannot write to datastax/cassandra (section `#saml`): tell the user the line (it
  has the SSO URL to open); stop.

The plan holds, base before upper, every action of every PR whose `NEXT` is made of actions, and the actions of the
feature branch's row: the steps that move the branch itself first (right after the rebases of a `RETARGET`), its PRs
against `main` last. A PR that is `STOP`, `OWNER` or `SKIP` is not in it, and neither are the PRs above it; the other
PRs are. A feature branch row that is `STOP` is not in it either, and the PRs that need the branch wait (`SKIP`).

Only when the owner said which side of a rebased feature branch leads (section `#feature-branch`, rule 3), the plan is
made with that side as the last argument, for example:

```bash
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --plan --feat-leader origin
```

The same summary, without a plan: the status, `bash .bob/skills/dse6-pr-sync/pr-sync-status.sh`. The texts a plan
writes: `--body-diff` (section `#stop-text`). The `PORT` and `BODY` texts of the plan are in `texts.txt` already: Bob
runs `--body-diff` only when the owner asks to see them again. After the yes: the `RUN=` line, then section `#plan-run`.

<a id="consent"></a>
## The consent and the plan id

Every write is done by a plan script that the status script generates; the user answers one consent question for the
whole plan. A merge has a plan and a consent of its own, one PR at a time, only when the owner asks for it (section
`#merge`).

The `CONSENT=` line is the only text Bob quotes word for word, once per plan. A sync plan:

```
CONSENT=yes, run sync plan <id>: <k1> force-push(es), <k2> base change(s), <k3> description rewrite(s), <k4> new PR(s)
```

then, on the same line, when not zero, `, <k> description fill(s)` (the numbers of the origin PRs the plan opens,
written into the descriptions it opened them with: the `#<n> PORT (end)` steps), `, <k> push(es) without force` and
`, <k> label(s)`, then ` on datastax/cassandra`; then, when the plan writes on eolivelli/cassandra, `; ` and the parts
that are not zero of `<j> force-push(es), <j> base change(s), <j> push(es) without force, <j> new PR(s), <j> label(s)
and link comment(s)`, and `the label dse6-ported-to-origin created` when the plan creates it, then
` on eolivelli/cassandra`; and `; <s> not touched (STOP, OWNER or SKIP)` when PRs stay out of the plan, with `, <a> of
them left on old commits above a rebased stack` when some sit above a stack the plan rebases (the owner restacks them
afterwards). For example: `CONSENT=yes, run sync plan a3440518: 17 force-push(es), 0 base change(s), 0 description
rewrite(s), 0 new PR(s) on datastax/cassandra; 17 force-push(es), 1 base change(s) on eolivelli/cassandra` (one line). A
merge plan:

```
CONSENT=yes, merge #<n> at <head sha, 10 digits> into HCD-608-dse-to-hcd2-feat as plan <id>[ DESPITE <reasons>]
```

followed on the same line by `; marking it ready for review first` for a draft origin PR, and always `; then
fast-forward eolivelli HCD-608-dse-to-hcd2-feat to the squash`.

**What the owner sees of the texts.** A `BODY` rewrites a description on datastax/cassandra. Until 2026-11-20 Bob ran
`--body-diff` and showed every diff word for word before asking. Now the summary has a `TEXTS` line per PR (or one line
for all) with the lines added and removed, and, when the changed lines of all the descriptions are 40 or fewer,
`TEXTS_CHANGES` with those lines themselves (and the titles now and new), which Bob shows as they are; when there are
more, the line says so and names `texts.txt`, which the owner reads before answering (Bob gives its path). The texts of
a new PR (`PORT`) are the fork PR's own, translated: their size only is shown, the text being in `texts.txt`.
`texts.txt` is written by the same run as the plan, so the texts the owner reads are those the plan writes (the plan's
leases refuse a text changed since on either repository); there is no `--body-diff` run to compare with the plan any
more. This is the owner's instruction for batch 3fj (through the coordinator: every body diff and PORT text written to
files, "never print full diffs or full description texts on stdout unless a `--verbose` flag is given"); the changed
lines of `TEXTS_CHANGES`, not the whole diffs, are added within that rule so that small rewrites are seen without
opening a file.

`<id>` is the plan id: the first 8 hexadecimal digits of the git blob hash of the plan file. The `RUN=` line passes it
to the plan script (`RUN=bash <plan file> <id>`), which computes its own hash first and refuses to run when the two
differ (`PLAN_CHANGED`, section `#plan-changed`), on top of every lease of its step 0. So the owner's yes covers exactly
that file. Every write the plan makes, by name, is in `CONSENT_DETAIL=` of `plan.txt` (and on stdout with `--verbose`),
in this form:

> Run sync plan <time>-<pid> on <k> PR(s) (#…) and the feature branch HCD-608-dse-to-hcd2-feat: create the branch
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
> dse6/…, eolivelli dse51/…; not touched: #… STOP. Proceed? (yes / no)

(only the parts that apply). When the owner asks what a plan does in detail, point to `plan.txt` (or quote its
`CONSENT_DETAIL=` line). A PR of a `RETARGET` stack that is `STOP` is not rebased: the long text names it as `(above the
rebased #<n>: the owner restacks it after this plan)`.

Asking: use `ask_followup_question` when the tools have it; else stop and ask in the reply. Only the answer `yes` (or
the `CONSENT=` text itself) is consent; anything else is a no. Run nothing before it, and run the plan only once. Never
answer for the owner, and never make the plan again to get another wording.

<a id="plan-run"></a>
## The plan script and its output

The plan script (`~/.cache/dse6-pr-sync/plan-<time>-<pid>.sh`, written by `--plan`, `--check` or `--merge`) does every
write of the plan, in the order of its numbered steps, and stops at the first failure. Run it with the `RUN=` line
exactly as printed: `bash <plan file> <plan id>`. Its output on stdout, without `--verbose` (its optional second
argument):

- `PLAN <time>-<pid>` first;
- on success, one line: `PLAN_DONE <time>-<pid>: steps 0 to <k> OK[; new PR(s): #<n>=datastax/cassandra#<m> …]; log:
  <dir>/plan-run.log`; a merge plan prints its own lines before it (section `#merge`);
- on a failure, two lines: `STEP_FAIL <k>. <what>: <reason> (see REFERENCE.md#<id>)` and `PLAN_STOPPED <time>-<pid>: the
  steps after this one did not run; steps 0 to <j> were done before it[; new PR(s): …]; log: <file>`; exit code 1.

Everything else goes to the log: for each step `STEP <k>. <what>`, the command output, and `STEP_OK <k>. <what>`; a
`PORT` step's `ORIGIN_PR_CREATED #<n> https://github.com/datastax/cassandra/pull/<m>` (and, when its description names
another PR this plan opens, a step `#<n> PORT (end)` at the end writes that number in); a `FEAT_ORIGIN_PR` step's
`ORIGIN_PR_CREATED HCD-608-dse-to-hcd2-feat <url>`, a `FEAT_PR` step's `EOLIVELLI_PR_CREATED HCD-608-dse-to-hcd2-feat
#<n>`; a `RETARGET` rebase's `REBASE_OK #<n>: <k> commit(s), new head <sha>` for each PR of the stack. With
`--verbose` all of it is on stdout, and the end line is `PLAN_DONE <time>-<pid>`.

Step `0. preflight` first re-reads every SHA, base and state the plan relies on (a lease): if a branch moved or a PR
changed since the plan was made, it prints `STEP_FAIL 0. preflight: LEASE: …` and nothing is written.

After `PLAN_DONE`: run the status and report its summary (every PR of the plan should be `DONE`: a `PORT` creates the
origin PR with both labels in the same plan; `STOP` with `GitHub has not caught up` right after a push: run the status
again a minute later, once).

On `STEP_FAIL`:
1. Do not run the plan script again, and do not run any command of it by hand.
2. Tell the user the `STEP_FAIL` and `PLAN_STOPPED` lines (the steps before it are done).
3. Run the status and report it. It shows what is left; a new plan continues from there, once the user asks for it. It
   may also show `OWNER` with `only its base is left` and the owner's `gh pr edit … --base HCD-608-dse-to-hcd2-feat`
   command, when the plan stopped between the eolivelli push and the eolivelli base change of a `RETARGET`: tell the
   user the command; after the owner ran it, a new plan finishes the sync.

For the command's own error, read the end of the log: `tail -n 20 <log>`.

<a id="plan-changed"></a>
## PLAN_CHANGED: the plan file is not the one of the consent

`PLAN_CHANGED <time>-<pid>: this file is plan <hash> now, not the plan <id> of the consent: …`, exit code 1, nothing
done (and the plan is not marked as run): the plan file was changed after the consent, or the `RUN=` line was not run as
printed (another id, or none). Tell the user the line. Never edit a plan file and never pass another id; make a new plan
(`--plan`, or `--check`, or `--merge`) and ask the consent again, only if the user asks.

<a id="plan-expired"></a>
## PLAN_EXPIRED and PLAN_ALREADY_RUN

Two lines come instead of step 0's checks, with exit code 1, when the plan does not start at all (nothing is written;
there is no `STEP_FAIL` line then):
- `PLAN_EXPIRED <id>: …`: the plan is older than 2 hours. Report the line; a new plan, and a new consent, only if the
  user asks.
- `PLAN_ALREADY_RUN <id>: …`: this plan was already run once. Run the status and report; make a new plan only if the
  user asks.

<a id="step-fail-lease"></a>
## STEP_FAIL … LEASE: something changed since the plan was made

| `STEP_FAIL` reason | Meaning |
|--------------------|---------|
| `LEASE: <remote> <branch> is at …, the plan read …` | The branch moved since the plan was made (someone pushed). Nothing after it was done. |
| `LEASE: <repo>#<m> is now …, the plan read …` | The PR changed state or base since the plan was made. |
| `LEASE: datastax/cassandra already has a PR with head …` | Someone opened the origin PR meanwhile. |
| `LEASE: the title or the description of eolivelli/cassandra#… changed since the plan was made` | The owner edited the eolivelli PR after the plan (a `PORT` or `BODY` writes the text the consent covered); nothing of that step was written. |
| `LEASE: the state, author, head repository, title or description of datastax/cassandra#… changed since the plan was made` | Someone edited the origin PR (or closed or merged it) after the plan; its text was not overwritten. |
| `LEASE: the state, reviews, review threads or checks of datastax/cassandra#… changed since the consent …` | A merge plan (section `#merge`): a review, a thread, a check or the PR changed after the consent; nothing was merged. Make a new merge check and ask again, only if the user asks. |

Nothing of that step was written. Report the lines, run the status; a new plan (and a new consent) only if the user
asks.

<a id="step-fail-rebase"></a>
## STEP_FAIL … REBASE_CONFLICT or REBASE_BAD

| `STEP_FAIL` reason | Meaning |
|--------------------|---------|
| `REBASE_CONFLICT: …` | A `RETARGET` rebase stopped on a conflict; it was aborted. The rebases run right after step 0, so nothing at all was written. The owner resolves it by hand. |
| `REBASE_BAD: …` | The rebased commits differ from the original ones (an author, an author date or a subject), have an author email not at `ibm.com`, or have a committer other than `Enrico Olivelli <enrico.olivelli@ibm.com>`; nothing at all was written. |

Report the lines; the owner resolves a conflict by hand (section `#retarget`).

<a id="step-fail-private"></a>
## STEP_FAIL … PRIVATE or PUBLIC

| `STEP_FAIL` reason | Meaning |
|--------------------|---------|
| `PRIVATE: …` | A push to datastax/cassandra, or a PR head or base, title or description there, named a `dse-to-cc5*` branch; refused before it ran. Never expected: tell the user. |
| `PUBLIC: …` | A title or description to write on datastax/cassandra holds a word of the guard (section `#stop-text`); refused before it was written. Never expected: tell the user. |
| `RETIRED: …` | Since 2026-12-17: a push to datastax/cassandra, or a PR head or base there, named the retired feature branch `HCD-608-dse-to-hcd2-feat` (section `#main-layout`); refused before it ran. Never expected: tell the user. |

Refused before it ran, nothing of that step written. Never expected: tell the user (sections `#stop-private`,
`#stop-text`).

<a id="step-fail-merge"></a>
## STEP_FAIL of a merge plan

| `STEP_FAIL` reason | Meaning |
|--------------------|---------|
| `NOT_MERGEABLE: …` | A merge plan: right before the merge GitHub said the PR cannot be merged (conflicts, a rule of the branch); nothing was merged. |
| `MERGE_REFUSED: GitHub did not merge …` | A merge plan: GitHub refused the merge (for example `Head branch was modified`: someone pushed after the consent, and the merge is pinned to the head SHA of the consent); nothing was merged. |
| `MERGE_UNKNOWN: …` | A merge plan: GitHub's answer to the merge is not what was expected. Tell the user: the owner looks at the PR by hand. |
| `MERGE_VERIFY: …` | A merge plan: the PR **is merged** on datastax/cassandra, but the squash on the feature branch is not what was agreed (another parent, another tree, another subject, an attribution line); nothing after it was done (eolivelli's feature branch not fast-forwarded). Tell the user the line word for word: the owner sorts it out by hand. |

A `LEASE` of a merge plan: section `#step-fail-lease`. After `MERGE_VERIFY` do not sync until the owner says so.

<a id="step-fail-command"></a>
## STEP_FAIL … the command above failed, or interrupted

| `STEP_FAIL` reason | Meaning |
|--------------------|---------|
| `the command above failed (exit …)` | A git or gh command failed; its error is printed just above (with `--verbose`; else in the log) (for example a push `rejected` or `stale info`, which is a lease failure too). |
| `interrupted` | The plan was stopped (Ctrl-C or killed). |

Without `--verbose` the command's error is in the log the `PLAN_STOPPED` line names: `tail -n 20 <log>`. Report the
lines and run the status.

<a id="retarget"></a>
## Retarget after a lower PR was merged

Since 2026-12-17 (section `#main-layout`) the target is `main`: a lower origin PR merged into `main` by the maintainers
makes the stack above it a `RETARGET` onto origin `main` (rebased there, given base `main` on both repositories);
eolivelli `main` is fast-forwarded to origin `main` first in the same plan (`MAIN_FF`), so that the eolivelli PRs list
only their own commits. Read "the feature branch" below as `main`.

The teammates review a PR on datastax/cassandra, iterate on it, then merge it into the feature branch
`HCD-608-dse-to-hcd2-feat` (squash merge, as for P00 into `main` before). Then the PR above it (for example
`dse6/p02-flag` above `dse6/p01-fixtures`, the first PR of the stack) and every PR above that one still hold the lower
branch's original commits. The `NEXT` of those PRs is `RETARGET` (with `PORT` too for a PR of the stack not on origin
yet), and the feature branch's row is `FEAT_FF` (origin has the merge, eolivelli not yet). The plan does, for the whole
stack at once:

1. In a temporary worktree, rebase the first PR's own commits onto origin's feature branch (`git rebase --onto <origin
   feature branch> <head of the merged origin PR>`), then each PR above onto its rebased lower PR, replaying only its
   own commits (`git rebase --onto <rebased lower> <old lower head>`). Each rebase must print `REBASE_OK`: commit by
   commit the same author (name, email, date) and subject as before (a rebase keeps each commit's author), every author
   email at `ibm.com`, and committer `Enrico Olivelli <enrico.olivelli@ibm.com>` (the rebase runs with that identity,
   whatever the git configuration or the environment says). These rebases run right after step 0, before any write of the plan: a conflict stops the plan
   with nothing written at all.
2. Fast-forward eolivelli's feature branch to origin's (`FEAT_FF`, a normal push, no force), so that the eolivelli PR
   shows only its own commits once its base is the feature branch.
3. Push the rebased branches to eolivelli in one atomic push, each with `--force-with-lease` to the SHA the plan read.
4. Give the first eolivelli PR base `HCD-608-dse-to-hcd2-feat`.
5. Push the rebased branches that have an open origin PR to origin in one atomic push, same leases.
6. Give the first origin PR base `HCD-608-dse-to-hcd2-feat` (skipped when GitHub already retargeted it, which it does
   when the merged branch is deleted).
7. Then, as usual, open the origin PRs of the stack that were not ported yet, and add the labels; the merged PR's own
   row is `ORIGIN_LABEL` or `LABEL` when a label is missing, else `DONE` (`origin PR #… is merged`). With the first
   merge the feature branch gets ahead of `main`, so a sync all also opens its PRs against `main` (`FEAT_PR`,
   `FEAT_ORIGIN_PR`).

So eolivelli and origin stay equal: the owner has nothing to do on eolivelli. The owner should not rebase the stack on
eolivelli by hand before this runs (nor retarget it to the feature branch there: a PR that still holds the commits of a
merged origin PR is an `OWNER`, so that they are not pushed again), and should close the eolivelli PR of the merged
lower branch (or delete its branch) only after the stack above it shows no `RETARGET`. The safety checks stay: the
merged origin PR's head must be in the history of the PR above it (else `OWNER`), the commits between them must be the
PR's own commits (else `STOP`), and the feature branch's row must not be a `STOP` (else the stack is a `SKIP`).

The merge itself is done by a teammate on datastax/cassandra, or by this skill when the owner asks (section `#merge`);
either way the PRs above the merged one are a `RETARGET` in the next status, and a sync plan rebases them (this
section).

A PR of the stack that is `STOP` (for example its origin PR is by someone else) is not rebased: the long consent
(`CONSENT_DETAIL=`) names it as `(above the rebased #<n>: the owner restacks it after this plan)`. Tell the user.

The `--check` of a PR above the first one says `WAIT` (it moves with the first PR); the `--check` of the first PR plans
the whole stack, with the fast-forward of the feature branch (section `#check`).

<a id="merge"></a>
## Merge one PR into the feature branch (`--merge <n>`)

**Since 2026-12-17 every merge is refused** (section `#main-layout`): the feature branch is retired and the series
targets `main`, and merging into `main` on datastax/cassandra is done by the repository's maintainers, not by this
skill. `--merge <n>` prints `MERGE=REFUSED: #<n> has base main, … done by the repository's maintainers, not by this
skill …` (a stacked PR: `… its parent's branch …`; a PR still on the retired branch: `… retired on 2026-12-17 …`) and
plans nothing. Once they merge it, the status shows the origin PR merged. The rest of this section is the layout of
2026-11-18.

Only when the user (the owner) asks to merge a PR, naming it. One PR per consent: the origin peer of the eolivelli PR
`#<n>` is squash-merged into `HCD-608-dse-to-hcd2-feat` on datastax/cassandra, then eolivelli's feature branch is
fast-forwarded to the squash. Never part of a sync plan (section `#check`, section `#sync`), and a sync plan never
merges.

**The rule: only a PR whose base is the feature branch may be merged** (section `#retarget`). A PR stacked on another
PR's branch is merged after its parent, once a sync has moved it onto the feature branch (`RETARGET`).

**Owner's how-to.** "Merge #80" → Bob runs the check below, shows its lines, asks the `CONSENT=` line word for word, and
runs the plan only after `yes`. To give the squash commit your own message, write it to a file (first line the subject,
then a blank line and the body) and say so: Bob adds `--merge-message <file>`. Afterwards say "sync all" (section
`#sync`) to rebase the PRs that were stacked on the merged one.

**The check.**

```bash
# Replace <n> with the eolivelli PR number; add --merge-message <file> only when the owner gave a message file
bash .bob/skills/dse6-pr-sync/pr-sync-status.sh --merge <n>
```

Like a status run, it reads both repositories and writes nothing on GitHub. Every precondition below is checked; the
first that fails gives `MERGE=REFUSED: <the reason>` (exit code 1) and no plan:

1. gh can read datastax/cassandra (not the read-only REST mode of SAML: GitHub itself refuses the merge if the gh user
   cannot write there), and the old layout is not there.
2. `#<n>` is an open `dse6-split` PR of the series (head `dse6/…` or `dse51/…`): not the integration PR, not the preview
   PR, not the feature branch's PR against `main` (never merged by this skill).
3. Its origin PR is open, by the gh user, with its head on datastax/cassandra, and its base is exactly
   `HCD-608-dse-to-hcd2-feat`. Base a branch of the series: `merge its parent first`. Base `main`: refused, the skill
   never merges into `main`.
4. The PR's row is `DONE` (the origin branch holds the eolivelli head, same base, both labels, the same title and
   description translated): else sync it first. The feature branch is at the same commit on both repositories, and the
   PR's head contains it (so the squash has exactly the tree of the PR head).
5. GitHub says it can be merged: no conflicts (`mergeable`, state `clean`, `unstable`, `has_hooks` or, for a draft,
   `draft`); still computing: run the check again in a minute.
6. At least one approving review by someone else than the gh user (of each reviewer, the last review that approves,
   requests changes or is dismissed counts). None at all: refused.
7. The squash message passes the guard of section `#stop-text`: `MERGE=REFUSED: the squash message holds "…"` (or
   `names one of the project's own branches`) `(in the line "…")` otherwise.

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
AUTHORS=<the author emails of the PR's commits> (the squash is authored by the gh user <login> alone, with no …)
SQUASH_SUBJECT=<subject>
SQUASH_BODY_BEGIN
<body>
SQUASH_BODY_END
MERGE=READY (<k> step(s), …; every step and the full text of the consent in <dir>/plan.txt)
CONSENT=yes, merge #<n> at <head sha> into HCD-608-dse-to-hcd2-feat as plan <id>[ DESPITE <reasons>]
RUN=bash ~/.cache/dse6-pr-sync/plan-<time>-<pid>.sh <id>
```

The squash message: by default the subject is the origin PR title with ` (#<origin PR number>)`, as GitHub writes it,
and the body the summary of the PR description (its first section when it starts with a heading, else its first
paragraph), not the list of commit messages. With `--merge-message <file>`: the file's first line, and the rest. Lines
such as `Co-authored-by:`, `Signed-off-by:` or `Generated with …` are always left out; the rest must pass the guard
(precondition 7). The squash's author is the gh user (GitHub sets it); the skill never changes it. So when the PR's
commits have several authors (`AUTHORS=`), the others are not credited on datastax/cassandra: the consent says so
(`DESPITE commits by <k> authors, the squash by <login> alone`). Whether GitHub adds `Co-authored-by` lines of its own to
a squash merged through the API with an explicit message is not verified; if it does, the verification after the merge
stops the plan (`MERGE_VERIFY: the squash message has <k> attribution line(s)`), the squash being already on
datastax/cassandra: tell the owner.

The numbered steps and the long consent (`CONSENT_DETAIL=`, the form below) are in `plan.txt` (and on stdout with
`--verbose`). Show the owner the lines from `TITLE=` to `SQUASH_BODY_END` (the body word for word), then ask the
`CONSENT=` text word for word (section `#consent`).

**The long consent (`CONSENT_DETAIL=`).**

Its variants:

- everything in order:
  > Merge plan <id>: squash-merge origin PR #<m> (eolivelli #<n>, "<title>") into HCD-608-dse-to-hcd2-feat on
  > datastax/cassandra, pinned to the head <sha> of <branch>; approved at the head commit by <users>; no changes
  > requested, no unresolved review thread; checks green (<k>); no conflicts; [mark it ready for review first (it is
  > a draft); ]squash commit subject "<subject>", with the body printed above (merge method squash, by the gh user
  > <login>); then verify the squash and fast-forward eolivelli HCD-608-dse-to-hcd2-feat to it (no force); <the PRs
  > stacked on <branch> (#…) are not rebased by this plan: the next sync rebases them onto the new
  > HCD-608-dse-to-hcd2-feat (RETARGET) | no PR is stacked on <branch>>; no other PR is merged, no force-push.
  > Proceed? (yes / no)
- with a reason for caution, the line starts `Merge plan <id> DESPITE <reasons>:`
  (`the approval is only at an older commit`, `changes requested`, `<k> unresolved review thread(s)`, `failing checks`,
  `pending checks`, `commits by <k> authors, the squash by <login> alone`) and says it in place: `NOT approved at the head commit: approved only at an older commit (<user> at
  <sha>)`, `changes requested by <users>, not dismissed`, `<k> unresolved review thread(s)`, `checks FAILING (<names>)`,
  `checks PENDING (<names>)`;
- no check at all on the head: `no checks reported on the head` (not a reason for caution by itself).

Never answer for the owner, and never make the plan again to get another wording.

**The plan.**

Run the `RUN=` line exactly as printed. Its steps (section `#plan-run` for the output format and the failures):

0. preflight: the plan's age and single run, both feature branches, both head branches, both PRs (open, base the feature
   branch), and the facts of the consent again (state, title, head, reviews, review threads, checks, and the origin PRs
   with base the merged branch): any change is a `LEASE` and nothing is done;
1. for a draft origin PR: mark it ready for review (it stays so if a later step fails);
2. the merge: GitHub must say again that the PR can be merged at the same head and base, then
   `PUT repos/datastax/cassandra/pulls/<m>/merge` with `merge_method=squash`, `sha=<the head of the consent>` and the
   agreed subject and body: a push after the consent makes GitHub refuse it (`MERGE_REFUSED`, nothing merged). Prints
   `MERGED datastax/cassandra#<m> squash <sha>`;
3. the verification: origin's feature branch is the squash, its only parent the previous feature head, its tree the PR
   head's tree, its subject the agreed one, no attribution line (`SQUASH_OK …`). On a mismatch: `MERGE_VERIFY`, and
   nothing after it is done;
4. fast-forward eolivelli's feature branch to the squash (a normal push, never forced; `FEAT_FF_OK …`);
5. the report: whether GitHub deleted the merged head branch (`HEAD_BRANCH_DELETED` or `HEAD_BRANCH_KEPT`), and the base
   of every origin PR that had it as base (`CHILD #<m> base HCD-608-dse-to-hcd2-feat: retargeted by GitHub`, or
   `CHILD #<m> OPEN <branch>: not retargeted (yet)`; the skill never changes them here).

Then `MERGE_DONE …`, and when PRs were stacked on the merged one `RESTACK_NEEDED: …`, and `PLAN_DONE <id>`.

**Then.**

Report the `MERGED`, `SQUASH_OK`, `CHILD` and `RESTACK_NEEDED` lines, then run the status. Expected: the merged PR
`DONE` (`origin PR #… is merged`); every PR stacked on it, and the PRs above them, `RETARGET` (section `#retarget`: not
a `STOP`); the feature branch's row `DONE`, or with its PRs against `main` to open after the first merge
(`FEAT_ORIGIN_PR`, `FEAT_PR`, `LABEL`). The skill does not rebase the series in the merge plan: tell the owner that the
fork's PRs above the merged one must be restacked onto the new feature branch head before anything else, which the next
sync plan does with `RETARGET` on both repositories (section `#sync`, after the owner's yes). The eolivelli PR of the
merged branch stays open until the stack above it shows no `RETARGET` (section `#retarget`); the owner closes it.

Without `--verbose` the plan prints `MERGED`, `SQUASH_OK`, `FEAT_FF_OK`, `HEAD_BRANCH_DELETED` or `HEAD_BRANCH_KEPT`,
the `CHILD` lines, `MERGE_DONE`, `RESTACK_NEEDED` and `PLAN_DONE` on stdout, the rest in the log.

<a id="merge-refused"></a>
## MERGE=REFUSED

`MERGE=REFUSED: <reason> (see REFERENCE.md#merge-refused)`, exit code 1: one precondition of section `#merge` failed and
nothing was planned. Tell the user the line word for word; never work around it. The reason says what comes first (merge
the parent first, sync first, check again in a minute, the owner rebases, …). Since 2026-12-17 every `--merge` is
refused: merging into `main` on datastax/cassandra is the repository's maintainers' (section `#main-layout`).

<a id="prerequisites"></a>
## Prerequisites in detail, and a clone made before the rename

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
- `eolivelli` → `https://github.com/eolivelli/cassandra` (a trailing `.git`, or
  `git@github.com:eolivelli/cassandra.git`, is fine too)
- `origin`    → `https://github.com/datastax/cassandra` (same forms)
- The `git status` output is empty. The build always rewrites the line ends of `tools/bin/analyzecompactionlog`, so that
  file is left out of the check; never touch it. Any line: stop and ask the user. Do not stash, commit or discard their
  changes.

The skill never checks out a branch in this working tree and never creates a local branch: it pushes commits by SHA, and
the rebases of section `#retarget` happen in a separate temporary worktree under `~/.cache/dse6-pr-sync/`.

**A clone made before the rename** needs no step for this skill: the script fetches only the branches it names, each
forced into its own remote-tracking ref, and reads every SHA with `git ls-remote`. Its first run moves `origin/main` and
`eolivelli/main` from the HCD 1.2 line to the new `main` (HCD 2.0). The other stale refs of the clone
(`origin/main-5.0`, `eolivelli/main-5.0`, the local branches `main` and `main-5.0`) are never read, and the skill does
not change them. A local `main` made before the rename is the HCD 1.2 line and now has the HCD 2.0 `main` as its
upstream: never check it out or pull it. The owner may tidy such a clone once, by hand (this skill never runs these
commands, and Bob does not either), each line only where that local branch or ref exists:

```bash
git fetch origin main-4.0
git branch -m main main-4.0 && git branch -u origin/main-4.0 main-4.0
git branch -m main-5.0 main && git branch -u origin/main main
git update-ref -d refs/remotes/origin/main-5.0; git update-ref -d refs/remotes/eolivelli/main-5.0
git remote set-head origin -a
```

<a id="never"></a>
## What this skill never does

Since 2026-12-17 (section `#main-layout`): never creates, pushes, forces or targets the retired feature branch
`HCD-608-dse-to-hcd2-feat` (the plan script refuses it, `RETIRED`), never merges anything (`--merge` is refused: merging
into `main` on datastax/cassandra is the maintainers'), never closes an eolivelli PR. The points below on the feature
branch and on `--merge` hold for the layout of 2026-11-18.

- Never pushes a `dse-to-cc5*` branch (`dse-to-cc5`, `dse-to-cc5-integration`, `dse-to-cc5-split-fixes` or any other) to
  datastax/cassandra, and never opens or retargets a PR there with such a head or base: those branches hold the
  project's notes and skills and stay on eolivelli/cassandra only. The script refuses a PR with such a head or base
  (`STOP`), and the plan script refuses any such push or PR (`PRIVATE`).
- Never pushes, through the integration branch, a path outside the top-level entries of `main` and the six reader
  documents (such as the project's skills, its local configuration, the lab submodule), and never pushes a commit,
  writes a title, a description or a squash message, that names a `dse-to-cc5*` branch or holds a word of the guard
  (section `#stop-text`): no text on datastax/cassandra names the fork or its owner.
- Never writes the title or description of a merged or closed origin PR, of the feature branch's PR against `main`, of a
  PR by someone else, or of a PR outside the series; never edits a PR text on eolivelli/cassandra (there it only opens
  the feature branch's PR, with a fixed text, and adds the link comment and the labels); never comments on
  datastax/cassandra.
- Never force-pushes (`--force`, `--force-with-lease`, `+refspec`), except in these cases, always with
  `--force-with-lease=refs/heads/<branch>:<the SHA the plan read>` and only after the user's yes to the plan:
  - (a) `RESTACK`: the eolivelli head to the origin `dse6/*` or `dse51/*` branch, the preview branch
    `dse-to-hcd-server-side-preview`, or the integration branch `HCD-608-integration`, of an open origin PR authored by
    the gh user, after the author check of the eolivelli commits passed;
  - (b) `RETARGET`: the rebased stack to the `dse6/*` and `dse51/*` branches on origin and on eolivelli;
  - (c) `FEAT_FORCE_ORIGIN` or `FEAT_FORCE_EOL`: the feature branch `HCD-608-dse-to-hcd2-feat`, rebased onto `main` by
    the owner on one side, to the other side, only with `--feat-leader` given on the owner's word and after the checks
    of section `#feature-branch`.
- Never force-pushes `main`, `main-4.0`, any branch other than those, or the branch of a PR without the `dse6-split`
  label (the feature branch, under (c), aside). Never pushes the feature branch from eolivelli to datastax/cassandra,
  but to create it at a commit of `main` or to fast-forward it to a commit of `main` (`FEAT_CREATE`, `FEAT_PUSH`), or,
  with `--feat-leader eolivelli` on the owner's word, to force it after the owner's rebase (`FEAT_FORCE_ORIGIN`, (c)):
  once it holds merges, datastax/cassandra leads and eolivelli only follows. The only push to `main` is the fast-forward
  of eolivelli `main` to origin `main` (`MAIN_FF`, a normal push, refused by git if it is not a fast-forward); never to
  datastax/cassandra's `main`. Never pushes to `main-4.0` or to a branch `main-5.0`, and never deletes a branch (after a
  merge of section `#merge`, GitHub deletes the merged head branch itself when the repository is set up so).
- Never merges a PR, but one way: `--merge <n>` (section `#merge`), on the owner's request, one PR per consent, with a
  squash merge into `HCD-608-dse-to-hcd2-feat` on datastax/cassandra of an origin PR whose base is exactly that branch,
  pinned to the head SHA the owner agreed to. Never a merge commit or a rebase merge, never into `main` (the feature
  branch's PR against `main` is merged by hand at the very end), never a PR stacked on another PR's branch, never the
  preview or the integration PR, never a PR on eolivelli/cassandra, never more than one PR per plan. Otherwise the PRs
  of the series are merged by the teammates on datastax/cassandra.
- Never opens a PR without commits: the feature branch's PRs wait until it is ahead of `main`.
- Never writes to GitHub outside a plan script the user said yes to.
- Never edits, creates or closes an origin PR authored by someone else, and never pushes to an origin branch whose PR is
  merged or closed.
- Never modifies commits (no rebase, no amend) outside the `RETARGET` steps, which rebase in a temporary worktree, on a
  detached HEAD.
- Never checks out a branch, creates a local branch or changes a file in the user's working tree.
- Never targets `main-4.0` (the HCD 1.2 line) or `main-5.0` (the old name of `main`) on either repository: the base is
  the feature branch, or the lower `dse6/…` or `dse51/…` branch (or the preview branch) for a stacked PR; `main` only
  for the feature and integration branches' PRs.
- Never rebases the preview or the integration branch, and never merges their PRs; never retargets the integration PR.
- Never acts on PRs that do **not** carry the `dse6-split` label.
- Never creates the label `dse-to-hcd2` on datastax/cassandra (the owner does).
- Never turns a draft into a ready PR (a draft eolivelli PR gives a draft origin PR), but the origin PR of a merge plan
  the owner said yes to, right before its merge (section `#merge`).
- Never runs `test/`: the mock tests of `pr-sync-status.sh` are for its maintainers only (`test/README.md`).

<a id="tests"></a>
## For the maintainers: the mock tests

`test/` holds the mock tests of `pr-sync-status.sh` (`test/README.md`): for the maintainers only. Bob never runs or
reads them, and never reads `pr-sync-status.sh`.
