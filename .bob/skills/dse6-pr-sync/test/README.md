<!--
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Mock test suite of the dse6-pr-sync skill

For maintainers of `pr-sync-status.sh`. This suite is not part of the skill: the skill never runs it.

It runs `pr-sync-status.sh` (status, `--plan`, `--check`, `--json`, `--body-diff`, `--merge`) and the plan scripts it
writes, and checks the resulting branches, PRs, labels, comments, titles and descriptions, and merges. **It never
contacts GitHub.** Instead:

- two local bare repositories stand in for `eolivelli/cassandra` and `datastax/cassandra`, with the branch layout
  since the rename of 2026-11-14: `main` (the former `main-5.0`) and `main-4.0` (the HCD 1.2 line, here a history
  unrelated to `main`), no `main-5.0`; and the layout of 2026-11-18: the feature branch `HCD-608-dse-to-hcd2-feat`
  on eolivelli at `main` (the skill creates it on datastax), the target of the series, into which the scenarios
  squash-merge the origin PRs; and the layout of 2026-12-17 (the script's `FEAT_RETIRED=yes`): the feature branch
  retired, the series on `main`. The scenarios of the feature layout (`Env(name)`, the default) run a copy of the
  script with `FEAT_RETIRED` emptied; the `t_main_*` scenarios (`Env(name, layout='main')`) run it as it is, with the
  retired branch on eolivelli at `main` or (`feat_on_fork=False`) on neither repository; a throwaway checkout
  has them as its `eolivelli` and `origin` remotes, and runs a copy of the script with the check of the remote
  URLs left out (one scenario runs the unmodified script and expects that check to refuse the local remotes);
- `fakegh.py` stands in for `gh` and `curl`, backed by a JSON state file per scenario: the PRs of both
  repositories, their labels and comments, SAML blocking, a used-up REST budget; for the merges, the reviews of an
  origin PR, its review threads and the commits of an eolivelli PR, in pages (the two GraphQL queries the skill sends;
  `commits_page` makes a page smaller), the check runs and commit statuses of a
  commit, whether a PR can be merged, `gh pr ready`, and the squash merge through the API (pinned to a head SHA,
  refused with HTTP 409 when the head moved, the head branch deleted and the PRs on it given the merged PR's base, as
  a repository set up so does), and the title and body edits of an origin PR (`gh pr edit --title --body-file`,
  recorded in order). It accepts only the subcommands, flags, API paths and `--json` fields the skill uses and fails
  like gh on anything else, and refuses, like GitHub, a PR without commits;
- every command gets an environment built from a whitelist: a `PATH` with only the fake `gh` and `curl` and links
  to the local tools the script needs (no real `gh` or `curl` can be reached), its own `HOME`, no user or system git
  configuration (`GIT_CONFIG_GLOBAL`, `GIT_CONFIG_NOSYSTEM`), the C locale. All of it lives in a temporary
  directory removed at the end.

Every run of the status script (`--body-diff` and `--merge` included) is also checked to be read-only: no write call
of gh (no `gh api --method`, no GraphQL mutation), no ref moved in either bare repository, no change of the fake GitHub
state.

The scenarios run the status script with `--verbose` (the full output: the table, every step, the long consent as
`CONSENT_DETAIL=`, every text), which their checks read, and the plan scripts with their plan id and `--verbose`; a
plan file a scenario changes on purpose is run with its new hash as the plan id. The default, compact output (the
summary, the short consent, the files of the run directory, the plan script's few lines) is checked by
`t_compact_series`, `t_plan_id`, and compact runs in `t_saml`, `t_label_missing`, `t_half_retarget`, `t_old_layout`,
`t_feat_create_guards`, `t_private_guard`, `t_merge_happy` and `t_merge_old_approval`; `t_skill_files` checks the size
of `SKILL.md`, the section of `REFERENCE.md` that each kind of `STOP` text names, and that every section named by the
script, by `SKILL.md` or by an output of the run exists. Every short consent the suite sees is checked against its
plan file: the writes counted from the plan's commands (force-pushes, base changes, texts, new PRs, fills, other
pushes, labels, on each repository, and the label created), the `not touched` PRs of the long text, and its plan id
(the RUN line's, the file's hash); a merge's short consent against its head, its long text and the draft state.

## Running

From the root of the checkout:

```bash
python3 -I .bob/skills/dse6-pr-sync/test/test.py
```

It takes a few minutes and ends with one line, `PASS: <k> check(s) in <s> scenario(s)` (exit code 0) or
`FAIL: …` with the failed checks and crashed scenarios (exit code 1). Options:

- `t_restack t_retarget …`: run only those scenarios;
- `--keep`: keep the temporary directory (its path is printed), to look at the generated plans and repositories;
- `--work-dir DIR`: work in `DIR`, which must be missing or empty, and keep it.

Requires Python 3.7 or newer (standard library only), git 2.28 or newer, jq, bash 4.3 or newer, and GNU coreutils
and findutils (`date -d`, `find -delete`), as the skill itself does.

## Limits of the fakes

- `--jq` filters run with the system `jq`, while gh runs its own engine (gojq): a filter that works only in one of
  them is not caught here.
- GitHub updates a PR's head a few seconds after a push; the fakes update it at once, so that delay (which the
  script reports as `GitHub has not caught up`) is not tested.
- The SAML error text is modelled on what gh prints (first sentence, then the SSO URL); its exact layout may differ.
- GitHub computes `mergeable` in the background and may say `null` for a while; the fake answers at once (the value
  is set by the scenario). The fake merges only a head that contains its base (the skill refuses any other), and
  computes no conflicts: a scenario sets `mergeable` to false instead.
- The fake lists a commit's authors as git records them (the author, then the `Co-authored-by` emails), as GitHub
  does; a scenario sets other ones with `gh_authors`. Whether GitHub adds `Co-authored-by` lines to a squash merged
  through the API with an explicit message is not known: `merge_coauthors` makes the fake add them.
- The fake ignores the cursor of the commits query and walks the pages itself, as gh does with `--paginate`; it models
  no limit of GitHub on a PR's commit list (a scenario sets `gh_total` for a list shorter than GitHub's count).
- The scenarios run in the C locale; `t_author_email_re` alone checks the author email pattern in C.UTF-8 too.

## Scenarios

| Scenario | What it covers |
|----------|----------------|
| `t_full_port` | One plan creates the feature branch on datastax and ports a stack of three levels plus a sibling (P01, P02, P04 and P06 on P02): drafts as drafts and a ready PR as ready, the `dse-to-hcd2` label, the description translated (a reference to a PR the same plan ports filled in at the end), the eolivelli labels and comments; a PR ported by hand gets `ORIGIN_LABEL`; a rerun is all `DONE`, `PLAN=EMPTY`; `--json` |
| `t_check_single` | `--check` of single PRs: `WAIT` for an unsynced lower PR, a plan of one PR, `ORIGIN_LABEL` |
| `t_restack` | A middle branch rewritten on eolivelli and its uppers restacked: `RESTACK` of all three with leases; then a fast-forward `UPDATE` |
| `t_base_change` | P05 moved from P02 to P04 on eolivelli: `RESTACK+BASE` |
| `t_retarget` | The bottom PR squash-merged on origin: `RETARGET` of the stack above it on both repositories, one PR of the stack not ported yet, eolivelli `main` fast-forwarded; `--check` of a PR of the stack is `WAIT` |
| `t_retarget_conflict` | A conflict in a `RETARGET` rebase: nothing moves on either repository, the worktree is removed |
| `t_lease` | A branch moved between the plan and its run: the preflight stops; a force-push refused by its own lease |
| `t_bad_author` | A bad author in a middle PR: it is `STOP`, the PRs above it `SKIP`, the others are ported |
| `t_author_variants` | A `Co-authored-by` trailer, and git and GitHub listing different commits: `STOP` |
| `t_author_pages` | GitHub's commit list of a PR read in three pages (the fake's `commits_page` = 2, five commits): author check `OK`; a page that fails: exit code 3, no partial list used; GitHub listing fewer commits than it counts: `STOP` |
| `t_ibm_authors` | A middle PR with commits by two authors at `ibm.com` (one with the domain in capitals): author check `OK`, the PRs above it ported too, the authors kept on origin |
| `t_author_lookalikes` | Author emails not at `ibm.com` (`someone@example.com`, `x@us.ibm.com`, `x@ibm.com.example.org` and `x@IBM.COM.example.org`, `x@IBM.com.`, `x@notibm.com`, `x.ibm.com@example.com`, `@ibm.com`, `a@b@ibm.com`, a space, a tab, an empty email), a tab inside an email at `ibm.com` followed by a co-author not at `ibm.com` (shown as `<TAB>`, the co-author not hidden), and a co-author at `ibm.com` on a commit by the owner: each a `STOP` with `BAD AUTHORS` on both the git and the GitHub side, the PR above one `SKIP`, a good PR next to them ported |
| `t_author_github_side` | GitHub listing other authors than git (the fake's `gh_authors`): no email, no author, a second author without a trailer, another email, an email with a newline, a co-author without email: `STOP` with `BAD AUTHORS: git: none; GitHub: …`; a tab in the git email while GitHub lists a clean one: `BAD AUTHORS: git: …; GitHub: none` |
| `t_author_email_re` | The author email pattern of the script gives the same answer in awk, bash and jq, in the C and the C.UTF-8 locales, for good addresses and for look-alikes, non-ASCII letters, invisible and control characters; a final newline fails in jq |
| `t_retarget_ibm_authors` | A `RETARGET` of a stack whose PRs have commits by another author at `ibm.com`: each guard of the rebase on a plan changed on purpose (an author changed, another committer, an author pattern refusing the reviewer) is a `REBASE_BAD` with nothing written; then every rebase `REBASE_OK`, each rebased commit keeps its author (name and email), all committed by the owner whatever the checkout configures or the environment says (`GIT_COMMITTER_*`, `GIT_AUTHOR_*`) |
| `t_saml` | gh blocked by SAML on datastax: reads through curl, `PLAN=BLOCKED` with the SSO URL (or "see gh auth status" without one), `--check` `STOP`; a label-only plan still works; a used-up REST budget is exit 3 |
| `t_label_missing` | `dse-to-hcd2` missing on datastax: `ORIGIN_LABEL_MISSING`, `STOP`, never created |
| `t_eol_label_created` | `dse6-ported-to-origin` missing on eolivelli: the plan creates it, and the consent says so |
| `t_retarget_partial` | `RETARGET` when GitHub already gave the origin PR base `main` (lower branch deleted) |
| `t_fork_origin` | An origin PR matched by title with its head on a fork: only that PR stops |
| `t_closed_origin` | An origin PR closed without merge: `STOP`, and for the PR above it too |
| `t_create_fails` | `gh pr create` fails after the push: one `STEP_FAIL`, body file removed, a new plan finishes |
| `t_rerun_plan` | A plan runs only once (`PLAN_ALREADY_RUN`), an old one does not run (`PLAN_EXPIRED`), a comment posted meanwhile is not posted twice |
| `t_half_retarget` | A `RETARGET` stopped between the eolivelli push and the eolivelli base change: `OWNER` with the owner's command, then a new plan finishes; the rebased commits keep their author and have the owner as committer whatever the checkout's git configuration |
| `t_two_stacks` | Two `RETARGET` stacks in one plan; both rebases run before any push |
| `t_cycle` | A cycle of bases: `STOP` for those PRs, the others proceed |
| `t_stop_in_stack` | A `STOP` PR inside a `RETARGET` stack: the consent says the owner restacks it |
| `t_merged_commits` | A PR retargeted to `main` on eolivelli while it still holds the commits of a merged origin PR: `OWNER`, nothing pushed |
| `t_guards` | Remotes that are not the GitHub repositories, gh not logged in, a usage error |
| `t_preview` | The preview branch `dse-to-hcd-server-side-preview` (main plus merges of the stack tops) and a PR stacked on it (with a lower number, so only the base orders them): ported in order, `WAIT` and then `RESTACK` of both after the owner rebuilt the preview, a `RETARGET` of the chain bottom that leaves them alone, a `STOP` when the owner changes the stacked PR's base without rebasing it, then the mirrored base change |
| `t_preview_guards` | A PR merged into the preview retargeted onto it on origin: `STOP`, and the preview is not pushed; a PR not merged into it retargeted onto it by someone else: `STOP`; the preview PR not a draft, without the title prefix, or not on `main`: `STOP`; a preview merge by another author at `ibm.com`: author `OK`; a preview merge by another address: `STOP`; the preview shown merged on origin: nothing is synced |
| `t_dse51` | The DSE 5.1 stack (`dse51/*`, three PRs numbered out of P order) on P22, which is stacked on the preview, as on eolivelli: ported like the `dse6/*` PRs (same title, body references rewritten, label, drafts, bases) in base order, author check `OK`; a fast-forward `UPDATE`; P22 rewritten: `OWNER` for the first `dse51/*` PR (with the owner's rebase steps), `SKIP` above it, `RESTACK` of all after the owner's restack; a preview moved forward: P22 `OWNER` and the `dse51/*` PRs `SKIP`, then `RESTACK`; a preview rebuilt from `main`: P22 `STOP` (it still holds the old preview's merge commits) and the `dse51/*` PRs `SKIP`, then `RESTACK` of all after the owner's restack; a base change between two `dse51/*` branches (`RESTACK+BASE`); a `RETARGET` below the preview that leaves the `dse51/*` branches alone; in every run, PRs with head `foo/x` or `dse61/x`, or a `dse51/*` PR with base `foo/x`, are a `STOP` and are never pushed |
| `t_dse51_merged_commits` | A `dse51/*` PR given base `main` on eolivelli while it still holds the commits of the merged origin PR of the `dse51/*` branch below it (whose eolivelli PR is closed): `OWNER`, nothing pushed |
| `t_docs_root` | A root PR on `main` opened after the whole series is in sync (the documentation patch `dse6/p39-…`, the highest number, no PR below or above it): `PORT+LABEL` of that PR alone, base `main`, a draft, author check `OK`; `--check` `DONE` with no lower PR; its one commit rebuilt on the same base and force-pushed on eolivelli: `RESTACK` of that PR alone, one force-push in the consent, no other origin ref moved; a `RETARGET` after a lower PR of the series is merged on origin leaves its branches and bases alone, and on the older `main` it stays `DONE`; its commit rebuilt on the newer `main`: `RESTACK` alone again, author check `OK` with its one commit |
| `t_old_layout` | The old layout: a branch `main-5.0` pushed back on eolivelli, on origin, or on both (`main-5.0` was renamed `main` on 2026-11-14): every PR with an action and every `OWNER` is a `STOP` naming the repositories (no owner line), a `SKIP` above a former `OWNER` names its `STOP`, the `DONE` PRs stay `DONE`, an `OLD_LAYOUT:` line (on stderr for `--json`), `PLAN=EMPTY`, `--check` exits 1; a `main-5.0` with a commit of its own and a PR still on it: that PR `STOP`, the PRs above it `SKIP`, no error; `main-5.0` is never fetched; once it is removed, the status is back to normal; `main-5.0` and no `main` on eolivelli: exit 3, naming the old layout; with the feature branch's row a `STOP` for its PRs after a merge, `PLAN=EMPTY` (no step of the branch either) |
| `t_old_bases` | An eolivelli PR with base `main-5.0` or `main-4.0`: `STOP`, the PRs above it `SKIP`, the others still planned; an open origin PR with base `main-5.0` or `main-4.0`: `STOP`, the PRs above it `SKIP` |
| `t_merged_before_rename` | A lower origin PR merged into `main-5.0` before the rename (GitHub keeps that base): with its merge commit not in origin `main`, missing from the local repository, or none, the PR above it is a `STOP`; with it in origin `main`, the merged-commits guard sees it (`OWNER`), and the `RETARGET` of the stack above it runs onto `main` as for a PR merged into `main` |
| `t_layout_bases` | The layout of 2026-11-18: origin PRs on `main` (P01, the preview, P39) while their eolivelli PRs are on the feature branch: `BASE` in the plan after the creation of the feature branch, counted as moved in the consent; the same PRs, open, on the feature branch afterwards (no close and reopen); a PR of the series still on `main` on eolivelli: `OWNER` with the retarget command; a PR with base the integration branch: `STOP` |
| `t_feat_direction` | The direction rule of the feature branch: created at eolivelli's commit; eolivelli ahead with a commit of its own: `STOP`, never pushed, a new PR on it `SKIP`; eolivelli moved onto a newer `main`: `FEAT_PUSH`, a fast-forward, with a PORT onto it in the same plan; `--feat-leader` with nothing diverged: `STOP`; with `--check`: usage error; diverged after a merge on origin: `STOP` naming the option; `--feat-leader eolivelli` with the merge missing there: `STOP`; on a real rebase: `FEAT_FORCE_ORIGIN` with lease, a PR needing the branch `SKIP` until the next plan; `--feat-leader origin`: `FEAT_FORCE_EOL`; a later merge: `FEAT_FF` |
| `t_feat_create_guards` | The feature branch missing on eolivelli, or with a commit not in origin `main`: `STOP`, the PRs on it `STOP` or `SKIP`, never created on datastax; the other PRs still synced |
| `t_feat_pr` | The feature branch's PR against `main`: `DONE` with "not yet possible, level with main" and no PR while level with `main`; after the first merge (origin `main` moved too): `FEAT_FF+FEAT_ORIGIN_PR+MAIN_FF+FEAT_PR+LABEL`, the branch steps before the `RETARGET` pushes, its PRs last; both PRs drafts on `main` with the title, the labels, the link comment, a public body; eolivelli `main` fast-forwarded; then `DONE` with both PRs in the row |
| `t_feat_pr_stop` | The feature branch's origin PR by someone else: its row `STOP`, said in the consent, but its fast-forward still in the plan, so the `RETARGET` of the stack above the merged PR runs |
| `t_feat_main_ahead` | Eolivelli `main` with a commit of its own after the first merge: the row a `STOP` for its eolivelli PR only, its `FEAT_FF` kept in the plan, the `RETARGET` of the stack runs to the end |
| `t_feat_rebase_stale` | The feature branch rebased onto a newer `main` on eolivelli with `--feat-leader eolivelli`: a consent with the force alone; a PR on the feature branch still holding the old squash is an `OWNER` with the restack steps |
| `t_integration` | The integration branch: `PORT` of its draft PR on `main` (title, rewritten body, label), `RESTACK` with lease when regenerated, left alone by a `RETARGET`; `STOP` when its origin PR is retargeted or merged, its eolivelli PR not a draft, or it changes a path outside what it may carry (`.bob/`, a top-level file not in `main`, a plan note, the lab submodule), and then not pushed; a reader document is fine |
| `t_integration_main` | The integration branch built on a commit of origin `main` newer than eolivelli's (not the newest), while the feature branch's row stops for its PRs: the integration PR a `STOP` saying so, `MAIN_FF` still in the plan; then the integration PR ported with its own commit only |
| `t_preview_after_merge` | A single-commit PR merged into the preview, squash-merged into the feature branch: the preview and the PR stacked on it are not stopped, and `DONE` after the plan |
| `t_private_guard` | `dse-to-cc5*` branches: a PR with such a head or base, or whose body names one (also as `eolivelli/…`, `origin/…`, in a URL, at the end of a sentence), is a `STOP`, a long body with the name in its first line too, and so is a commit message naming one (a body naming the path `docs/dse-to-cc5/` is not); a body changed after the plan to name one stops the plan script before the PR is opened, nothing of them on datastax; the plan script refuses a push, and a PR base, naming one (`PRIVATE`), before writing |
| `t_stale_clone` | A checkout cloned before the rename: `eolivelli/main` and `origin/main` on the HCD 1.2 line, `eolivelli/main-5.0` and `origin/main-5.0`, local branches `main` and `main-5.0` tracking them: the same status as a fresh checkout, no `OLD_LAYOUT`, the remote-tracking `main` refs moved to the new `main`, a port and a `RETARGET` run, and the stale refs, the local branches and the checked-out branch are left as they were |
| `t_merged_into_parent` | An origin PR squash-merged into its parent's branch, not the feature branch: the parent is a `STOP` (no `RESTACK` that would drop the squash), the merged PR's fork PR and the PR above it `STOP`, `PLAN=EMPTY`; after the re-land on eolivelli (the merged PR under a new branch with a new fork PR keeping the old title, the PR above retargeted to it, the old fork PR closed) the parent stays `STOP` while origin still holds the squash (found on origin by its base); once the owner drops it there, the old PR is absent, the parent `DONE`, the new PR `PORT+LABEL`, the PR above `BASE`; the plan ports it and a rerun is all `DONE` |
| `t_merged_into_parent_retarget` | The same merge into a parent branch, then the bottom PR merged into the feature branch: the parent is a `STOP` instead of a `RETARGET` (the rebased head would drop the squash), nothing pushed to it |
| `t_move_to_bottom` | A PR moved from the middle of a stack to its bottom on eolivelli (P03 under P04, P05 and P06): the moved PR, the PR now above it and the PR that was above it `RESTACK+BASE`, the other `RESTACK`, no `STOP`; the preview (a lower PR number, merging the top) is restacked first, and the moved PR's push and base change come before the push of its old base branch, which now holds it; a hook of the origin repository checks after every push that no open origin PR has its head in its base (which GitHub would mark merged), and once more after the last base change, and catches it when such a push is made by hand; origin mirrors eolivelli with the new bases, a rerun is all `DONE` |
| `t_merge_happy` | `--merge` of a draft PR with a stacked child: the check and consent with every fact, the squash body from the summary section of the description without its trailers, the draft marked ready before the merge, one PUT merge (squash, pinned to the head SHA), the squash on the previous feature head with the PR head's tree, the fork's feature branch fast-forwarded, the head branch deleted and the child retargeted by GitHub and reported, `RESTACK_NEEDED`; the next status shows the merged PR `DONE` and the stack above `RETARGET` (no `STOP`), a sync plan makes all `DONE`; then `--merge` of the feature branch's PR and of the merged PR refused |
| `t_merge_refusals` | `--merge` refused, nothing planned: a PR whose base is its parent's branch (`merge its parent first`), the integration PR, a PR not of the series, usage errors (no number, with `--feat-leader`, a missing message file), no approval (also with only the author's own), conflicts, mergeability not computed yet, the PR not synced (`UPDATE`), the feature branches differing, gh blocked by SAML; also the mergeable states `behind` and `blocked` and an origin PR on `main` |
| `t_merge_old_approval` | The approval only at an older commit, a request for changes and an unresolved thread on a ready PR: the consent starts `DESPITE …` and says each in words; the owner's message file (subject and body, trailers dropped); no ready step; merged after the yes |
| `t_merge_checks` | Failing, pending and missing checks: the consent says `checks FAILING (…)`, `checks PENDING (…)` or `no checks reported on the head`; merged after the yes despite failing checks; an older merge plan of the same PR then stops on its lease |
| `t_merge_head_moved` | A review added after the consent, and a push to the origin head branch after the consent: the preflight stops (`LEASE`); a push right before the merge: the merge pinned to the head is refused (`MERGE_REFUSED … Head branch was modified … Nothing was merged.`); nothing merged, neither feature branch moved |
| `t_merge_verify_mismatch` | A squash whose tree is not the PR head's: `MERGE_VERIFY`, the plan stops, the fork's feature branch is not fast-forwarded and nothing after it runs |
| `t_merge_authors` | `--merge` of a PR with commits by two authors at `ibm.com`: `AUTHORS=` names both, the consent says `DESPITE commits by 2 authors, the squash by <login> alone`; GitHub adding a `Co-authored-by` line to the squash (the fake's `merge_coauthors`): `MERGE_VERIFY`, the fork's feature branch not fast-forwarded |
| `t_merge_children` | A repository that keeps merged branches: two children keep their base and are reported so, `RESTACK_NEEDED` names them; the next status shows both stacks `RETARGET`, and the sync plan gives the children base the feature branch on origin; then all `DONE` |
| `t_body_refresh` | `BODY`: a description and a title changed on the fork rewritten on origin, translated (a fork PR closed after its origin PR was merged, a PR not on origin yet as "a later PR" (`the PR #81` too), a PR the same plan ports filled in at the end (also in the text of a `PORT`), a number with a leading zero, `ported from` and `fork PR` removed, pull, branch and comparison URLs translated, a link to a branch not on origin reduced to its text); `--body-diff` with the diffs, the text of the `PORT` and the summary; the `BODY` steps after the `PORT`, the consent counting the descriptions after the pushes; a merged origin PR never rewritten; a rerun `DONE` and `PLAN=EMPTY`; `--check` of a title-only change; a `--check` translating a PR it does not read, found on origin by its title; CRLF, trailing blanks and blank lines at the end on origin: no `BODY`; the origin or the fork text edited after the plan (`LEASE`), the plan's text file tampered with (`PUBLIC`, `PRIVATE`): nothing overwritten; SAML: `BLOCKED` |
| `t_body_guard` | The guard: the fork named in the prose (the PR `STOP` naming the line, nothing planned, `BODY_REFUSED` in `--body-diff`), a project branch (also in a URL), `ported from` and `fork PR` left over, a number that is no PR of the fork or too long, a closed fork PR never merged on origin, a PR whose origin PR was closed without merge, a closed fork PR said to be closed (after or before the reference, as a number or a URL), a number glued to a word, a link to a PR not on origin yet, a plain, angle-bracket or reference-style link to a branch not on origin, a fork URL with a fragment, every word of the guard list (read from the script, in several spellings and cases, and a phrase split by a line break), a title, a title and a description longer than GitHub keeps; a new text above the refused PR: no `BODY`; no refusal for words that only contain one of them, the documents' path or an open PR said closed; a plan while a PR is refused writes the other PR's text only; a `PORT` refused before its push |
| `t_body_foreign` | An origin PR by someone else: `DONE` while its text matches, `STOP` once the fork's text changes, nothing written; a text that differs only by the number of a PR the same plan opens: no `BODY` for it, then a `STOP` |
| `t_body_with_restack` | `RESTACK+BASE+BODY` with another PR's `BODY` and the integration PR's `BODY` in one plan: every `BODY` step after the pushes and base changes; then all `DONE`; after a merge, the feature branch's PR against `main` changed on the fork: never copied |
| `t_merge_message_guard` | `--merge` refused for a message file naming the fork, a project branch or a word of the guard list; a trailer dropped, not refused; an origin description out of sync (it names the fork): refused until a sync |
| `t_compact_series` | A stack of 40 PRs ported, then restacked with all 40 descriptions changed, with the default output: the summary of each plan within 12 lines whatever the number of PRs (and, here, 3 000 bytes: the group and text lines grow with the number of PRs), the PRs grouped by `NEXT` on one line, the texts on one line; the short consent's counts and its plan id (the RUN line's, the plan file's hash); `status.txt`, `plan.txt` and `texts.txt` with every row, step and text; the plan script's two lines, the new PRs named in the last one, every step in its log; `--body-diff` without diffs |
| `t_plan_id` | A plan file changed after the consent, a wrong plan id, no plan id: `PLAN_CHANGED`, nothing written, the plan not marked as run; run as printed: two lines; a failing step: three lines, the `STEP_FAIL` naming its section of `REFERENCE.md`, the command's error in the log; a `STOP` with its section and the PRs above it on one `SKIP` line; `SEE=` of `--check` |
| `t_main_port` | The layout of 2026-12-17: a PR on `main` and a leftover PR on the retired feature branch: the row `RETIRED` (eolivelli still has the branch), no `STOP`, the leftover `OWNER` with the retarget to `main`, the other `PORT+LABEL` with base `main` (a draft, the label, the same title, the fork PR labelled), no write naming the feature branch in the plan, nothing of it on datastax; then `DONE` and `PLAN=EMPTY`, `--check` `DONE`; a fork head moved forward: `UPDATE`; rewritten: `RESTACK` with its force in the consent; origin `main` moved: still `DONE`; the PR rebased onto it: `STOP` (`MAIN_FF`, section `main-layout`) and the row `MAIN_FF` alone, then `RESTACK`; a description changed: `BODY`; the leftover retargeted to `main` by the owner: `PORT+LABEL`, then all `DONE` |
| `t_main_feat_absent` | The retired branch on neither repository: `RETIRED`, no `STOP`, `PORT+LABEL`; a branch of that name back on datastax: the row `STOP` (section `stop-feature`), the PR still ported, the branch never written, the consent naming the row as not touched |
| `t_main_retarget` | A lower PR on `main` merged into `main` on datastax by the maintainers: its row `DONE` (closing the fork PR is the owner's), the PR above it `RETARGET` onto origin `main` with `MAIN_FF` right after the rebase and before the pushes and base changes; eolivelli `main` level with origin, the upper PR on `main` on both repositories; then all `DONE` |
| `t_main_merged_cleanup` | A PR merged into `main` on datastax, nothing above it: `DONE`, and a plan of `MAIN_FF` alone; then `RETIRED`, `PLAN=EMPTY` |
| `t_main_merged_leftover` | A fork PR still on the retired branch whose origin PR is merged (its merge in origin `main`): `DONE`, not `OWNER`; the PR above it `RETARGET` onto `main` with `MAIN_FF`; then all `DONE` |
| `t_main_stale` | A PR on `main` whose commit's change is already in origin `main` under another SHA: `OWNER`, nothing planned |
| `t_main_refusals` | The layout of 2026-12-17: `--merge` refused for a PR on `main` (the maintainers merge), a stacked PR and a PR on the retired branch, nothing merged; `--feat-leader` refused with exit code 2 (status, `--plan`, `--json`) |
| `t_skill_files` | `SKILL.md` within 200 lines and 8 192 bytes, saying never to read the script or the tests; the section each kind of `STOP` text names (`row_anchor` on a table of texts); the ids of `REFERENCE.md` distinct; every section named by the script (`row_anchor` and the literal ones), by `SKILL.md` and by the outputs of the run exists |
