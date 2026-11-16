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

It runs `pr-sync-status.sh` (status, `--plan`, `--check`, `--json`) and the plan scripts it writes, and checks
the resulting branches, PRs, labels and comments. **It never contacts GitHub.** Instead:

- two local bare repositories stand in for `eolivelli/cassandra` and `datastax/cassandra`, with the branch layout
  since the rename of 2026-11-14: `main` (the former `main-5.0`) and `main-4.0` (the HCD 1.2 line, here a history
  unrelated to `main`), no `main-5.0`; a throwaway checkout
  has them as its `eolivelli` and `origin` remotes, and runs a copy of the script with the check of the remote
  URLs left out (one scenario runs the unmodified script and expects that check to refuse the local remotes);
- `fakegh.py` stands in for `gh` and `curl`, backed by a JSON state file per scenario: the PRs of both
  repositories, their labels and comments, SAML blocking, a used-up REST budget. It accepts only the subcommands,
  flags and `--json` fields the skill uses and fails like gh on anything else;
- every command gets an environment built from a whitelist: a `PATH` with only the fake `gh` and `curl` and links
  to the local tools the script needs (no real `gh` or `curl` can be reached), its own `HOME`, no user or system git
  configuration (`GIT_CONFIG_GLOBAL`, `GIT_CONFIG_NOSYSTEM`), the C locale. All of it lives in a temporary
  directory removed at the end.

Every run of the status script is also checked to be read-only: no write call of gh, no ref moved in either bare
repository, no change of the fake GitHub state.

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

## Scenarios

| Scenario | What it covers |
|----------|----------------|
| `t_full_port` | One plan ports a stack of three levels plus a sibling (P01, P02, P04 and P06 on P02): drafts as drafts and a ready PR as ready, the `dse-to-hcd2` label, the body references rewritten, the eolivelli labels and comments; a PR ported by hand gets `ORIGIN_LABEL`; a rerun is all `DONE`, `PLAN=EMPTY`; `--json` |
| `t_check_single` | `--check` of single PRs: `WAIT` for an unsynced lower PR, a plan of one PR, `ORIGIN_LABEL` |
| `t_restack` | A middle branch rewritten on eolivelli and its uppers restacked: `RESTACK` of all three with leases; then a fast-forward `UPDATE` |
| `t_base_change` | P05 moved from P02 to P04 on eolivelli: `RESTACK+BASE` |
| `t_retarget` | The bottom PR squash-merged on origin: `RETARGET` of the stack above it on both repositories, one PR of the stack not ported yet, eolivelli `main` fast-forwarded; `--check` of a PR of the stack is `WAIT` |
| `t_retarget_conflict` | A conflict in a `RETARGET` rebase: nothing moves on either repository, the worktree is removed |
| `t_lease` | A branch moved between the plan and its run: the preflight stops; a force-push refused by its own lease |
| `t_bad_author` | A bad author in a middle PR: it is `STOP`, the PRs above it `SKIP`, the others are ported |
| `t_author_variants` | A `Co-authored-by` trailer, and git and GitHub listing different commits: `STOP` |
| `t_saml` | gh blocked by SAML on datastax: reads through curl, `PLAN=BLOCKED` with the SSO URL (or "see gh auth status" without one), `--check` `STOP`; a label-only plan still works; a used-up REST budget is exit 3 |
| `t_label_missing` | `dse-to-hcd2` missing on datastax: `ORIGIN_LABEL_MISSING`, `STOP`, never created |
| `t_eol_label_created` | `dse6-ported-to-origin` missing on eolivelli: the plan creates it, and the consent says so |
| `t_retarget_partial` | `RETARGET` when GitHub already gave the origin PR base `main` (lower branch deleted) |
| `t_fork_origin` | An origin PR matched by title with its head on a fork: only that PR stops |
| `t_closed_origin` | An origin PR closed without merge: `STOP`, and for the PR above it too |
| `t_create_fails` | `gh pr create` fails after the push: one `STEP_FAIL`, body file removed, a new plan finishes |
| `t_rerun_plan` | A plan runs only once (`PLAN_ALREADY_RUN`), an old one does not run (`PLAN_EXPIRED`), a comment posted meanwhile is not posted twice |
| `t_half_retarget` | A `RETARGET` stopped between the eolivelli push and the eolivelli base change: `OWNER` with the owner's command, then a new plan finishes; the rebased commits have the required author and committer whatever the checkout's git configuration |
| `t_two_stacks` | Two `RETARGET` stacks in one plan; both rebases run before any push |
| `t_cycle` | A cycle of bases: `STOP` for those PRs, the others proceed |
| `t_stop_in_stack` | A `STOP` PR inside a `RETARGET` stack: the consent says the owner restacks it |
| `t_merged_commits` | A PR retargeted to `main` on eolivelli while it still holds the commits of a merged origin PR: `OWNER`, nothing pushed |
| `t_guards` | Remotes that are not the GitHub repositories, gh not logged in, a usage error |
| `t_preview` | The preview branch `dse-to-hcd-server-side-preview` (main plus merges of the stack tops) and a PR stacked on it (with a lower number, so only the base orders them): ported in order, `WAIT` and then `RESTACK` of both after the owner rebuilt the preview, a `RETARGET` of the chain bottom that leaves them alone, a `STOP` when the owner changes the stacked PR's base without rebasing it, then the mirrored base change |
| `t_preview_guards` | A PR merged into the preview retargeted onto it on origin: `STOP`, and the preview is not pushed; a PR not merged into it retargeted onto it by someone else: `STOP`; the preview PR not a draft, without the title prefix, or not on `main`: `STOP`; a preview merge by another address: `STOP`; the preview shown merged on origin: nothing is synced |
| `t_dse51` | The DSE 5.1 stack (`dse51/*`, three PRs numbered out of P order) on P22, which is stacked on the preview, as on eolivelli: ported like the `dse6/*` PRs (same title, body references rewritten, label, drafts, bases) in base order, author check `OK`; a fast-forward `UPDATE`; P22 rewritten: `OWNER` for the first `dse51/*` PR (with the owner's rebase steps), `SKIP` above it, `RESTACK` of all after the owner's restack; a preview moved forward: P22 `OWNER` and the `dse51/*` PRs `SKIP`, then `RESTACK`; a preview rebuilt from `main`: P22 `STOP` (it still holds the old preview's merge commits) and the `dse51/*` PRs `SKIP`, then `RESTACK` of all after the owner's restack; a base change between two `dse51/*` branches (`RESTACK+BASE`); a `RETARGET` below the preview that leaves the `dse51/*` branches alone; in every run, PRs with head `foo/x` or `dse61/x`, or a `dse51/*` PR with base `foo/x`, are a `STOP` and are never pushed |
| `t_dse51_merged_commits` | A `dse51/*` PR given base `main` on eolivelli while it still holds the commits of the merged origin PR of the `dse51/*` branch below it (whose eolivelli PR is closed): `OWNER`, nothing pushed |
| `t_docs_root` | A root PR on `main` opened after the whole series is in sync (the documentation patch `dse6/p39-…`, the highest number, no PR below or above it): `PORT+LABEL` of that PR alone, base `main`, a draft, author check `OK`; `--check` `DONE` with no lower PR; its one commit rebuilt on the same base and force-pushed on eolivelli: `RESTACK` of that PR alone, one force-push in the consent, no other origin ref moved; a `RETARGET` after a lower PR of the series is merged on origin leaves its branches and bases alone, and on the older `main` it stays `DONE`; its commit rebuilt on the newer `main`: `RESTACK` alone again, author check `OK` with its one commit |
| `t_old_layout` | The old layout: a branch `main-5.0` pushed back on eolivelli, on origin, or on both (`main-5.0` was renamed `main` on 2026-11-14): every PR with an action and every `OWNER` is a `STOP` naming the repositories (no owner line), a `SKIP` above a former `OWNER` names its `STOP`, the `DONE` PRs stay `DONE`, an `OLD_LAYOUT:` line (on stderr for `--json`), `PLAN=EMPTY`, `--check` exits 1; a `main-5.0` with a commit of its own and a PR still on it: that PR `STOP`, the PRs above it `SKIP`, no error; `main-5.0` is never fetched; once it is removed, the status is back to normal; `main-5.0` and no `main` on eolivelli: exit 3, naming the old layout |
| `t_old_bases` | An eolivelli PR with base `main-5.0` or `main-4.0`: `STOP`, the PRs above it `SKIP`, the others still planned; an open origin PR with base `main-5.0` or `main-4.0`: `STOP`, the PRs above it `SKIP` |
| `t_merged_before_rename` | A lower origin PR merged into `main-5.0` before the rename (GitHub keeps that base): with its merge commit not in origin `main`, missing from the local repository, or none, the PR above it is a `STOP`; with it in origin `main`, the merged-commits guard sees it (`OWNER`), and the `RETARGET` of the stack above it runs onto `main` as for a PR merged into `main` |
| `t_stale_clone` | A checkout cloned before the rename: `eolivelli/main` and `origin/main` on the HCD 1.2 line, `eolivelli/main-5.0` and `origin/main-5.0`, local branches `main` and `main-5.0` tracking them: the same status as a fresh checkout, no `OLD_LAYOUT`, the remote-tracking `main` refs moved to the new `main`, a port and a `RETARGET` run, and the stale refs, the local branches and the checked-out branch are left as they were |
