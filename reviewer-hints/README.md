# Reviewer hints

Guidelines for agents that write or review patches for this codebase: what the human reviewers check
and when they consider a PR mergeable, i.e. knowledge that is not visible in the code itself. They are
a synthesis of the review threads of about 550 merged PRs: the last 200 (bases main, main-5.0,
main-4.0; July to December 2026) and the main-4.0 history from December 2024 to September 2026. When
older threads and recent ones disagree, the guidelines follow the recent practice.

| File | Use it when |
|---|---|
| [principles.md](principles.md) | writing a patch, and as the checklist when reviewing one |
| [subsystems.md](subsystems.md) | working in a specific area (SAI, vector, tries, UCS, streaming, ...) |
| [merge-readiness.md](merge-readiness.md) | deciding whether a PR can be approved or merged |
| [agent-pitfalls.md](agent-pitfalls.md) | before sending agent-written code or replies for review |
| [reviewing.md](reviewing.md) | reviewing someone else's PR |

The short version:

1. Results must not depend on indexes, options or node-local settings; each layer does its job.
2. Fix causes in the shared code, once; no near-duplicates, workarounds, clamps, extra knobs or
   special cases. Complexity must pay for itself.
3. One logical change per PR; upstream code untouched; ports faithful and complete.
4. Memory and time bounded by what the query asks for; no streams in production code; sound
   benchmarks for performance claims.
5. Every exit path releases resources; versions, upgrades and plugin failures are thought through,
   with an escape hatch for new behaviour.
6. Tests fail without the fix, use the existing randomized/versioned suites, and are CI-proof.
7. NEWS and docs accurate against the base branch; comments verified, not generated claims.
8. Merge with the area maintainer's approval, Butler failures explained, Sonar gate passing, CNDB/HCD
   companion PRs green, and every maintained branch covered.

## Layout

- `collect/collect.sh`: fetches the review data of merged PRs with `gh`, selected by base branch
  or from a list of PR numbers.
- `collect/main-4.0-prs.txt`: PR numbers of the main-4.0 history since 2024-12 (from git).
- `collect/BOB-PROMPT.md`: prompts for running the collection on a machine where `gh` can read
  `datastax/cassandra`.
- Raw review data (written by the script) is kept on the `reviewer-hints` branch of the eolivelli
  fork, not in this tree: `source-data/` (last 200 PRs) and `source-data-main-4.0/` (main-4.0 history):
  - `merged-prs.json`: the selected PRs.
  - `logins.tsv`: comment and review count per login, bots excluded.
  - `prs/<number>/`: `pr.json` (description), `reviews.json` (review verdicts and bodies),
    `review-comments.json` (inline comments with diff hunks), `conversation.json` (PR conversation),
    `commits.json` (commits, to see what changed after review), `threads.json` (resolved/outdated
    state of each review thread).

To refresh, rerun the collection and update the guidelines with new recurring points only.
A point belongs here if reviewers raised it in more than one PR, or if it blocked a merge. Never
name reviewers: the guidelines hold for the whole team.
