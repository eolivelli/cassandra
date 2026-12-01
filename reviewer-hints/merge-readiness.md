# When a PR is mergeable

The bot's checklist on each PR (Definition of Done, CNDB ticket, NoSpamLogger, Butler, coverage,
commit titles, license header) is assumed; this page covers what reviewers actually check.

## Approval

- At least one approval from a reviewer who knows the area; changes to shared low-level structures
  (tries, memtables, compaction, trie APIs) wait for that area's maintainer. If a named reviewer is
  unavailable, the waiver is explicit.
- The same reviewer approves the copies of a fix on different branches.
- "Changes requested" blocks until the reviewer approves again. Reviewers say what blocks ("requesting
  changes because of X; the rest is optional"): address that first.
- Nits do not block; approval with leftover nits and "up to you" suggestions is common. Reply to each.
- Risky PRs get a third reviewer; if a fix grows after approval, request re-review explicitly. A
  "quick scan, lgtm" comment is not an approval (#1548, #1519, #2225).
- Conditional approvals are common: "approved on clean CI", "after the CNDB side is done". The
  condition must be met before merging.

## CI and static analysis

- **Butler** results explained in a comment: known flaky (with ticket), timeout, or unrelated and
  passing locally (name the tests). When Butler is down, check Jenkins and say so. Unexplained
  failures stall a PR.
- **SonarQube**: the quality gate passes; high-severity issues fixed or explicitly accepted with a
  reason; coverage of changed branches checked. Not a reason to restyle upstream code or to do
  refactors outside the ticket; reviewers reject Sonar advice they disagree with, and the 0% coverage
  report on some branches is a known false alarm.
- Tests touched by the change and closely related ones run locally; say so. Some suites do not run
  on PRs (bigtable, CDC-enabled): run them locally for sstable-format or CDC changes (#1930, #2043).
- Each new unrelated failure gets its own ticket, linked in Butler; a "regression" is shown to fail the
  same way on the base branch. Flaky-test fixes are proven in the CI multiplexer (hundreds of runs)
  (#2114, #1564, #1834, #1507).
- Renaming a test loses its Butler history: do it only when it checks different behaviour (#2243).
- After an automated merge or revert, compile the tests too: `ant build` does not catch conflict
  markers in test sources (#1567).

## Cross-repository and cross-branch

- **CNDB:** changes that can affect CNDB get a companion CNDB PR that points to the CI image built from
  the PR's *last* commit, and CNDB CI passes; rebase if CNDB moved ahead. When a change cannot affect
  CNDB or HCD (test-only, internal refactoring), say so instead. HCD PRs prove no breakage where HCD
  integrates (TDE, guardrails, extensions).
- **Branches:** a fix goes to every maintained branch it applies to (main, main-5.0, main-4.0, customer
  branches when asked); CVE and dependency bumps always do. The policy changes over time: ask rather
  than assume; state the order in which the branches land.
- **CNDB bump procedure:** the CNDB PR points to this PR's CI artifact; after the merge it is
  re-pointed to the merged commit's artifact. A CNDB PR that merges early forces a new one (#1445,
  #1711). Removing or changing a hook CNDB may implement needs a green CNDB run *before* merge.
- **Reverts:** a merge that breaks CNDB or a release is reverted quickly (one approval), then
  investigated (#1462, #1510, #1765, #1567).
- **Order:** companion PRs are approved before any merges ("do not merge anything before all PRs get
  approved"); state the merge order of dependent PRs in the description.
- Breaking wire/messaging changes stay "DO NOT MERGE" until the downstream side is ready.
- Branch flow changed over time (until 2025 "main first, the core team cherry-picks to main-5.0";
  since the November 2026 rename `main` is HCD 2.x and `main-4.0` HCD 1.x): check the current
  contributing guide, do not rely on old threads (#2233). The older line gets less investment: align
  with the newer branch's approach (#2434).
- Answer in the PR whether the fix also affects DSE 6.9 or Apache (#1655, #1621).
- CI-only changes (format defaults, Jenkinsfile pointers) are announced and reverted before final
  approval; a new on-disk format may be held after approval until benchmarks and certification
  (#2122, #2306).

## Dependency and CVE bumps

- List every CVE fixed (title, description, commit), the vulnerable version range, and whether CC is
  actually affected or only aligning; prefer the latest patch release; say the release notes were
  read (#2198, #1563, #1606).
- Versions match everywhere the library ships (CNDB, HCD, plugins); CNDB CI and CC CI pass; Netty and
  similar bumps get a before/after perf run (#2063, #2205, #1606).
- Artifact coordinate changes and native artifacts split out of a library are called out (#2200,
  #1606).

## The author's side

- Answer every thread with what was done (and the commit) or why not. After a large rework, post one
  summary comment mapping each review point to its resolution.
- Push back with reasons; threads end on arguments from code, tests or measurements.
- Keep the description accurate: the template's "What is the issue" / "What does this PR fix and
  why", links to CNDB/HCD PRs, explicit behaviour changes, behaviour changes caused by merging copies.
- Commits: title starts with the ticket id; separable parts in their own commits during review; squash
  before merge, minding the final message; then one more CI pass if the squash changed anything.
- Mark the PR as draft until reviewable; a PR opened only to build a CNDB image is a draft (#1742,
  #1342). Feature PRs show it working end to end (dashboards, cluster runs, benchmark numbers) and
  diagnostic PRs show sample output (#1983, #1873, #1453).
- Off-GitHub agreements (Slack) are recorded in the PR.
- Fill the checklist; for urgent incident fixes it may be completed after review, not skipped.
- Near a branch cut, reviewers may approve with minor leftovers that go to a follow-up issue.
- Ports get a lighter review ("identical to the main PR"); say exactly what differs from the original.
