# How to review like the team

Use this together with [principles.md](principles.md) (what to look for) and
[merge-readiness.md](merge-readiness.md) (when to approve).

## Order of the review

1. **Approach first.** Read the description and the overall diff before any line comment. If the
   approach is wrong (it changes query semantics, crosses layers, duplicates an existing mechanism,
   or has the wrong scope), say so in one review and stop. Line nits on a patch that will be
   rewritten waste both sides' time.
2. **Correctness and compatibility.** Check edge cases, behaviour against the base branch and the
   previous product line, concurrency, timeouts, and resource bounds.
3. **Tests and evidence.** Check that the right suites are extended, that all states and versions
   are covered, and that benchmarks are sound and their numbers believable.
4. **Readability and style.** Mark these as nits.

## How to write findings

- One finding per comment, anchored on the line. Prefix the kind when it helps: *correctness*,
  *architecture*, *complexity*, *readability*, *nit*, *suggestion*.
- Say what blocks. In the review summary, list the blocking items. Mark the rest "optional" or
  "up to you".
- When unsure, ask instead of asserting: "Is it possible that ...?", "What am I missing?".
  Reviewers here ask a lot of questions, and authors answer them.
- Give the concrete fix. For a small one, use a GitHub `suggestion` block. For a larger one, name
  the existing method, class or pattern to reuse.
- Verify a claim before posting it: read the callee, run the test, reproduce the scenario. The most
  valued comments in the sample came with a reproduction or numbers ("I reproduced this locally";
  "base walks ~1,800 blocks per call, head is ~15x faster").
- Look for an equivalent upstream (Apache) fix and point to its approach and tests.
- Ask about severity before weighing a bug: is it in released code, reachable with default config?
- When a related problem is out of scope, point it out and propose a follow-up issue rather than
  growing the PR.
- When approving, summarise what you checked ("went through every place the list changes; the
  randomized test catches it if X is removed; the Butler failures are unrelated because ...").

## Things not to do

- Do not ask for static-analysis fixes in code copied unmodified from upstream.
- Do not repeat a point the author already answered. Read the whole thread and the latest commits
  first.
- Do not paste long generated reports: reviewers ask for short, verified points.
- Do not block on taste (`var` vs explicit types, `///` vs `/** */` javadoc, comment wording).
  Rename or move-a-comment requests are nits unless the current name is actually misleading.
