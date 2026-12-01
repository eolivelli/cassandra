# Pitfalls of agent-written patches

Reviewers recognise agent-generated code and comment on it. Assistance is fine and often disclosed;
it does not lower the bar. #2746 is the reference example of a large agent-written patch going
through review (four rounds): read its threads before submitting one.

## In the code

- **Working around a bug instead of reporting it.** An agent met inconsistent shared code and added
  new methods around it; reviewers called the workaround "fishy" and said it should have been
  flagged for the code owners, who fixed the cause in two lines (#2616). Stop and report.
- **Hallucinated statements in comments**, e.g. claiming a method "creates its own X" when it does not
  (#2649), or comments referring to things not in the code (#2746). Verify every factual comment.
- **Docs describing an intermediate state**: NEWS entries claiming behaviour changes the base branch
  never had (#2746). Check every claim against the base branch.
- **Copying a weak local pattern** ("I guess it is where AI got its inspiration from") (#2746).
- **Hand-rolled duplicates** of existing utilities, second code paths, special cases piling up,
  extra fields and knobs, `default` methods for convenience (#2746, #2667).
- **Defensive fallbacks and clamps** that hide bugs; new limits and properties where the query
  timeout suffices (#2746, #2801, #2616).
- **Arbitrary constants** (1024, 128) with no link to configuration or the query's limits.
- **Scope creep**: optimizations and refactorings "while here"; reviewers revert them (#2746, #2695).
- **Style from the IDE or the model**: aligned columns, one-line builders, K&R braces, 100-column
  wrapping; "does it need more human fixing before review?" (#2527).
- **Unexplained changes made "after discussion with the assistant"** (a `volatile`, a `.gitignore`
  entry) get reverted when the author cannot justify them (#2122).
- **Bad automatic conflict resolution in large ports**; reviewers check it file by file (#2122).
- **Over-engineered helpers with odd names**: an abstract tester ("the name was produced by the
  assistant") removed in review; lots of code for a fixed-seed change (#2444, #2045).
- **Leftovers**: questions to reviewers as TODOs, debug logs, commented-out code, stale annotations,
  line-number references, truncated comments, accidentally deleted tests, `.gitignore` entries for the
  assistant's own directory (#1669, #1883, #2196, #1932, #2433).
- **Plausible but wrong javadoc** (`@param` describing something else) (#1539).
- **No assistant attributions in source files** ("tests written by Copilot", "Made with …" footers),
  removed for licensing reasons; drop footers only after reviewing the output (#1342, #2273).
- **IDE-driven refactors and formatting** ("as recommended by IntelliJ", K&R braces) (#1539).

## In tests and benchmarks

- Generated benchmarks and tests nobody ran or read: one failed with `-ea`, another did not
  reproduce the ticket (#2804). Run with assertions, prove they reproduce the problem, read the
  numbers critically.
- Tests that pass without the fix (sleeps, asserting that an option is set) (#2705, #2671).

## In the conversation

- **Walls of generated text.** "I can paste my questions into the AI bot myself. This wall of text is
  very hard to read… what are those emojis?" (#2616). One or two sentences per point, with file,
  method and fix.
- **An assistant's agreement is not an argument**: it tends to agree with how the question is framed
  (#2719). "Copilot also agrees" or "after long discussion with Copilot" did not settle anything
  (#1748, #1520). Argue from code, a test or a measurement.
- Impact reports produced by an agent must say what was actually run; reviewers value reproduced
  findings over reasoning (#2746).
- Do not relay static-analysis or bot warnings without checking the access pattern (#2044).
- Reviewers use assistants too, and re-judge their output: a suggested fix can be "too pessimistic",
  a flagged bug a false positive (#2662, #2653). Treat bot comments (Copilot, review agents) on their
  merits, in both directions (#2434).
