# Standing instructions for the collector (Bob) on branch `dse-to-cc5`

This file holds the collector's standing rules for the DSE 6.9 → CC5 upgrade project (owner decision 3r).

## Every time you start

1. `git pull` first (branch `dse-to-cc5`, remote `eolivelli`). The branch moves after each of your
   deliveries: reviews and new questionnaires are added by the engineering side.
2. Read `docs/dse-to-cc5/collect/REVIEW-ROUND1.md` and `REVIEW-ROUND2.md` for the verdicts on your
   previous answers. Contradicted items must be resolved in your next answer by saying which
   earlier sentence was wrong.
3. The prompt you receive names the questionnaires to answer and their order. Questionnaires live
   in `docs/dse-to-cc5/collect/` (round 1: `Q01`–`Q11`) and `docs/dse-to-cc5/collect/round2/`.

## How to answer

* Rules of `docs/dse-to-cc5/collect/README.md` apply in full. In short: **no source code** in the
  answers (not a line, not a comment); names, constants, ordinals, layouts as tables, behaviour as
  numbered steps, hex dumps and fixture files are fine.
* **Only files under `bdp/` (the DSE tree) are evidence about DSE.** This repository contains a
  different code line; its `BtiFormat.java`, `StatsMetadata.java`, `ByteComparable.java` and so on say
  nothing about DSE. A citation without the `bdp/` prefix is invalid. When a class exists in both
  trees under different names (DSE `TrieIndexFormat` vs ours `BtiFormat`), use the DSE one.
* Read the code and cite `file:line` for every answer. "Matches Apache", "by convention",
  "general knowledge" and "inspection needed" count as UNANSWERED; write `UNANSWERED` and where you
  looked instead of inferring.
* "Identical to Apache 3.0.14" is a claim that needs the enum and flag tables next to Apache's values.
* Use `docs/dse-to-cc5/collect/ANSWER-TEMPLATE.md`. The header carries the **DSE** tag and DSE
  commit you read (`6.9.25`, `aad46d0e2c…`), never a commit of this repository.
* Before committing, search your answer files for `{`, `}`, `;` at line ends, `public `, `private `,
  `return `, `import `, `new `; any hit means pasted code — rewrite it.

## Where to write, what to commit

* Answers: `docs/dse-to-cc5/collect/answers/A<nn>-<name>.md` (same number as the questionnaire;
  `-part1`, `-part2` suffixes allowed). Binary samples and dumps:
  `docs/dse-to-cc5/collect/answers/captures/`.
* Commit **only** files under `docs/dse-to-cc5/collect/answers/`, one commit per answer file, and
  push after each. Never commit anything from the DSE tree (`bdp/` is ignored on purpose).
* **Never overwrite an answer file that already has a section in a `REVIEW-*.md` file.** If you
  need to correct a reviewed answer, write a new file `A<nn>-v2-<name>.md` that lists only what
  changed and why. If a task is restarted, check whether its answer file already exists before
  writing; if it does, stop and report instead of rewriting it.
* Do not edit: `docs/dse-to-cc5/HISTORY.md`, `REVIEW-*.md`, anything under `plan/` or
  `background/`, the questionnaires, `README.md` files, or any code in this repository.

## Reminder (2026-09-24)

Two answers pasted Java snippets "for illustration". They were deleted by the reviewer. The rule has
no exceptions: describe what the code does, never show it.

## The lab submodule
`docs/dse-to-cc5/lab` is a git submodule (the lab). Initialise it with
`git submodule update --init docs/dse-to-cc5/lab`, run things inside it, but never commit inside it and
never commit the submodule pointer; only the project owner changes it. Tarballs, `ansible/artifacts/`,
`captures/` and VM state stay out of git.
