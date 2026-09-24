# Round 2 — instructions for the collector

Thank you for round 1. It was reviewed in `../REVIEW-ROUND1.md`; read that file first: it lists
what we could confirm, what contradicts our own code, and what was inferred instead of read.

Rules from `../README.md` still apply (no code, layouts as tables, behaviour as numbered steps).
Three additional rules for this round:

1. **Read, do not infer.** Every answer must cite the DSE file and line range you read for it. An
   answer that says "matches Apache", "by convention", "from general knowledge" or "inspection
   needed" is treated as unanswered. If you cannot find it, write `UNANSWERED` and say where you looked.
2. **"Identical to Apache 3.0.14" is a claim that needs proof.** We have proof that at least one
   layout (`DataLimits.Kind` ordinals) differs. For every serializer you call identical, list the
   enums and flag bytes it writes with their DSE values (tables), and name the Apache class you
   compared against, line range included.
3. **Resolve every contradiction we flagged** (`Q12.01`, `Q13.01`, `Q14.01`, `Q16.01`) explicitly:
   state which of your round-1 statements was wrong.

Deliver in this order: `Q12`, `Q14`, `Q13`, `Q15`, `Q16`, `Q17`, `Q18`. Answer files go to
`../answers/A12-…` etc. using the same template. For `Q13`, deliver in parts if needed
(`A13-part1.md`, `A13-part2.md`).

To help you, the Apache Cassandra 3.0.14 reference values we know are given inline in `Q13`;
your job is to give DSE's values next to them.
