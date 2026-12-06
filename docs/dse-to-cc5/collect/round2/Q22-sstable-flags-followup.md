# Q22 — SSTable capability follow-up (after A16) — version 2

**A22 was rejected** (see `../REVIEW-ROUND2.md`): Q22.01, Q22.02, Q22.03 (trie part) and Q22.05 were
answered from this repository's `BtiFormat.java`/`StatsMetadata.java`, not from DSE. Answer again,
reading **only** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java`,
`bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java`,
`bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java` and the DSE
classes they call. Every citation must start with `bdp/`. If DSE has no equivalent of a method we
named (e.g. `hasMisplacedPartitionLevelDeletionsPresenceMarker`, `hasKeyRange`, `hasUIntDeletionTime`),
say "no such method in DSE" instead of describing ours. Q22.04 (SAI) is accepted and need not be redone.

### Q22.01 — `hasImplicitlyFrozenTuples`, exact rule
Give, in words, the exact version rule DSE's `TrieIndexVersion` (and `BigVersion`) uses for
`hasImplicitlyFrozenTuples()` (A16 says "`ca` and above → true", which would make DSE's own `bb`
explicit; our reader says the opposite). Then describe what the flag changes in
`SerializationHeader` parsing (which type strings are wrapped/unwrapped) and in the row/cell
deserializer, and what DSE writes for a frozen tuple column and a frozen UDT column in a `bb`
header (exact type strings).

### Q22.02 — Matrix corrections
Re-derive `hasLegacyMinMax`, `hasAccurateLegacyMinMax`, `hasKeyRange` and the partition-deletion
marker method(s) for `bb`, `ca`, `cb`, `cc` from the code, and reconcile with the ordered field list
of A16 Q16.03 (which has no key-range field and reads the marker between `isTransient` and
`originatingHostId`). State which A16 rows were wrong.

### Q22.03 — Byte-comparable versions
Give the constant names of DSE's `ByteComparable.Version` enum, the version each trie sstable
version maps to, and a description of what the `ca+` encoding changes relative to the legacy one
(from the enum/class comments: handling of empty values, of reversed types, of variable-length
numbers, of UUID/timeuuid, of composite/clustering separators). Say whether the `ca+` encoding was
cherry-picked from the converged-Cassandra codebase (ticket/commit reference in comments).

### Q22.04 — SAI component names, from `IndexDescriptor`/`OnDiskFormat`
Give the actual component file-name patterns for SAI versions `aa` and `ca` with one real example
each (A06.09 gave `SAI+ca+…`, A16 gave `…-sai-idx1-Data.db`; one is wrong), and the list of
per-sstable and per-index component names for `ca`.

### Q22.05 — Sub-structure encodings inside `Statistics.db`
For `EstimatedHistogram`, `TombstoneHistogram`, `CommitLogPosition`, `IntervalSet`, `Slice`
(improved min/max) and the `clusteringTypes` list: the exact encoding DSE uses when reading a `cc`
file (vint vs int counts, how types are written, whether `TombstoneHistogram` uses the streaming
histogram with per-bin doubles). We will diff against our writer.
