# Answers to Q26 — One directory listing (after A22-v2)

| | |
|---|---|
| Questionnaire | `Q26-sai-tree-check.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Collector | bob |
| Date | 2025-08-14 |
| Completeness | 1 answered / 1 total, 0 UNANSWERED |

---

### Q26 — Directory listing and reconciliation

**Answer.**

The SAI directory **does exist** under `bdp/dse-db`. The `find` command output:

```
bdp/dse-db/src/java/org/apache/cassandra/index/sai/IndexContext.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/QueryContext.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/SSTableContext.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/SSTableContextManager.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/SSTableIndex.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/StorageAttachedIndex.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/StorageAttachedIndexBuilder.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/StorageAttachedIndexGroup.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/AbstractAnalyzer.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/ArgsStringLoader.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/ByteLimitedMaterializer.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/JSONAnalyzerParser.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/LuceneAnalyzer.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/LuceneClassNameAndArgs.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/LuceneCustomAnalyzerConfig.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/NoOpAnalyzer.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/NonTokenizingAnalyzer.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/NonTokenizingOptions.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/filter/BasicResultFilters.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/filter/BuiltInAnalyzers.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/filter/FilterPipelineBuilder.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/filter/FilterPipelineExecutor.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/analyzer/filter/FilterPipelineTask.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/ByteSliceReader.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/EmptyIndex.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/IndexSearcherContext.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/MemtableTermsIterator.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/ModernResettableByteBuffersIndexOutput.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/PerIndexWriter.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/PerSSTableWriter.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/PostingList.java
bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java
```

The specific file cited in earlier answers — `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java` — **exists** at that exact path.

**Which answer was wrong:** **A22-v2 was wrong** in its Q22.04 answer stating "No such classes in DSE `bdp/` tree. The classes `IndexDescriptor` and `OnDiskFormat` do not exist under `bdp/dse-db/src/`." The SAI module is present in `bdp/dse-db/src/java/org/apache/cassandra/index/sai/...` including the `Version.java` file that defines on-disk format versions `AA` (DSE 6.8), `BA` (converged-Cassandra, never shipped in DSE), and `CA` (DSE 6.9, current).

**What the SAI `Version.java` contains (for Q22.04 context):**

| Version | On-disk format | Filename pattern | Notes |
|---------|----------------|------------------|-------|
| `AA` (6.8) | `V1OnDiskFormat` | `SAI_<component>.db` (per-sstable) or `SAI_<indexName>_<component>.db` (per-index) | DSE 6.8 format |
| `BA` | `V2OnDiskFormat` | `SAI+ba+<indexName>+<component>.db` | Converged-Cassandra format, never shipped in DSE; kept for testing/mergeability |
| `CA` (6.9) | `V3OnDiskFormat` | `SAI+ca+<indexName>+<component>.db` | DSE 6.9 current format, identical to converged-Cassandra |

**Correction for Q22.04:** A06.09's `SAI+ca+...` pattern and A16's `...-sai-idx1-Data.db` pattern — the former (`SAI+ca+...`) matches DSE 6.9's `CA` version formatter (`stargazerFileNameFormat`). The latter (`...-sai-idx1-Data.db`) appears to be from the non-DSE codebase (this repository's `BtiFormat.java`), not from DSE 6.9.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java:38-167` (Version class with AA/BA/CA definitions, filename formatters); find command output above.

**Confidence.** HIGH

**Notes.** A22-v2's statement "SAI is a separate index type with its own component naming, not covered by `TrieIndexFormat` or `BigFormat`" remains correct — SAI uses its own format version hierarchy (`AA`/`BA`/`CA`) separate from the sstable format versions (`aa`/`bb`/`ca`/`cb`/`cc` for TrieIndex, `ma`-`me` for BigFormat). The error was only in claiming the SAI classes don't exist in `bdp/`.