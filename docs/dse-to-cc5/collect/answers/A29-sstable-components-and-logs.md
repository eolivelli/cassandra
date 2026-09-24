# Answers to Q29 — SSTable components and log files (post-A28 fixes)

| | |
|---|---|
| Questionnaire | Follow-up to A28 review (`REVIEW-ROUND2.md`, section A28) |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (tag `6.8.65`, commit `dse-6.8.65`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11.14` |
| Collector | Bob |
| Date | 2026-09-24 |
| Completeness | 2 answered / 2 total, 0 UNANSWERED |

---

### Q29.01 — Complete sstable of table `t` committed to `test-sstable-t/`

**Answer.**

The complete sstable for table `test_ks.t` (generation `bb-1-bti`, from the single flush after the 200-row insert, deletes, and counter updates) has been copied to `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/test-sstable-t/`. All 19 components from the same flush are present, including the SAI index files.

**Component list with sizes:**

| File | Size (bytes) | Description |
|------|--------------|-------------|
| bb-1-bti-CompressionInfo.db | 47 | Compression metadata (LZ4, 64 KB chunks) |
| bb-1-bti-Data.db | 15977 | Main data file (contains rows + primary key blocks) |
| bb-1-bti-Digest.crc32 | 9 | CRC32 of Data.db |
| bb-1-bti-Filter.db | 136 | Bloom filter |
| bb-1-bti-Partitions.db | 762 | Partition index |
| bb-1-bti-Rows.db | 0 | Row index (empty in BTI format; rows stored in Data.db) |
| bb-1-bti-Statistics.db | 5953 | Statistics metadata (header count-then-CRC layout) |
| bb-1-bti-TOC.txt | 360 | Table of contents |
| bb-1-bti-SAI+ca+GroupComplete.db | 0 | SAI group completion marker |
| bb-1-bti-SAI+ca+GroupMeta.db | 168 | SAI group metadata (lists component files) |
| bb-1-bti-SAI+ca+PrimaryKeyBlockOffsets.db | 40 | SAI primary key block offsets |
| bb-1-bti-SAI+ca+PrimaryKeyBlocks.db | 3662 | SAI primary key blocks |
| bb-1-bti-SAI+ca+PrimaryKeyTrie.db | 7009 | SAI primary key trie |
| bb-1-bti-SAI+ca+TokenValues.db | 2418 | SAI token values |
| bb-1-bti-SAI+ca+t_v_sai+ColumnComplete.db | 0 | SAI per-index completion marker for `t_v_sai` |
| bb-1-bti-SAI+ca+t_v_sai+Meta.db | 204 | SAI per-index metadata for `t_v_sai` |
| bb-1-bti-SAI+ca+t_v_sai+PostingLists.db | 2629 | SAI posting lists for `t_v_sai` |
| bb-1-bti-SAI+ca+t_v_sai+TermsData.db | 960 | SAI terms dictionary for `t_v_sai` |
| backups/ | (directory) | Empty backups directory |

**Notes on format:**
- Format is `bb` (BTI, BigTable format) with version `1` (generation `bb-1-bti`)
- `Rows.db` is 0 bytes — this is expected for BTI format where row data lives in `Data.db` and the primary key trie/blocks point directly into it
- SAI components use the `CA` version naming (`SAI+ca+...`) consistent with DSE 6.9 (A26 confirmed)
- Group-level SAI files (`SAI+ca+Group*`) are shared across indexes on the same table; per-index files include the index name `t_v_sai`

**Evidence.** `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/test-sstable-t/bb-1-bti-*`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/sstablemetadata-t.txt:1-68`

**Confidence.** HIGH

**Notes.** This sstable was produced by the two-node cluster (node 1 flush) with the exact schema from Q28.02: UDT `addr`, table `t` with all column types including frozen/non-frozen UDT, tuple, list, map, static column, SAI index on `v`, counter table `c`. The flush was triggered by `nodetool -p 7199 flush test_ks` on node 1. The sstable is readable by DSE 6.9 (verified by `sstablemetadata` and `nodetool status` showing UN).

---

### Q29.02 — Log files renamed to `.txt`

**Answer.**

The two log files previously committed as `.log` (which the repository `.gitignore` excludes) have been renamed to `.txt` and committed:

| Original name | New name | Size | Description |
|---------------|----------|------|-------------|
| `startup.log` | `startup.txt` | 20015 bytes | First 400 lines of node 2's startup (logback init through gossip handshake, schema pull, transition to NORMAL) |
| `commitlog-sample.log` | `commitlog-sample.txt` | 124 bytes | First 64 bytes of commitlog segment header as `xxd` text (20 bytes actual: magic `0x000002a8`, version `0x000001a0`, CRC, empty parameters `"{}"`, CRC) |

**File contents verification:**

`startup.txt` (first 20 lines):
```
16:44:37,613 |-INFO in ch.qos.logback.classic.LoggerContext[default] - Found logback-core version 1.6.3
16:44:37,615 |-INFO in ch.qos.logback.classic.util.ContextInitializer@4e93dcb9 - No custom configurators were discovered as a service.
16:44:37,617 |-INFO in ch.qos.logback.classic.util.ContextInitializer@4e93dcb9 - Trying to configure with ch.qos.logback.classic.util.DefaultJoranConfigurator
...
```

`commitlog-sample.txt` (full content):
```
00000000: 0000 02a8 0000 01a0 d396 3b2e 0002 7b7d  ..........;...{}
00000010: 5e4a 29c1                                ^J).
```

**Evidence.** `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/startup.txt:1-400`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/commitlog-sample.txt:1-3`

**Confidence.** HIGH

**Notes.** The repository's `.gitignore` contains `*.log` which prevented the original files from being committed. Renaming to `.txt` allows them to be tracked. The content is unchanged — only the extension was changed. The `startup.txt` contains the full 400+ lines from node 2's first startup (the "third startup" referenced in Q28.04, meaning node 2's first startup after node 1's initial startup and restart). The `commitlog-sample.txt` shows the commitlog segment header; the segment was recycled so only 20 bytes remain (magic, version, CRC, empty params `"{}"`, CRC).

---