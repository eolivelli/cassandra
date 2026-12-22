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

# JSON index design: review round 1 ledger

Review of [DESIGN.md](DESIGN.md) draft 3 by four reviewers: Data API and query language (Q), tombstones, deletes and
consistency (T), compaction and storage (C), multi-datacenter (D). Findings reported by several reviewers are merged.
Status: the draft and section of DESIGN.md that address the finding.

Severity: B blocker, M major, m minor, n nit.

## 1. Document model (section 4)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| R1 | B | Lucene 9 rejects a field whose schema differs between documents: a path holding a string in one row and a number in another (or a mixed array) throws in `IndexWriter`. (Q1, C-M1) | One field per path and type, fixed schema per suffix; a type-rank doc value for sort. | draft 4, §4.1 |
| R2 | B | User field names collide with index fields (`_ts`, `a#size`, `a@idx`); `{"a.b":1}` equals `{"a":{"b":1}}`; catch-all `path\0value` is ambiguous. (Q2) | Prefix no user input can produce; Data API path escaping (`&.`, `&&`); length-prefixed catch-all terms. | draft 4, §4.1, 4.5 |
| R3 | B | Array semantics are OpenSearch's, not the Data API's: no positional paths (`a.0.b`), implicit traversal into arrays, ranges looking into arrays, nested arrays flattened. (Q3) | Data API model per path: exists, typed value at the exact path, contains terms, hash, size; elements under `p.<i>`. | draft 4, §4.3 |
| R4 | M | Index sort on `_pk` cannot be a binary doc value, and a string sort builds an ordinal map of all keys at each merge. (C-M2) | Sort on `_token` only; order same-token hits by key in the replica iterator; `IndexSortSortedNumericDocValuesRangeQuery` for token ranges. | draft 4, §4.2 |
| R5 | M | Numbers: a range on `DoublePoint` misses integers above 2^53; values beyond double range. (Q5) | Range = long range OR double range on documents without the long; define "exact integer"; reject or flag out-of-range values; list the differences from the Data API. | draft 4, §4.4 |
| R6 | M | Strings over 32,766 UTF-8 bytes are immense terms; `$vector`/`$vectorize`/`$lexical` would be flattened; EJSON wrappers not recognized. (Q9, T-M6) | Cap exact terms (prefix + hash, predicate marked inexact); reserved top-level fields; detect single-key `$` objects. | draft 4, §4.3, 6.6 |
| R7 | M | `$date` is its own type; `$uuid`/`$objectId` behave as strings. (Q10) | Date field per path; uuid/objectId on the string field with validation. | draft 4, §4.3 |
| R8 | M | Path cap: positional paths exceed 1000 quickly; which paths overflow depends on arrival order, so replicas differ; ranges, `$exists`, sort on overflowed paths miss rows. (Q16) | Catch-all terms typed and order-preserving so filters keep working; per-path overflow flag; sort on it fails explicitly. | draft 4, §4.5 |
| R9 | M | Tombstone and expired documents are live Lucene documents: negations match them; `_expire > now` as a point range builds a bitset per segment per query. (C-M10, T-m3) | Tombstones as soft deletes with `SoftDeletesRetentionMergePolicy`; expiry through doc values; "no document matches nothing" in index and matcher. | draft 4, §6.3, 7, 8.1 |

## 2. Write path, versions, durability (sections 6, 7)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| R10 | B | Equal timestamps: the indexer runs before the mutation is visible, so "read the base table" returns the old value; the read path then trusts a wrong hit. Also I/O under the trie memtable shard lock, repeated on replay. (T-B1, C-M12) | Apply Cassandra's deterministic tie-break in the index (deletion beats value; tombstone > expiring > higher local deletion time > lower TTL > larger value); store TTL and value hash/bytes; trust a hit only if timestamp, deletion time and value hash match. | draft 4, §6.2, 10.3 |
| R11 | B | Compare-then-`updateDocument` is not atomic across writers, build, streaming, purge; the refresh map can lose an entry written during a refresh. Permanent false negatives. (T-B2, C-M3) | Striped lock per key over lookup + update on every path; map entries evicted by Lucene sequence number. | draft 4, §6.3 |
| R12 | M | Row liveness must not version the document: a row marker at ts 10 does not shadow doc@5. (T-M7) | Version from the doc cell and partition/row deletions only; list the indexer inputs. | draft 4, §6.1 |
| R13 | M | Purge rule out of step with the base in both directions; a kept index tombstone can hide a row that resurrected in the base. Expired documents purge later than the base. (T-M2, C-M11) | A purgeable tombstone/expired document loses to any write; purge expired at `_expire - ttl + gc_grace`; read `gc_grace` live. | draft 4, §6.2, 7 |
| R14 | M | Lucene commit can be ahead of the commit log (periodic sync, `durable_writes=false`): after a crash the index holds writes the base lost. (T-M4, C-m5) | Record the flushed memtable generation in the commit; at startup drop newer documents and re-index those keys after replay. Or state the assumption. | draft 4, §6.5 |
| R15 | M | One bad document marks the index failed on every replica, and the rebuild fails again. (T-M6) | Per-document errors write a system-only document flagged `_unindexed`, always a candidate for the matcher; only tragic events fail the index. | draft 4, §6.6 |
| R16 | M | A failed Lucene commit fails the base flush and stops commit log recycling; the commit competes with sstable writers. (C-M6, T-M6) | Catch, persist "needs rebuild", mark failed, let the flush succeed; background commits after merges. | draft 4, §6.5, 6.6 |
| R17 | M | Lucene can block write threads: merge stalls, RAM buffer flush on the indexing thread. (C-M7) | Merge scheduler that never stalls; buffer sized so refresh drives flushes; throttle only force merges; metrics. | draft 4, §6.7 |
| R18 | m | TTL clock unspecified. (T-m2, D-F13) | `_expire > command.nowInSec()`, from the doc cell only; define legacy overflowed cells. | draft 4, §7 |
| R19 | m | Per-segment `_ts` min/max is defeated by one far-future timestamp. (T-m4) | Key term lookup with a per-segment bloom filter; or accept. | draft 4, §6.3 |
| R20 | m | Visibility bound ignores the refresh duration; no lag metric. (T-m5) | "interval + refresh duration"; lag metric. | draft 4, §6.4 |
| R21 | m | `PersistentMemoryMemtable` has no flush or replay. (C-m5) | Reject in `CREATE INDEX`. | draft 4, §2 |
| R22 | m | Flush, truncate and invalidate tasks are called per index, not per group; Lucene must be open before replay. (C-m5) | Only the document index acts; open in the group constructor. | draft 4, §3 |
| R23 | n | Partition deletion of an absent partition: delivery differs per memtable type; index work runs under the trie shard lock or per CAS retry. (T-n1, T-n4) | Tests per memtable type; include in the write-cost budget. | draft 4, §6.7, 16 |
| R24 | n | Heap buffer has no node-wide budget; JDK 22 mmap fallback; file count with one segment per second. (C-n1) | Node-wide budget; compound files for small segments; segment-count target. | draft 4, §6.7, 12 |

## 3. Index compaction, cleanup, storage (sections 8, 12)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| R25 | M | Registering merges as table operations: truncate, cleanup, major compaction, anticompaction, scrub stop them and wait; no operation type for `nodetool stop`. (C-M8) | `shouldStop` false; honour only user stop, truncate, drop, invalidate, shutdown; new operation type. | draft 4, §8.2 |
| R26 | M | "Compaction pays nothing" is false: any index disables cursor compaction; fully expired sstables are scanned by default; cleanup reads whole sstables. (C-M9) | Override the expired-sstable hook; fork change to keep cursor compaction when no group handles compaction; state the cleanup cost. | draft 4, §6, 8.4, 13 |
| R27 | m | `nodetool compact`, `garbagecollect`, `scrub` never reach an index. `forceMerge(1)` makes an oversized segment. (C-m1) | JMX operation only, or a new hook; prefer `forceMergeDeletes` or a bounded segment count. | draft 4, §8.2 |
| R28 | m | Cleanup: section 6 says UPDATE only; the cleanup deletion time must not become a tombstone document; cleanup misses documents without base data; one Lucene commit per sstable. (T-m1, C-m2) | `handles(CLEANUP)` true; hard delete; delete by token range outside owned ranges; no-op flush when clean. | draft 4, §8.3 |
| R29 | M | Truncate "delete all" erases writes that landed after the memtable switch; in-flight builds re-add discarded data. (T-M3, C-m3) | Tag documents with a memtable/flush generation; truncate deletes older generations; abort builds. | draft 4, §12 |
| R30 | m | Storage: never under `tmp` or a dot directory; deterministic directory choice; Lucene I/O errors bypass the disk failure policy; index size missing from disk accounting. (C-m6) | State each rule. | draft 4, §6.6, 12 |
| R31 | m | Drop and recreate with the same name: in-flight writers on the closed index. (T-m6) | Unique generation directory; ignore closed-writer errors of a dropped generation. | draft 4, §12 |
| R32 | n | Table of compaction behaviours the index does not see and their outcome. (C-n2) | Add to section 7. | draft 4, §7 |

## 4. Build, streaming (section 9)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| R33 | B | Reconcile then `addIndexes` leaves two documents for a key written in between. (T-B3, C-M4) | `addIndexes` first, then delete older copies of keys written live, under the key lock; searcher de-duplicates defensively. | draft 4, §9.1 |
| R34 | M | Streamed sstables are final before any index code runs, and are usually compacted away after a crash; offline restore fires no hook. The marker is not enough. (C-M5) | Track known sstable ids in the Lucene commit; at startup re-index unknown live sstables by token range. Builder commits before returning. | draft 4, §9.2 |
| R35 | M | Builds must emit tombstone documents for non-purgeable deletions. (T-M5) | Scan unfiltered data; say so. | draft 4, §9.1, 9.2 |
| R36 | m | Streamed data is readable in the base before the index has it; build must refresh before returning. (D-F8) | State the exception to invariant 2; commit and refresh in the build. | draft 4, §9.2 |
| R37 | m | Build gaps: failed sub-range leaves siblings running; `rebuild_index` must discard the manifest; "built in one pass" is not automatic; writes during a generation swap. (C-m4) | Shared stop flag, per-build directories, explicit coalescing, dual writes. | draft 4, §9.1, 9.3 |

## 5. Read path, consistency, cluster (section 10)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| R38 | M | A sort inside `expr()` is never downgraded to ONE: the checks run only on a CQL `ORDER BY`. It would wait for every contacted node with ONE semantics. "No change outside the index" is false. (D-F1) | `SelectStatement`: apply the top-K checks when the query is top-K; require `LIMIT`. | draft 4, §10.4, 13 |
| R39 | M | "Usual guarantees at QUORUM" is unreachable with the refresh lag: replica filtering protection only completes rows some replica returned. (D-F3, T-M8) | State two guarantees: a returned row always matches; a miss is bounded by the refresh interval and build windows. | draft 4, §3, 10.3 |
| R40 | M | Read-after-write for Data API clients; SERIAL point reads through the lagging index. (Q11, T-M8, D-F16) | Partition-key restricted queries bypass Lucene: read the row, apply the matcher. `"refresh": "wait_for"` in phase 1. | draft 4, §10.2, 6.4 |
| R41 | M | Sorted queries with stale sort values return a row that is in no past state's top-K; stale entries crowd out live rows and results are silently short. (T-M1, C-M11) | Replica refills by search-after until K rows survive and the next indexed key is worse than the K-th recomputed key. | draft 4, §10.4 |
| R42 | M | Full-ring top-K reaches nodes holding ranges they no longer own: deleted rows returned until cleanup; aggregations would double count. (D-F2) | Replica restricts to its natural ranges; top-K returned in key order for de-duplication; aggregations get explicit per-replica ranges. | draft 4, §10.4, 11 |
| R43 | M | Status defaults keep serving: `isQueryable` is true for every status; no durable record of a write-time failure; status not re-published after restart. (D-F4, D-F6) | Override as SAI; failure path persists "needs rebuild"; pre-join task re-publishes; define rebuild-time serving. | draft 4, §10.5, 6.6 |
| R44 | M | A replica without a plan (mixed versions, unknown class) scans the table and every row matches. (D-F5) | `CREATE INDEX` requires all nodes on a version with the class; null plan for a custom expression fails the read (fork change); top-K post-processor re-applies the matcher. | draft 4, §2, 10.4, 13 |
| R45 | M | A replica that lacks a new path index returns nothing. (D-F7) | Plan lists every path index used; replica fails if one is missing; UNKNOWN not queryable for path indexes. | draft 4, §10.1, 10.5 |
| R46 | M | Trusted hits skip the matcher even when the predicate encoding is inexact (hash collisions, big numbers, capped strings, catch-all). (Q4) | Label each predicate exact or approximate; shortcut only when all are exact; 128-bit hash. | draft 4, §10.3 |
| R47 | M | The coordinator matcher must equal the Lucene query for every operator, including analyzers; replicas only see a plain custom expression. (Q13, D-F14) | One shared evaluator; replica re-check in the searcher; property test against Lucene. | draft 4, §3, 10.1 |
| R48 | m | Replica filtering protection cost under the lag: one sequential round trip per recently changed row per silent replica; overload exception past the cache threshold. (D-F11, T-n3) | State the cost and the limits. | draft 4, §10.3 |
| R49 | m | Paging cost is not O(page size): set `supportsMultiRangeReadCommand`, define `getEstimatedResultRows`. (D-F12, C-n1) | Restate as O(page x replicas x range batches + segments). | draft 4, §10.1, 10.3 |
| R50 | m | Per-consistency-level behaviour is unspecified (EACH_QUORUM errors, ALL during builds, ONE crossing DCs, SERIAL range reads). (D-F10) | Add a table. | draft 4, §10.3 |
| R51 | m | A new datacenter is queryable before its rebuild. (D-F9) | Operator note. | draft 4, §10.5 |
| R52 | n | Search-after cursor is not snapshot-consistent; gossip payload limit with many path indexes. (D-F15, D-F17, Q8) | State both. | draft 4, §10.4, 10.5 |

## 6. Query language and Data API (sections 5, 11, 14)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| R53 | M | `$not` in the Data API is pushed down per operator, not a logical complement. (Q6) | Specify the push-down table. | draft 4, §5.2 |
| R54 | M | `_id` is not designed: typed ids, ranges, sort tie-break, relation to the partition key. (Q7) | Define the partition key encoding and the `_id` mapping. | draft 4, §5.3 |
| R55 | M | Sort order across types, array sort value, cursor contents, `skip`, Data API limits. (Q8) | Type-rank sort fields, same comparator on the coordinator, typed cursor with a "missing" marker. | draft 4, §10.4 |
| R56 | M | `expr` grammar and its interaction with other CQL restrictions are unspecified; `CustomExpression.isSatisfiedBy` returns true unless subclassed. (Q12) | Write the grammar, the limits, the CQL combination rules, the error contract. | draft 4, §5.2 |
| R57 | M | `countDocuments` is exact at the request's consistency level in the Data API. (Q14) | `SELECT count(*) ... WHERE expr(...)` on the row path; estimated count from table estimates. | draft 4, §15 |
| R58 | M | Lexical and vector: `$lexical` is one reserved field; `$match` is AND of tokens; BM25 scores cannot be recomputed on the coordinator; hybrid is two queries in the API layer. (Q15) | Path index on `$lexical`; replicas return a score column; state the per-replica statistics bias. | draft 4, §14 |
| R59 | M | Aggregations are computed from the index alone and also count permanently stale entries, not only the refresh window. (T-M2, C-M11) | Correct section 11: approximate, or verify hits against the base. | draft 4, §11 |
| R60 | m | Aggregation details: mixed-type buckets, doc-value duplicates, mergeable sketches, `shard_size`, OpenSearch response shape. (Q17) | Specify in section 11. | draft 4, §11 |
| R61 | n | Coverage table lacks positional paths, `_id`, `$not`, estimated count, `skip`, hybrid. Compact storage check on internal metadata. (Q18, T-n2) | Add rows; add the check. | draft 4, §2, 15 |

## 7. Owner decisions

| Id | Question | Decision |
| :--- | :--- | :--- |
| O1 | Array and path semantics: Data API model or OpenSearch flattening? | Data API model |
| O2 | Index ahead of the commit log after a crash | Repair at startup |
| O3 | Fork changes for compaction | Keep cursor compaction for tables whose indexes ignore compaction; JMX operation for major, no `nodetool compact` hook |
| O4 | `SelectStatement` change so that a top-K plan from `expr()` is downgraded to ONE | Follow-up; until then sorted queries are sent at ONE / LOCAL_ONE |
| O5 | Point reads bypass Lucene; `"refresh": "wait_for"` in phase 1 | Both |
| O6 | `_id` | Partition key only; the partition key may have any supported type |
| O7 | Aggregations | Approximate by default, with an option to verify against the base table |
