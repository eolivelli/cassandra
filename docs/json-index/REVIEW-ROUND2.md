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

# JSON index design: review round 2 ledger

Review of [DESIGN.md](DESIGN.md) draft 4 by five reviewers: Data API and query language (Q2), tombstones, deletes and
consistency (T2), compaction, build and storage (C2), multi-datacenter (D2), Lucene internals and performance (L2).
Findings reported by several reviewers are merged; the reviewer ids are in brackets. Data API behaviour was checked
against the source of `stargate/data-api`, Lucene behaviour against the 9.8.0 sources, Cassandra behaviour against
this tree.

Severity: B blocker, M major, m minor, n nit. Status: the draft and section of DESIGN.md that address the finding.
Where draft 5 chose another fix than the one the reviewers proposed, the Fix column says so.

## 1. Read path and coordinator (sections 3, 10, 13)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| S1 | B | The JSON column is not among the queried columns: a custom expression does not add its column to the column filter, so with a projection that excludes it (`SELECT pk, title … WHERE expr(…)`) the replica and the coordinator run the matcher on a row without the JSON value and drop every row. (T2-1) | Fork change, phase 1: a custom index expression adds its target column to the queried columns; the replica reads candidates with that filter. Test with a projection on flushed data. | draft 5, §5.2, 13 |
| S2 | B | Point reads do not filter: with the full partition key in `WHERE`, the read has no index plan (`SKIP_INDEXES_ON_FULL_PRIMARY_KEYS`), the replica deserializes a plain `CustomExpression` whose `isSatisfiedBy` is always true, and a non-matching row is returned at any consistency level. (D2-1) | Fork change, phase 1: the `RowFilter` deserializer builds the expression through `Index.customExpressionFor`, so replicas evaluate the matcher without a plan. "Fail without a plan" applies to range commands only. Point reads added to the consistency table. | draft 5, §10.1, 10.2, 13 |
| S3 | M | `_id` inside `expr` cannot become a point read: `SelectStatement` chooses the command from the CQL restrictions only, so `{"filter":{"_id":"k1"}}` goes through Lucene and sees the refresh lag. (Q2-1) | State it: only a key in the CQL `WHERE` is a point read; inside `expr`, `_id` is a `_pk` term query. Owner decision O8. | draft 5, §5.4 |
| S4 | M | Sorted queries and aggregations lose a range silently when the coordinator's and the replica's ring views differ: the whole range goes to every contacted node and each restricts to the ranges it believes it owns. (D2-2) | The coordinator sends each replica the exact ranges it chose it for (per-endpoint multi-range commands); no local ownership filter. Same rule for aggregations. Fork change. | draft 5, §10.4, 13 |
| S5 | M | "Read repair works as for any read" is false: with endpoint grouping (default) range reads use `NoopReadRepair`; monotonic QUORUM reads do not hold for filter queries. (D2-3) | Owner decision O9. | draft 5, §10.3 |
| S6 | M | Coordinator and replica can disagree on the index definitions (new path index, or drop and create with the same name: same id): the coordinator's matcher and the replica's Lucene fields differ and rows are dropped or missed silently. (D2-4) | The expression carries a fingerprint of the resolved index set (ids, options hash, generation); a replica that does not serve it fails with `IndexNotAvailableException`. | draft 5, §10.1 |
| S7 | M | The expression value is serialized with a short length: above 64 KiB (large `$in`, cursor) the query works locally and fails or corrupts the stream when sent to a remote replica. (D2-5) | Validate the serialized size on the coordinator with a clear error; fit the grammar limits to it. | draft 5, §5.2 |
| S8 | M | The paging cost claim is false: point ranges and `$in` materialise whole-segment bitsets on every page (O(M²/P) to page through M matches); with grouping each endpoint walks all its ranges. (L2-8, D2-16) | `IndexOrDocValuesQuery` for ranges, growing token windows, collector sorted on `_token` with early termination and search-after; restate the cost and list the shapes that degrade. | draft 5, §10.3 |
| S9 | M | Sort cannot skip documents: only the first sort field skips and the first field is the type rank, so every sorted query scans all matches. (L2-7) | Sort one type group at a time in rank order on a single typed field with points and doc values under the same name; fixed doc value encoding. | draft 5, §10.4 |
| S10 | M | `_recheck` documents have no or wrong sort values: a sorted query stops before reaching them. (Q2-8, T2-6) | A sorted query first fetches every `_recheck` document in its ranges and merges them by recomputed key; `verify` aggregations read them too; cost stated, threshold to fail. | draft 5, §10.4, 11 |
| S11 | m | `_recheck` cost is unbounded for unsorted queries too (for example 5% of rows over a guardrail). (T2-7) | Per-table count metric, warn/fail threshold per query. | draft 5, §6.6 |
| S12 | m | Replica loops: the top-K refill is unbounded and not cancellable; emitted candidates count against tombstone thresholds; the coordinator buffers contacted nodes × (skip + limit) rows; aggregates with `sort` are not rejected. (D2-14, L2-21) | Candidate cap, deadline checks in the loop (not `IndexSearcher.setTimeout`), one searcher per replica request, rejected candidates dropped in the searcher, memory bound stated, aggregates with `sort` rejected. | draft 5, §10.3, 10.4, 13 |
| S13 | m | Multi-range commands: one clause per range can reach `maxClauseCount` (1024, JVM-wide). (L2-9) | One iterator over sorted disjoint doc id intervals per segment; `(a,b]` conversion and wrap-around spelled out. | draft 5, §10.3 |
| S14 | m | Consistency table incomplete: TWO/THREE, point reads, a sorted column; `EACH_QUORUM` with a building DC ends in `UnavailableException`; `ONE` can go to a remote DC; sorted `expr` at SERIAL runs as a QUORUM top-K. (D2-10) | Complete the table; SERIAL rejection added to the `SelectStatement` follow-up. | draft 5, §10.5 |
| S15 | m | Guarantee 2 is too strong: residual misses from operator actions, clock skew, failed memtable puts; top-K can return a replica's older version; unsorted paging is not a snapshot. (T2-13, D2-16) | List the anomalies next to the guarantees. | draft 5, §3 |
| S16 | m | The matcher/Lucene contract is mis-stated as "same answer". (Q2-16) | Invariant with direction: matcher ⇒ Lucene candidate. Draft 5: the replica applies the matcher to every candidate and the matcher compares numbers exactly, so Lucene only has to be a superset; negations never subtract an approximate match (`_lossy`). | draft 5, §3, 4.4 |

## 2. Write path, versions, durability (sections 6, 7)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| S17 | B | The startup repair misses a crash during a flush: the index flush task commits "epoch E flushed" before E's sstable is committed; with `durable_writes=false`, periodic sync or a skipped segment the index stays ahead of the base. Several flush writers can also finish out of order. (C2-1, T2-4) | An epoch is confirmed only when its sstables are added (`SSTableAddedNotification` with the memtable, before commit log discard); persist the highest contiguous confirmed epoch; repair everything above it. | draft 5, §6.5 |
| S18 | M | Write threads do Lucene work under the memtable lock: DWPT flush, helping other flushes, stalls on flushing bytes and on merges. "Never blocks a write thread" cannot be met by sizing. (C2-8, L2-2) | Asynchronous indexing (O10): the write thread reserves space and enqueues. | draft 5, §6.3 |
| S19 | M | Up to one segment per concurrent write thread per refresh, every second. (L2-3) | Fixed number of indexer threads per table; segment count in the benchmarks. | draft 5, §6.3 |
| S20 | M | Version lookup: the timestamp shortcut fails with ordinary clock skew; each update costs a terms seek per segment twice; no bloom filter on the classpath; the lookup must read hard live docs. (L2-4, T2-11) | Draft 5: the timestamp shortcut is dropped; lookup in one shard only (O11); bloom-filter postings format for `_pk` if measurements require it; `addDocument` when the lookup finds nothing; two-map swap per refresh; map checked before the reader. | draft 5, §6.3 |
| S21 | M | The write cost budget is undefined: estimated 2–5× for 20 paths, about 10× at 200 paths, more at the cap. (L2-5) | Budget per document shape, guardrail on indexed leaves per document, measurement list. | draft 5, §6.7, 4.5 |
| S22 | M | Terms over 32,766 bytes (partition key up to 64 KiB, path and catch-all terms): the update fails and its delete is not applied, so the previous version stays live. (L2-16) | `_pk` term capped to a hash, full key in the binary doc value; all terms checked before calling Lucene. | draft 5, §4.2, 4.5 |
| S23 | M | `_gen` is overloaded and undefined for non-memtable writers (bulk, incremental build, reconcile, re-index). (C2-12) | Define `_gen` per writer; epochs persisted across restarts. | draft 5, §4.2, 6.5 |
| S24 | M | Truncate: a write that lost to an old-epoch document is lost when truncate deletes the winner; clearing the map races with new writes; documents from builds have no epoch. (T2-3, C2-13) | Draft 5: truncate deletes every document and re-indexes what survived in the base table, behind a queue barrier, with a durable marker. | draft 5, §12 |
| S25 | M | The purge pass soft-deletes by term and can hit a newer live document written since its snapshot. (T2-2) | Purge by one delete by query on `_pb`; every per-key writer goes through the key's queue. | draft 5, §8.1 |
| S26 | m | Expiration by the replica clock while reads use the coordinator's `nowInSec`. (T2-9) | Only the `_ldt > nowInSec` filter handles expiration; documents are removed when purgeable. | draft 5, §7 |
| S27 | m | Failure handling: any merge error closes the writer, so "failed but still writable" cannot work; `markIndexFailed` is private; the system table write from a flush thread can block. (L2-12, D2-9, C2-19) | On a tragic event rebuild into a new generation with dual writes; all indexes of the group made non-queryable; marker file synchronous; JMX verify. | draft 5, §6.6 |
| S28 | m | What the indexer receives is not stated (changed cells only, skipped deletions per memtable type). (T2-12) | State it in §6.1. | draft 5, §6.1 |
| S29 | n | Rule order: rule 5 before rule 1, rule 3 after rule 2; equal timestamps keep the higher deletion time. (T2-10) | Reorder. | draft 5, §6.2 |
| S30 | m | Operator actions that make the base resurrect data the index hides: `gc_grace_seconds` raised, `forceCompactionKeysIgnoringGcGrace`; stale entries from unrepaired tombstones are permanent, not temporary. (C2-14, T2-8) | Correct the table of §7. | draft 5, §7 |

## 3. Index compaction, storage, resources (sections 8, 12)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| S31 | M | Soft-delete retention is evaluated for every segment at every refresh (walks all retained tombstones); purge needs a merge to select the segment, so idle or large segments keep purgeable tombstones forever; the purge condition is not one point range. (C2-7, L2-11) | A purge-base field (points + doc value), cached purgeable counts, single-segment merges above a threshold, purge pass as one delete by query. | draft 5, §4.2, 8.1 |
| S32 | M | A Lucene index holds at most 2,147,483,519 documents, counting retained tombstones: a dense node exceeds it and the index fails for good. (C2-11, L2-1) | Token-range shards (O11), with a warning, an automatic rebuild into more shards and a JMX operation. | draft 5, §3 |
| S33 | M | Merge scheduler: defaults throttle normal merges and not forced ones (the reverse of the text); each table gets its own merge threads. (L2-10) | One node-wide scheduler with a thread budget next to `concurrent_compactors`; explicit throttling. | draft 5, §6.7 |
| S34 | M | Cleanup callbacks can delete a freshly streamed document, never arrive when no sstable needs cleanup, and "first callback" is undefined. (C2-5, D2-15) | Ignore per-key callbacks; one range delete per cleanup run through a `Group` hook (fork change). | draft 5, §8.3 |
| S35 | M | The cursor compaction condition as worded also enables it for SAI tables. (C2-6) | Condition: no group handles compaction, none returns flush observers or sstable components, no index wants fully-expired notifications. | draft 5, §8.4 |
| S36 | M | No memory, page cache or file accounting: DWPT buffers, version map, per-segment readers, the static query cache, mmap count, JDK-dependent directory. (L2-20) | Node-wide controller and metrics; explicit query cache; supported JDKs stated. | draft 5, §6.7, 12 |
| S37 | M | Up to nine fields per path: thousands of fields and hundreds of MB of heap per table at the cap. (L2-6, Q2-18) | Drop the rank field, write the long field only beyond 2^53, array elements only in the contains field, doc values only on sort paths; `max_paths` lowered to 200. | draft 5, §4.3, 4.5 |
| S38 | m | Commit at memtable flush: fsync of every referenced file, up to 500 ms wait for merges, large commit user data. (L2-13) | No full-flush merge wait, merged files synced by the merge thread, compact coverage record. | draft 5, §6.5 |
| S39 | m | Disk space for merges is not checked. (C2-15) | Free-space check before merges; index reported to compaction's accounting. | draft 5, §8.1, 8.2, 12 |
| S40 | m | Several data directories and a failed disk: placement, duplicate copies, `best_effort`. (C2-16) | Specify. | draft 5, §12 |
| S41 | m | Merge sizing parameters unset; sorted merges always take the slow path. (L2-22) | Set explicitly; measure; no stored fields. | draft 5, §8.1, 4.6 |
| S42 | m | `"wait_for"`: ambiguous target, a blocked read thread, one thread per table. (L2-14) | Wait for the position captured on arrival; shared scheduler; cap on waiters. | draft 5, §6.4 |

## 4. Build, streaming, restore (section 9)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| S43 | M | `rebuild_index` builds into a non-empty index and leaves duplicate or stale documents. (C2-2, T2-5) | Every full build writes a new generation and swaps. | draft 5, §9.1 |
| S44 | M | Between `addIndexes` and the refresh a live write does not see the bulk copy and can erase it; the reconcile boundary is "since the index became writable"; reconcile must include soft-deleted documents. (C2-3, T2-5, C2-21) | Draft 5: no bulk directories and no `addIndexes`; scan entries go through the indexer queues into the new generation, with a set of the keys written live. | draft 5, §9.1 |
| S45 | M | Builds are stopped by routine operations (incremental repair, major compaction, cleanup, truncate) and then mark the index failed. (C2-4) | Builders never stop for sstable overlap and hold no sstables as compacting; the index aborts its builds itself. | draft 5, §8.2, 13 |
| S46 | M | Covered-sstables bookkeeping: a flushed sstable cannot be in its own flush commit; lineage through rewrites is not persisted; outputs of uncovered inputs stay uncovered. (C2-10) | Fsync'd side file updated in the notification handlers, pending-input lineage, id plus fingerprint. | draft 5, §9.3 |
| S47 | M | Restoring older data with the node down gives permanent misses (index tombstones win). (C2-9) | Detect at startup and rebuild into a new generation. | draft 5, §9.3 |
| S48 | m | Build resume covers only the scans. (C2-17) | Build state in the commit user data. | draft 5, §9.1 |
| S49 | m | Dual generations: every maintenance path applies to both; atomic pointer. (C2-18, D2-17) | Specify; path index status completes at the swap. | draft 5, §9.1, 9.4 |
| S50 | m | `addIndexes` variants: byte copy, or loss of tombstone documents. (L2-15) | No `addIndexes` in draft 5. | draft 5, §9.1 |
| S51 | n | Streaming through the write path (CDC, views). (C2-20) | State it. | draft 5, §6.5 |

## 5. Cluster, status, versions (sections 10.5, 12, 13)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| S52 | m | Post-replay repair and uncovered-sstable indexing are not tied to the status: the index is published queryable while they run. (D2-8) | Run them in the pre-join task; keep the rebuild status until done. | draft 5, §10.6 |
| S53 | m | Gossip value limit of 64 KiB for the whole node's status map; no guardrail entry for this index; the non-partition-restricted query guardrail disables `expr`. (D2-11) | State; add a guardrail entry (fork change). | draft 5, §5.1, 5.2, 10.6 |
| S54 | m | Mixed versions: `NULL_VERSION` during upgrades; `NoopIndex` reports built; later features reach older replicas. (D2-12) | Fail closed; gate features on the minimum cluster version. | draft 5, §2, 5.2, 11, 13 |
| S55 | m | CNDB and custom `IndexBuildDecider` are incompatible with a node-local index. (D2-13) | Declared unsupported; `CREATE INDEX` rejected. | draft 5, §2 |

## 6. Query language, Data API, aggregations, vector (sections 4, 5, 11, 14, 15)

| Id | Sev | Finding | Fix | Status |
| :--- | :--- | :--- | :--- | :--- |
| S56 | M | Which field each operator uses per operand type is ambiguous and the natural reading is wrong (object and array operands, `null`, `$all`). (Q2-2) | Operator × operand table in §5.2. | draft 5, §5.3 |
| S57 | M | `$not` of `$all` is "lacks at least one", not "contains none". (Q2-3) | Correct the push-down. | draft 5, §5.2, 5.3 |
| S58 | M | A numeric path segment addresses both a member named `"0"` and array index 0, stored in different places. (Q2-4) | The plan queries both. | draft 5, §4.5 |
| S59 | M | Catch-all terms: one type tag for value-at-path and contains-element, number encoding unspecified, predicates treated as exact. (Q2-5) | Distinct tags, exact order-preserving number encoding. | draft 5, §4.5 |
| S60 | M | Number range bounds converted without directed rounding lose rows near 2^53 and 2^63. (Q2-6) | Bounds parsed as `BigDecimal`, rounded outward, inexact when not representable. | draft 5, §4.4 |
| S61 | M | Strings over `max_exact_bytes` break ranges and the stop rule of sorted queries. (Q2-7) | Prefix semantics with re-check. | draft 5, §4.3, 5.3, 10.4 |
| S62 | M | Sort availability depends on which paths overflowed on each replica. (Q2-9) | Owner decision O12. | draft 5, §5.1 |
| S63 | M | Aggregations on arrays are impossible (no doc values on the contains field) and the CQL result shape is undefined. (Q2-15, L2-17) | Owner decision O13; doc values decided now. | draft 5, §4.6, 11 |
| S64 | M | Aggregation routing, failure, retry, limits and merge definitions are unspecified. (D2-6, D2-7) | Specify; per-type table of partial state, merge and error; bucket cap. | draft 5, §11 |
| S65 | M | Vectors: Lucene doc ids are unstable and HNSW is capped at 1,024 dimensions. (L2-18) | Vectors in a jvector graph per shard keyed by a stable ordinal; reserve `_vord` and `_vvh` now. | draft 5, §4.2, 14 |
| S66 | m | Sort order "as in the Data API" is inaccurate; tie direction; `-0.0`. (Q2-10) | Correct, define, normalise. | draft 5, §4.4, 10.4, 15 |
| S67 | m | Missing-path behaviour of negated operators; empty `$in`/`$nin`. (Q2-11) | One line per operator. | draft 5, §5.3 |
| S68 | m | `_id` type mapping per CQL type, operators on `_id`, differences. (Q2-12) | Table. | draft 5, §5.4, 15 |
| S69 | m | Extended JSON and `$` names. (Q2-13) | Validation and disambiguation rule. | draft 5, §4.3, 5.2 |
| S70 | m | Path index surface: which operator reads analyzed fields, `expr` on a path index, two `expr` clauses, value type. (Q2-14) | State. | draft 5, §5.1, 5.2, 5.3 |
| S71 | m | Unlisted Data API differences. (Q2-17) | Add to §15. | draft 5, §15 |
| S72 | m | Lexical field options and similarity must be fixed now. (L2-19) | State. | draft 5, §4.6, 14 |
| S73 | n | Field schemas left open (`n:`, `h:`, one class per suffix, `_dead`). (L2-23) | State. | draft 5, §4.6 |
| S74 | n | Empty member names. (Q2-19) | State. | draft 5, §4.1 |

## 7. Owner decisions

| Id | Question | Recommendation | Decision |
| :--- | :--- | :--- | :--- |
| O8 | `_id` in `expr` is not a point read. | The client puts the key in the CQL `WHERE`; no replica-side bypass. | Leave it to the client; documented. |
| O9 | No read repair on filter queries with endpoint grouping. | Document it; monotonic reads only for point reads. | Document only. |
| O10 | Indexing on the write thread or asynchronous. | Asynchronous: bounded queue ordered per key, indexer pool, flush waits for the queue. | Asynchronous. |
| O11 | Document limit per Lucene index. | One logical index per table split into Lucene indexes by token range. | Split by token range. |
| O12 | Sort on any path, or on declared paths. | Declared `sort_paths`, always dedicated, rejected otherwise at plan time. | Declared paths only. |
| O13 | Aggregations over arrays. | OpenSearch flattening for aggregations only, in a dedicated doc-values field. | Accepted. |
| O14 | New fork changes: queried columns (S1), replica-side matcher (S2), per-endpoint ranges for top-K (S4), cleanup hook (S34), guardrail entry (S53). | Accept; S1 and S2 in phase 1. | Accepted: fork changes as needed. |
