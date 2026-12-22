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

# JSON index design: fork changes, phases and decisions

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 13, 16, 17; section numbers are shared by all the documents.

## 13. Changes outside the index

Every change that alters a shared code path is **opt-in**: by a capability of the index group or of the query
plan, never by the index class, so tables without a JSON index, and SAI, keep today's behaviour.

| Change | Needed for | Risk for other workloads | Phase |
| :--- | :--- | :--- | :--- |
| Alias `JsonIndex` in `IndexMetadata`; entry in `IndexGuardrails`; `json_index` section of `cassandra.yaml` and its settings virtual table | `CREATE INDEX`, settings | none | 1 |
| `CreateIndexStatement` writes the frozen defaults into the options | same values on every node | none | 1 |
| Option validation hooks: `ALTER TABLE` and `CREATE MATERIALIZED VIEW` rejections | [section 2](01-ARCHITECTURE.md) | none | 1 |
| A custom index expression adds its target column to the queried columns | projections that omit the JSON column | small, custom expressions only | 1 |
| Row filter deserialization builds a custom expression through `Index.customExpressionFor`, lazily | point reads; clean replica errors | opt-in: other custom indexes would otherwise start running their own `isSatisfiedBy` | 1 |
| A range command with a custom expression and no plan fails on the replica | mixed states | small | 1 |
| The no-op index created for an unknown class is not queryable | a node that lacks the class, when the operator chose to ignore unknown classes | small | 1 |
| New `RequestFailureReason` codes for the index's replica-side limits and for "range not indexed" | clean errors, per-range retry | older peers decode them as `UNKNOWN` | 1 |
| Completion callback on `Indexer`, called in `ColumnFamilyStore.apply` after the memtable put | a failed write is not indexed as a success | small | 1 |
| Index admission errors in the rate-limited log statements | overload | none | 1 |
| `Index.partitionKeysFor(expression)`: a custom expression can yield key restrictions at execution; multi-key reads as one parallel group | `findOne` by `_id` | medium: moves a prepare-time decision to execution for statements with a custom expression | 1 |
| `SelectStatement`: aggregates over a non-point `expr` query are bounded by `count_max_rows`; `DISTINCT` and partial keys rejected with `expr` | bounded counts | none without `expr` | 1 |
| Grouped range reads, opt-in by plan: per-replica limit with a stop position; one-round mode without the range cap; a second request context per endpoint for retries; batched completion reads of replica filtering protection; the double count of returned rows fixed | unsorted queries at scale | **high**: SAI uses this path; the stop position interacts with short-read protection. Tests with skewed ranges | 1 |
| Replica reads parked and re-submitted for `"refresh": "wait_for"` | read-your-writes | opt-in by plan | 1 |
| `IndexStatusManager`: size computed from the schema in the legacy format; reset of a peer's statuses on restart; "not queryable until heard" | gossip safety, restarts | medium: changes SAI's availability right after a peer restarts | 1 |
| Replica selection honours `degraded_index_reads` | [section 10.5](06-READ-PATH.md) | opt-in | 1 |
| `dtest-jar` merges `META-INF/services` files | the index's codec and format services would otherwise hide, or be hidden by, Lucene's in the in-JVM upgrade tests | build only | 1 |
| The index's Lucene artifact ([section 19](09-OPERATIONS.md)) | format upgrades | build only | 1 |
| Lifecycle transaction hook, called in the commit of compaction, flush and stream transactions before their log commits; never throws | covered and pending sstables | **high**: on the commit path of every compaction of a table with a JSON index; adds one journal sync. Opt-in per table | 2 |
| Operation type for index builds and maintenance; `nodetool json_index` | `compactionstats`, operations | none | 2 |
| `Index.Group.onCleanup`, called when cleanup finishes | cleanup | none | 2 |
| Index builds outside `SecondaryIndexManager`'s build accounting | incremental builds do not mark the index failed | small | 2 |
| Index reservations in the directories' free-space accounting; index size in `tablestats`; sstable listing ignores the index directory | disk space | medium | 2 |
| Cursor compaction condition ([section 8.4](04-WRITE-PATH.md)) | compaction speed | small | 2 |
| Snapshot hook on `Index`, with the linked sstables | snapshots | none | 2 |
| Pre-join decision from the journal | bootstrap after a crash | none | 2 |
| `system_distributed.json_index_builds` | generation builds | none | 3 |
| Search verb `JSON_INDEX_SEARCH`: routing, entries, merge and fetch; `SERIAL` rejected, `LIMIT` required | sorted queries, count, aggregations, BM25, vector | new code path; sender-side version gate | 4 |
| `SelectStatement` intercepts `json_index_count` / `json_index_aggs` as the only selection | counts, aggregations | none | 4, 5 |
| Grammar and restrictions for JSON paths | native syntax | grammar | 7 |

Existing hooks used as they are: `Index.prepareWrite` (it already receives `WriteOptions`), the sstable and
truncation notifications, the truncate task, `getPreJoinTask`, coordinator hints for a replica that failed a
write.

Dependencies: the index's own Lucene artifact (9.8 `core`, `analysis-common` and `backward-codecs`, [section 19](09-OPERATIONS.md)),
jvector, and stream-lib for HyperLogLog, already in the build. The bloom filter on `_pk` is the index's own
postings format, not `lucene-codecs`. The Lucene artifact is new and needs approval.

## 16. Phases

Phases 1 and 2 together are the **first release**. Phase 1 alone is an internal milestone behind
`json_index.enabled`, with no format promise: it has no builds, so it cannot index a table that already has data,
receive a stream or repair a shard. **Format 1.0 is frozen at the first release** and already contains the fields
of the later phases (`o:`, `an:`, `at:`, `as:`, `x:`, `xp:`, `_vord:`, `_vvh:`), so adding those features later
changes no schema.

1. Skeleton, on empty tables: validation and limits, document model, shards, the engine interface and the index's
   Lucene artifact, indexer queues, admission, refresh entries, the completion callback, versions, epochs and
   placeholders, flush and commit, journal (flush records in memory order only: the lifecycle hook is phase 2,
   and a restart after a compaction makes the outputs pending), restart, the `_pk` bloom filter, filter queries
   with `expr` at any consistency level with the row estimate, point reads and `_id` equality,
   `"refresh": "wait_for"`, token paging, status with per-range reporting, the kill switch, drop, and the phase 1
   changes of section 13.
2. Builds by token window, incremental builds, shard rebuild, split, merge and relocation, streaming, the
   lifecycle hook, pending and covered sstables, reconcile, truncate, cleanup, TTL, tombstones, `_late`, index
   compaction and purge, resource accounting, snapshots, `nodetool json_index`, virtual tables,
   `degraded_index_reads`, `rebuild_marks_index_building`, the format upgrade command.
3. Path indexes: analyzers, sortable paths, generations, the build record.
4. The search verb: sorted queries with search-then-fetch and the cursor, `json_index_count`.
5. Aggregations.
6. Vector search with jvector ([section 14.2](07-SEARCH.md)), BM25, similarity and score functions, hybrid.
7. Native CQL syntax.

Each phase ships unit tests and in-JVM distributed tests (several nodes, several datacenters, racks equal to and
different from RF, consistency levels, LWT, streaming, restart, crash at each step of flush, truncate, split,
freeze and graph compaction, a failed memtable write, a full queue for each kind of write, both memtable types,
projections that omit the JSON column, skewed ranges for grouped reads, upgrade tests with the format command)
and, from phase 1, the measurements of [section 6](04-WRITE-PATH.md).7 and the matcher-versus-Lucene property test.

## 17. Decisions

| Id | Decision |
| :--- | :--- |
| Q1 | One index per table, shared by all its JSON indexes. |
| Q2 | Near-real-time visibility with a refresh interval, as in OpenSearch. No refresh on search. |
| Q3 | First version queries through `expr(idx, '<JSON>')`. |
| Q4 | Numbers are `long` or `double`, in the index and in the matcher. Refined by D15. |
| Q5 | The number of dedicated paths is capped; beyond the cap values go to the catch-all fields. Revised by P3, P10. |
| Q6 | Replaced by P7: shards are placed on every data directory. |
| Q7 | Replaced by P11: the index is part of snapshots, in phase 2. |
| Q8 | Replaced by P1. |
| Q9 | Aggregations read one replica per range. |
| Q10 | A document index must exist before any path index, and is dropped last. |
| Q11 | Alias `JsonIndex`, package `org.apache.cassandra.index.json`. |
| Q12 | `refresh_interval_ms` defaults to 1000. |
| Q13 | Deep paging of sorted queries uses the explicit `"after"` cursor in the expression. |
| Q14 | Filter queries without sort keep the requested consistency level, with replica filtering protection. |
| O1 | Arrays and paths follow the Data API model: positional paths, no implicit traversal. |
| O2 | An index ahead of the base table after a crash is repaired at startup. |
| O3 | Cursor compaction is kept for tables whose indexes ignore compaction. |
| O4 | Superseded by P1. |
| O5 | Queries restricted to a partition key bypass Lucene. `"refresh": "wait_for"` is in phase 1. |
| O6 | `_id` is the partition key only. The partition key may have any supported type. |
| O7 | Aggregations are approximate by default, with an option to verify against the base table. |
| O8 | Replaced by P9. |
| O9 | Filter queries do no read repair; documented. |
| O10 | Indexing is asynchronous: bounded queues ordered per key, indexer threads, flush waits for the queue, within a bound. |
| O11 | The table's index is split into Lucene indexes by token range. |
| O12 | Sort only on paths declared in the index options. |
| O13 | Aggregations flatten arrays, as OpenSearch; filters and sort do not. |
| O14 | Fork changes are made as needed (section 13). |
| O15 | No limit on the vector dimension in the design; a configurable guardrail states the practical ceiling. |
| O16 | A vector index is created and dropped by a scan, without rebuilding the Lucene index. Mechanism: P4, D14. |
| O17 | Several vector indexes per table, each on its own path. |
| O18 | Heap is bounded by settings, with the stated exceptions of [section 6.7](04-WRITE-PATH.md). Vector segments use FusedPQ. |
| O19 | Vector segments store NVQ vectors inline for re-scoring and keep the full vectors. |
| O20 | A full indexing queue fails client writes. Refined by D3. |
| O21 | `$match` on an array treats the tokens of all elements as one bag, as OpenSearch. |
| O22 | Every limit and budget is configurable, with the defaults of [section 20](09-OPERATIONS.md). |
| O23 | The on-disk format has a `major.minor` version; a minor change never requires a rebuild. |
| O24 | CNDB is not supported. |
| O25 | A release reads and writes the format of the release it upgrades from. The new format is written only after the upgrade is confirmed. Mechanism: D8, D9. |
| P1 | Sorted queries, BM25 and vector search are search-then-fetch: replicas return keys and sort values, the coordinator fetches rows by key at the requested consistency level. Contract: D1. |
| P2 | Replaced by D9. |
| P3 | Documents over a limit are rejected at validation. What bypasses validation is marked per path. |
| P4 | Creating a vector index writes a backfill file in the vector store; no in-place update of Lucene documents. |
| P5 | Vector graph segments of millions to tens of millions of vectors; the heap rule is a formula with stated exceptions. |
| P6 | Graph compaction by rebuild first; jvector's compactor once measured. |
| P7 | Shards have a target size, are created and split in place, and are placed on every data directory. Size: D6. |
| P8 | The shard is the unit of failure and rebuild. Availability: D5. |
| P9 | A top-level `_id` equality inside `expr` is a point read. |
| P10 | `dedicated_paths` option; the state of each path is recorded per shard. Undeclared paths become dedicated in order of arrival: a deterministic choice across replicas was not adopted, because replicas do not see the same data in the same order; only cost differs. |
| P11 | The index is part of snapshots (phase 2). |
| P12 | The index has its own retention for tombstones and expired documents, `index_gc_grace`. Mechanism: D16. |
| P13 | Replaced by D3. |
| P14 | `CREATE INDEX` is rejected on tables with encryption at rest. |
| P15 | Several vectors per document in one vector index: later phase. |
| P16 | `count(*)` is checked against the base rows and bounded; `json_index_count` is index-only and approximate. |
| P17 | Search-verb queries are routed to one copy of the data on whole nodes. Requirement: D2. |
| D1 | Search-verb queries find rows through one replica per range at every consistency level; this is the stated contract. Replicas report ranges that are not completely indexed and the coordinator searches them elsewhere. Searching as many replicas as the level asks is a later opt-in. |
| D2 | Racks equal to the replication factor is the recommended deployment for search-heavy tables: one rack is then one copy. Otherwise a greedy cover of more than half the nodes. |
| D3 | No write waits on, or fails for, a full index queue except a client write received from another coordinator (which is hinted) and commit log replay (which waits). The others are applied and leave a refresh entry: a key whose base row the indexer reads. The same entry repairs placeholders, runs reconcile and handles late documents. |
| D4 | A slow flush never fails a shard: its sstable is pending for the shards behind. Shards fail on corruption, a tragic event or a thread without progress. |
| D5 | A node keeps serving its healthy shards: an unindexed range is reported per range and served by another replica. |
| D6 | Shard target 64 GiB, segments of at most 5 GiB. |
| D7 | Merged shards with different dedicated paths keep a "both" state per path. |
| D8 | The format written changes only by an operator command, gated by the cluster's minimum version. |
| D9 | The index has its own Lucene artifact, with a versioned package, behind an engine interface. A codec change migrates through merges, without a rebuild. |
| D10 | Generation builds run a rack at a time, coordinated by a build record in a distributed system table. |
| D11 | Only options that shape documents or validation are frozen in the schema; the rest is node-wide with a per-table override at runtime. No `ALTER INDEX`. |
| D12 | A kill switch per node (`nodetool json_index disable`) and a reads-only switch. |
| D13 | The first release is phases 1 and 2. The first `CREATE INDEX` of this type is a point of no return for the release that introduces it. |
| D14 | Vector stores are cut by vector count, independently of Lucene shards, with logical ids, a manifest, the PQ codes also by ordinal and kept in memory, and an exact rerank on the replica. |
| D15 | Numbers have a canonical form with exact, transitive equality and order. |
| D16 | The short index retention is kept, with the `_late` mark and a refresh when a write loses to a late document. |
| D17 | Limits follow the Data API's definitions and defaults; duplicate member names are rejected. |
