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

# JSON index: implementation plan (draft 5)

Plan for the **first release** of the [design](DESIGN.md), draft 12: phases 1 and 2 of
[section 16](10-PROJECT.md), in eight milestones, M0 to M7. The later phases are outlined as M8 to M12. Nothing here
is started. The design says *what* is built; this plan says in which order, and what must be green before going on.

## Rules

- **One branch, linear history.** Every task is one commit, `HCD-740: <what>`, that compiles and passes its own tests
  alone. A task with parts (1.16a, 1.16b, 1.16c) has one commit per part; 0.1 has two.
- **One lane per commit.** A change of shared Cassandra code never travels with index code.
- **Review.** Every task is reviewed before it is integrated, and every finding is fixed, minor ones included.
- **The design leads.** When the code forces a change of the design, the documents change in the same commit.
- **Other workloads.** Tables without a JSON index lose at most 3% ([section 16](10-PROJECT.md)). It is checked by a
  **paired comparison**: the build before a change and the build after it run the same short workload alternately, on
  an otherwise idle machine. The change passes when the lower 95% bound of new/old is above 0.97 and fails when the
  upper bound is below it. This is looked at after 4, 6 and 10 pairs only, never after each pair. Writes and reads are
  judged on the CPU time per operation **and** on the throughput, and pass when both do. A pair disturbed by foreign
  load on the machine does not count. No result is stored in advance: the old build is measured beside the new one. A
  comparison runs after 1.23 with 1.25 (saturated writes on `kv` and `sai`), after 1.19 (SAI query and range read) and
  after 2.21, and for the whole branch against its base at the gates of M4 and M7, where major compaction and writes
  at a fixed rate are added. The commit hooks (1.16a to 1.16c) run once per flush, compaction and stream, which no such
  workload can show: a test that counts their calls covers them. **On the development machine**, a laptop with other
  work on it, identical builds differ by about 5% from pair to pair, so a comparison there is only a look for a large
  loss: it is run once with 4 pairs, a ratio below 0.90 is investigated before the task is integrated, and nothing
  else is concluded from it. The 3% rule itself is checked at the gates of M4 and M7 on a quiet machine, where a build
  first passes against itself and fails against itself slowed by about 5%.
- **Tests.** Only focused tests are run: the classes a task wrote or touched and those its row or its gate names. The
  whole test suite of the repository is never run.

A task may start before its milestone when its dependencies are in and its lane is free; the gates close in order.

**Sizes**: S about a day of work, M two to three days, L about a week. They are guesses.

**Lanes and what they own.** Package names are under `org.apache.cassandra.index.json`.

| Lane | Owns |
| :--- | :--- |
| **L** library | `model`, `query`, `matcher`, `document`: no Cassandra type beyond `AbstractType` and `DecoratedKey`. It may use the Lucene-free description classes of `engine`. `document` holds the builders of documents and of queries; nothing in `model` or `query` depends on it |
| **E** engine | `engine`: `ShardEngine`, its Lucene implementation, formats, merges |
| **C** core | `write`, `shard`, `journal`, `builds`, `read`, `status`, `lifecycle`, `space`, `snapshot`, `metrics`, and the wiring classes `JsonIndex`, `JsonIndexGroup` |
| **F** fork | every file outside `index.json`: the rows of [section 13](10-PROJECT.md), except C6, which is inside the index |
| **T** tests | dtests, property and model tests, fault injection, benchmarks, operator documentation |

Four tasks cross their lane: 0.1 (F) creates the skeleton class `JsonIndex`, in a commit of its own; 1.11 (E) adds
the service files of its formats in `src/resources/META-INF/services`; 3.10 (F) creates the base class of the index's
operations, `IndexOperation`, in `builds`; 8.2 (L) adds a Lucene-free interface of the analyzer and its implementation in
`engine`.

Five rules make the parallelism real:

- **Lane F is serial from M1 on.** Most of its tasks meet in `Index.java`, `SecondaryIndexManager`,
  `ColumnFamilyStore`, `SelectStatement`, `ReadCommand` or `RangeCommandIterator`.
- **Hooks and settings are declared once.** Task 0.2 adds every method of the table "New methods" of
  [section 13](10-PROJECT.md); task 0.1 adds every setting of phases 1 and 2. Later tasks add call sites and use them.
- **The wiring classes are closed after 2.1.** It creates one delegate per package and forwards every method of `Index`
  and `Index.Group` to one of them; a later task edits the delegate of its package.
- **The journal has its whole interface after 2.10**: every record type of [section 9.3](05-BUILDS-LIFECYCLE.md), also
  those that only a later milestone writes. Later tasks call it.
- **Two C tasks run together only in different packages.** The tables under each milestone give the sets.

Every new test class lives beside the code of its lane. Test classes named in a gate without a package are the
existing ones of section 13, or new ones named by the task.

## Milestones

```mermaid
flowchart LR
  M0[M0 foundations,<br/>benchmark driver] --> M1[M1 library, engine,<br/>riskiest fork changes]
  M1 --> M2[M2 write path,<br/>local queries<br/>write cost, segments:<br/>go or no-go]
  M2 --> M3[M3 durability,<br/>restart, repair]
  M3 --> M4[M4 distributed reads,<br/>kill switch<br/>END OF PHASE 1]
  M4 --> M5[M5 builds, streaming,<br/>split]
  M5 --> M6[M6 TTL, purge,<br/>maintenance]
  M6 --> M7[M7 operations, freeze,<br/>soak: FIRST RELEASE]
  M7 --> M8[M8 path indexes]
  M7 --> M9[M9 search verb]
  M9 --> M10[M10 aggregations]
  M8 --> M11[M11 BM25, vectors]
  M9 --> M11
  M9 --> M12[M12 native syntax]
```

**Every gate** also asks for:

- `ant check`, and a review of the whole diff of the milestone;
- the "Guarded by" tests of section 13 for every row that the milestone lands, unchanged and green;
- the paired comparisons of the rows it lands, where the rule above asks for one;
- the **randomized models** that exist by then (1.14, 1.19, 2.27, 9.6), with 100,000 seeds each and no failure. The
  normal run of the tests has a fixed set of 2,000. Each model counts the cases its task lists, and a run in which one
  did not occur fails. A seed that failed once stays as a fixed case;
- the milestone's own suites on the lowest and the highest supported JDK (11 and 22) from M2 on, on all of them (11, 17,
  21, 22) at M4 and M7.

In the tables of parallel sets, two sets of a milestone run at the same time unless the last column says otherwise.
The tasks of one set are serial, in the order given.

### M0. Foundations and benchmark driver

Goal: what everything else stands on, and the means to compare the performance of two builds.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 0.1 | **C1**: alias `JsonIndex`; entry in `IndexGuardrails` **without thresholds**; `json_index` section in `Config`, commented out in `cassandra.yaml`, with every phase 1 and 2 setting of section 20 (which says what arrives with a later phase: `generation_build_*`; `search_*`, `fetch_margin`, `fetch_min_time`, `max_recheck_bytes`; `aggregation_*` and `verify_max_rows`; the vector table. `search_space`, `search_merge_space`, `search_max_moved` and `fetch_window` are of phase 1), among them `allow_create`, `disabled_on_startup`, `skip_validation`, `parse_space`, `max_filter_objects`, `large_repair_percent`, and `indexer_threads` at half of the cores; settings visible in the virtual table. A skeleton class `JsonIndex`, in its own commit, rejects every `CREATE INDEX`. Test: every setting of the code is in the tables of section 20 with the same default | F | | M | 5.1, 13, 20 |
| 0.2 | Declaration of **every new method** of the table "New methods of phases 1 and 2" of section 13, with the signature and the default written there and no call site yet. *Static methods of the index class*, found by reflection and so declared on `StubIndex`: `completeOptions`, `sameDefinition`, `validateStatement`. *`Index`*: `validateCreateView`, `validateAlterTable`, `managesOwnBuildStatus`, `rebuild`, `ownsDirectory`, `reportedPressure` with the class `ReportedPressure`, `onReplicaPressure`, `customExpressionColumns`, `evaluatesCustomExpressions`, `customExpressionForReplica`, `partitionKeysFor`, `expressionUsesPartitionKey`, `onRebuildStarted`, `onRebuildFinished`, and the overload `getBlockingFlushTask(Memtable, BooleanSupplier)`. *Writes*: `completed(boolean)` of `UpdateTransaction` and of `Index.Indexer`, `PreparedWrite.writeContextClosed`. *`Index.Group`*: `onSSTablesCommitting`, `onTransactionAborted`, `onCleanup`, each with its method of the same name in `SIM`; `requiresCompactionCallbacks`, `beginSnapshot` with the interface `IndexSnapshot` (`complete`, `close`), `queryPlanFor(RowFilter, boolean)`. *`Index.QueryPlan`*: `searcherFor(ReadCommand, IndexReadRequest)`, `onReadResult`, `usesStopPositions`, `runsInOneRound`, `retriesPerRange`, `batchesCompletionReads`, `readiness`, `maxReadinessWaitNanos`, `filterReplicas`, `allowsDegradedReads`, `rowSpace` with the nested interface `Index.RowSpace` (`long reserveUpTo(long min, long wanted)`, `void reserveAnyway(long bytes)`, `void release(long bytes)`, `long maxPerStatement()`, `long maxWaitNanos()`). *Other classes*: `reportIndexBuilding`, `reportIndexBuilt`, `reportIndexFailed`, `registerShutdownTask`, `requiresCompactionCallbacks()`, `getBestIndexQueryPlanFor(RowFilter, boolean)` and `flushAllNonCFSBackedIndexesBlocking(Memtable, BooleanSupplier)` of `SIM`; `setIndexReadRequest` and `indexReadRequest` of `ReadCommand`; the classes `IndexReadRequest` and `IndexReadResult`, without their serializers (1.17); `MemtablePool.hasBlockedWrites`; `RangeCommandIterator.isEndpointGroupingEnabled`; `ReplicaPlans.maybeMerge` with a plan, beside the one without; the constructor of `ReplicaPlan.ForRangeRead` with `readQuorum`; the marker `ExpectedReadFailure`. Until the task of its row fills it in (1.17, 1.19, 1.20, 1.25, 2.16, 3.12, 3.22, 5.12), a method of these other classes does nothing or what today's code does. `StubIndex` and `StubIndexGroup` record the calls. Test: the default of each method, on an index that overrides none | F | 0.1 | M | 13 |
| 0.3 | **C36**: `dtest-jar` concatenates service files and is multi-release. Library guards: a test that fails when the Lucene version of the build is not the one the index was written for; one that fails when a class outside `engine` uses `org.apache.lucene`; one that opens and writes every jvector file version in use (2, 4 and 6, those of `Version.java` of SAI). A test that loads every codec and format by name from the built jar, and opens a directory of Lucene's `MMapDirectory` from it, on every supported JDK | F | | M | 13, 19.1 |
| 0.4 | Benchmark driver for the workloads B1 to B5 of the table below, the agreed benchmarks of section 16, in two forms: short runs for paired comparisons of two builds (saturated writes, writes at a fixed rate with the CPU per write, reads on a kept data set, major compaction), with a command that alternates two builds until the comparison is decided; and the one-hour "rate held" search, which the write cost measurement of M2 uses (2.22). Generators of the two reference documents (1 KB with 20 paths, 4 KB with 200 values). **The check of the instrument** is the only measurement of this milestone: on saturated writes to `kv`, a build passes against itself and fails against itself slowed by about 5%. The slowed copy is the same build with a Byteman rule on its nodes that uses the CPU for some microseconds in each write (`--handicap`), so no production code changes. Both comparisons go to `docs/json-index/BASELINES.md` with the commit, hardware, JDK and `cassandra.yaml`; every result records them too | T | | M | 6.7, 16 |
| 0.5 | Fault-injection harness: stop, fail or delay at a named point; failed write or `fsync`, full disk, stuck disk, damaged file; stop as a process crash or as a machine crash (the unsynced commit log tail is lost); comparison of index and base table by full scan. How: Byteman for the named points in unit tests, byte-buddy in in-JVM dtests, as the existing tests do; the `ListenableFileSystem` of `test/unit/org/apache/cassandra/io/filesystem` for files, where a machine crash drops what was not synced; for the files of Lucene a `FilterDirectory` with the same faults, since a `FileChannel` that forwards does not support the mapping Lucene uses on JDK 21 | T | 0.3 | M | 6.5, 16 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| F | 0.1, 0.2 | `config`, `conf/cassandra.yaml`, `IndexMetadata`, `CreateIndexStatement`, `JsonIndex` (skeleton), `Index.java`, `SecondaryIndexManager`, `UpdateTransaction`, `ReadCommand`, `service/reads/range`, `locator`, `utils/memory`, `exceptions`, `StubIndex`, `StubIndexGroup` | |
| F and T | 0.3, 0.5 | `build.xml`, `test/unit` (guards, fault package) | |
| T | 0.4 | `test/microbench`, `BASELINES.md` | |

**The workloads.** Tables: `kv (id text PRIMARY KEY, doc text)`; `sai`, the same with `n int` and `s text`, each with a
SAI index. Default compaction and 16 tokens. "Rate held": the highest rate at which the bytes waiting for compaction do
not grow; the client threads are raised until the rate no longer does, and their number is recorded. Each run starts
from an empty data directory or from the same loaded one. The table gives the runs of a comparison, one warm-up and one
measured time each; the rate held is searched for `kv` and `sai` with runs of one hour.

| Id | Workload | Schema and data | Nodes | Client threads | Duration of a run |
| :--- | :--- | :--- | :--- | :--- | :--- |
| B1 | plain write: saturated, without compactions; at a fixed rate, with them | `kv`, 1 KB document | 1 | 64 | 60 + 90 seconds; 60 seconds + 10 minutes |
| B2 | SAI write, saturated or at a fixed rate | `sai`, 1 KB document | 1 | 64 | as B1 |
| B3 | SAI range query: `n = ?` with 1 match in 10,000, `LIMIT 100`, at `LOCAL_QUORUM` | `sai`, 2 million rows of 1 KB | 3, RF 3 | 32 | 45 + 75 seconds |
| B4 | plain range read: `token(id) > ?`, `LIMIT 100`, at `ONE` | `kv`, 2 million rows of 1 KB | 3, RF 1 | 32 | 45 + 75 seconds |
| B5 | major compaction without a throughput limit | `kv` and `sai`, 3 million rows of 1 KB in 10 sstables | 1 | none | until it ends |

**Gate**
- `SettingsTableTest`, `ConfigCompatibilityTest`, `CreateIndexStatementTest`, `SecondaryIndexManagerTest`;
  `CREATE CUSTOM INDEX ... USING 'JsonIndex'` is rejected with a clear error.
- One upgrade dtest on JDK 21 from the built `dtest-jar`: `ant test-jvm-dtest-dse -Dtest.name=Dse6DialectSmokeTest`,
  HCD 1.2 to this build. `test/bin/build-hcd12-dtest-jar.sh` first builds the old jar, `dtest-4.0.11.0.jar`, on JDK 11
  in `build/hcd12-dtest-jar/`; the target builds the jar of this branch, runs the upgraded nodes from it and passes the
  JVM arguments that HCD 1.2 needs on JDK 17 and later. Every codec and format is loaded by name from that jar.
- The harness shows a lost commit log tail and a failed `fsync` on a plain table.
- The driver runs a comparison end to end on the development machine. The check of the instrument (a build passes
  against itself and fails against itself slowed by about 5%) belongs to the gates of M4 and M7, on a quiet machine.

### M1. Library, engine and the riskiest fork changes

Goal: a JSON document becomes a Lucene document and is found by every filter, without a node; the changes that
endanger other workloads are in and measured.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1.1 | JSON parser with its one configuration: characters as input, the features of the Jackson factory set explicitly; parsed tree, escaped paths, extended values, `$binary`; the walk with the order of its rules (length and depth before the cut), the `_trunc` rules, limits; validation as a pure function, which receives the vector paths. Validation and walk share one counting function; property: an accepted document has no `_trunc` term but that of a vector path. Tests: an extended value as the root; `{"": [1, 2]}`; the number of values the walk visits is the number validation counts, at exactly `max_indexed_values` too | L | 0.1 | M | 4.1, 4.3, 4.5 |
| 1.2 | Numbers: the classifier, canonical value, exact order, bounds of literals. Compared with exact decimals on random numbers and the listed boundaries; the test vectors of section 4.7 | L | | M | 4.4, 4.7 |
| 1.3 | Encodings of format 1.0 in one class used by documents, queries and matcher: typed values, hashes, path terms (the path up to 64 bytes, its hash beyond), `_pk`, `_ver`, `_any`, `_anyn`, `_trunc`, `xp:<n>`, `_vvh:<n>`, sort key. The test vectors of section 4.7, and paths of 64, 65 and 66 bytes | L | 1.1, 1.2 | S | 4.2, 4.7 |
| 1.4 | Parser of the expression: full grammar, `v`, `strict`, `degraded`, `route` and the keys of later phases, parsed and rejected until their phase; the order of its steps; duplicate keys, constants simplified (`{}`, empty `$and` and `$or`), `$not` pushed down, an operator that can match nothing kept in its place, limits with `max_filter_depth` and `max_filter_objects`, errors with their JSON path. The **fingerprint prefix** of the value sent to the replicas, its place in the final size check, and the error for a client value that starts with a prefix | L | 1.1, 1.2 | M | 5.2 |
| 1.5 | `_id`: conversion of literals to the key type, typed `_id` fields, extraction of the key restrictions of a conjunction. Tests: `_id` below nested `$and` and after the push-down, `1e39` on a `float` key, keys over `max_number_length`, `"0xcafe"`, tuples, function calls refused, `1` and `1.0` in one `$in`, the empty key; `0.1` on a `float` key and 9007199254740993 on a `double` key, in equality and in ranges; a range on a `uuid` key is an error; the same key whatever the clock, time zone, locale and network of the node | L | 1.3, 1.4 | M | 5.4 |
| 1.6 | Document builder, in `document` and in the terms of 1.9: parsed tree to every field of section 4.6, tombstones, placeholders and rejected documents. The paths that get sort and aggregation fields are an input, since the first release rejects `sort_paths`; so is the set of dedicated paths, with its "declared" and "both" marks and one operation that looks up, tests and adds in one atomic step. The fields of analyzers and of vector ids are defined, and used by the golden files only (the text file below and 1.15). Tests: two threads, a new path that arrives on both as the shard becomes full: never dedicated for one and catch-all for the other; a full shard with an undeclared path `p`; `p` is declared in the schema; a new path `q` must stay in the catch-all field. A text golden file has the descriptions of every kind of document, one line per field with its bytes in hexadecimal; the shard with the same kinds is 1.15 | L | 1.3, 1.5, 1.9 | L | 4.2–4.6 |
| 1.7 | Matcher of a parsed filter on a stored JSON. Equality with an array or an object is an iterative comparison of the values that stops at the first difference, not a comparison of hashes: hashing a document can cost as much as parsing it. A property test compares it with the hashes. Tests on documents that bypassed validation: lone surrogates, duplicate members, unrepresentable numbers, invalid extended values; a document that is not valid JSON with `_id` under `$or` | L | 1.3, 1.4, 1.5 | M | 3.2, 5.3 |
| 1.8 | Query builder, in `document`: from a parsed filter to the **Lucene-free description** of the query, in the terms of 1.9; the translation to Lucene is in 1.12. Building blocks and operators on dedicated, catch-all and "both" paths, negations, `_trunc`, `_recheck` once at the root. Tests, on the descriptions: every operator of section 5.3 on the three kinds of paths; `$size` above `Integer.MAX_VALUE`, an extreme date and an empty key inside a larger filter, and negated | L | 1.6 | M | 5.3, 19.1 |
| 1.9 | `ShardEngine` and its Lucene-free descriptions of fields, documents and queries. Methods: apply a batch (replace or remove a key), refresh, look up a key, search, count, estimate the matches of a query, find the median token of a split, merge, split; delete by token range, delete by query, delete all, add from another shard; commit with user data, return the user data of the opened commit, the list of maintained vector indexes included; read the user data of the last commit of a closed shard; pin and release a commit, check its checksums; statistics that never block (documents, segments, bytes, merge backlog, reader state, live-document bitsets, buffered bytes; the backlog is filled in by 1.13); a signal for each completed I/O; the role of the shard, serving or being built, changed while it is open; settings read live, the share of the indexing buffer among them. **Merges**: `MergeTask`, and one `MergeExecutor` for the node, given to each factory, to which the engines submit every merge: it lists the merges, stops them, at a drain all of them while the shards stay open, and takes the effective backlog limit; a `MergeGuard` of lane C reports each merge (3.21) and reserves disk space before it starts (5.7). For vectors: named `long` doc values in a document, `_vord:*` and `_vvh:*` copied unchanged into a placeholder from the document visible at the last refresh (for a key written since, the caller gives them), and one doc value of **every** document of a commit read in token order, tombstones included | E | 0.1 | S | 3, 14.2, 19.1 |
| 1.10 | Lucene implementation: translation of the descriptions of documents and fields of 1.9 into Lucene documents, index sort by token, atomic `updateDocuments`, soft deletes, no compound files, commit user data, no wait for merges in a commit, a directory that remembers what it synced and syncs every file larger than 64 MiB in steps of that size as it is written, whoever writes it, and the output of a merge completely, on the merge thread, before the segment is published, version lookup, no process-wide state changed. `apply` keeps the contract of `maxBufferedBytes` also with several threads: Lucene does not count what it is flushing and stalls only at twice its setting, so the setting is half of the limit, or `apply` waits itself. `statistics()` includes the segments that `apply` wrote. From here on the tests of `ShardEngineTester` that need no search, no merge and no estimate pass; a list in the subclass names the others | E | 1.9 | L | 4.6, 6.3, 6.5 |
| 1.11 | `_pk` postings format with a bloom filter per segment, registered by SPI as `JsonIndexKey1` in `META-INF/services`, and the doc values of `_pk` and of the versions in files of their own through a second instance of Lucene's doc values format; the test of 0.3 loads the format from the `dtest-jar`. A commit with a format that this release does not know, or no longer reads, fails with `UNSUPPORTED_FORMAT`, not as corrupt, with a test: the lookup by name throws a plain `IllegalArgumentException` | E | 0.3, 1.10 | M | 4.6, 19.1 |
| 1.12 | Translation of the query descriptions of 1.8 into Lucene queries, with the two query classes of section 5.3. Searcher: token intervals, token windows bounded in hits, merge of segments by token and key, no count of leaf clauses (test with the largest filter the limits allow), deadline inside term and point enumerations, a visit counter (the caller counts the matches it rejects), a bound in bytes on what a search holds (`filter_read_space`), with the reads that do not fit it told to the settings of the table, cost of the lead clause. Tests: 1,025 empty filters; `$or` of 100 `$in` with every type on "both" paths; a selective string range and a selective `$in` beside a broad equality visit about their own matches. From here on all of `ShardEngineTester` passes but for its tests of merges, which come with 1.13 | E | 1.8, 1.10 | L | 5.3, 10.3, 19.1 |
| 1.13 | Merge policy, and the scheduler as the implementation of `MergeExecutor` of 1.9, whose interfaces it does not change: tiers, `max_segment_size`, submit only, node-wide executor with a reserved slot for small merges, abort checks, one rate limiter per data directory with the live share, backlog in segments and bytes, the small segments (below half of `max_segment_size`) beyond what the merge policy allows for their bytes; `maybeMerge()` when a writer is opened, and an entry point for the refresh scheduler that calls it when no merge of the shard is pending or running. Removed tombstones do not count as retained, so a segment where only tombstones were removed is merged, and a segment with nothing left is dropped. The count of the deletes to merge is kept per segment, keyed by its delete count and the identity of its set of hard deletes: each merge lookup asks for it for every segment while the writer is locked; the positions of the tombstones of a segment are read once and kept, and their heap is counted in `liveDocsBytes`. A merge that ends looks for the next merges, so a shard without writes merges until it has no backlog and nothing to purge. The kind of a merge decides its share: the merges of a shard being built, forced merges, and those with more than half of their bytes in segments that a split gave and that have not been merged since, have the share of the builds, the others the live one. **A merge that waits is not registered in the Lucene writer**: only the engine knows it, and the merge policy registers it when `run` starts, if its segments are still there. Otherwise a rollback, a `deleteAll` and a flush that fails would wait for it for ever. Until 3.21 and 5.7 the guard lets every merge start. Tests, with a merge that waits behind a busy executor: `close`, `deleteAll`, a flush that fails, and `shutdown` return, and a merge stopped meanwhile is dropped without asking the guard. Tests of the executor: above the effective backlog limit no merge that is not live starts in the data directory, except those of shards above the limit, and there is no limit before the first one is set; the largest merge of a table starts within a bounded number of merges of its table, also while a shard of the table stays above the limit, and a shard above the limit does not wait for all the merges passed over; both kinds keep a share of the rate; a merge that waits for its rate sees a change of the rate; the rate is delivered with the real clock; `shutdown` returns false while a merge is stuck. Test: a fully merged shard of 2.5 times its target has no backlog after every flush, with 1 GiB and with 5 GiB segments, and flushes of 2 and of 16 MiB. The tests of merges of `ShardEngineTester` pass, and all of it once 1.12 is in too | E | 1.10 | M | 6.3, 6.7, 8.1 |
| 1.14 | **Property test**: random documents and filters; the candidates contain every match, and the rechecked result is equal. It has every case of the model with which the design was checked: filters written as JSON text and parsed; keys of eight types with `_id` rules, whose point reads return the rows of a full scan; every kind of document (valid, not valid JSON, oversized, placeholder, rejected, tombstone); no accepted document cut. Its cases on `$match` come with 8.2. Over-limit arrays, "both" paths, every operand type, every negation, small limits. A fixed set of seeds in CI, many at night | T | 1.7, 1.8, 1.11, 1.12 | M | 3.2, 5.3 |
| 1.15 | **Golden files**: one shard with every field of format 1.0, later phases included, opened and checked by a unit test. It holds every kind of document with `_vord` −1 (tombstone, invalid, rejected, placeholder, oversized) and one with a vector; also a root member with an empty name, a path with `null` only (no dedicated field), an invalid document with `_late`, and a placeholder that keeps `_vord` and `_vvh`. Its commit names a vector index. They can be regenerated until the freeze (7.8) | T | 1.6, 1.11 | S | 4.6, 14.2, 19.2 |
| 1.16a | **C12**, `LifecycleTransaction`: the commit hook in `doCommit`, before the log commits, and the abort path in `doAbort`. Tests with a stub: early open and index summary redistribution (no call), anticompaction, composite transaction, a hook that throws, crash before and after the hook. A test counts the calls of the hook: one per compaction, whatever its number of rows, and none without an index | F | 0.2, 0.4, 0.5, 1.26 | M | 9.3, 13 |
| 1.16b | **C12**, `Flush.flushMemtable`: the hook with the memtable, before writers and transaction commit, and every failure path after it. Tests: failure of the writer, of the transaction and of the index task after the call; several data directories. A test counts the calls of the hook: one per flush | F | 1.16a | M | 6.5, 9.3, 13 |
| 1.16c | **C12**, additions and drops: `CassandraStreamReceiver.finished`, `Tracker.addSSTables`, and `Tracker.dropSSTables` with the path that puts the sstables back in the view. Tests: stream that fails after the call, import (no abort exists), truncate, unreadable directory; the first test of `CassandraStreamReceiver`. These sites run on threads that the `shutdownNow` of a stage does interrupt: check again there the rule that drops an interrupt arriving during the call of a group. A test counts the calls of the hook: one per stream | F | 1.16b | M | 9.3, 13 |
| 1.17 | **C17**: the two message parameters with the layouts of section 10.3, with the serializers of `IndexReadRequest` and `IndexReadResult`, which refuse a row limit above `Integer.MAX_VALUE`; the request put on the command and handed to `QueryPlan.searcherFor`, the result set through `MessageParams` and handed to `QueryPlan.onReadResult`; tokens as 8-byte longs and the value of the result bounded to 16 KiB, the sub-ranges of its two lists together, so that the header fits in the first frame of the large-message connection, 32 KiB guaranteed, and the header of an answer measured before it is sent; ids 100 and 101; a value that cannot be read fails its message, never the connection; mixed versions, absent parameters. The reader does not check the partitioner: an index with stop positions requires Murmur3 at its creation (2.1), and its plan asserts it in `onReadResult` (2.13b). Tests: the largest `INDEX_READ_RESULT` with the other parameters of a read answer at their largest, on the small connection and on the large one with an answer of several frames, plain, LZ4 and TLS; each malformed value over the same connections; the largest `INDEX_READ_REQUEST` and its size; a value with bytes after the known fields is read; an unknown parameter before a known one | F | 0.2 | M | 10.3, 13 |
| 1.18 | **C25**: one-round mode, and the single count of returned rows for plans that ask | F | 0.4, 1.17 | M | 10.3 |
| 1.19 | **C24**, **C48**: row and byte limits per replica and **one stop position per replica**. Each replica is continued from its own position with only its own remaining ranges, without a barrier and without a new round, so an endpoint context sends several requests; a row is emitted when every contacted replica of its range has passed it; rows beyond stay under `search_merge_space`, reserved from `search_space`, with limits that grow. The discard rules 1 to 6 of section 10.3. The rows held and the byte limits of unanswered requests are reserved through `Index.QueryPlan.rowSpace()`: the first call with the 64 KiB floor, repeated for up to `maxWaitNanos()`, growth up to `maxPerStatement()`, `reserveAnyway` for what is held beyond, everything released by `close()`; the accounting object is the index's, written with its query plan. Until this reservation is in place no plan answers true to `runsInOneRound` (1.18), which lets every replica answer in the same round. Short-read protection off; `rangesQueried` counts complete ranges; the sensor times of a replica are added once, with those of all its answers, when the coordinator closes. The accessor that tells whether endpoint grouping is on, with `@VisibleForTesting` removed from `RangeCommandIterator`. Tests: a **randomized merge**, the coordinator over simulated replicas that may hold different versions: levels of 1 to 3 replicas, several keys per token, rows larger than the byte limit and than the whole space, writes during the read, pages to the end of the data, a node that refuses to let the reservation grow. It asserts that rows were discarded with an answer in flight, that no row is lost, wrong, repeated or out of order, that the space is passed by one row per attempt at most and one byte limit for each answer that will not be used, and that it ends when only one request can be reserved. The simulated replicas can also fail, be slow, never answer and report ranges: 2.20 and 2.21 use that; contiguous ranges, 1 and 16 tokens per node, a filter with no match and a small `max_docs_visited` visit at most 1.2 times the documents of one pass; skewed ranges; SAI unchanged; with a counting stub of `RowSpace`: the bytes reserved are never less than those held, nothing is reserved after `close()` with requests unanswered, a node with less than 64 KiB free gives `INDEX_OVERLOADED` and sends nothing; the sub-ranges of a result are intersected with the ranges asked of that replica before they are used or remembered: a joined sub-range can span tokens between them | F | 1.18 | L | 10.3, 10.7, 13 |
| 1.20 | **C4**: an index that owns its build status; the three `report…` methods of `SIM`. Test: a stub that finishes late while a SAI index is created | F | 0.2 | M | 9.1, 10.6 |
| 1.21 | **C2**: `CreateIndexStatement` calls the three static methods of the index class, found by reflection, **in this order**: `completeOptions` (ranges, among them 1,000 – 1,000,000 for `max_parsed_values`; `max_indexed_values` and `max_array_length` at most `max_parsed_values`, defaults included; normalized path lists, defaults, a new nonce that replaces one given by the user); `fromIndexTargets`; the duplicate check through `sameDefinition`, which ignores the nonce on both sides and ends the statement when an equal index exists; `validateStatement` (statement rules, limits, warnings), skipped outside daemon mode. Tests: equal options in another order with and without `IF NOT EXISTS`, also when `allow_create` is false or a limit is reached; the output of `DESCRIBE` given back; `CQLSSTableWriter` | F | 0.2 | M | 2, 5.1, 9.3, 13 |
| 1.22 | **C3**: `CREATE MATERIALIZED VIEW` and `ALTER TABLE ... WITH` (memtable type and compressor) ask the indexes, through `validateCreateView` and `validateAlterTable` | F | 0.2 | S | 2 |
| 1.23 | **C8**: completion of an update transaction in a `finally` around the put. Fault tests: a second index throws in `indexerFor`, the put throws, a failure after the put | F | 0.2, 0.4 | S | 6.3 |
| 1.24 | **C10**, **C11**, reads only: the new failure codes from 505 up; exceptions with the marker interface logged at a limited rate by `InboundSink`, and their reason kept by `StorageProxy.LocalReadRunnable`. The first tests of both | F | 0.2 | M | 5.2, 10.3, 13 |
| 1.25 | **C50**: `MemtablePool.hasBlockedWrites()`, true while a thread waits for memtable space, on heap or off heap, from a counter, not from `getWaiting()`; the supplier "sstable writers finished" from `Flush.flushMemtable` to the flush task. Tests: a write parked on each side, and none after it goes on; a parked write released by the barrier of a flush: false once its thread goes on. The test of C50 with slow commits, a small memtable space and a second table without an index needs the index, and comes with the flush task (2.7) | F | 0.2 | S | 6.5, 13 |
| 1.26 | **C51**, `CompositeLifecycleTransaction`: abort the main transaction when the checkpoint, prepare step or commit run by the last part fails. A test reproduces the leak first: the originals stay marked as compacting. Before 1.16a, valid without an index. When the log has already committed, the main transaction is left as it is; a failure of the abort is kept as suppressed | F | none | S | 13 |
| 1.27 | **C52**, `Flush.flushMemtable`: a flush that fails from the commit of its first writer until its sstables reach the tracker releases the readers of its writers, through `finished()` for the committed ones, and aborts the writers that a throwing commit left `READY_TO_COMMIT`; a committed writer is never aborted. A test reproduces the leak first, on a table without an index. Right after 1.16b, valid without an index | F | 1.16b | S | 13 |
| 1.28 | **C53**: the deadline of the request given to `Index.validate`, from statements, batches and both Paxos variants, through default methods that keep every other index unchanged. Tests: one deadline for every update of a statement, an internal statement, a single-table and a multi-table batch, a counter update, an LWT in both variants, and the old method for an internal LWT | F | 0.2 | S | 6.3, 13 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| L | 1.1, 1.2, 1.4, 1.3, 1.5, 1.7, 1.6, 1.8 | `model`, `query`, `matcher`, `document` | |
| E, then T | 1.9, 1.10, 1.11, 1.13, 1.15, 1.12, 1.14 | `engine`, `META-INF/services`, their tests | |
| F | 1.26, 1.16a, 1.16b, 1.27, 1.16c, 1.23, 1.20, 1.21, 1.22, 1.25, 1.24, 1.17, 1.18, 1.19 | `db/lifecycle`, `db/streaming`, `ColumnFamilyStore`, `SecondaryIndexManager`, `cql3/statements/schema`, `utils/memory`, `RequestFailureReason`, `ReadCommand`, `ReadCommandVerbHandler`, `MessageParams`, `net`, `service` | |

The order of lane F: the riskiest change first (1.16), then what the core waits for (1.23, 1.20, 1.21, 1.22, 1.25),
then what the reads need. 1.18 and 1.19 have no consumer in the index before M2 (2.26) and M4 (4.3). 1.12 starts when
1.8 is in: until then lane E has 1.13 and 1.15.

**Gate**
- 1.14 and 1.15 green; every operator of section 5.3 has unit tests in the query builder and in the matcher.
- Crash and abort at every point of 1.16a to 1.16c: before the hook, after the hook and before the commit of the
  transaction log, after the commit; for compaction, flush, stream, import and drop.
- The SAI unit and dtest classes that cover the paths changed by 1.16 to 1.25, named in the review of each task.
- The paired comparisons after 1.23 with 1.25, and after 1.19.
- The tests of 1.16a to 1.16c that count the calls of the commit hook per flush, compaction and stream.
- 1.16 and 1.19 each get a second, separate deep review.

### M2. Write path and queries on one node

Goal: a node indexes live writes at full speed, refuses overload on the coordinator, and answers every filter. Restart
is not supported yet. The largest unmeasured assumption of the design, the write cost, is measured here.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 2.1 | `JsonIndex`, `JsonIndexGroup` with all their delegates and every method forwarded; an instance factory that returns the **inert instance** outside daemon mode. Metadata and statement rules, the encrypting compressor in both `validateOptions` and `validateAlterTable`, which refuses only what the statement changes and warns when `gc_grace_seconds` is lowered below the hint window; the check of the table when the index opens, at each schema reload and when a view is created or dropped, with `BUILD_FAILED` and its reason and no indexing while a rule is broken; frozen options, nonce and definition hash kept by the instance, normalized path lists, a path that is both a sort path and the path of a vector index rejected, warnings, the `HCD_1` error; `max_indexed_tables`, with the refusal of a document index when the guaranteed shares of `queue_space` would pass half of it, and `max_path_indexes_per_table`; `CREATE INDEX` refuses an index whose definition (name, nonce and options with their lengths), with those of the other JSON indexes of the table, passes 256 KiB, so that the journal record of the definitions stays under its 1 MiB whatever `max_path_indexes_per_table`; the key `nonce` of the creation nonce, written only by the completion of `CREATE INDEX` (a definition without one is unreadable), and kept by the journal as a private literal tied to the options class by a test; a **second document index** rejected, and the lowest id wins when two were created at once; options of later phases rejected; a path index found in the schema is registered as not queryable with a log line, and its `vectors/` is left alone; the path of one with `dimension` is given to validation and to the walk as a vector path (one scalar, only `_exists` and "cut at p"; type and dimension not checked), unless an index with `sortable` and a lower id has that path: the rule of section 4.5 is applied to both options although this release supports neither. `Index.validate` on documents, off with `skip_validation`; before it parses it takes a permit for the bound of the parsed tree, peak of the parse included (section 6.3), from a space of its own, of `parse_space` bytes of heap and not shared with the indexer threads, waits at most the time left of the request and then refuses the write with `OverloadedException`; it gives the parser `max_parsed_values`. `CREATE INDEX` warns when the bound of section 6.3 for a document of `max_document_bytes` with 64 sort paths is above 256 MB. Tests: `ALTER TABLE ... WITH` to an encrypting compressor and to a refused memtable type, and of another option on a table that already breaks a rule; a view, a mask, a compressor and a memtable type that reach the node without passing the checks, and their removal; a write is refused in time when the space is held; a write is accepted while every permit of the indexer threads is held. Status owned by the index, which reports *building* from `register` and *failed* when its initialization task fails; `BUILD_FAILED` with its reason on a replica that has data for the table | C | 1.1, 1.20, 1.21, 1.22, 1.23 | M | 2, 3, 5.1, 14.2, 16 |
| 2.2 | Shard set: initial count per data directory, shards that cover the whole ring, cut evenly while the node has no boundaries (before its first join); placement by `DiskBoundaries`, directories by nonce, generation and shard, routing by token when an entry is queued. The user data of a commit: nonce, format, generation with its path indexes, shard and parent ids, state (building or serving), token slice, split factor, dedicated paths with their "declared" and "both" marks, an empty list of maintained vector indexes that is never copied from the opened commit. The boot counter and the journal sequence are parameters, supplied by 3.1. Test: a commit that names a vector index is opened, and the next one names none | C | 1.10, 2.1 | M | 3.1, 4.5, 9.3, 12, 14.2 |
| 2.3 | Indexer queues: write entries that own heap memory, charged to `queue_space` with the guaranteed share of each table; one permit taken by an indexer thread for each batch before it parses, for the sum of the bounds of the trees and of the descriptions of its documents given in section 6.3 (a batch takes documents while their bounds fit in `parse_space` over the threads, at least one), the Lucene fields made of it included, with the set of constants of the size of a reference chosen at startup, from a space of `parse_space` bytes of heap; bound and space are `long`; one above the space is parsed alone; no second permit after the parse; given back when its directory stalls, returned once and granted in the order of the requests; the comments on `parse_space` in `cassandra.yaml` and `JsonIndexOptions` say that it bounds the heap of descriptions too; reservation, completion, four lanes (the refresh entries of a memtable being flushed served with its writes), entries routed when queued, run list by table then shard, one or two threads per shard by key hash and all the idle ones for a shard being built, **barriers** over lanes and entries in flight, epoch of each memtable. The division of a shard between threads changes only with no entry in flight; its threads share one set of dedicated paths, through the atomic step of 1.6. A directory is stalled after 10 seconds without an I/O call completed or an entry applied, then takes one probe thread at a time until it moves again, and never takes the last free thread. A batch not applied (stall, stop) goes back to the head of its lanes; documents the engine rejects become rejected documents; a thread that fails outside a batch is replaced. Tests: entry ownership on every memtable type with `offheap_objects`; two directories, one stuck with a document whose permit is the whole space: the other goes on indexing, and the space has its size after the disk recovers; a slow disk with the sync of a 5 GiB merge is not stalled; two threads, a new path that arrives on both as the shard becomes full: never dedicated for one and catch-all for the other. The invariant of the indexer threads: none waits, directly or through a task it waits for, for a flush of any table, the end of an epoch, memtable space (so none writes through the write path of Cassandra), a write barrier or the completion of a write | C | 2.2 | L | 6.1, 6.3 |
| 2.4b | **Live shards and a first refresh**, split from 2.4 so that the query can be built beside the version rules. When the index of a table starts, it opens the shard set of 2.2 and the queues of 2.3, so live writes are indexed (plain replace until 2.4a); it closes them at drop (invalidate) and at unload, which keeps the files. A write whose indexer ran before `open` queues nothing, so any build or scan of existing data starts after `open`; without one, an index created on a table that holds rows indexes only what is written after `open`. **Queryability**: after `open`, a write-order barrier with a time limit, then the index is built, and queryable, only if the table has no live sstable and every memtable, live or flushing, is clean; else it stays building. A schema reload keeps the state. An sstable added without a flush (streaming, import, refresh, sstableloader), seen through the tracker of the table, makes it building again; a failed shard queue or a write dropped without being indexed makes it failed with the reason, checked by the refresh timer before each refresh of the table. Tests: an empty table gives a queryable index; a row in a memtable or an sstable keeps it building; a write racing the opening never leaves a queryable index missing a row; an `ALTER TABLE` keeps it queryable; an import makes it building; `isIndexQueryable` and the gossiped status agree. `isQueryable(status)` judges the status it is given, which the coordinator applies to the gossiped status of every replica: a built status of a document index, whatever the state of the local index. An index that loses the document role while its shards are open queues nothing from then on, so it fails for good. An index that a reload makes the document index (the winner of two indexes created at once is dropped) reports failed, "drop and create it again". It creates the `EngineSettings` of each table that the engines of 1.9 read: `maxReadBytes` reads `filter_read_space` of `JsonIndexOptions` at each call, and `readInReducedMode` marks the table's `ReadsInReducedMode` of section 21.1. Test: a change of `filter_read_space` reaches the next search of an open shard, and a search that does not fit it is counted. A timer refreshes each shard at `refresh_interval`: the interval half of 2.11, which adds the trigger by memory, the watermark and the merges of a full shard. Every open shard is refreshed every `refresh_interval_ms`, without the `refresh_min_bytes` and `refresh_max_interval_ms` conditions of 6.4, which 2.11 adds. The close waits for the refreshes and the batches in flight up to `flush_wait_timeout`, fails the queues whose batch still runs and closes the shards anyway. At open, files of the index left by an earlier start are deleted, which is safe only while nothing names the shards (see 3.3). The merges run on the executor of 1.13 with a guard that allows every merge until the guard of 3.21. Tests: a document written through CQL is in the shard's reader after one interval; nothing is opened by the inert instance | C | 2.3 | M | 6.3, 6.4 |
| 2.4a | Versions: the version of a legacy cell with an invalid deletion time says "never expires", in the local deletion time and in the purge base, and it keeps its TTL: against another expiring cell of the same timestamp it is a tie of rule 5; rules 2 to 6, tombstone documents, placeholders without a version for ties, rejected documents; concurrent version map, lookup order, early refresh when its space is used; order of arrival tested on permutations. Use `addDocuments` when the lookup proved the key absent; for present keys choose between the delete term and a delete query on the key after the measurement of 2.28. The rejected documents of 2.3 (system fields, `_recheck`, the stamp of the entry) get `_late` when it applies and their entry in the version map, and are counted in the `rejected` metric; the refresh entries of 2.3 replace with a plain `replace`, and keep the vectors with `replaceKeepingVectors` only for the keys that the version map shows unchanged since the last refresh. A write entry never replaces a placeholder without a version, also one queued after it (rule 6): tested on the permutations of a write and a refresh entry of one key in different lanes. | C | 1.6, 1.11, 2.3 | L | 6.2, 6.3, 6.6 |
| 2.5 | Refresh entries: unfiltered base read with the source of the winning version, epoch stamp from that source, coalescing with the lowest and highest epoch, `refresh_queue_space`, `refresh_share`. An entry knows the windows that wait for it, and a gap does not drop it then; one for a scan entry that finds no space leaves a placeholder **without a version**. A base read counts for the directory of the sstable, and none is started for a stalled one. A failed read leaves a placeholder **without a version**, which a write entry queued before it and applied after it does not replace (rule 6 of 6.2). Tests: an sstable on the stuck disk and the shard on the healthy one; stored V@50, W@100 whose put fails, the read of its refresh entry fails, then a hint X@60 arrives: X is indexed. `refresh_share` and `build_share` replace the strict order of the lanes of 2.3 for the lanes below those of a memtable being flushed, which stay first. Restore the check of `testOrderAndBarriersUnderLoad` on every key, now that refresh entries read the row: no document replaces a newer one, and every key ends with the document of its row. | C | 2.4a | L | 6.3 |
| 2.6a | Pressure and admission: measured service times, the four terms, share per table; refusal in `Index.validate` on the coordinator when more than half of the local replicas are over the mark, its own shards included. **A replica never refuses**: what does not fit is dropped and marks a gap in memory. The **effective backlog limit** of the node, from the maps, the reader state and the number of open shards, computed again once a minute and given to `MergeExecutor.setEffectiveBacklogLimit`. Builds, background tasks and purge replacements wait above 1 ×, admission closes above 1.5 ×; above 3 ×, until it is under 1.5 × again, the shard counts as full, a shard not serving yet above 1 × (3.6 and 5.1 say what their windows do). Commit log replay stops waiting for a stalled directory, or after `flush_wait_timeout` without space; an entry of any size is taken when its table has nothing queued. One test per constant of `WriteOptions`, failing when one is added; an LWT refused with both Paxos variants, and the next one passes; commit log replay with a queue of one entry and a memtable that must flush, and a second table whose flush is due while replay waits, which completes once the entry is taken, with a stuck second directory (the node starts), and with an entry larger than the free space; merges at a tenth of the rate: the number of segments stays under the limit; the effective limit of each row of the table of section 6.7; many small tables with merges stopped, with equal and with uneven backlogs: maps and reader state stay inside the budgets, but for what was queued; a shard opened with 320 small segments recovers without a write | C | 1.13, 2.5 | L | 6.3 |
| 2.6b | Pressure of the replicas on the coordinator: received from `Index.onReplicaPressure`, kept per replica and token slice for `admission_pressure_ttl`, replicas of the local datacenter only. Tests: a coordinator that is not a replica lets at most one round of writes through per `admission_pressure_ttl`; one slow replica (its merges at a tenth of the rate) and an overloaded remote datacenter leave gaps there, **no hint**, a bounded number of segments and a complete base table; with LWTs only, both Paxos variants, and every replica over the mark, a coordinator that is a replica and one that is not refuse | C | 2.6a, 2.17 | S | 6.3, 13 |
| 2.7 | Flush task: wait for the entries of the memtable, commit executor per data directory, **one budget** `flush_wait_timeout` for the wait and the record; an expired wait leaves a gap in memory. At most `memtable_flush_writers` − 1 threads (at least one) wait for the whole time, the others a third of `flush_wait_timeout` plus 10 seconds. The wait for the shards also ends when writes have been parked for memtable space for 500 ms without interruption and the sstable writers of the flush have finished (1.25), except during commit log replay. A shard that expired before and a stalled directory are not waited for; the task never throws. The task and the commit hook run on a flush thread that every table shares, before the memtable's memory and commit log segments are released: they are bounded and never wait for a flush or for memtable space, which with one flush writer deadlocks. Startup warning when `memtable_flush_writers` is 1. An expired wait never makes an entry read a released memtable. `flushing(e)` also moves the entries of epoch e that a thread has taken, so a batch given back after `flushed(e)` returns to the flushing lane and not to the live lane behind newer flushing entries of its keys (test: a batch of epoch e taken, `flushing(e)`, a newer write of the same key, `flushed(e)`, the batch given back: the older write is applied first). Test: slow commits, a small memtable space and a second table without an index: no write waits for the index; memtables that fill faster than sstables are written, with commits faster than the writers: no gap | C | 1.25, 2.6a | M | 6.5 |
| 2.8 | Journal file format 1.0. Header with the boot counter and the checkpoint sequence; wall clock in the record frame; next generation and shard ids; every record type with its serializer: `flush` with the gaps per target, `built` with its kind, the ids read and the start sequence, `shard-failed` with the corrupt flag, `shard-reopened`, `truncate` with the shards removed and added and the epochs retired; every shard added, in `shards` and in `truncate`, with its number of attempts (0 after a split, a merge, a relocation, an operator's rebuild or a truncate); `settings` with the switches and the pause; pending entries with target, mode, cause, report and since, and in a checkpoint the sequence of **each token range**. Checkpoint, a reader that tells a torn tail from a damaged copy, version header, unreadable format. `skip_validation` is not in the journal. The startup checkpoint and the one after an undone switch take a sequence of their own. Tests at the level of a file: the records after a damaged checkpoint are read. A golden journal joins 1.15. Nothing of it is deferred to 2.9: the tests that choose between the two copies at startup are in 3.3 | C | 0.1, 1.15 | M | 9.3, 19.2 |
| 2.9 | Journal state as a pure structure, for **every** record type (a transaction written in parts arrives from the reader merged, as one record or one open transaction, with the sequence of its last part, and is applied once; a `flush` record holds one gap per target, the union of the ranges of all its marks, both views while a switch waits, and an `add` one added sstable per sstable id, so the record's constructors never refuse what the flush hook builds): epochs with their low-water mark, known sstables, open transactions, shards and generations, and the **pending set** by token range and target with its reports. A range has the sequence of the record that added it, or moved it to its present target, and `built` clears only the ranges with a sequence below its start sequence. A record takes its number and changes the state in one step. Property tests: the replayed state equals the state in memory, open transactions compared after step 6 of the startup (the end of an `add`, `replace` or `drop` has no record), for every interleaving of add, commit, entry in the tracker, window start and end, gap mark and compaction; split and merge of ranges; a gap of a shard being built never touches the shard that serves; interleavings with the switch of a rebuilt shard while a window of the serving generation runs (the entries it moved are not cleared), with a switch that is undone after later records, and with a truncate (epochs retired). Gap marks kept for both views while a switch waits, unknown targets ignored, the entries of an aborted `drop` stay. An `add` whose sstables get no tracker notification (an import or a stream that failed after the hook, before or after the view) stays open until a tracker notification or a `replace` names one of them, or the next start: its sources stay pending with their report, are never taken for sstables read, live or lost, and no window or source scan reads them (the index holds no reader of theirs). Tests: two shards of one serving generation with a gap in one epoch (one gap of the generation in the `flush`); a split switched while a write is dropped, with marks of the generation in both views; a flush between a switch and its undo, with a gap of the old shard and with one of the new; a `drop` between a switch and its undo; an aborted `drop` whose ranges overlap an older entry; a flush whose record stays queued, its sstable compacted, a new file with a checkpoint, then a crash; a gap marked while the record is queued; an `add` that gets no tracker notification, with range builds over its ranges (its entries stay), then a `replace` that names it. **2.27 passes with this state in place of its reference**, and the two are compared after every record | C | 2.8, 2.27 | M | 6.5, 9.1, 9.3 |
| 2.10 | Journal writer: one thread **per data directory**, shared syncs, two copies, a new salt for each file (`JournalHeader.forNewFile`), records that arrive while a checkpoint is written are written after its end (nothing comes between its frames), the `flush` and `add` records built as the state gives them (one gap per target, one added sstable per id), a transaction record above 1 MiB − 64 bytes split by `TransactionParts.split` and its parts written back to back with nothing between them, in one file, with one sync after the last that its caller waits for, and the caller gets the sequence of the last part; when a write fails between two parts, the writer rotates and writes the whole transaction again from part 0 in the new file (the parts left in the old file are a torn tail there); a `built` or `truncate` above 1 MiB becomes a new file whose checkpoint holds the change in items, which cannot loop; items kept under 1 MiB (a pending entry of more than 16,384 ranges split, failure reasons cut to 1,024 bytes, the truncated sstables of a directory over several items), record classes with a bounded wait (a switch that cannot be made durable is undone, and no window starts while one waits), rotation, new file after a failed write or sync, spare file, unavailable state; the complete interface for later tasks. A copy is dropped `flush_wait_timeout` after a record was handed to its thread, whatever its caller does; a wait that ends earlier leaves the record queued. Fault tests: failed `fsync`, stale copy, full disk; a failed write of part 2 of a transaction of 3 parts (the new file holds the whole transaction, the old one ends torn at its part 0); a `built` and a `truncate` of 60,000 sstables with UUID ids; a stuck, not failed, disk with two directories and two tables; a damaged checkpoint after a failed write, which leaves a hole in the sequences; a copy absent for one restart that comes back with a higher sequence. The choice between the copies at startup is tested in 3.3 on the copies this writer leaves: a crash between the two startup copies, a damaged startup checkpoint, a copy absent for one restart that comes back with a higher sequence. **2.27 passes with this writer**: what a crash keeps is what the writer had synced | C | 0.5, 2.8, 2.9, 2.27 | L | 9.3 |
| 2.11 | Refresh scheduler and visibility watermark, over the timer of 2.4b. The trigger by memory is at a quarter of the share of a shard, since `apply` writes segments itself, from half of the share on in 1.10 (6.4). Test: a shard being built with a steady load is refreshed. At every tick it asks for the merges of a shard that counts as full, through the entry point of 1.13. The version map share of a shard gets a floor of a few batches, or the early refreshes a minimum interval, so that thousands of shards do not refresh at every batch. Test: a full shard with no merge pending or running recovers without a write. The conditions of 6.4: a serving shard is refreshed when at least `refresh_min_bytes` is pending, and every `refresh_max_interval_ms` anyway. **One refresh in flight per data directory** (`NodeShards.dataDirectory` as the key): the other shards of a directory whose refresh runs are skipped, so a hung disk holds at most one refresh thread and the shards of the other directories go on; the stall detection of 3.5b marks the stuck shard stalled. Tests: with one directory's refresh held, the shards of another directory are refreshed at every tick; the held directory gets no second refresh. A tick re-reads the share of `indexing_buffer_space` of the idle shards, which an `apply` reads otherwise | C | 2.7 | S | 6.4 |
| 2.12 | Minimal truncate: barrier behind which the queued entries are dropped, `deleteAll`, commit. The task never throws. Entries are routed when queued (2.3): the entries queued for shards that the truncate replaces move to the queues of the new shards, by token, behind its barrier. **Drop off the schema thread**: today the invalidate task of a drop waits on the schema thread, holding the monitor of the index manager, up to `flush_wait_timeout` for the refreshes and batches in flight. After `writes.close()` and `queues.close()`, which are fast, the waits, the close and the deletion of the files go to a closer task, which deletes the files when the barriers pass or the timeout ends. Tests: a drop with a batch held returns at once and the files go once the batch ends; a create–drop–create with a batch held of the first index does not wait. **The write-order barrier of the opening** moves off the index-management thread, which today it holds, with the shards lock, up to `write_request_timeout`: the barrier is issued at the opening and the check finishes from a scheduled poll, and a check that times out is tried again, instead of leaving the index building until a build or a restart. Test: a write held past the timeout, then released, lets the index become built | C | 2.7 | S | 12, 16 |
| 2.13a | Range query on the local node, **the first query through CQL**: plan, row estimate, read of the candidate row, matcher, token paging, `INDEX_NOT_AVAILABLE` for an unknown index or definition. The prepared query of the filter lives for one execution on one replica, is never cached across queries, and counts in the memory of the query: up to about 21 MB for the largest legal filter bound to the three kinds of shard. A search of 1.12 holds at most `filter_read_space` beside it, which the heap budget `filter_max_concurrent` × `filter_read_space` of section 20 accounts for, but for the matches of one token, one or two rows; the deletions by query of purges and cleanups are not bounded by it, and run one segment at a time. A cold `estimateMatches` of the largest filter takes about 100 ms: if the plan needs a bound, the fix is a `maxWork` parameter of the engine, 0 for an answer from the statistics of the fields only. The stop signal of the searches and counts of 1.12 is wired to the read command: it answers true once `isAborted()` of its monitor does or the timeout of the read has passed, since a read in reduced mode does work proportional to its candidates times the members of its filter and nothing may run after the client gave up; it reads only volatile state, the monitor's and an approximate clock against the deadline, since the engine asks it at every segment, window and query on a field and every 64 candidates. A stopped read (`OperationStoppedException`) answers the coordinator with a timeout, not a failure, and does not mark the shard failed. Test: a read in reduced mode whose timeout passes ends with a timeout, releases its searcher, and leaves the shard serving. Test through CQL on one node: insert, wait one refresh interval, `SELECT ... WHERE expr()` for each kind of filter | C | 1.7, 1.8, 1.12, 2.4b, 2.15, 2.16 | L | 10.1, 10.3 |
| 2.13b | The rest of the range query: fingerprint; the registry of running queries, with a way to end them; the searcher sets `INDEX_READ_RESULT` only when the request is not null, and never on an answer whose rows may be dropped; the plan accepts every `onReadResult`, since the tokens of a result are Murmur3 by construction of `IndexReadResult` and the index exists only on Murmur3 tables; the results follow the version rules of 2.4a (tests with ties, tombstone documents and rejected documents); the keys of shards whose slices overlap (two generations, a split) merged in ascending order (tests with two generations and with a shard and its halves); a key out of order, within a shard or across the merge, still fails the read | C | 1.17, 2.4a, 2.13a | M | 10.1, 10.3 |
| 2.14 | Point reads and `_id` equality, no Lucene. Cases: `_id` with an equal and with a different restriction on the CQL key, `$in`, conjunction with other clauses, contradiction, `SERIAL`, bound value; an expression built from a message after the index is dropped; the keys of `_id` given by `partitionKeysFor`, which 2.18 reads. Short-read protection never sends a single-partition command with the range plan for a table without clustering columns (`ShortReadRowsProtection.moreContents` stops at the empty clustering), so the searcher fails such a command (unit test) | C | 1.5, 2.13b, 2.18 | S | 5.4, 10.2 |
| 2.15 | **C18**, **C19**, **C20**: columns read by an expression; expression of a message built through `customExpressionForReplica`, at its first use, `customExpressionFor` for statements only; `queryPlanFor` does not parse; an unknown index fails at execution with `INDEX_NOT_AVAILABLE`; `toCQLString` without the index; a range command without a plan fails; `PaxosRequestCallback.executeOnSelf` reports the reason of an `ExpectedReadFailure`, not `UNKNOWN` with a stack trace, and logs it with `ExpectedReadFailure.logAtLimitedRate`, as `LocalReadRunnable` does; test: a `SERIAL` read refused on the coordinator's own replica with Paxos v2 | F | 0.2, 1.24 | M | 5.2, 10.1, 13 |
| 2.16 | **C21**: no plan for a single-partition read, at creation and at deserialization. Tests with index hints and with the property off, and an expression built from a message after the index is dropped | F | 2.15 | S | 10.1, 10.2 |
| 2.17 | **C9**: the pressure from `Index.reportedPressure` in the write response, as the custom parameter `json_index.pressure` with the layout of section 6.3, added by every handler that applies a write: `MutationVerbHandler.respond`, `PaxosCommit.RequestHandler`, `PaxosCommitAndPrepare.RequestHandler`, `PaxosPrepareRefresh.RequestHandler`; `ResponseVerbHandler` hands it to `Index.onReplicaPressure` before it looks at the callback and outside the code of the sensors. Tests: an answer after its callback was removed, sensors off, older peers, bytes after the known fields; a table written with LWTs only, both Paxos variants: every answer to a commit carries the pressure | F | 1.24 | M | 6.3, 13 |
| 2.18 | **C22**: keys yielded by an expression, decided at execution and read as one parallel group in windows, paged statements included; `IN` on the key beside an expression; guardrails at execution | F | 2.16 | L | 5.4 |
| 2.19 | **C23**, **C43**: `count_max_rows` in the aggregation pager, rejections (`DISTINCT`, aggregates, partial key, other columns above `ONE`, among them an SAI restriction next to `expr`, which becomes a filter after the index, `NODE_LOCAL`), permission check on a masked key through `Index.expressionUsesPartitionKey`, wherever `_id` appears. Tests: `$gt`, `$ne`, `_id` under `$or`, a sort by `_id` | F | 2.18 | M | 2, 5.2 |
| 2.20 | **C26**: second request context per endpoint, retry per range, the floor of a request to a substitute lowered to the largest row received when that is less than 64 KiB (1.19 uses 64 KiB, as no row is received before its first requests), scheduled check that moves a slow attempt at most once per range, the substitute rules 1 to 5 and the double-failure rules 1 to 3 of section 10.3; an attempt that `onReadResult` fails retried in the same way; abandoned attempts. Test: the randomized merge of 1.19 with: a replaced attempt, its rows discarded later, some of them in **a range it had completed**; a slow attempt and its substitute both open when rows are discarded; **two failures at `QUORUM`** with replicas that hold different versions; a range reported not indexed, and one reported **incomplete with `"strict": true`**, after a first answer; a replica that never answers. A statement may end without its rows only when no replica is left, the space is not free or the deadline has passed; the ranges reported by a replica are intersected with the ranges asked of it before they are retried or remembered; stop positions switched on only as row 4.3 says; the time queued measured from the arrival of the request on the replica, if the metric must leave the transit out (the arrival time then has to reach the command) | F | 1.19 | L | 10.3 |
| 2.21 | **C27**: completion reads in batches, as a separate class chosen by the plan in `DataResolver`, with access to the attempts and to the reservation of its coordinator: it asks the substitute in place of a replaced replica, and its reads discard the rows held after the lowest stop position; the tests of the shared one run on both; the randomized merge of 1.19 with completion reads; a completion read due to a replaced replica, and one due to a replica that completed its ranges and is then down; a window cut to the keys that fit | F | 2.20 | L | 10.3 |
| 2.22 | **Write cost measurement, first run**: one hour of sustained ingest of both reference documents with refreshes, merges and flushes on, 100 million documents on one shard; lookup with a cold page cache; merge bytes per ingested byte. The baseline is the rate held with compaction keeping up | T | 0.4, 1.13, 2.11, 2.23 | M | 6.7 |
| 2.23 | Metrics of the write path: queue delay and use, refresh lag, refused writes, dropped entries, gaps, commit time, expired flush waits, busy indexer threads, merge backlog. `IndexerPool` takes its thread factory as a parameter, the seam of a test in which a replacement indexer thread fails to start: logged, not rethrown, one thread fewer in `runningThreads()` | C | 2.11 | S | 21.1 |
| 2.24 | **Default of `indexer_threads`**: the ratio of 2.22 at half of the cores, a quarter, three quarters and all, for both documents, alone and beside a build of another table. It records the ratio at the default and at the best value, and confirms the default or changes it in the code and in section 20 | T | 2.22 | S | 6.7, 20 |
| 2.25 | **C6**: the inert instance of 2.1, proven per offline tool: `json_index/` is byte-identical after each one, and nothing is opened or started; also `loadSSTables` false and client mode | C | 2.1 | S | 9.3, 12, 13 |
| 2.26 | Trial of the grouped range reads with the real searcher: a test plan over 2.13b on three nodes, with a stop position, a retry and a filter with no match | T | 2.13b, 2.20 | S | 10.3 |
| 2.27 | **Randomized model of the journal**, written before the state it checks. A simulated node (base rows, memtables, sstables, tracker, shards, and the steps of every operation interleaved at random) writes the real record classes of 2.8, cut in parts by size through the writer's own rule; a small reference state, part of the test, applies them and sees only their fields. The state is reached through one interface that takes whole merged transactions, as the reader of 2.9 delivers them, so that the state of 2.9 plugs in without an adapter; states are compared through a normalized view. *Operations*: writes in two steps; flushes with gaps, more than one at a time, with a record that stays queued, failed ones; streams, compactions, dropped and vanished sstables; windows of both kinds, also running while a switch waits; shards that fail, reopen, are replaced by an empty one and run out of attempts; a shard built beside a serving one, its switch done and undone; split, merge, relocation; truncate, also a late one, one during a rebuild, and one with a flush, a stream, a drop or a failed-flush epoch running; checkpoints; an unavailable journal; a crash at every point, with any part of the records not yet durable, also at every point of a shard replacement and of a rebuild start. Now and then a burst runs several of these operations, drawn at random, on the same shard, with their steps interleaved at random. *Pass rule*, after every step and every restart: the model keeps its own record of what each target lacks (by source or mode, cause and report, with the oldest time), of its marks of the gaps, the known sstables, the open transactions and the truncate marker, never taken from the state, also across a restart, and they equal the state's; the undo of a switch and the checkpoint with a sequence of its own go through the state; an exception of the state is a failure; the open epochs of the state are the open memtables; a replay from any earlier checkpoint gives the state in memory; every base row is in its shard, or under a pending entry or a gap of that target, for the serving generation and for each shard being built; a document without a row only in the three cases of section 12. At the end of each run, and now and then during it, everything is flushed and built and nothing may stay pending. *Controls*: seeded bugs of the reference and rules taken out of the model (the start sequence of a window, also off by one; the slice that fails; *opening*; the marks for both views; the entries of an aborted `drop` that stay; no window started while a switch waits; the second increase of the truncate counter; the list of shards to replace; the entries of an open `drop` that a range window neither takes nor clears); each fails at least 5% of the default seeds, and has a fixed case as well; the rate is reported with and without the bursts. A shard closed and reopened during a window, then split, is a fixed case too. *Left out*, and added by the task that builds it: a crash inside a split (5.8), a merge (6.5) or a relocation (6.7), each extending this model with its crash points; `retired`, the epochs a truncate retires (3.1); the two copies (3.3); placeholders (3.4); a truncate while a shard is *opening* (3.5b; until then the truncate task of the model waits for the opening shards); versions and deletions (3.7); a lost journal (3.20); after M3 the switches of `settings` (4.5), cleanup (6.4), snapshots (6.9), a second generation (8.4) | T | 2.8 | M | 9.1, 9.3, 12 |
| 2.28 | **Segments and reader state**, three measurements that need only the engine. The number of segments of a fully merged shard, all and those below half of `max_segment_size`, with 1 GiB and 5 GiB segments, inserts, updates and deletes, flushes of 2 and 16 MiB, while the shard grows to 2.5 times its target, and with steady uniform updates at its size: it checks the estimates of the merge policy (54 to 76 segments with 5 GiB, 21 to 42 of them small; up to about 51 in a shard of 64 GiB and 25 to 33 in a small shard outside the backlog), from which the budgets of the effective backlog limit count the segments that are not in the backlog, and that a fully merged shard has no backlog. The time of a merge lookup with uniform updates, which recounts the removed tombstones of every segment whose hard deletes changed, and the bytes of a tombstone, which bound the documents of a merge; the time of the merge lookup when a shard is opened, which reads the positions of the tombstones of every segment with deletes, with many shards at startup. The reader state per segment with 20 and 200 dedicated paths, estimated at 0.05 to 0.1 MB and 0.5 to 1 MB: it gives the effective backlog limit of the nodes limited by the heap, and tells whether 30 shards of 200 paths have room for a generation build on a 31 GB heap. It corrects the two constants, per segment and per field, from which `LuceneShardEngine` estimates `readerStateBytes`. The cost per write of the resolution of the delete of a present key, as a term (a sorted ceiling seek per segment, without the bloom filter) and as a query on the key (a filtered exact seek, plus a searcher and a weight per query), with 1, 10, 50 and 100 segments | T | 0.4, 1.6, 1.11, 1.13 | M | 6.3, 6.7, 18.1 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| C, first | 2.1, 2.2, 2.3, 2.4a, 2.4b, 2.5, 2.6a, 2.7, 2.11, 2.23, 2.6b, 2.12 | `JsonIndex`, `JsonIndexGroup`, `write`, `shard`, `metrics` | |
| C and T, second | 2.8, 2.27, 2.9, 2.10, 2.25, 2.13a, 2.13b, 2.14 | `journal`, `read`, `test/unit` (tools, model of the journal) | |
| F | 2.15, 2.16, 2.17, 2.18, 2.19, 2.20, 2.21 | `cql3`, `RowFilter`, `ReadCommand`, `MutationVerbHandler`, `ResponseVerbHandler`, `service/paxos`, `service/reads` | |
| T | 2.28, 2.22, 2.24, 2.26 | `test/microbench`, `test/distributed` | |

**Gate**
- **Go or no-go on the write cost** (2.22, 2.24): at the default of `indexer_threads` that 2.24 confirms or sets, at
  least one fifth of the throughput of the table without the index for the 1 KB document; the ratio of the 4 KB document
  is recorded. If only a value other than half of the cores reaches it, that value becomes the default. If none does,
  the plan stops at this point: it is a design decision.
- **Go or no-go on the segments** (2.28), two measurements:
  - **Reader state per segment**: go with at most 0.1 MB at 20 paths and at most 1 MB at 200, the upper ends of the
    estimates on which the effective backlog limit and the density of [section 18](08-SCALABILITY.md) for 200 paths
    depend.
  - **Segments of a fully merged shard**: go with no backlog, and at most 76 segments with 5 GiB segments, 42 of them
    small, as estimated with flushes of 2 MiB; with more, the segments that the budgets
    count outside the backlog grow by as many.
  - On a no-go the constants (the floor, the minimum of `max_merge_backlog_segments`, the share of the heap for reader
    state), the table of [section 6.7](04-WRITE-PATH.md) and section 18 are revised, and 2.6a with them, **before M3**.
- 2.27 green with the state of 2.9 and the writer of 2.10.
- `CQLTester` suite on one node, every memtable type: insert, update, delete, LWT, batches, TTL as stored, every
  operator, paging, projections without the JSON column, `token()`, prepared and bound expressions, truncate.
- A second document index is rejected; an unsupported path index in the schema fails no table; 2.25 green.
- `ReplicaFilteringProtectionTest`, `DataResolverTest`, `RowFilterTest`; the SAI unit and dtest classes on the
  paths the milestone changed.
- Every fault point of 2.10. The paired comparison after 2.21.

### M3. Durability, restart and repair

Goal: after any crash, or a restart after a compaction, the index agrees with the base table or says what it lacks;
and what it lacks is built, also after the loss of a shard or of the journal.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 3.1 | Epochs in the journal: `flush` record from the commit hook (the code that the hook runs, and the journal writer it waits for, never hand a failure to `JVMStabilityInspector`: `LuceneShardEngine.recordFailure` inspects any `Error` cause, so it must not run on a hook thread nor on a thread the hook waits for; a test checks that the hook logs no call that leads back into it), with the gap ranges of every shard that is **not open** (failed, paused, disabled, *opening*) or is marked for the epoch; `confirmed`, `retired` for clean and truncated memtables, failed flush left open; the set of ended epochs given to the queues for rule 4 of 6.2, which until then write the same write again; at most 1 second more for the record once a write is parked, whenever that is, and none once one copy has synced it; the record stays queued, and a copy is dropped only `flush_wait_timeout` after it was queued; boot counter and journal sequence in the shard commits; the journal unavailable makes the index not queryable. Tests: the second journal copy hangs, small memtable space: no write times out; a sync of 1.5 seconds with a parked write: the indexes stay queryable; a crash while the record is queued. Extends 2.27: `retired` epochs, those of a truncate included | C | 1.16b, 2.7, 2.9, 2.10 | L | 6.5, 9.3 |
| 3.2 | Covered and pending sstables: records of rewrites, streams, imports and drops; aborts; sstable identity; ranges with a key; references to small pending sources. Scrub, cleanup, `upgradesstables`, garbage collection and relocation commit one transaction per sstable, hence one record (and one journal sync) per sstable: budget the run over thousands of sstables | C | 1.16c, 3.1 | L | 9.2, 9.3 |
| 3.3 | Startup before commit log replay: choice of the journal by the highest pair (boot counter, last sequence), compared with the commits of the shards by the same pair, unreadable format (also of a shard: `ShardCommitData.read` throws `UnsupportedShardFormatException` for a commit of a major it cannot read, and the engine `EngineFailedException` with `UNSUPPORTED_FORMAT` for files of a newer Lucene; both disable the index with the reason, as an unreadable journal header does, and the shard is never replaced or moved aside; test), new boot counter, open transactions (those written in parts come merged from the reader; parts without their last one are a torn tail and no transaction), shards at their **last** commit, comparison of live and known sstables, orphaned directories; replay through the indexer, during which a write that reaches a placeholder queues no refresh entry (rule 6 of 6.2). **Remove** the deletion of `json_index/<nonce>/` at open of 2.4b, which is safe only while no journal names the shards: a shard directory that no journal record names is deleted, never adopted, so the boot counter 1 and the generation 0 written by milestone 2 builds cannot collide with the first real boot. **Open on reload**: an index that a schema reload makes the document index opens its shards through a task on the async executor of the index manager, instead of failing with "drop and create it again" as in 2.4b. The new file has a number above every one found in any copy; the files of the copies not chosen are deleted once it is synced on both. An `abort` record never wins over the live set. An open `add` whose sstables got no tracker notification before the stop is committed when its files are live at the start (an import that failed after the hook leaves them in the data directory), else dropped with its entries. Tests: a `replace` A→B whose `abort` was lost, followed by A→C; that `add` with its files live and with them gone; a `replace` whose `abort` was recorded while its log committed it (outputs live after the restart); a stale copy with higher file numbers comes back, then a second restart that loses the good copy. A crash between the two startup copies; a damaged startup checkpoint; a copy absent for one restart that comes back with a higher sequence. Extends 2.27: two copies, one of them stale, torn or damaged | C | 3.2, 3.6 | L | 6.5, 9.3, 19.3 |
| 3.4 | Placeholders: documents of open epochs replaced at startup, `max_startup_placeholders`, background refresh with back-off, counts per token slice. A placeholder that keeps the version of a `_late` document keeps `_late`, which the write of that version keeps (rule 6 of 6.2). Extends 2.27: placeholders | C | 2.5, 3.3 | M | 6.5 |
| 3.5a | Gaps: the mark for every open epoch after a write-order barrier, dropped entries, a gap marked after its `flush` record written as pending, the flush asked when pressure falls | C | 3.4 | M | 6.3, 6.5 |
| 3.5b | Failed shards: tragic event, corruption, stall detector that ignores pauses. **Opening a closed shard**: writer opened at the last commit, state *opening*, in which it takes nothing and every hook lists it; barrier; then, in one step under the lock of the journal's state, the gap for every open epoch and the first entry taken. A corrupt or missing shard is replaced by an empty one with a **plain** range entry, and on a running node a gap for every epoch open after the write-order barrier, *opening* until that gap is marked. A reopening keeps the number of attempts, and an empty shard takes the count of the failed one it replaces; a failure after 1 hour open counts as the first. The minimal truncate replaces a shard that is not open by an empty one. Tests: a flush at each step of the opening; a flush whose commit failed, followed by a reopening and a crash; a shard failed and reopened in the middle of a window: its slice is scanned again, the others are cleared; a flush between the `shards` record and the mark of the gap, with a range build of the generation running; files that become corrupt again after each replacement: the shard stops at `shard_rebuild_max_attempts`, and a restart does not replace it. Extends 2.27: a truncate while a shard is *opening*, which the model prevents until then (its truncate task waits for the opening shards). An `InternalError` of a read from a mapped file, which is how the JVM reports a disk that fails under a map, counts as an I/O error of the shard: outside `verify` the engine lets it through. A shard opened again gets a new queue, so a new version map: the old map must not outlive the shard it describes | C | 3.5a, 3.6 | M | 6.5, 6.6, 9.1, 12 |
| 3.6 | Build of pending sstables, minimal: executor, source scan and **plain range build** by token window through the queues. A window works on the sstables live in the tracker when it starts, under references, and the `built` record, after the commit of the shards, names them; one that is recorded but not live stays pending. It notes its start sequence before it takes the view of the tracker, and ends only when the refresh entries it caused are applied. It **fails for the slice of a shard** that was not open, or that dropped one of its entries: the token slice is marked in every running window it meets, no counter per shard. It is cancelled by a truncate counter. No window is started for a full shard, and one that meets a full serving shard fails for its slice and gives its thread back. A build stopped by `nodetool stop` stays paused until a restart or `enable`. No resume, no guaranteed share. Tests: a refresh queue of one entry, a scan entry that loses to a `_late` document (written by the test) and a crash after `built`: the row is found; a truncate in the middle of a window; a stopped build; a build into a shard with a low live load: no client write is refused; more full shards than `build_threads`: the builds of the other shards go on | C | 2.3, 2.4a, 2.4b, 2.7, 2.9, 2.10, 2.12, 3.10 | L | 9.1, 9.2, 16 |
| 3.7 | **Checked range build**: a merged scan of the base beside the documents of the shard, refresh entries for what differs. Tested against a model of base and index. In a range that waits for a checked build, rule 4 of 6.2 always writes the same write again (left out by 2.4a). Extends 2.27: versions and deletions, so that a plain build and a checked one differ | C | 2.5, 3.6 | L | 9.1 |
| 3.9 | **Crash tests**: every row of the table of crash points of section 6.5 that phase 1 can reach, as a process crash and as a machine crash: the reopening of a shard, `enable`, a journal unavailable during a flush and a failed flush with a gap included (the rows on splits, merges and shards built beside a serving one come with 5.16 and 6.11). Failed `fsync`, full disk, damaged segment, one and both journal copies damaged; a clean stop as the control case | T | 0.5, 3.5b, 3.7, 3.20, 3.21 | L | 6.5, 9.3 |
| 3.10 | **C13**: operation type for index builds and maintenance, in `nodetool stop`; `IndexOperation`, which only the index or the user stops, with bytes and target directory | F | 0.2 | S | 8.2 |
| 3.11 | **C28**: parked reads at both entry points, with their tracing, warnings, sensors and deadline; expiry while parked, drain | F | 1.17 | M | 6.4, 10.3 |
| 3.12 | **C31**: `filterReplicas` with keyspace and level in the plans of range reads; replicas removed for a remembered range are put back when too few are left, those removed by version never; `ReplicaPlans.maybeMerge` receives the plan from `ReplicaPlanMerger`, and the method without a plan is removed: with stop positions two ranges are merged only when their filtered candidates are the same endpoints in the same order and their effective quorums are equal, and the merged plan keeps that quorum | F | 0.2 | M | 5.2, 10.3, 10.6 |
| 3.13 | **C29**: index statuses in the first gossip state, in the legacy format because the minimum version is not known yet, and published again after gossip has started. Dtests: SAI available right after a restart, also for a peer that reads the legacy format; `force_optimized_index_status_format` set | F | 0.2 | M | 10.6, 13 |
| 3.14 | **C30**: size of the status value, computed from the schema in the legacy format; when it is published, an oversized value leaves out the "built" entries of these indexes; a **warning**, not a refusal, when an index of another class is created above `gossip_status_max_bytes`. The refusal for a JSON index uses this computation in 4.1 | F | 3.13 | M | 10.6, 13 |
| 3.15 | **C7**: `NoopIndex` is not queryable and not marked built | F | 1.20 | S | 10.6 |
| 3.16 | **C42**: `json_index/` of a table that no index claims through `ownsDirectory` is deleted when the table is opened. That cleanup and the deletion of an empty `json_index/` at the drop of an index (2.4b) take the same lock | F | 0.2 | S | 9.3 |
| 3.17 | **C44**: long expressions cut in the **audit log**, wherever it has the parsed statement: success and failure of queries, executions and prepares. A statement that does not parse is logged in full. Test: `toCQLString`, which the slow query log uses, never prints the value | F | 2.15 | S | 13, 20, 21 |
| 3.18 | **C34**: `nodetool json_index` over an MBean interface: `status`; `disable [--drop-data]`, `enable`, `disable_reads`, `enable_reads` with an optional `<keyspace>.<table>`; `set` and `get` of the runtime settings, `skip_validation` among them; `set <setting> --reset` puts back the value the node started with, from which `get` also tells the origin; `disable_reads` sets the refusal of new queries, then calls `RunningQueries.end(table, reason)`, since `end` affects only the queries that run at that moment | F | 0.2 | S | 8.2, 13 |
| 3.19 | **Randomized model test on one node**: writes, refresh entries, flushes, failed flushes, clean switches, truncates, compactions, shard failures, reopenings and replacements, lost journals, windows interrupted by a shard failure, a reopening or a truncate, crashes, in any order and on every memtable type; at rest index and base agree, no epoch of an earlier boot is open | T | 0.5, 3.5b, 3.7, 3.20 | M | 6.5 |
| 3.20 | **Lost journal** rebuilt from the commits of the shards: generation, shards and slices, boot counter; every live sstable unknown; a **checked** range entry for the whole node; no placeholder at startup. Tests: both copies lost, a copy that is older than the shards, a shard lost with the journal. Extends 2.27: a lost journal | C | 3.3, 3.7 | M | 6.5, 9.3 |
| 3.21 | **Drain and shutdown** through the two hooks of `StorageService` and the task of C49: before the flush of all tables parked reads fail and builds, merges and background tasks stop, while messaging still works; after that flush and the shutdown of the commit log and of the post-flush executor the shards and the journal are closed. The merges stop through `MergeExecutor.shutdown`, with a timeout: the `NodeMergeExecutor` of `NodeShards` (2.4b) is never shut down until then, and its threads, outside the thread group of the instance, outlive an in-JVM dtest instance; check the thread-leak check of the dtests on `JsonIndexMerge:*`. The refresh timer of 2.4b stops with the scheduled executors of the node. The **`MergeGuard`** of the node, which replaces the guard of 2.4b that allows every merge: it registers an `IndexOperation` for each merge that starts, with its bytes and directory, and takes it back when the merge has ended. Tests: a running merge is in `compactionstats`; `nodetool stop` with the type of the index stops it, and the shard stays usable; after the first step of a drain no merge runs and the shards still commit. The reservation of a merge is `MergeTask.estimatedBytes`, a proration that is not a bound: the guard compares `writtenBytes` with it as the merge goes, and grows it. Purge merges run one per shard at a time; all together they are bounded by `merge_threads` × `max_segment_size`, which the disk headroom of section 20 reserves | C | 3.3, 3.10, 3.11, 3.22 | S | 12, 13 |
| 3.22 | **C49**: `SIM.registerShutdownTask`, run first by `SIM.shutdownAndWait`; it returns a handle that removes the task. Test: no task left after a create and a drop | F | 0.2 | S | 12, 13 |
| 3.23 | **C47**: `SIM.reload` removes and creates the index when the class of a known name changed. Test: a schema pulled at run time in which `JsonIndex` replaced a SAI index of the same name, and the reverse | F | 0.2 | S | 9.3, 13 |
| 3.24 | **Background verification after a restart**: the full checksums of the key and version files (terms and doc values of `_pk`, doc values of the version fields, found through the format attributes of the field infos) of every segment of the last commit of each shard, rate-limited like merges; a mismatch fails the shard as corrupt, and it is rebuilt; segments written since the start are left to the checks of their merges. Tests: a flipped byte in each of those files is found and the shard rebuilt; the rate limit holds | E | 1.11, 3.5b | M | 6.6 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| C, first | 3.1, 3.2, 3.3, 3.4, 3.5a, 3.5b, 3.21 | `write`, `shard`, `lifecycle` | |
| C, second | 3.6, 3.7, 3.20 | `builds`, `journal` | |
| F | 3.10, 3.11, 3.22, 3.23, 3.12, 3.13, 3.14, 3.15, 3.16, 3.17, 3.18 | `OperationType`, `IndexOperation`, `SecondaryIndexManager`, `db`, `locator`, `gms`, `service`, `audit`, `tools` | |
| T | 3.9, 3.19 | `test/distributed`, `test/simulator` | |
| E | 3.24 | `engine` | |

3.6 starts after 3.10, which creates `IndexOperation`. So 3.10, which depends on 0.2 only, goes ahead in the queue of
lane F, right after 2.17.

**Gate**
- 3.9 and 3.19 green, and 2.27 with all the cases that M3 adds; the seeds of 3.19 run at night from now on.
- Restart after a compaction, after a compaction of a pending sstable, and after a failed flush: the index converges.
- A **lost journal**, a **corrupt shard** and a missing one converge to the base table without an operator.
- A restart after `drain` creates no placeholder. After 100 restarts in one JVM no thread and no mapped file of the
  index is left.
- Two tables with a JSON index under load, with the pressure just under `admission_high_mark`, flushed together for an
  hour: no gap.
- `StandaloneScrubberTest` and the other tool tests; the SAI dtest classes on index status.
- Flush time of a table with the index, and of another table beside a stuck index disk, recorded.

### M4. Distributed reads, status, kill switch. End of phase 1

Goal: filters at every consistency level on a cluster, with an exact report of what is not indexed, and a way to
switch the index off.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 4.1 | Status: a table that breaks a rule, with its reason; reports by range from the pending set, gaps, failed shards and placeholders above `max_recheck_rows`, each with its **scope**; node status with `max_unindexed_percent`, which counts bootstrap and first builds only; refusal of `CREATE INDEX` above `gossip_status_max_bytes`, in `status` and called by the static method of 2.1; queryable when the shards are open; the metrics of what is not indexed | C | 3.4, 3.5b, 3.14 | L | 9.3, 10.6, 21.1 |
| 4.2 | Replica choice: ranges remembered per scope with `range_status_ttl`, incomplete replicas last, version gate per contacted replica | C | 3.12, 4.1 | M | 5.2, 10.6 |
| 4.3 | Range read on the replica and the coordinator side of the plan: limits, one stop position per replica, `max_docs_visited`, `max_rejected_candidates`, reports in the answer, one round without an estimate (`runsInOneRound` answers true only with the reservation of the rows held through `rowSpace()` of 1.19 in place, since every replica answers in the same round), `strict` and the warnings, retriable reasons; the doc-id intervals kept per segment for the ranges the node replicates (section 10.3), which 1.12 computes for each request; range queries rejected in `QueryPlan.validate` when endpoint grouping is off or the node is in DSE compatibility mode; until one round, an estimate of 0 (no local shard, an engine error) gives a concurrency of 1; the window of a search sized with `max_rejected_candidates` (2.13a asks for at least 128 matches); `max_recheck_rows`; the estimate of the coordinator, which opens a reader on every local shard and prepares the filter on the request thread and is never kept for statements with inline values, measured and bounded with a `maxWork` parameter of the engine if needed; `INDEX_NOT_AVAILABLE` retried on another replica; a dtest at `QUORUM` with one replica stale and another where the row is deleted or updated, which replica filtering protection reconciles; `usesStopPositions()` returns true only in the commit where the searcher stops at the row and byte limits of the request and reports a stop position (the token of the last key returned, or of the position examined last), so that a search cut by the command's own limit always sets a result; the reports of incomplete sub-ranges (10.6) | C | 2.13b, 2.20, 2.21, 4.2 | L | 10.1, 10.3, 10.5 |
| 4.4 | Readiness of a plan: `"refresh": "wait_for"` with the elapsed time and the watermark, its limits, refused with `INDEX_OVERLOADED`; `filter_max_concurrent`, which 2.13a does not apply | C | 2.11, 3.11, 4.3 | M | 6.4, 10.3 |
| 4.5 | **Kill switch**: `disable`, `enable`, `--drop-data`, `disabled_on_startup`, reads-only switch. `enable` opens the shards as 3.5b does; above `enable_rebuild_percent`, after `--drop-data`, or when the journal did not record everything, the shards are emptied and range-built. An index that stopped because its table broke a rule goes on with the steps of `enable` when the cause is removed; test: writes meanwhile are found. A disabled node still checks documents and still refuses on the pressure of **other** replicas; a truncate while disabled is recorded. `--drop-data` writes the new, disabled journal in `<nonce>.new`, deletes, then renames, and a start completes it. `set`, `get`, and `skip_validation` as a switch of its own, back to the yaml value after a restart. Tests: under load, with a broken journal, with a stuck disk, `enable` with writes in the memtable and during a flush, `--drop-data` on a full disk, on a journal with an unreadable format, and with a crash after each of its first two steps | C | 3.7, 3.18, 3.20, 4.1 | L | 4.5, 8.2 |
| 4.6 | Drop of the index and of the table, with running queries, merges and builds. Tests: a crash inside the drop; an index dropped and created again under one name, with other options, (a) while a node is down, which then starts with the **old** schema and pulls the new one, (b) while a running node is partitioned; (c) two concurrent `CREATE INDEX` of one name; a drop of the index or of the table refuses new queries, then ends its running queries with `RunningQueries.end` | C | 3.16, 4.5, 4.12 | M | 9.3, 12 |
| 4.7 | The filter examples of the overview and the tables of section 5.3 as a CQL test | T | 2.14 | S | 5.3 |
| 4.8 | Dtests of reads: every consistency level, several datacenters, racks equal to and different from RF, **16 vnodes**, skewed ranges, a slow and a dead replica, LWT, `wait_for`, stop positions across pages; stale matches at `QUORUM` with replica filtering protection across nodes (an older matching version on one replica, a newer one that does not match or a deletion on another, with no rows to answer); a filter with no match visits about one pass of the documents; endpoint grouping off is an error | T | 4.4 | L | 10.3, 10.5, 16 |
| 4.9 | Dtests of status: failed shard, gap, SAI and JSON indexes available right after a restart, ranges not indexed on several replicas, mixed versions, a node without the class or without the schema, `IndexStatusManager` with SAI beside | T | 4.3, 4.6 | M | 5.2, 10.6 |
| 4.10 | **Phase 1 measurement**: the goal for both reference documents on every memtable type, at the default and at the best `indexer_threads`; an hour of saturation, then the time until no gap is left at 80% of the sustained rate; one replica slowed for ten minutes creates **no hint**; queue delay, refresh and commit times, heap | T | 2.6b, 2.24, 4.1 | M | 6.7 |
| 4.11 | Regression run: the paired comparison of every workload of 0.4, the branch against its base, for tables without a JSON index and with SAI | T | 2.21, 3.12, 3.13, 3.17, 3.18 | S | 13, 16 |
| 4.12 | **Change of definition at run time**: `Index.getMetadataReloadTask` compares **nonce and definition hash** of the new metadata with those of the instance; on a difference the index stops serving before the task returns, then, in the background, deletes the directory of the old nonce, opens an empty index under the new one, takes the barrier, flushes and builds. The same comparison when the table is opened and when the index is created. In phase 1 a table with data ends in `BUILD_FAILED`; the build comes with 5.2. When the winner of two document indexes is dropped, the other is opened in the same way as a new index. The reverse too: a document index with a lower id arrives, this one stops, deletes its directory and reports `BUILD_FAILED`. Test: on nodes that restart and on those that do not; A created and building, then B with a lower id; two coordinators that create an index of the same name at once: all nodes end with one nonce and one built index | C | 3.5b, 3.23 | M | 9.3, 13 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| C, first | 4.1, 4.2, 4.3, 4.4 | `status`, `read` | |
| C, second | 4.12, 4.5, 4.6 | `lifecycle`, `shard`, `write` | |
| T | 4.7, 4.11, 4.10, 4.8, 4.9 | `test/unit`, `test/distributed`, `test/microbench` | |

**What phase 1 cannot do**: index a table that has data, resume a build after a restart, rebuild a shard beside the one
that serves.

**Gate: phase 1**
- **The write cost goal is met** (4.10), no gap is left after saturation, and no hint was created because of the index.
- 4.7, 4.8, 4.9 green; 3.9 and 3.19 repeated with the final read path.
- An index created again under one name never serves the documents of the old one, in the three cases of 4.6.
- A **rolling upgrade** from HCD 1.2, the previous release line, with the old jar of the gate of M0, in a new test over
  `DataStax40UpgradeTestBase` (`-Dcassandra.test.datastax_40_dtest_jar_dir=build/hcd12-dtest-jar`, and the arguments of
  `dse.compat.test.jvm.args`): every node goes to this build in `HCD_1`, then to `UPGRADING`, with writes, plain and SAI
  queries during it, and the index is created at its end.
- The SAI test classes on range reads and status; 4.11.
- Loop of create, write, query and drop, as in `ResourceLeakTest`: no thread, heap or file left.

### M5. Builds, streaming, split

Goal: the index can be created on existing data and follows every topology change, repair and import.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 5.1 | Building shards beside the serving ones: creation record, write-order barrier and flush, no window of a target before its gap is marked, windows with resume, `build_share`, `build_threads` on sub-ranges, preflight of disk, pause without space. Only a failed build is retried, with back-off: a stopped one waits for `resume`, `enable` or a restart. A window clears only what it read. Switch in one record when nothing is pending for the target, or after **three passes**, with what is left moved to the new shards and reported by its cause; the shards commit once more with the state "serving". A shard that does not serve yet counts as full above 1 × the effective backlog limit: its windows wait, and live entries beyond it leave a gap that the next passes build. Tests: the switch under constant repairs; the shard being built overflows and the serving one does not; a flush that failed before the build: the switch waits for the restart, with `GapsNeedRestart`; the same when the serving shard has that gap too: it does not wait; a slice that fails is scanned again in the same pass; a flush between the creation of the shards and the mark of their gap; live load and merges at a tenth of the rate: every window ends, and the build switches | C | 3.7, 4.6 | L | 6.3, 9.1, 9.3 |
| 5.2 | `CREATE INDEX` on a table with data, on every node at once, and the build after a change of definition (4.12); progress and status. Test: a write racing with the registration | C | 5.1 | M | 5.1, 9.1 |
| 5.3 | Rebuild of a shard **beside the one that serves**: resume, attempts and back-off; `rebuild_index`; `enable` above `enable_rebuild_percent` with resume and share. The shard being replaced is not split, merged or relocated; whenever it is replaced by an empty shard (corrupt, at startup, by a truncate) that one takes its place in the list; the same when the shard being built is replaced. An undone switch keeps the new shard and is tried again. Tests: it becomes corrupt during the build; a truncate while the old shard is failed; the switch undone, then done | C | 5.1, 5.9 | M | 6.6, 8.2, 9.1 |
| 5.4 | Streams, repair, import: report by source; **by size** for repairs (`large_repair_percent`) and imports (`large_import_percent`), counted over all the pending sources of a range; source scan or range build, limit on references, one range build above half of the data. A test over `StreamOperation` that fails when a constant has no row | C | 5.1 | L | 9.2 |
| 5.5 | Restored and unknown sstables, offline rewrites, `orphan_retention`; a journal lost while a shard is being built | C | 3.20, 5.4 | S | 9.3, 12 |
| 5.6 | Bootstrap and replace: build started by the pre-join task without waiting, shards cut for the size received, optional `bootstrap_index_wait` with its exclusions | C | 5.4, 5.8 | M | 3.1, 9.2 |
| 5.7 | Space: reservations through the accounting of the data directory, those of merges in the `MergeGuard` of 3.21, which refuses a merge that does not fit (test: it does not start, and is merged when there is space), `max_shards_per_node`, `max_mapped_files_percent` with its check in `CREATE INDEX`; `CREATE INDEX`, split, generation build and rebuild refused when an effective backlog limit of 10 does not fit with the new shards, with an error that names the two budgets; existing shards are opened, with `ShardLimitReached` and the startup warning (7.5). After a crash during a split, the directory of a part that was not finished is refused by `open` as `CORRUPT`, and is deleted | C | 4.6 | M | 3.1, 6.7, 12 |
| 5.8 | Split in place at the median or at a list of tokens: barrier, hard links, range delete, journal switch, undo when the record fails; gaps inherited; split factor; document limit. A shard whose replacement is being built is refused. Test: a shard closed and reopened during a window, then split: its slice is not cleared. Entries are routed when queued (2.3): the entries queued for the shard move to the queues of its parts, by token, behind the barrier. The parts get new queues; `addShards`, where a generation or a merge of shards uses it, runs through the queue of the target behind its barrier and refreshes through it before the next write (the engine behind a queue refuses it otherwise, as it would leave keys with two documents). Extends 2.27: a crash at every point of a split | C | 5.1, 5.7 | L | 3.1, 6.5 |
| 5.9 | **C5**: `nodetool rebuild_index` handed to the index | F | 1.20 | S | 8.2 |
| 5.10 | **C14**: `onCleanup` after a successful cleanup, also when no sstable qualified | F | 0.2 | S | 8.3 |
| 5.11 | **C15**: cursor compaction for tables whose indexes need no callback, with the commit hook tested on the cursor path | F | 1.16a | S | 8.4 |
| 5.12 | **C32**: effective level of a degraded range read in `ReplicaPlan.ForRangeRead.readQuorum()`, used by the contacts, the check of live replicas and both forms of replica filtering protection; `EACH_QUORUM` included | F | 2.21, 3.12 | M | 10.5, 13 |
| 5.13 | **C33**: start and end of a datacenter rebuild told to the indexes | F | 0.2 | S | 10.6 |
| 5.14 | **C16**: snapshot option, the pair of calls, sizes, manifest entry, registered directories, clearing by hand and by TTL | F | 0.2 | M | 12 |
| 5.15 | Dtests of topology: bootstrap, `bootstrap resume`, replace, decommission, `move`, `nodetool rebuild`, repair, import, several data directories, a crash in each; one run with **16 vnodes** and one on a table with **CDC**, whose streams go through the write path | T | 5.5, 5.6 | L | 2, 9.2 |
| 5.16 | **Randomized model test on several nodes**: writes at several levels, hints, repair, restarts, streaming, splits, compared with a full scan at rest; the crash rows of section 6.5 on splits and on shards built beside a serving one | T | 5.3, 5.6 | L | 3.2, 6.5, 16 |
| 5.17 | Measurement: build of 100 million documents on an idle node and under live load, with the ingest it leaves | T | 5.2, 5.8 | M | 6.7, 9.1 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| C, alone at first | 5.1 | `builds`, `lifecycle`, `shard` | |
| C, space | 5.7 | `space` | |
| C, sources | 5.2, 5.4, 5.5, 5.3 | `builds`, `lifecycle`, `status` | 5.1 |
| C, shards | 5.8, 5.6 | `shard`, `engine` | 5.1 |
| F | 5.9, 5.10, 5.11, 5.12, 5.13, 5.14 | `SecondaryIndexManager`, `db/compaction`, `locator`, `service` | |
| T | 5.17, 5.15, 5.16 | `test/microbench`, `test/distributed` | |

**Gate**
- 5.15 and 5.16 green; crash at every step of a build and of a split; every fault of 3.9 repeated with a rebuild.
- A build goes on through a major compaction and a cleanup, and starts again after a truncate.
- A shard is rebuilt beside the serving one with queries running, and none fails. An index created again under one name
  on a table with data converges, in the three cases of 4.6.
- 5.17 recorded against section 9.1; compaction measured with and without the index.

### M6. TTL, purge, maintenance

Goal: the index stays correct and compact for years: expirations, purge, truncate, cleanup, merges of shards.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 6.1 | TTL and tombstones: expiration in queries, purge base, retention, every case of `_late`; purgeable data is not indexed (rule 1 of section 6.2), and a write that loses to a `_late` document, a purgeable tombstone or an expired document asks for a refresh entry (rule 7); the purge replacement and a repeated write keep `_late` | C | 5.1 | L | 6.2, 7 |
| 6.2 | Purge pass: incremental windows and full pass, replacements through the queue, epochs, no purge in a shard being built, clock jump and `resume_purge` | C | 6.1, 6.6 | M | 7, 8.1 |
| 6.3 | Truncate, full protocol: marker with sstable ids, gap for what survives, outputs of open transactions pending, shards that are not open replaced, those of a stalled directory without waiting, an opening shard emptied, records, `truncate_marker_timeout`, startup, interaction with builds. The task cancels the windows and increases the counter again, and writes the marker again when it was cleared; survivors pending for every target. Tests: `TRUNCATE` returns with a stuck index disk; a snapshot longer than `truncate_marker_timeout`; a truncate during a rebuild. `deleteAll` and `deleteTokens` run through the queue of each shard, behind its barrier, then clear its version map and refresh through it (the engine behind a queue refuses them otherwise, as a later write would be compared with versions that are gone) | C | 2.12, 5.4 | L | 12 |
| 6.4 | Cleanup: union of ranges after the barrier, delete by range through the queue of the shard, which then clears its version map and refreshes (as in 6.3), pending set cut. Tests: a node joining meanwhile, every sstable skipped, a cleanup that fails | C | 5.10, 6.3 | S | 8.3 |
| 6.5 | Merge of two shards by `addIndexes` over a directory that hard-links, floor of the initial count, different Lucene majors refused. "declared" and "both" marks: the test of 1.6 with a merge. A shard whose replacement is being built is refused. Test: a shard closed and reopened during a window, then merged: its slice is not cleared. Extends 2.27: a crash at every point of a merge | C | 5.8 | M | 3.1, 4.5 |
| 6.6 | Merge policy: cached counts of the retained tombstones, purge trigger with `purge_merge_threshold_percent` | E | 1.13, 6.1 | M | 8.1 |
| 6.7 | Relocation between data directories, by command and by imbalance. A shard whose replacement is being built is refused. Extends 2.27: a crash at every point of a relocation | C | 5.8 | M | 3.1 |
| 6.8 | Low disk space: builds paused, shards of a directory paused with a gap, reopened as 3.5b does. Test: a shard paused in the middle of a window | C | 3.5b, 5.7, 6.3 | M | 6.6 |
| 6.9 | Snapshots on request and restore without a build: *begin* and *complete*, pinned commits, own journal, pending of what the state does not know. The journal of the snapshot has the boot counter of the node | C | 5.5, 5.14 | L | 12 |
| 6.10 | `degraded_index_reads` and `"degraded"`, `rebuild_marks_index_building` | C | 4.3, 5.12, 5.13 | S | 10.5, 10.6 |
| 6.11 | Dtests and crash tests: each step of truncate, split, merge, relocation and snapshot; a flush recorded but not committed during a truncate; a truncate with a failed, a paused and a disabled index, and one in the middle of a window; a snapshot taken during a flush, a stream, a split and a build, and one with a flush compacted in between, then restored; degraded reads; purge with late repairs and hints; clock jumps | T | 6.2, 6.4, 6.5, 6.7, 6.8, 6.9, 6.10 | L | 3.1, 7, 12 |
| 6.12 | Model tests of 3.19 and 5.16 extended with TTL, deletions past `gc_grace_seconds`, purge, truncate, cleanup, merges, relocation, `disable` and `enable`; no tombstone stays unpurgeable | T | 6.11 | M | 6.2, 7 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| C, versions | 6.1, 6.3, 6.4, 6.2 | `write`, `lifecycle`, `query` | |
| C and E, shards | 6.5, 6.7, 6.6, 6.8 | `shard`, `engine`, `space` | |
| C, snapshots | 6.9, 6.10 | `snapshot`, `read`, `status` | |
| T | 6.11, 6.12 | `test/distributed`, `test/simulator` | |

**Gate**
- 6.11 and 6.12 green, on every memtable type; the crash suites of 3.9 repeated.
- An hour of uniform updates with TTL: the share of deleted documents stays within `deletes_percent_allowed`, and the
  number of segments within 1.5 times that of the first half hour.

### M7. Operations, freeze, soak. First release

Goal: an operator can run it, the format is frozen, and nothing broke during days of abuse.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 7.1 | Overrides of the runtime settings per table, persisted in the journal; `--reset`; an override whose name is not known is kept and ignored, with a warning | C | 4.5 | M | 8.2, 20 |
| 7.2 | Operator functions behind the commands, each with its test: `rebuild` of a range beside the serving shards (9.1), which sets the number of attempts to 0, also of a shard that had none left; `pause` and `resume`, recorded in the journal and kept over a restart, both in memory only, with a message, when the journal is unavailable, as `disable` is (8.2); test: pause, then resume, with an unavailable journal, then a journal that works again: its checkpoint has the last state; `resume_purge` (7); `relocate` (3.1); `forcemerge` with room for one shard (8.2); `verify`, checksums only until vectors exist (8.2); `set` and `get` per table (20). The state that the virtual tables show | C | 6.2, 6.7, 7.1 | M | 3.1, 7, 8.2, 9.1, 20 |
| 7.3a | **C35**, commands: all the others of `nodetool json_index` except `builds`, the per-table form of `set` and `get` | F | 7.2 | M | 8.2, 13 |
| 7.3b | **C35**, views: `json_index_status`, `json_index_tables`, `json_index_generations`, `json_index_shards`, `json_index_pending`, `json_index_queries`, with the keys and columns of section 8.2; index size in `tablestats`; `json_index_queries` reads `RunningQueries.running()`, `age_ms` from `ageNanos()` | F | 7.2 | M | 8.2, 13 |
| 7.4 | The other metrics of section 21.1 for phases 1 and 2, with a test that each one of the phases delivered exists and moves. `MergeBacklogLimit` is among them; `MergeRateUsedPercent` reads `NodeMergeExecutor.writtenBytes` per data directory and kind; `LiveDocsBytes` sums `ShardStatistics.liveDocsBytes`, which counts the positions of the tombstones that the merge policy keeps | C | 7.2 | M | 21.1 |
| 7.5 | Heap: startup check of the sum, `BudgetUsedPercent`, reader state and bitsets measured; every budget tested at its limit; the startup check logs the effective backlog limit, and warns when 10 does not fit | C | 7.4 | M | 6.7, 20 |
| 7.6 | Upgrade dtests: from a release without the index; rollback with the `json_index` section removed from the yaml; a node down during the drop; a journal with an unreadable format, then `disable --drop-data` and `enable`; a schema with a path index that the release does not support, and with a vector index on an ordinary path: a write of an array of 1,536 numbers there, coordinated by the node rolled back, is accepted. The golden shard of 1.15, whose commit names a vector index, is opened, takes writes, a crash with placeholders, a merge and a split: the placeholders keep `_vord` and `_vvh`, new documents have none, `vectors/` is untouched. The release without the index is the commit this branch starts from, built with `ant dtest-jar` | T | 6.9 | M | 2, 14.2, 19.3, 21 |
| 7.7 | **Confirmation measurements** on production hardware: all the list of section 6.7, build and rebuild times, size per document. The estimates of the design are replaced | T | 6.12, 7.3b, 7.4, 7.5 | L | 6.7, 18.1 |
| 7.8 | **Format 1.0 frozen**: the journal and the Lucene side; the vector stores have a format of their own (11.13). Format recorded per node, generation and shard; the golden files become read-only, and a test fails when code no longer reads or writes them | C | 7.6, 7.7, 7.12 | S | 19.2, 19.3 |
| 7.9 | Regression and leaks: the paired comparisons of 0.4 again; loops of create, load, query, `disable`, `enable`, drop | T | 7.3b, 7.5 | S | 13, 16 |
| 7.10 | **Soak**, at least a week at production density: load with kills, stuck and full disks, compaction, repair, bootstrap, splits, snapshots, kill switch; comparison with a full scan at the end | T | 7.3a, 7.3b, 7.8, 7.9 | L | 16 |
| 7.11 | Operator documentation: sizing from the numbers of 7.7, settings, alerts, incidents, rollback | T | 7.3a, 7.3b, 7.4, 7.7 | M | 21 |
| 7.12 | **Vector prototype**, the only check of the two reserved vector fields before the freeze: score function over mapped codes, record read in one positional read, `View` with visit limit and deadline, 1% of identical vectors, `_vord` and `_vvh` on the documents of a shard. Whether jvector needs a private copy is decided from it. It can start as soon as 0.3 is in | T | 0.3 | L | 14.2 |

| Set | Tasks | Files | After |
| :--- | :--- | :--- | :--- |
| C | 7.1, 7.2, 7.4, 7.5 | `lifecycle`, `write`, `status`, `metrics` | |
| F | 7.3a, 7.3b | `tools`, `db/virtual` | |
| T, prototype | 7.12 | `test/unit` (prototype) | |
| T | 7.6, 7.9, 7.7, 7.10 | `test/distributed`, `test/microbench` | |
| T, documentation | 7.11 | `doc` | |
| C, freeze | 7.8 | `journal`, `engine` | 7.5 |

While 7.8 is open no other task touches format code.

**Gate: first release**
- Every suite named in this plan, on every supported JDK; 7.6 without a finding left open.
- The soak: no difference in the final comparison, and no alert of section 21.1 left active.
- 7.3a, 7.3b, 7.4 and 7.11 are in; `NodeToolTest`.
- 7.7 within the write cost goal; 7.9 for plain writes, SAI range queries, range reads and compaction.
- No format change after 7.8. If the soak forces one, 7.8 and 7.10 are repeated.
- A full review of the branch against the design.

## Critical path

The shortest chain to a first query through CQL on one node is 2.3 → 2.4b → 2.13a, with 1.12 and 2.16 beside it.
2.4a runs beside 2.4b and 2.13a, in other classes. That node does not survive a restart, refuse overload or flush
with the memtable: those come in their planned order.

By dependencies and sizes, with lane F as one serial queue, the longest chain to the release has 36 commits and an
estimated 120 days of work (S = 1, M = 2.5, L = 5), of 384 for all the tasks:

0.3 → 0.5 → 1.26 → 1.16a → 1.16b → 1.27 → 1.16c → 1.23 → 1.20 → 1.21 → 1.22 → 2.1 → 2.2 → 2.3 → 2.4a → 2.5 → 2.6a → 2.7 →
3.1 → 3.2 → 3.3 → 3.4 → 3.5a → 3.5b → 4.1 → 4.5 → 4.6 → 5.1 → 5.4 → 6.3 → 6.8 → 6.11 → 6.12 → 7.7 → 7.8 → 7.10

- **In M1 lane F sets the length.** By dependencies alone the chain is 106 days, through 0.1, 0.2 and 1.21. The order of
  lane F in M1 (the commit hook, then 1.23 and 1.20 to 1.22, then the reads) keeps the difference at 14 days.
- **From 2.1 on it is the core lane**: write path, then journal, then status and builds. Everything that can be built
  beside it as a component is: 2.8 to 2.10 with 2.27, 3.6, 3.7, 3.20, 5.7, 5.8.
- 3.10 leaves its place in the queue of lane F for this reason: behind the read tasks of M2 it would add 4 to 5 days.
- The chain to the go or no-go on the write cost (2.22, then 2.24) is about 52 days, and has none of the read path or
  of the journal. The gate of phase 1 (4.10) is at about 77.
- With the sets of each milestone taken as single queues the length is about 122 days.

The early freeze points: encodings (1.3) and the schema of the documents (1.15) in M1, the journal (2.8) in M2. From
there a change shows as a changed golden file in the diff. The final freeze is 7.8, before the soak.

## After the first release

Outlines: each milestone is cut into final tasks when it starts. The dependencies on the milestones are in the diagram.

### M8. Path indexes (phase 3)

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 8.1 | **C37**, tables: the two tables of the build record | F | | S | 9.4, 13 |
| 8.2 | Analyzers: a Lucene-free interface in `engine` that turns a text into the tokens of 1.9, and its Lucene implementation there; options, patterns and overlaps, `x` and `xp` fields, `$match` in queries and matcher, `max_analyzed_tokens`; a concrete path under a pattern is not a `$match` target; the bound of section 6.3 extended with the heap of the `PathIndexValues`, measured. Test: `$or` of two `$match` with 512 tokens on one position. The analyzers are part of the format version: a golden file of the tokens that each one gives for a set of texts, compared as the golden shard of 1.15 is, frozen with the format | L | | L | 5.3, 5.5 |
| 8.3 | DDL of path indexes, `sortable`, conflicts decided by the lowest id (a sort path and a vector index on one path, created at once: the settings of the document builder leave out the losing index), drop without a build; `DROP INDEX` of the document index refused while its table has path indexes (it is dropped last), through the hook of **C54**; accepted when every node runs a release that has the feature, which needs a feature level gossiped per build (K160: the release does not tell HCD 2 builds apart), also used then by `CREATE INDEX` of the document index. "declared" marks: the test of 1.6 with a real path index | C | 8.2 | M | 4.5, 5.1, 9.4 |
| 8.4 | Second generation built beside the serving one, live writes to both, switch, maintenance on both. Test: a generation build with live load and merges at a tenth of the rate: every window ends, and the build switches | C | 8.3 | L | 9.1, 9.4 |
| 8.5 | Model of the build record, as a simulator test or in TLA+: creation race, lost lease, second schema change, a second path index after a finished build, a node with an older schema, a dead group, a dropped path index before, during and after a build (no node builds for it) | T | 8.1 | M | 9.4 |
| 8.6 | Groups, steps, leases, failures, pause and cancel | C | 8.4, 8.5 | L | 9.4 |
| 8.7 | Dtests: generation builds with racks equal to and different from RF, topology changes meanwhile | T | 8.6, 8.8 | L | 9.4 |
| 8.8 | **C37**, commands: `builds`, with `pause`, `resume`, `cancel` and `start --force` | F | 8.6 | S | 8.2, 13 |

Gate: 8.5 and 8.7; the property test with analyzers; queries that do not use the new index are unaffected by a build.

### M9. Search verb (phase 4)

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 9.1 | **C38**: the verbs, sender-side release check, refusal by the DSE dialect | F | | S | 10.4 |
| 9.2 | **C39**: token reads with a chosen first contact, `EACH_QUORUM` included, and the delay before the fallback to another replica | F | | M | 10.4 |
| 9.3 | **C40**: index functions as the only selection, their own deadline | F | | M | 11 |
| 9.4 | Best entries of a segment: term walk, Lucene's sort, the choice between them, several sort paths, shared worst entry | E | | L | 10.4 |
| 9.5 | Replica side: search executor, slots, queue, cancel, superseded entries, documents without a sort key | C | 9.1, 9.4 | L | 10.4 |
| 9.6 | Coordinator: share, merge, frontier, verification, continuation, memory with `max_recheck_bytes` and the limit on entries out of place (half of `search_merge_space`), a reservation that grows, `INDEX_OVERLOADED` when it cannot and only entries out of place and verified rows are left, the message of `INDEX_RESULT_TOO_LARGE` in the `ReadFailureException` subclass of C11, limit on concurrent statements, lowered at startup with a warning and never below 1. Test: a **randomized sort merge**, the coordinator over simulated replicas as in 1.19, for the rules of section 10.4: entries of unequal size, entries out of place, writes and refreshes during the read, answers in flight when entries are discarded, two failures, excluded ranges, cursors, a reservation that cannot grow. The result is that of a full scan, or an error that section 10.4 allows for that case; the space is passed only as it says; every statement ends | C | 9.5 | L | 10.4 |
| 9.7 | Fetch from the supplier, stale keys, batches of stale-key messages. The metrics of the search verb of section 21.1 | C | 9.2, 9.6 | M | 10.4, 21.1 |
| 9.8 | Routing by rack or greedy cover, `route`, every form of the cursor, `skip` | C | 9.6 | L | 10.4 |
| 9.9 | `json_index_count` with `aggregation_timeout`, its admission with `aggregation_max_statements`, and the count without a filter from statistics. Test: with 2 native threads the node starts, with a warning, and both limits on statements are 1 | C | 9.3, 9.6 | M | 11, 20 |
| 9.10 | **Model test**: merged results against a full scan under cut answers, stale heads, lost replicas and excluded ranges; an entry out of place under memory pressure, both budgets used up at once, entries discarded with an answer in flight, more entries out of place than half of the space (a right result or `INDEX_RESULT_TOO_LARGE`, never a statement without progress), a replica replaced with a row stale on one of the two; the invariant on the bound checked at every step | T | 9.7, 9.8 | L | 10.4 |
| 9.11 | Dtests listed in section 10.4; the sort and cursor examples of the overview as a test | T | 9.9, 9.10 | L | 10.4 |

Gate: 9.10 and 9.11; latency of sorts against section 10.7; point reads unaffected by a full search executor.

### M10. Aggregations (phase 5)

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 10.1 | Parser of `aggs` and the response JSON, with the grammar and the limits of `size` and `shard_size` of section 11 | L | | M | 11 |
| 10.2 | Collectors per segment, `min` and `max` over dates included, sketches with their format version, `aggregation_space` | E | 10.1 | L | 11 |
| 10.3 | Partial results, merge, `shard_size`, bounds on the coordinator | C | 10.2 | L | 11 |
| 10.4 | `verify` | C | 10.3 | M | 11 |
| 10.5 | Tests against a model computed from the rows; whole-table runs with a rack down | T | 10.4 | M | 11 |

Gate: 10.5; heap inside the budgets with the largest accepted request.

### M11. BM25 and vectors (phase 6)

It builds on the prototype of 7.12.

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 11.2 | **C45**: lock and unlock one mapped range | F | | S | 14.2 |
| 11.3 | Vector store files: log, manifest with the offset and the length of the full vectors, incarnation, ids, records by ordinal | C | 7.12 | L | 14.2 |
| 11.4 | Insert queue, recent graph, freeze, live set **by position in the segment**, published with the changed bits, ids set aside, back-pressure, budgets. Test: hot updates and cold inserts until the ids allocated are 100 times the live vectors; the heap follows the live ones; a bit set while a compaction that left its vector out runs: the trace of the tests of section 14.2, with the publication before and after the liveness pass (with a real compaction and pass in 11.6) | C | 11.3 | L | 14.2 |
| 11.5 | Codebook training, bulk logs, compaction by rebuild of neighbours of the same tier in id order inside `vector_compaction_space`, none before the startup pass has ended; a vector left out whose bit was set meanwhile goes to the recent log before the inputs are released | C | 11.4 | L | 14.2 |
| 11.6 | Liveness pass, absent vectors by share, vectors added again, a segment rebuilt from its own full vectors, failed stores, log replay | C | 11.5 | L | 14.2 |
| 11.7 | DDL and validation, scan with backfill files that hold the value hash, scan of the shards whose commit lacks the index, the bound of section 6.3 extended with the heap of the `PathIndexValues`, measured, folding in merges, relocation in its four steps with an id once per store, snapshots, truncate. Tests: rollback to the first release and forward again; the backfill files are kept until every committed document has `_vord`, with a merge that started before the end of the backfill and with segments flushed and merged by the first release. Placeholders while the backfill runs: `_vord` absent until it reaches them (left out by 2.4a). The view `json_index_vector_stores` and the vector part of `verify` | C | 11.6 | L | 8.2, 14.2 |
| 11.8 | Search on the replica: view, traversal, records kept until the rerank, thresholds at negative infinity, second search, exact rerank, admission, the note "search stopped"; continuation on the coordinator | C | 11.2, 11.4 | L | 14.2 |
| 11.9 | The three filter strategies, ids turned into ordinals per segment, and the calibration of `vector_scan_cost_ratio` | C | 11.8 | L | 14.2 |
| 11.10 | BM25: statistics of the node, ties by token and key, placeholders, continuation | E | | M | 14.1 |
| 11.11 | **C46**: `json_index_similarity` and `json_index_score`, which return a `float` per row | F | 11.8, 11.10 | M | 5.2, 13, 14 |
| 11.12 | Crash tests: every row of the crash table of section 14.2, with two shards that commit independently and a generation being built; the `$binary` example of the overview decoded as big-endian | T | 11.7 | L | 14.2 |
| 11.13 | **Vector targets** measured on one node, then the store format is frozen; then on a cluster. Rates for new and for changed vectors; latency at half of the maximum rate; the number of small segments after a build beside live writes; the maximum rate and the latencies with filters are published | T | 11.7, 11.9 | L | 14.2, 19.2 |

Gate: 11.12; the targets of 11.13, or an explicit decision on each one missed. Requests to the jvector project (public
budgets of its compactor, NVQ in its output, the hierarchy setting without a deprecated constructor) are needed only
for segments above 2 million vectors, and block nothing here.

### M12. Native CQL syntax (phase 7)

| Id | Task | Lane | Depends | Size | Design |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 12.1 | **C41**: grammar and restrictions for JSON paths, to be split when it is designed | F | | L | 5.2 |

Gate: the CQL suites, and the filter tests of M4 written in both forms.

## Risks

| Risk | What the plan does |
| :--- | :--- |
| The write cost goal is missed | measured at the end of M2 (2.22, 2.24), before durability is built on the write path; again as the gate of phase 1 (4.10) and in 7.7 |
| The effective backlog limit and the density at 200 paths rest on estimates | measured by 2.28, go or no-go at the gate of M2; again in 7.7 |
| Changes on paths shared with SAI and every table: the commit hook (1.16), grouped range reads (1.18, 1.19, 2.20), index status (3.13) | opt-in, except the rows of section 13 marked global; own commit, own review, and a paired comparison or, for the commit hook, a test that counts its calls |
| Grouped range reads lose, repeat or re-read rows | tested with a stub plan, simulated replicas (1.19) and SAI from M1, with the real searcher in M2 (2.26), on a cluster in 4.8, by the model test in 5.16 |
| Recovery: the crash table is long and its states interact | harness in M0, a randomized model of the journal (2.27) that its state (2.9) and its writer (2.10) must pass, one test per row (3.9), random orders (3.19) |
| The format is frozen with fields that nothing uses yet | golden files from M1 cover them; the vector prototype (7.12) uses the two vector fields before the freeze (7.8) |
| An upgrade of Lucene or jvector in the fork meanwhile | the tests of 0.3 fail; the upgrade then is a planned step |
| The core lane is serial and long | `journal`, `builds` and `read` are built and tested as components beside it |
| Performance runs that cannot be compared | old and new builds alternated on an idle machine, runs with foreign load discarded, the instrument checked first against a build of known slowness, every result with its commit and configuration |

## Coverage

**Fork changes** of [section 13](10-PROJECT.md), phases 1 and 2. Each row has exactly one task, its parts included.

| Row | Phase | Task | Row | Phase | Task | Row | Phase | Task |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C1 | 1 | 0.1 | C16 | 2 | 5.14 | C31 | 1 | 3.12 |
| C2 | 1 | 1.21 | C17 | 1 | 1.17 | C32 | 2 | 5.12 |
| C3 | 1 | 1.22 | C18 | 1 | 2.15 | C33 | 2 | 5.13 |
| C4 | 1 | 1.20 | C19 | 1 | 2.15 | C34 | 1 | 3.18 |
| C5 | 2 | 5.9 | C20 | 1 | 2.15 | C35 | 2 | 7.3a, 7.3b |
| C6 | 1 | 2.25 | C21 | 1 | 2.16 | C36 | 1 | 0.3 |
| C7 | 1 | 3.15 | C22 | 1 | 2.18 | C42 | 1 | 3.16 |
| C8 | 1 | 1.23 | C23 | 1 | 2.19 | C43 | 1 | 2.19 |
| C9 | 1 | 2.17 | C24 | 1 | 1.19 | C44 | 1 | 3.17 |
| C10 | 1 | 1.24 | C25 | 1 | 1.18 | C47 | 1 | 3.23 |
| C11 | 1 | 1.24, 9.6 | C26 | 1 | 2.20 | C48 | 1 | 1.19 |
| C12 | 1 | 1.16a, 1.16b, 1.16c | C27 | 1 | 2.21 | C49 | 1 | 3.22 |
| C13 | 1 | 3.10 | C28 | 1 | 3.11 | C50 | 1 | 1.25 |
| C14 | 2 | 5.10 | C29 | 1 | 3.13 | C51 | 1 | 1.26 |
| C15 | 2 | 5.11 | C30 | 1 | 3.14 | C52 | 1 | 1.27 |
| | | | | | | C53 | 1 | 1.28 |

Later phases: C54 → 8.3, C37 → 8.1 and 8.8, C38 → 9.1, C39 → 9.2, C40 → 9.3, C41 → 12.1, C45 → 11.2, C46 → 11.11.

**Phase 1** of [section 16](10-PROJECT.md):

| Item | Task |
| :--- | :--- |
| Skeleton, on empty tables | 0.1, 2.1 |
| Validation and limits | 1.1, 2.1 |
| Document model | 1.1, 1.2, 1.3, 1.5, 1.6 |
| Shards | 2.2 |
| The engine interface | 1.9, 1.10 |
| Indexer queues | 2.3 |
| Admission on the coordinator | 2.6a, 2.6b, 2.17 |
| Refresh entries | 2.5 |
| Completion | 1.23, 2.3 |
| Versions, tombstone documents | 2.4a |
| Epochs and placeholders | 2.3, 3.1, 3.4 |
| Flush and commit | 2.7, 3.1 |
| The journal | 2.8, 2.27, 2.9, 2.10, 3.1 |
| The commit hook | 1.16a, 1.16b, 1.16c |
| Pending and covered sstables | 2.9, 3.2 |
| Gaps | 2.6a, 3.1, 3.5a |
| Minimal scan of pending sstables | 3.6 |
| Plain range build | 3.6 |
| Checked range build | 3.7 |
| Repair: corrupt shard | 3.5b |
| Repair: lost journal | 3.20 |
| Repair: `enable` that rebuilds | 4.5 |
| Restart, also after a compaction | 3.3, 3.7 |
| Clean shutdown | 3.21, 3.22 |
| The `_pk` bloom filter | 1.11 |
| Filter queries with `expr` at any consistency level | 1.4, 1.7, 1.8, 1.12, 2.13a, 2.13b, 4.3 |
| Point reads and `_id` equality | 1.5, 2.14, 2.16, 2.18 |
| `"refresh": "wait_for"` | 2.11, 3.11, 4.4 |
| Token paging | 1.12, 2.13a |
| Status with per-range reporting | 4.1, 4.2 |
| Build status owned by the index | 1.20, 2.1 |
| Inert instance outside daemon mode | 2.1, 2.25 |
| Minimal truncate | 2.12, 3.5b |
| Kill switch with its `nodetool` commands | 3.18, 4.5 |
| Switch of write validation | 2.1, 3.18, 4.5 |
| Drop, and creation again under one name | 3.16, 3.23, 4.6, 4.12 |
| Version header and unreadable-format check | 2.8, 3.3 |
| Measurements and the write cost gate | 2.22, 2.24, 2.28, 4.10 |
| Matcher-versus-Lucene property test | 1.14 |

**Phase 2** of section 16:

| Item | Task |
| :--- | :--- |
| Builds with resume and their share | 5.1 |
| `CREATE INDEX` on existing data | 5.2 |
| Shard rebuild | 5.3 |
| Split | 5.8 |
| Merge of shards | 6.5 |
| Relocation | 6.7 |
| Builds of streams, repair and import, with reports by source | 5.4, 5.6 |
| Restored and unknown sstables | 5.5 |
| Full truncate protocol | 6.3 |
| Cleanup | 5.10, 6.4 |
| Expiration and purge of TTLs and tombstones, `_late` | 6.1, 6.2 |
| Index compaction | 1.13, 6.6 |
| Resource accounting | 5.7, 6.8, 7.5 |
| Snapshots on request | 5.14, 6.9 |
| The rest of `nodetool json_index`, except `builds` | 7.2, 7.3a |
| Virtual tables | 7.3b |
| Metrics and alerts | 2.23, 4.1, 7.4, 7.11 |
| `degraded_index_reads` | 5.12, 6.10 |
| `rebuild_marks_index_building` | 5.13, 6.10 |
| Format 1.0 frozen | 7.8, 7.12 |

**What the first release must have for vectors** (end of [section 14.2](07-SEARCH.md)):

| Item | Task |
| :--- | :--- |
| `_vord` and `_vvh` in the schema, and −1 in every kind of document of the golden files | 1.6, 1.15 |
| The list of maintained vector indexes in the commit user data, empty | 1.9, 2.2 |
| A path index that is not supported registered as not queryable, `vectors/` left alone | 2.1, 7.6 |
| The path of a vector index that is not supported is a vector path for validation and for the walk | 1.1, 2.1, 7.6 |
| What `ShardEngine` takes, copies and reads | 1.9, 1.10 |

