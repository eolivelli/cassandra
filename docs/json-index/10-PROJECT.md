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

Part of the JSON index design (draft 12): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 13, 16, 17; section numbers are shared by all the documents.

## 13. Changes outside the index

A change to a shared code path is **opt-in**: a default method on `Index`, `Index.Group` or `Index.QueryPlan` whose
default keeps today's behaviour, and that only the JSON index overrides. The class of the index is never tested by
name: where a row asks "an index that ...", it names the method that answers. Tables without a JSON index, and SAI,
behave as today. The exceptions are the rows whose opt-in column says **global**.

- Phases 1 and 2 are the first release (section 16).
- "Guarded by" names the existing tests that cover the code around the change; they must pass unchanged. Every row
  also gets its own tests with a stub index (`StubIndex`, `StubIndexGroup`). "None" means that no existing test
  covers the place, so the row starts by writing one.
- The signature of every new method of phases 1 and 2 is in the table "New methods" below. All of them are declared
  before the first row is implemented: later rows only call them.
- Class names are those of this repository; `SIM` is `SecondaryIndexManager`, `CFS` is `ColumnFamilyStore`.

**Schema and settings**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C1 | Alias `JsonIndex` in `IndexMetadata`; entry in `CreateIndexStatement.IndexGuardrails` **without thresholds**, as `UNKNOWN`: those count indexes, while `max_indexed_tables` counts tables and `max_path_indexes_per_table` leaves out the document index. `validateStatement` (C2) checks both. Nested `json_index` section in `Config`, **commented out** in `cassandra.yaml` | `CREATE INDEX`, settings ([section 20](09-OPERATIONS.md)) | additive | none. An older release refuses to start with the section present (`YamlConfigurationLoader`): see the rollback rule of [section 21](09-OPERATIONS.md) | `CreateIndexStatementTest`, `SettingsTableTest`, `ConfigCompatibilityTest` | 1 |
| C2 | `CreateIndexStatement.apply` calls three static methods of the index class, found by reflection as `validateOptions` is (`IndexMetadata.validateCustomIndexOptions`); a class without one of them keeps today's behaviour, and so does one where the method is not `public static`. In this order: (1) after the check of the index name, **`completeOptions`** validates the ranges of the options, normalizes the path lists, so that equal lists in another order are one definition, and completes the options with the frozen defaults and a new **creation nonce**, which replaces one given by the user (the output of `DESCRIBE`); (2) `IndexMetadata.fromIndexTargets`, with the completed options; (3) the duplicate check, where **`sameDefinition`** replaces `IndexMetadata.equalsWithoutName` and ignores the nonce on both sides: an existing index always has one, so a comparison of the whole map would never find an equal definition. An equal index ends the statement here: nothing is done with `IF NOT EXISTS`, otherwise the error names it; (4) **`validateStatement`** checks the *statement* rules of [section 2](01-ARCHITECTURE.md) (memtable type, views, `IndexBuildDecider`, cluster version, `allow_create`, no second document index, a path index needs the document index on the same column, mapped files, and room for the initial shards at an effective backlog limit of 22, in maps and in reader state ([section 6.3](04-WRITE-PATH.md))), the limits `max_indexed_tables` (with the guaranteed shares of `queue_space`) and `max_path_indexes_per_table` and the size of the gossiped status, and gives the warnings, such as `gc_grace_seconds` below `max_hint_window`. None of this can be in `validateOptions`, which runs at every schema change of the keyspace. Outside daemon mode (`CQLSSTableWriter.applyIndexes` runs the statement in client mode) step 4 does nothing and only the metadata rules apply. In a daemon JVM the rules apply to `CQLSSTableWriter` too, with a null `ClientState`: the index opened there is real. `IndexMetadata.equals` still compares the nonce, so that a drop and a create are seen as a change. **What runs before the search of step 3**, and so can refuse a statement whose index exists: `secondary_indexes_enabled`, the thresholds of `IndexGuardrails` (none for this class) and the ranges of the options. `validateOptions` runs last, after step 4. **Schema handler**: the methods run inside the schema transformation, under the lock of the schema, so they do not block and do not change the schema. A handler that applies a statement more than once keeps one result; the warnings may then be repeated. It must distribute the **result** of the transformation, not the statement, as the two handlers of this repository do: otherwise every node would generate a nonce of its own. The JSON index is not supported with a handler that does otherwise | same values on every node; identity of the index data ([section 9.3](05-BUILDS-LIFECYCLE.md)) | methods absent for the other classes: `equalsWithoutName` as today | none | `CreateIndexStatementTest`, `CustomIndexTest`; new: the same definition under another name, with and without `IF NOT EXISTS`, also when `allow_create` is false or a limit is reached, path lists in another order, the output of `DESCRIBE` replayed, an index statement given to `CQLSSTableWriter` | 1 |
| C3 | `CreateViewStatement.validateBaseTable` and `AlterTableStatement` (memtable type) ask the indexes of the table whether they admit the change, through `Index.validateCreateView` and `Index.validateAlterTable`, which throw when they do not. The other rules of `ALTER TABLE` run in `IndexMetadata.validateCustomIndexOptions`, which already receives the new table metadata | [section 2](01-ARCHITECTURE.md) | default methods of `Index`, which accept | none | `CustomIndexTest`, `cql3/ViewTest`, `AlterTest` | 1 |
| C47 | `SIM.reload`, called by `CFS.reload` at every schema change of the table, passes a definition whose **name** is known to the existing instance (`reloadIndex`), also when its class is another one: a node that sees a drop and a create of the same name as one change would keep the old instance until its next restart. When the class differs, the old index is removed (`removeIndex`) and the new one created, as for two names. A change of definition within the class needs no change here: see `getMetadataReloadTask` below | an index dropped and created while a node was down or partitioned ([section 9.3](05-BUILDS-LIFECYCLE.md)) | **global**, only when the class of a known name changed | small: today such an index stays wrong until a restart | `SecondaryIndexManagerTest`, `CustomIndexTest`; new: a schema pulled at run time in which `JsonIndex` replaced a SAI index of the same name, and the reverse | 1 |

**Build status, startup and tools**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C4 | `Index.managesOwnBuildStatus()`, default false. When true, `SIM.createIndex` and `SIM.buildIndex` run the (short) initialization task but call neither `markIndexesBuilding`, `markIndexBuilt` nor `logAndMarkIndexesFailed`; three new public methods of `SIM` let the index report building, built and failed: `reportIndexBuilding`, `reportIndexBuilt`, `reportIndexFailed`. Without it the success callback of a build that runs on the index's own executor marks the index built at once, and a build inside the task holds the single-threaded `SecondaryIndexManagement` executor of the node for hours | an index is queryable only when it is ([section 9.1](05-BUILDS-LIFECYCLE.md), [10.6](06-READ-PATH.md)) | `Index` | small | `SecondaryIndexManagerTest`, `CustomIndexTest`; new: a stub index that finishes late while a SAI index is created | 1 |
| C5 | `SIM.rebuildIndexesBlocking` (`nodetool rebuild_index`) hands the request to the indexes that manage their own status, through `Index.rebuild()`, and waits for the future it returns: for the JSON index it is `nodetool json_index rebuild` of the whole table. They answer false to `shouldBuildBlocking()`, otherwise `SIM.handleNotification` would build them on every stream and import; today the command would then silently do nothing | [section 8.2](04-WRITE-PATH.md) | same method as C4 | none | `SecondaryIndexManagerTest` | 2 |
| C6 | **Inert instance** outside daemon mode: no change in shared code. `CFS`'s constructor registers every index, also in the offline tools; the index reads `DatabaseDescriptor.isDaemonInitialized()` and `Tracker.loadsstables` and then opens nothing, starts nothing and handles nothing ([section 12](05-BUILDS-LIFECYCLE.md)) | offline tools, `loadSSTables` false | inside the index | none | `StandaloneScrubberTest` and the other tool tests; new, per tool: the index directory is byte-identical afterwards | 1 |
| C7 | `NoopIndex.isQueryable` returns false and its initialization does not mark it built | an index class that a **later** release no longer knows. A node of an earlier release does not have this change, so its no-op index answers that it is queryable: what protects a mixed cluster is the version gate of `CREATE INDEX` and the version gate per contacted replica ([section 5.2](03-CQL.md)) | **global**, removed index classes only | small: queries on such an index fail when they are planned instead of scanning | none for its status | 1 |
| C42 | When a table is opened in daemon mode with its sstables and no index of its schema claims the name through `Index.ownsDirectory(name)` (default false), `<table>/json_index/` is deleted in every data directory | a node that was down during a drop, a crash inside a drop ([section 9.3](05-BUILDS-LIFECYCLE.md)) | **global**: one test of existence per data directory and table at startup | none | none | 1 |
| C49 | `SIM.shutdownAndWait` first runs the tasks that indexes registered with the new `SIM.registerShutdownTask`: the JSON index closes its shards and stops its executors. The tasks belong to the process, so the method returns a handle that removes the task: the index removes it when it is dropped or closed, or every create and drop would leave a task that holds a dropped index. `Instance.shutdown` of the in-JVM tests does not run `drain`: it stops a fixed list of executors, in which this method already is, and the threads, writers and mapped files of the index would otherwise survive every restart of a test node | clean shutdown ([section 12](05-BUILDS-LIFECYCLE.md)) | nothing registered by default | none | the in-JVM tests that restart nodes; new: no thread and no mapped file of the index left after 100 restarts, no task left after a create and a drop | 1 |
| C50 | `MemtablePool.hasBlockedWrites()`, new: true while a thread is inside the wait of `MemtableAllocator.SubAllocator.awaitRoom`, on heap or off heap. It reads a counter of the pool, raised before `signal.awaitThrowUncheckedOnInterrupt()` and lowered in a `finally`. `hasRoom.getWaiting()` cannot be used: it also counts a signal released by the barrier of a flush, until the next release of memory. The flush task also learns whether the sstable writers of its flush have finished: `Flush.flushMemtable` passes `() -> futures.stream().allMatch(Future::isDone)` through `SIM.flushAllNonCFSBackedIndexesBlocking(Memtable, BooleanSupplier)` to `Index.getBlockingFlushTask(Memtable, BooleanSupplier)` | the wait of a flush ends before writes time out, and not for the ordinary back-pressure of the memtables ([section 6.5](04-WRITE-PATH.md)) | additive | none: the default of the new method calls the one without the supplier | the tests of `MemtableAllocator`; new: a write parked on each side; a parked write released by the barrier of a flush: false as soon as its thread goes on; slow commits, a small memtable space and a second table without an index: no write waits for the index | 1 |

**Write path**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C8 | **Completion**: `UpdateTransaction.completed(boolean)` and `Indexer.completed(boolean)`, default no-op, called in a `finally` of `CFS.apply` that encloses `newUpdateTransaction` and the memtable put. `SIM.newUpdateTransaction` completes with failure the indexers it had created when a later one throws, and closing the write context tells every handle it gave out, through `PreparedWrite.writeContextClosed()`: one not completed yet counts as failed | a failed write is not indexed as a success; no reservation is left behind ([section 6.3](04-WRITE-PATH.md)) | default no-op | small, on the hot path: one more call per indexed write | `PrepareWriteTest`, `SecondaryIndexManagerTest` | 1 |
| C9 | **Admission on the coordinator** needs no hook to refuse: `IMutation.validateIndexedColumns` calls `Index.validate` for each statement and, for a batch, before its batchlog write; it refuses with `OverloadedException` before anything is sent. An LWT is validated in `CQL3CasRequest.makeUpdates`, after the Paxos prepare and read and before the proposal: nothing was proposed, and the promise left behind is superseded by the next round. New: `Index.reportedPressure(update)`, default none. Every handler that applies a client write on a replica asks the indexes of each table written and adds the table, the token slice and the pressure to its answer, as an entry of `ParamType.CUSTOM_MAP` (`Message.Builder.withCustomParam`) whose key and layout are in [section 6.3](04-WRITE-PATH.md), where the sensors add theirs: `MutationVerbHandler.respond`, which also answers `PAXOS2_COMMIT_REMOTE_REQ`; `PaxosCommit.RequestHandler`; `PaxosCommitAndPrepare.RequestHandler`; `PaxosPrepareRefresh.RequestHandler`, which applies a missing commit. The key of the entry is `json_index.pressure`. Without the last three a table written with LWTs only would hardly ever report. (`CommitVerbHandler` is the handler of no verb.) `ResponseVerbHandler` reads the entry (`Message.Header.customParams`) before it looks at the callback, so that an answer whose callback was removed still counts, and outside the code of the sensors, which returns early when they are off, and hands it to `Index.onReplicaPressure(replica, pressure)`, default no-op, which keeps the last value per replica, table and slice for `admission_pressure_ttl`. `Index.validate` uses the values of the replicas of the **local datacenter**. No new `ParamType`, no `MessageFlag`, nothing in gossip | overload refused before it is sent ([section 6.3](04-WRITE-PATH.md)) | the parameter is added only when the mutation touched an index that reports pressure; older peers skip unknown parameters | small | `PrepareWriteTest`, `WriteResponseHandlerTest`; none for `MutationVerbHandler`, the three Paxos handlers and `ResponseVerbHandler`; new: an LWT refused with both Paxos variants does not block the next one; with LWTs only, both variants, and every replica over the mark, a coordinator that is a replica and one that is not refuse; a coordinator that is not a replica, with every replica under pressure, lets at most one round of writes per `admission_pressure_ttl` pass | 1 |
| C11 | New `RequestFailureReason` codes from 505 up, with their entries in `exceptionToReasonMap`, whose size is checked when the class is loaded: `INDEX_OVERLOADED` (searches, and parked reads over their limits), `INDEX_RESULT_TOO_LARGE`, `INDEX_RANGE_INCOMPLETE` (`"strict": true`). All are reasons of failed **reads**: no write fails on a replica because of the index. The error of `INDEX_RESULT_TOO_LARGE` is a subclass of `ReadFailureException`, whose constructor with a message is protected: the message names `search_merge_space` and asks for a lower `LIMIT`, for both causes of [section 10.4](06-READ-PATH.md) | clean errors, retry | additive | none. Older peers decode them as `UNKNOWN`. A code carries no data: ranges travel as C17 says | `RequestFailureReasonTest` | 1; `INDEX_RESULT_TOO_LARGE` is used from 4 |

**Flush, compaction and streams**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C12 | **Commit hook** `Index.Group.onSSTablesCommitting`, called just before a transaction log commits. It has **several call sites**, because flush and stream use offline transactions over a dummy tracker that know neither the table nor the readers: (a) `LifecycleTransaction.doCommit` before `log.commit`, when the tracker is not a dummy, with inputs = the originals that are obsoleted and outputs = the updated readers that are not originals, and no call when both are empty (early open and index summary redistribution); this covers compaction, cleanup, scrub, anticompaction and `CompositeLifecycleTransaction`, which commits once for all its tasks; (b) `Flush.flushMemtable`, after `writer.openResult` and before the writers and the transaction commit, with the memtable; (c) `CassandraStreamReceiver.finished()`, before `finishTransaction()`, with the stream operation; (d) `Tracker.dropSSTables` before its log transaction finishes, and `Tracker.addSSTables` for an import, before the sstables enter the view. A second method, `onTransactionAborted(id)`, is called when a transaction aborts after the hook (`LifecycleTransaction.doAbort`, the failure paths of `flushMemtable`, `CassandraStreamReceiver.abort`, and the `catch` of `Tracker.dropSSTables`, which puts the sstables back in the view when `txnLogs.finish()` throws). An import has no transaction: `addSSTables` passes a new `LifecycleTransaction.newId()` to the hook, and has no abort. The hook comes before the new sstables are in the tracker: the index learns of that from the table's existing tracker notifications. The caller catches every `Throwable`. The kill switch leaves the hook on | pending and covered sstables, confirmed epochs ([section 6.5](04-WRITE-PATH.md), [9.3](05-BUILDS-LIFECYCLE.md)) | group method, default no-op; reached through `cfs.indexManager` | **high**: on the commit path of every flush and compaction of a table with a JSON index, where it adds one journal sync; elsewhere one test of a boolean | `LifecycleTransactionTest`, `CompositeLifecycleTransactionTest`, `RealTransactionsTest`, `StreamingTest`, `TrackerTest`; none for `CassandraStreamReceiver` | 1 |
| C13 | A new operation type for index builds and maintenance, with `writesData` true, listed in `nodetool stop`. The index's `TableOperation` overrides `shouldStop`: `AbstractTableOperation.shouldStop` answers true for an operation without sstables, so every truncate, major compaction or cleanup of the table would stop a build: it stops on a user request, on truncate and drop through the index's tasks, and at shutdown through the hooks listed below. It reports bytes and overrides `getTargetDirectories` with the directory of the shard | `compactionstats`, `nodetool stop`, disk space ([section 8.2](04-WRITE-PATH.md)) | inside the index's operation | none | `AbstractTableOperationTest`, `ActiveOperationsTest` | 1 |
| C14 | `Index.Group.onCleanup(ranges)`, with the ranges fixed when the cleanup started, called by `CompactionManager.performCleanup` when `parallelAllSSTableOperation` returns `SUCCESSFUL`, which includes "no sstable qualified": the index can hold documents of lost ranges although no sstable does. The index also cuts its pending set to the kept ranges here. Not called by `doCleanupOne`, which runs per sstable, nor by `forceUserDefinedCleanup` | [section 8.3](04-WRITE-PATH.md) | default no-op | none | `CleanupTest`, `CleanupTransientTest` | 2 |
| C15 | **Cursor compaction**: `CompactionTask` tests `SIM.requiresCompactionCallbacks()` instead of `hasIndexes()`, also in its debug line. A table that has a SAI index as well keeps the iterators | compaction speed ([section 8.4](04-WRITE-PATH.md)) | group capability, default "required" | small: it changes the compaction path of every JSON table, so it comes after C12 is tested on that path | `CompactionTaskTest`; none by kind of index | 2 |
| C16 | **Snapshots on request**: `nodetool snapshot --with-json-index` and an option of the snapshot call of `StorageService`; `Index.Group.beginSnapshot(tag)` before the sstables are selected in `CFS.snapshotWithoutMemtable`, so that the index is never ahead of them; `complete` of the handle it returns, with the linked sstables, before `createSnapshot`; the handle is closed in every case. Snapshot sizes, `manifest.json` and the directories registered for clearing include the index files (`Directories.SSTableSizeSummer` counts sstable files only) | [section 12](05-BUILDS-LIFECYCLE.md) | default no-op; never called for automatic and ephemeral snapshots | small | `SnapshotsTest`, `TableSnapshotTest`, `SnapshotLoaderTest` | 2 |

**Read path**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C17 | **Message parameters**: two `ParamType` entries with the next free ids and no legacy alias. `INDEX_READ_REQUEST` (row and byte limits, elapsed time): `ReadCommandVerbHandler` puts it on the command before the read, as it does the monitoring time, and `ReadCommand.executeLocally` hands it to `QueryPlan.searcherFor(command, request)`. `INDEX_READ_RESULT` (stop position, sub-ranges not indexed, sub-ranges incomplete, time queued): the searcher sets it through `MessageParams`, as the read-size warnings are, and the coordinator hands it to `QueryPlan.onReadResult(endpoint, result)` when the answer arrives. The layouts are in [section 10.3](06-READ-PATH.md). Parameters travel in the message **header**, which the receiver must find whole in the first frame (`FrameEncoder.Payload.MAX_SIZE`, 128 KiB), so the number of sub-ranges is bounded: adjacent ones are joined, and beyond 1,000 the nearest ones, which reports more than necessary and is always safe | [sections 10.3, 10.6](06-READ-PATH.md) | sent only for plans that ask | small. Unknown parameters are skipped, so no messaging version changes; an absent result means today's behaviour | `ReadCommandVerbHandlerTest`, `MessageSerializationPropertyTest`, `MultiRangeReadCommandTest`; new: the largest value over a real connection | 1 |
| C18 | `Index.customExpressionColumns()`, default empty: the columns a custom expression reads, added by `StatementRestrictions.nonPKRestrictedColumns` to the queried columns | projections that omit the JSON column | `Index`: without the gate the queried columns, and so the digests, of other custom indexes would change | small | `CustomIndexTest`, `SelectStatementTest` | 1 |
| C19 | `Index.evaluatesCustomExpressions()`, default false. When true, a custom expression deserialized from a message is built through the new `Index.customExpressionForReplica(TableMetadata, ByteBuffer)`, whose default calls `customExpressionFor`, the entry point of statements. The two are distinct because the value in a message starts with the fingerprint of the index ([section 5.2](03-CQL.md)) and the value of a statement is the client's text. The index is looked up lazily at the first `isSatisfiedBy`: at deserialization only the `IndexMetadata` is known, not the group nor the plan. An index the node does not know gives an expression that fails when it is executed, with `INDEX_NOT_AVAILABLE`, instead of an exception while the message is read; `toCQLString` accepts a missing index. `queryPlanFor` must not parse the expression, since it is built while the message is deserialized | point reads; clean errors while schemas differ | `Index`, except the unknown index, which is **global** since the index cannot be asked | medium: other custom indexes would otherwise start running their own `isSatisfiedBy` | `RowFilterTest`, `CustomIndexTest`, `ReadCommandVerbHandlerTest` | 1 |
| C20 | `ReadCommand.executeLocally`: a **range** command with a custom expression and no plan fails instead of scanning | mixed states | `evaluatesCustomExpressions()` | none | `CustomIndexTest`; none for the case without a plan | 1 |
| C21 | `Index.Group.queryPlanFor(RowFilter, boolean singlePartition)`, whose default calls today's method; used by `SinglePartitionReadCommand.findIndexQueryPlan` and by `ReadCommand` when it deserializes. Today the plan is skipped only through a system property and only without index hints | point reads never use the index ([section 10.2](06-READ-PATH.md)) | group | small | both `SkipIndexOnFullPrimaryKeysTest`, `ReadCommandTest` | 1 |
| C22 | `Index.partitionKeysFor(expression)`: a custom expression can yield key restrictions at execution; the keys are read as one parallel group. The check that refuses `IN` on the key together with an index (`INDEX_WITH_IN_ON_PK_MESSAGE`) is relaxed for these indexes, and the guardrail on index queries without a key is evaluated at execution | `_id` equality ([section 5.4](03-CQL.md)) | `Index` | medium: it moves a decision from prepare to execution (key bounds, filtering, routing of prepared statements, audit) | `SelectStatementTest`, `SelectStatementExecuteWithPagerTest` | 1 |
| C23 | `SelectStatement`: aggregates over a non-point `expr` query are bounded by `count_max_rows` in the aggregation pager; `DISTINCT` and partial keys with `expr` are rejected; `expr` with a restriction on another column is rejected at every level but `ONE` and `LOCAL_ONE`, point reads included, and any `expr` query but a point read is rejected at `NODE_LOCAL`, when the statement is executed | bounded counts; correct filters above `ONE` | statements with an expression of such an index | none | `SelectStatementTest`, `AggregationTest` | 1 |
| C24 | **Grouped range reads: one stop position per replica.** `EndpointGroupingCoordinator` and `EndpointGroupingRangeCommandIterator` give each replica its row and byte limits. A replica that stopped early is continued **from its own stop position**, with only its own remaining ranges, as soon as its answer arrives, without a barrier and without a new round, unless the rows already received would fill the page or its byte limit is not free; a replica that completed its ranges is not asked again. So an endpoint context sends more than one request (today one, asserted), and the handler of a range collects the partial answers of each replica. A row is emitted when every contacted replica of its range has passed it, after the coordinator's own filter. Rows received beyond that point are kept under `search_merge_space`; when they do not fit they are discarded by the discard rules of [section 10.3](06-READ-PATH.md): the furthest first, never the rows of the first token that an attempt holds after the lowest stop position, so that every answer makes progress. **Every open attempt for the place the rows were held for moves back**, the one they came from and any other started for it; an answer that an attempt moved back still owes is ignored when it arrives. A request that finds no room waits only for requests whose answer will be used. Short-read protection is off for such plans. The continuations are made inside the coordinator of the ranges it was given: nothing is planned again and nothing goes back to `replicaPlans`. `RangeCommandIterator` takes more ranges from `replicaPlans`, and `computeNext` may end, only when the ranges in progress are complete; `rangesQueried` counts a range once, at that point, instead of when its request is sent. `EndpointGroupingCoordinator` ends its accumulator of sensor times after as many answers as there are endpoints: the sensor times of a replica are added when its **last** answer arrives. The rows it holds and the byte limits of its unanswered requests are reserved from `search_space` through `Index.QueryPlan.rowSpace()`; the accounting object belongs to the index, not to the shared code. The `close()` of the coordinator releases everything, the byte limits of unanswered requests included | unsorted queries at scale, bounded memory ([section 10.3](06-READ-PATH.md)) | plan | **high**: SAI uses this path. Tests with skewed ranges | `EndpointGroupingRangeCommandIteratorTest`, `RangeCommandsTest`, `RangeCommandIteratorTest`, `Dse6EndpointGroupingTest`, `MultiRangeReadCommandCQLTest`; new: contiguous ranges, 1 and 16 tokens, a filter with no match, where the documents visited are at most 1.2 times one pass; a randomized test of the merge with rows larger than the byte limit, which asserts that rows were discarded while an answer was in flight, that none is lost and that the merge ends when the space holds one request only, and that after `close()` nothing is reserved | 1 |
| C25 | **Grouped range reads: one round** without the cap of `cores × 10` ranges; the returned rows, which `RangeCommandIterator` adds twice before it recomputes the concurrency, are counted once | selective filters | plan. The double count stays as it is for every other read | medium | `RangeCommandIteratorTest`, `RangeCommandsTest` | 1 |
| C48 | An accessor beside `RangeCommandIterator.supportsEndpointGrouping` tells whether grouping is on for the node: `cassandra.range_read_endpoint_grouping_enabled` and no DSE compatibility mode, today private to that class. `QueryPlan.validate` of the JSON index uses it to reject range queries | [section 10.1](06-READ-PATH.md) | additive | none | `RangeCommandIteratorTest` | 1 |
| C26 | **Grouped range reads: retry.** A second request context per endpoint, retry per range instead of failing every range of an endpoint, a scheduled check that moves slow attempts, at most once per range, by the time per part of the ring of all the answers so far; the substitutes take all the ranges of the attempt they replace, those it had completed included, and start at its stop position; they move back when rows held for their place are discarded later (C24). For a range reported not indexed, or incomplete with `"strict": true`, the substitute starts at the stop position before the answer that reported it, and the rows of that answer in the range are dropped. A substitute is a replica not contacted yet for that range by the statement, at any place of the quorum: when there is none the statement fails, and an attempt that is only slow is not moved. A failed completion read (C27) is a failure of the attempt that holds the place, complete or not; abandoned attempts discarded in `ReadCallback` | ranges not indexed, slow replicas ([section 10.3](06-READ-PATH.md)) | plan | **high**, same path as C24 | as C24, `ReadCallbackTest`; new: the randomized test of C24 with an attempt that is replaced after its rows were kept, with rows of a range it had completed, with a slow attempt and its substitute both open, with two failures at `QUORUM`, and with a range reported incomplete with `"strict": true` | 1 |
| C27 | **Completion reads in batches**: a second implementation beside `ReplicaFilteringProtection`, chosen when it is constructed; the shared one sends one blocking read per key during the merge and is not changed. In place of a replica that was replaced its substitute for the range is asked, and a completion read that fails, or whose replica is down, replaces the attempt of that replica even when it was complete (C26), so the class gets the attempts of its `EndpointGroupingCoordinator`; it also gets **the reservation of that coordinator**, not only `rowSpace()`: its reads have priority and discard the rows held after the lowest stop position (C24) | unsorted queries above `ONE` | plan | small | `ReplicaFilteringProtectionTest`, `DataResolverTest` | 1 |
| C28 | **Parked reads**: `QueryPlan.readiness(command)`, null or a future, called before the read executes (the parameter of C17 is on the command by then) at **both** entry points, `ReadCommandVerbHandler.doVerb` and `StorageProxy.LocalReadRunnable`; the read is submitted again to the read stage with its tracing session, client warnings, sensors and original deadline | `"refresh": "wait_for"` ([section 6.4](04-WRITE-PATH.md)); `filter_max_concurrent` ([section 10.3](06-READ-PATH.md)) | plan, default null | small | `ReadCommandVerbHandlerTest`; none for the local entry point | 1 |
| C10 | **Expected read failures keep their reason and do not flood the log.** A marker interface, `ExpectedReadFailure`, on the exceptions of C11, C19 and C28. `InboundSink.accept` logs a marked exception at a limited rate, as it does `IndexNotAvailableException`, instead of rethrowing it. `StorageProxy.LocalReadRunnable`, which turns every exception but the tombstone one into `UNKNOWN` and rethrows it, passes on the reason of a marked one: otherwise a retriable reason is lost on the coordinator's own replica | a parked read over its limits, an unknown index, a shard not queryable | by exception type | none | `RequestFailureReasonTest`, `ReadCallbackTest`; none for `InboundSink` and `LocalReadRunnable` | 1 |
| C43 | `SelectStatement` checks `UNMASK` / `SELECT_MASKED` at execution, on a table whose key has a masked column, when `Index.expressionUsesPartitionKey(expression)` is true: `_id` appears anywhere in the filter or the sort, whatever the operator, under `$or` and `$not` too. `partitionKeysFor` is not enough: it yields keys for equality and `$in` in a conjunction only, and a range on `_id` would find a masked key by bisection | [section 2](01-ARCHITECTURE.md) | `Index`, default false | none | `SelectStatementTest`; new: `$gt`, `$ne`, `_id` under `$or`, a sort by `_id` | 1 |
| C44 | **Audit log**: an `expr` value longer than `logged_expression_max_bytes` is cut in the text of a statement that has such an expression, wherever `AuditLogManager` logs the text with a parsed statement: `querySuccess`, `queryFailure`, `executeSuccess`, `executeFailure`, `prepareSuccess`, `prepareFailure`. When the statement is null (it did not parse) the text is logged in full, as today. Batches hold no `SELECT`. A bound value is not in the text. The slow query log needs nothing: `RowFilter.CustomExpression.toCQLString` prints the index name and the type of the value, never the value | filter values and vectors in logs ([section 21](09-OPERATIONS.md)) | `Index` capability `evaluatesCustomExpressions()`; the full query log is not changed, since it is replayed | none | `AuditLoggerTest`; new: `toCQLString` never prints the value | 1 |

**Index status and replica choice**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C29 | `StorageService.prepareToJoin` adds `INDEX_STATUS` to the first gossip state, and the statuses are published again once gossip has started; today the value is published only at the next status change, and not while the gossiper is off. Old statuses are thus replaced at the restart, and the meaning of an unknown status does not change. The minimum version of the cluster is not known when the first state is built (`Gossiper.getMinVersion()` gives `NULL_VERSION`), so the first value is in the **legacy** format, unless `force_optimized_index_status_format` is set; the second publication may use the compact one. Peers read both | peers do not route to a node that is starting ([section 10.6](06-READ-PATH.md)) | only on a node that has an index with `managesOwnBuildStatus()` | small: the value also carries the statuses of the SAI indexes of that node, which peers then see at its restart | `IndexStatusManagerTest`, `IndexAvailabilityTest`; a peer that reads the legacy status format | 1 |
| C30 | A guard on the size of the status value: computed from the schema in the legacy format when an index with `managesOwnBuildStatus()` is created (in `validateStatement`, C2); when it is published, an oversized value leaves out the entries of these indexes that say "built". Creating an index of **another** class above `gossip_status_max_bytes` is not refused: it logs a warning, when the schema has an index with `managesOwnBuildStatus()` ([section 10.6](06-READ-PATH.md)) | gossip safety | `Index`; without such an index nothing is computed | none: at most a warning | `IndexStatusManagerTest`, `EndpointStateIndexStatusTest` | 1 |
| C31 | `Index.QueryPlan.filterReplicas(keyspace, consistencyLevel, range, endpoints)`, default identity, called by `ReplicaPlans.forRangeRead` after `candidatesForRead`, the filter by status. It removes a replica whose release does not know the index, and one remembered to lack the range. When too few are left for the level, `EACH_QUORUM` per datacenter included, it puts back the replicas removed because of a **remembered range**, never those removed by version: only the plan can tell the two apart, hence the keyspace and the level in the signature. `ReplicaPlans.maybeMerge`, which computes the contacts again from the merged candidates, receives the plan from `ReplicaPlanMerger`: for a plan with stop positions (C24) it merges two ranges only when their filtered candidates are the same endpoints in the same order and their effective quorums (C32) are equal, and the merged plan keeps that quorum | [sections 10.3, 10.6](06-READ-PATH.md), [5.2](03-CQL.md) | plan | medium: replica planning of index range reads | `IndexStatusManagerTest`, `RangeCommandsTest`, `ReplicaPlansTest` | 1 |
| C32 | `degraded_index_reads`: for a plan whose `allowsDegradedReads()` is true `IndexStatusManager.filterForQuery` does not throw, and a `ReplicaPlan.ForRangeRead` carries an **effective quorum**, by default `consistencyLevel.blockFor`, which `readQuorum()` returns. `ReplicaPlans.contactForRead` and `assureSufficientLiveReplicasForRead` use it for such a plan, and so does replica filtering protection (C27), which today reads `blockFor` itself. `ReadCallback` waits for `readQuorum()`: fewer contacts with the same quorum would never complete | [section 10.5](06-READ-PATH.md) | plan | small | `IndexStatusManagerTest`, `ReplicaPlansTest`, `ReadCallbackTest` | 2 |
| C33 | `StorageService.rebuild` tells the indexes of the tables it rebuilds when it starts and ends, `Index.onRebuildStarted()` and `onRebuildFinished()` | `rebuild_marks_index_building` ([section 10.6](06-READ-PATH.md)) | default no-op of `Index` | none | none | 2 |

**Operations and build**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C34 | `nodetool json_index`: `status`; `disable` (with `--drop-data`), `enable`, `disable_reads`, `enable_reads`, each with an optional `<keyspace>.<table>`; `set` and `get` for the runtime settings, `skip_validation` among them | the kill switch, the switch of validation ([section 8.2](04-WRITE-PATH.md)) | additive | none | `NodeToolTest` | 1 |
| C35 | The other commands of `nodetool json_index`, except `builds`; the per-table form of `set` and `get`; virtual tables; index size in `tablestats` | [section 8.2](04-WRITE-PATH.md) | additive | none | `NodeToolTest` | 2 |
| C36 | `dtest-jar` concatenates the `META-INF/services` files of the same name and writes `Multi-Release: true` in its manifest. The index registers its own Lucene formats (the `_pk` postings format, the version doc values format) in service files of the same names as Lucene's. On an ordinary classpath every jar keeps its own file and all are read; the upgrade jar unpacks everything in one directory with `overwrite="false"`, so the index's files would hide Lucene's, SAI's codecs included. Without the manifest attribute Lucene's `MMapDirectory`, which SAI does not use, fails with a `LinkageError` on JDK 19 to 21 | in-JVM upgrade tests | build only | none | the upgrade dtests; new: every codec and format is loaded by name from the built jar, and one upgrade test runs on JDK 21 | 1 |

**Later phases**

| Id | Change | Needed for | Opt-in | Risk for other workloads | Guarded by | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| C37 | `system_distributed.json_index_builds` and `json_index_build_nodes`, with a higher `SystemDistributedKeyspace.GENERATION`; the `builds` commands of `nodetool json_index` | generation builds ([section 9.4](05-BUILDS-LIFECYCLE.md)) | additive | small: a new table in mixed clusters | a mixed-version test | 3 |
| C38 | Verbs `JSON_INDEX_SEARCH_REQ`, `JSON_INDEX_SEARCH_RSP`, `JSON_INDEX_CANCEL_REQ`, `JSON_INDEX_STALE_KEYS_REQ`, constants of `Verb` with the fixed ids 500 to 503, reserved now and above the range Cassandra uses, as this fork does for its failure codes. Their handlers only enqueue. A receiver that does not know an id cannot decode the message, so the sender checks the release of the replica first; the DSE dialect refuses them | sorted queries, `json_index_count`, aggregations, BM25, vector ([section 10.4](06-READ-PATH.md)) | additive | none | `VerbTest`, `Dse6RefusedVerbTest` | 4 |
| C39 | Token reads with a **chosen first contact**: a variant of `ReplicaPlans.forRead` and of the read executor where the data replica is given, the others complete the level (`EACH_QUORUM` per datacenter) and speculation is allowed. Where the table's `speculative_retry` gives none (`NEVER`, `EACH_QUORUM`) the variant asks another replica after a tenth of the read timeout, and at once when the chosen one is marked down; the read tells whether that replica agreed with the result | fetch from the replica that supplied the entry ([section 10.4](06-READ-PATH.md)) | new variant, used by the search only | small | `ReplicaPlansTest`, `DataResolverTest` | 4 |
| C40 | `SelectStatement` intercepts `json_index_count` / `json_index_aggs` as the only selection and gives the statement its own deadline, not cut by the client bound of `RequestTime.computeDeadline` | counts, aggregations, `aggregation_timeout` ([section 11](06-READ-PATH.md)) | statements with these functions | none | `SelectStatementTest` | 4, 5 |
| C45 | `INativeLibrary` / `NativeLibrary`: `tryMlock(address, length)` and `tryMunlock` for one mapped range, false where not supported. `tryMlockall` runs at startup and does not cover files mapped later | codes and ids of vector segments resident ([section 14.2](07-SEARCH.md)) | called by the vector stores only | none; the locked bytes are taken from the page cache of sstables, hence `vector_codes_space` | `NativeLibraryTest` | 6 |
| C46 | `json_index_similarity(doc)` and `json_index_score(doc)`: a native function sees only its arguments, so `SelectStatement` recognizes the two calls, checks that the expression has a vector or a BM25 sort, and reads the value from a synthetic column (as `ColumnMetadata.syntheticScoreColumn` does for SAI) that the coordinator fills from the verified entry of the row. The column is never sent to a replica | similarity and score of the rows ([sections 5.2](03-CQL.md), [14](07-SEARCH.md)) | statements with these functions | small: the selection code is shared | `SelectStatementTest`; none for the synthetic column | 6 |
| C41 | Grammar and restrictions for JSON paths | native syntax | grammar | small | the CQL suites | 7 |

**New methods of phases 1 and 2.** What the rows above declare. `@Nullable` results and parameters are marked. "Default"
is the body of the default method; "calls the old one" means that it delegates to the method of today, which every
index keeps.

*Static methods of the index class* (`public static`, found by reflection):

| Signature | When absent | Called by | Row |
| :--- | :--- | :--- | :--- |
| `Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table) throws InvalidRequestException`. The options contain `class_name`, returned unchanged | the options as given | `CreateIndexStatement.apply`, before `IndexMetadata.fromIndexTargets` | C2 |
| `boolean sameDefinition(Map<String, String> existing, Map<String, String> created)`, for two indexes of one class. Both maps contain `target`, which is compared, and `class_name` as each statement gave it, an alias or the full name, which is ignored | `IndexMetadata.equalsWithoutName` | `CreateIndexStatement.apply`, in the search of an equal index | C2 |
| `void validateStatement(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index, @Nullable ClientState state) throws InvalidRequestException`. Warnings go to `ClientWarn`. `state` is null when no client runs the statement. `validateOptions` has not checked the index yet | no check | `CreateIndexStatement.apply`, after that search and before `TableMetadata.withSwapped` | C2, C30 |

*Default methods of `Index`:*

| Signature | Default | Called by | Row |
| :--- | :--- | :--- | :--- |
| `void validateCreateView(TableMetadata table) throws InvalidRequestException` | no-op | `CreateViewStatement.validateBaseTable`, for every index of `IndexRegistry.obtain(table)` | C3 |
| `void validateAlterTable(TableMetadata current, TableMetadata updated) throws InvalidRequestException` | no-op | `AlterTableStatement.AlterOptions.apply`, once the new metadata is built, in the same way | C3 |
| `boolean managesOwnBuildStatus()` | `false` | `SIM.createIndex`, `SIM.buildIndex`, `SIM.rebuildIndexesBlocking`; `StorageService.prepareToJoin` (C29); `IndexStatusManager` (C30) | C4 |
| `Future<?> rebuild()`: starts the rebuild of the whole index; the future ends with it | `ImmediateFuture.success(null)`, never reached | `SIM.rebuildIndexesBlocking`, for the indexes that manage their own status | C5 |
| `Callable<?> getBlockingFlushTask(Memtable memtable, BooleanSupplier sstablesWritten)`. `sstablesWritten`: the sstable writers of this flush have finished, successfully or not | `getBlockingFlushTask(memtable)` | `SIM.flushAllNonCFSBackedIndexesBlocking(Memtable, BooleanSupplier)`, called by `ColumnFamilyStore.Flush.flushMemtable` | C50 |
| `boolean ownsDirectory(String name)`: a directory name directly under the directory of the table | `false` | constructor of `CFS`, after the indexes are registered | C42 |
| `@Nullable ReportedPressure reportedPressure(PartitionUpdate update)`: null below the mark. `Index.ReportedPressure` is a final class with `Range<Token> slice` and `int percent` | `null` | the four handlers of C9, before they send the answer | C9 |
| `void onReplicaPressure(InetAddressAndPort replica, ReportedPressure pressure)` | no-op | `ResponseVerbHandler.doVerb`, first thing, for every index of the table named in the entry | C9 |
| `Set<ColumnMetadata> customExpressionColumns()` | empty set | `StatementRestrictions.nonPKRestrictedColumns`, for the index of a custom expression | C18 |
| `boolean evaluatesCustomExpressions()` | `false` | `RowFilter.CustomExpression.isSatisfiedBy`; `ReadCommand.executeLocally` (C20); `SelectStatement` (C23); `AuditLogManager` (C44) | C19 |
| `RowFilter.CustomExpression customExpressionForReplica(TableMetadata metadata, ByteBuffer value)` | `customExpressionFor(metadata, value)` | `RowFilter.CustomExpression.isSatisfiedBy`, at its first call on an expression read from a message | C19 |
| `@Nullable List<ByteBuffer> partitionKeysFor(RowFilter.CustomExpression expression)`: the serialized keys; null: no restriction on the key; empty: no row | `null` | `SelectStatement.getQuery`, once the row filter is built | C22 |
| `boolean expressionUsesPartitionKey(RowFilter.CustomExpression expression)`: of the expression as written, before it is simplified | `false` | `SelectStatement.getQuery`, when a key column is masked and the user has neither permission | C43 |
| `void onRebuildStarted()`, `void onRebuildFinished()` | no-op | `StorageService.rebuild`: before the streams are requested; in its `finally` | C33 |

*Write path:*

| Owner and signature | Default | Called by | Row |
| :--- | :--- | :--- | :--- |
| `UpdateTransaction`: `void completed(boolean success)` | no-op | `CFS.apply`, in its `finally` | C8 |
| `Index.Indexer`: `void completed(boolean success)`. A failure before `begin()` was called means that the put had not started | no-op | the write-time transaction of `SIM`; `SIM.newUpdateTransaction` with `false`, for the indexers created before one that threw | C8 |
| `Index.PreparedWrite`: `void writeContextClosed()` | no-op | `CassandraWriteContext.close`, for the handles that `takePreparedWrite` gave out | C8 |

*Default methods of `Index.Group`*. For the first three `SIM` has a method of the same name and parameters, which calls
every group; it catches and logs every `Throwable`, and rethrows only an `OutOfMemoryError`. The call sites use that one:

| Signature | Default | Called by | Row |
| :--- | :--- | :--- | :--- |
| `void onSSTablesCommitting(TimeUUID transactionId, OperationType operation, @Nullable StreamOperation stream, Collection<SSTableReader> inputs, Collection<SSTableReader> outputs, @Nullable Memtable memtable)`. `stream` is set for a stream, `memtable` for a flush | no-op | the four sites of C12: `LifecycleTransaction.doCommit`, `CFS.Flush.flushMemtable`, `CassandraStreamReceiver.finished`, `Tracker.dropSSTables` and `addSSTables` | C12 |
| `void onTransactionAborted(TimeUUID transactionId)` | no-op | `LifecycleTransaction.doAbort`, and the failure paths of `flushMemtable`, `CassandraStreamReceiver.abort` and `Tracker.dropSSTables` | C12 |
| `void onCleanup(Collection<Range<Token>> keptRanges)` | no-op | `CompactionManager.performCleanup` | C14 |
| `boolean requiresCompactionCallbacks()` | `true` | `SIM.requiresCompactionCallbacks()`, true when one group answers true; that one by `CompactionTask` | C15 |
| `@Nullable IndexSnapshot beginSnapshot(String tag)`. `Index.IndexSnapshot extends AutoCloseable`: `Collection<File> complete(Collection<SSTableReader> linked) throws IOException` links the index files and returns the snapshot directories to register; `void close()` releases what *begin* pinned, also after a failure | `null` | `CFS.snapshotWithoutMemtable`, when the option is given | C16 |
| `@Nullable QueryPlan queryPlanFor(RowFilter filter, boolean singlePartition)` | calls the old one | `SIM.getBestIndexQueryPlanFor(RowFilter, boolean)`, new overload, by `ReadCommand.findIndexQueryPlan` and `SinglePartitionReadCommand.findIndexQueryPlan`; the deserializer of `ReadCommand` | C21 |

*Default methods of `Index.QueryPlan`:*

| Signature | Default | Called by | Row |
| :--- | :--- | :--- | :--- |
| `Searcher searcherFor(ReadCommand command, @Nullable IndexReadRequest request)` | `searcherFor(command)` | `ReadCommand.executeLocally`, with `command.indexReadRequest()` | C17 |
| `@Nullable RequestFailureReason onReadResult(InetAddressAndPort endpoint, @Nullable IndexReadResult result)`, on a messaging thread. The plan remembers the ranges reported and keeps its warning for `postProcessor`, which runs on the thread of the statement. A reason (`INDEX_RANGE_INCOMPLETE` with `"strict": true`) makes the attempt fail for the sub-ranges reported incomplete: they are retried as C26 says, and the statement fails with it when no other replica is left | `null` | the callback of an endpoint in `EndpointGroupingCoordinator`, before the answer is split by range. It gives the endpoint and not a `Replica`: one answer covers many ranges | C17, C26 |
| `boolean usesStopPositions()`: sends `INDEX_READ_REQUEST`, one stop position per replica, no short-read protection, returned rows counted once, the merge rule of C31 | `false` | `EndpointGroupingCoordinator`, `RangeCommandIterator`, `ReplicaPlans.maybeMerge` | C17, C24, C25, C31 |
| `@Nullable Index.RowSpace rowSpace()` on `Index.QueryPlan`: the node-wide space from which the coordinator reserves the rows it holds. `Index.RowSpace` is a new nested interface with five methods, below the table. The JSON index returns its one object per node, which reads `search_space` and `search_merge_space` and which its search verb uses too | `null`: nothing is reserved | `EndpointGroupingCoordinator`, the completion reads of C27 | C24, C27 |
| `boolean runsInOneRound(ReadCommand command)` | `false` | `RangeCommands.rangeCommandIterator`, when it computes the concurrency | C25 |
| `boolean retriesPerRange()` | `false` | `EndpointGroupingCoordinator` | C26 |
| `boolean batchesCompletionReads()` | `false` | `DataResolver.resolveWithReplicaFilteringProtection` | C27 |
| `@Nullable Future<?> readiness(ReadCommand command)` | `null` | `ReadCommandVerbHandler.doVerb`, `StorageProxy.LocalReadRunnable` | C28 |
| `long maxReadinessWaitNanos()`: how long `readiness` may hold a request back; added to the time an attempt is expected to take | `0` | the scheduled check of C26 | C26, C28 |
| `EndpointsForRange filterReplicas(Keyspace keyspace, ConsistencyLevel consistencyLevel, AbstractBounds<PartitionPosition> range, EndpointsForRange endpoints)` | `endpoints` | `ReplicaPlans.forRangeRead`, after `candidatesForRead` | C31 |
| `boolean allowsDegradedReads()` | `false` | `IndexStatusManager.filterForQuery`, `ReplicaPlans.forRangeRead` | C32 |

`Index.RowSpace`, one object per node, called by many threads. Amounts are in bytes; no method waits or throws for lack
of space (the coordinator repeats its first `reserveUpTo` for up to `maxWaitNanos()`):

| Signature | Contract |
| :--- | :--- |
| `long reserveUpTo(long min, long wanted)` | `0 < min <= wanted`. When at least `min` is free, reserves `wanted`, or all that is free if that is less, and returns the amount reserved, from `min` to `wanted`. Otherwise reserves nothing and returns 0. Test and reservation are one atomic step. The first call of a statement has the floor of [section 10.3](06-READ-PATH.md) as `min` and what it expects to need as `wanted`; a call to grow has the missing amount as both |
| `void reserveAnyway(long bytes)` | reserves `bytes >= 0` whatever is free; the total may then pass `search_space`, and `reserveUpTo` returns 0 until enough is released. Only for what the rules of [section 10.3](06-READ-PATH.md) let a statement hold beyond its reservation: the part of an answer over its byte limit, and a request sent because nothing else may be discarded |
| `void release(long bytes)` | gives back `bytes >= 0`, reserved by either method. A statement never releases more than it reserved |
| `long maxPerStatement()` | `search_merge_space`. The object is per node and does not know the statement: the caller keeps the sum of its own reservations and does not call `reserveUpTo` beyond this value |
| `long maxWaitNanos()` | `search_queue_timeout`: how long the first reservation of a statement may be repeated before it fails with `INDEX_OVERLOADED`. Read at each statement, since the setting can change at runtime |

*Other classes:*

| Owner and signature | Meaning | Called by | Row |
| :--- | :--- | :--- | :--- |
| `SIM`: `void reportIndexBuilding(Index index)`, `void reportIndexBuilt(Index index)`, `void reportIndexFailed(Index index)` | status in gossip, queryable or not, row of the built indexes in the system keyspace; no counter of builds in progress | the index | C4 |
| `SIM`: `boolean requiresCompactionCallbacks()` | true when one group answers true | `CompactionTask` | C15 |
| `SIM`: `@Nullable Index.QueryPlan getBestIndexQueryPlanFor(RowFilter rowFilter, boolean singlePartition)` | the overload that passes the flag to the groups; it calls the old one until C21 is done | `ReadCommand.findIndexQueryPlan`, `SinglePartitionReadCommand.findIndexQueryPlan` | C21 |
| `SIM`: `void flushAllNonCFSBackedIndexesBlocking(Memtable baseCfsMemtable, BooleanSupplier sstablesWritten)` | the overload that passes the supplier to the indexes; it calls the old one until C50 is done | `ColumnFamilyStore.Flush.flushMemtable` | C50 |
| `SIM`: `static Runnable registerShutdownTask(Runnable task)`. Running the result removes the task | tasks run first by `SIM.shutdownAndWait` | the index | C49 |
| `ReadCommand`: `void setIndexReadRequest(IndexReadRequest request)`, `@Nullable IndexReadRequest indexReadRequest()` | not serialized: the value of the parameter of the message | `ReadCommandVerbHandler.doVerb`; `ReadCommand.executeLocally` and the plan | C17 |
| `MemtablePool`: `boolean hasBlockedWrites()` | a thread is waiting for memtable space | the flush task of the index | C50 |
| `IndexReadRequest`, `IndexReadResult` (package `index`): immutable; their serializers come with the `ParamType` entries | the parameters of [section 10.3](06-READ-PATH.md) | `ParamType` | C17 |
| `RangeCommandIterator`: `static boolean isEndpointGroupingEnabled()` | the property is on and there is no DSE compatibility mode | `QueryPlan.validate` of the JSON index | C48 |
| `ReplicaPlans`: `maybeMerge(Keyspace, @Nullable Index.QueryPlan, ConsistencyLevel, ReplicaPlan.ForRangeRead, ReplicaPlan.ForRangeRead)`, an overload beside the method without a plan until C31 is done, which moves the only caller of that one and removes it | the merge rule of C31; as today for a null plan or one without stop positions | `ReplicaPlanMerger`, which gets the plan from `RangeCommands.rangeCommandIterator` | C31 |
| `ReplicaPlan.ForRangeRead`: a constructor with `int readQuorum`, returned by `readQuorum()` and kept by `withContacts` | the effective quorum | `ReplicaPlans.forRangeRead`, `maybeMerge` | C32 |
| `ExpectedReadFailure extends InternalRequestExecutionException` (package `exceptions`), no method of its own: `getReason()` is inherited | the marker of expected failures | `InboundSink.accept`, `StorageProxy.LocalReadRunnable` | C10 |

**Existing hooks used as they are:**

- `Index.register`, called by `CFS`'s constructor through `SIM.createIndex`: synchronous and before commit log
  replay. It opens the journal and the shards and places the placeholders ([section 6.5](04-WRITE-PATH.md)).
- `Index.getMetadataReloadTask(newMetadata)`, called by `SIM.reloadIndex` for an index whose name is known: a node
  that was down or partitioned during a drop and a create of one name sees them as one change of the table. The index
  compares the creation nonce and the fingerprint of the definitions here, as it does when the table is opened and
  when the index is created; on a mismatch it discards its data and builds ([section 9.3](05-BUILDS-LIFECYCLE.md)).
  `SIM.reload` ignores the outcome of the task, so the index handles and reports its own failure.
- `getInitializationTask` (short, see C4); `getInvalidateTask`, on drop; `getUnloadTask`, called through
  `unloadAllIndexes` when `CFS` closes a table without dropping its data: closes everything and deletes nothing.
- `getBlockingFlushTask(Memtable, BooleanSupplier)` (C50), called inside `Flush.flushMemtable`. **It never throws**: an
  exception there aborts the flush of the base table.
- `Index.QueryPlan.searcherFor` and `Index.QueryPlan.validate`, for the rejections that depend on the coordinator.
- `StorageService.addPreShutdownHook` and `addPostShutdownHook`, run by `drain` and by the shutdown of the process.
  Before: parked reads fail, and builds, merges and background tasks stop, while messaging still works and before all
  tables are flushed. After the flush of all tables and the shutdown of the commit log and of the post-flush executor:
  the shards and the journal are closed ([section 12](05-BUILDS-LIFECYCLE.md)).
- `Index.prepareWrite`, which uses the `WriteOptions` only; `Index.validate`.
- `SinglePartitionReadCommand.queryMemtableAndDisk` with a transformation per source, for refresh entries, which must
  know the memtable or sstable a version comes from.
- The notifications of the table's `Tracker`, to which the index subscribes itself. A clean or truncated memtable,
  for which `flushMemtable` returns before any transaction, is learned from `MemtableDiscardedNotification`. The epoch
  of a clean one is then retired; those of a truncate are retired by its own record.
- The truncate task; `getPreJoinTask`, which starts the build of a joining node and waits for it only when
  `bootstrap_index_wait` is set.
- Incremental builds: with `shouldBuildBlocking()` false `SIM` starts none, so its accounting is not involved.
- The free-space accounting of compactions and streams (`ActiveOperations.estimatedRemainingWriteBytes`): it counts
  the index's operations once they report as C13 says. The index checks its own operations with
  `Directories.hasDiskSpaceForCompactionsAndStreams`.
- Sstable listing (`LogAwareFileLister`), which skips directories: a regression test only.

**Dependencies:** none is new. The index uses the Lucene 9.8 jars of this fork (`core`, `analysis-common`,
`backward-codecs`), the ones SAI uses ([section 19](09-OPERATIONS.md)), jvector, and stream-lib for HyperLogLog.
The bloom filter on `_pk` is the index's own postings format, not `lucene-codecs`.

## 16. Phases

Phases 1 and 2 together are the **first release**. Phase 1 alone is an internal milestone behind
`json_index.allow_create`, with no format promise: it cannot build a table that already has data or receive a stream.
On a replica that already holds data for the table the index reports `BUILD_FAILED` with that reason; so does an index
that was dropped and created again under the same name. **Format 1.0 is
frozen at the first release** and already contains the document fields of the later phases
([section 4.6](02-DOCUMENT-MODEL.md)), so adding those features later changes no schema. The vector stores have a format
of their own, frozen with phase 6 ([section 19.2](09-OPERATIONS.md)). The first release rejects the options of `CREATE
INDEX` that belong to later phases ([section 5.1](03-CQL.md)).

**Repair in phase 1.** A corrupt shard, a lost journal, and an `enable` that would rebuild the shards
([section 8.2](04-WRITE-PATH.md)) are repaired in phase 1. The ranges are reported *not indexed* and a **range build**
([section 9.1](05-BUILDS-LIFECYCLE.md)) indexes them: a plain one for a shard that was replaced by an empty one, a
checked one otherwise. The rebuild of a shard beside the one that serves, with resume and a guaranteed share, arrives
in phase 2.

1. Skeleton, on empty tables: validation and limits, document model, shards, the engine interface, indexer queues,
   admission on the coordinator, refresh entries, completion, versions, tombstone documents, epochs and placeholders,
   flush and commit, the journal, **the commit hook, pending and covered sstables, gaps, and a minimal scan of pending
   sstables** (by token window, without resume or a guaranteed share), **the plain and the checked range build**, with
   the repair above, restart, also after a compaction, clean shutdown, the `_pk` bloom filter, filter queries with
   `expr` at any consistency level, point reads and `_id` equality, `"refresh": "wait_for"`, token paging, status with
   per-range reporting, the build status owned by the index, the inert instance outside daemon mode, a minimal
   truncate, the kill switch with its `nodetool` commands, the switch of write validation, drop, the version header and
   the unreadable-format check, and the phase 1 changes of section 13.
2. Builds with resume and their share, `CREATE INDEX` on existing data, shard rebuild, split, merge and relocation,
   the builds of streams, repair and import with resume, their share and reports by source, the full truncate protocol,
   cleanup, expiration and purge of TTLs and tombstones, `_late`, index compaction, resource accounting, snapshots on
   request, the rest of `nodetool json_index` except `builds`, virtual tables, metrics and alerts,
   `degraded_index_reads`, `rebuild_marks_index_building`.
3. Path indexes: analyzers, sortable paths, generations, the build record and the `builds` commands.
4. The search verb: sorted queries with search-then-fetch and the cursor, `json_index_count`.
5. Aggregations.
6. Vector search with jvector ([section 14.2](07-SEARCH.md)), BM25, similarity and score functions.
7. Native CQL syntax.

A second on-disk format brings the cluster-wide format command with it, in the release that introduces that format
([section 19](09-OPERATIONS.md)); it belongs to no phase above.

Each phase ships unit tests and in-JVM distributed tests (several nodes, several datacenters, racks equal to and
different from RF, consistency levels, LWT, streaming, restart, crash at each step of flush, truncate, split,
freeze and graph compaction, a failed memtable write, a full queue for each kind of write, both memtable types,
projections that omit the JSON column, skewed ranges for grouped reads, mixed versions) and, from phase 1, the
measurements of [section 6.7](04-WRITE-PATH.md) and the matcher-versus-Lucene property test. The write cost is
measured when the write path of phase 1 is complete, before the rest is built on it; its goal
([section 6.7](04-WRITE-PATH.md)) is the gate of phase 1.

**Other workloads.** Tables without a JSON index (SAI and plain range queries, writes, compaction) lose at most **3%**
on the agreed benchmarks, the workloads of the first milestone of the implementation plan. It is checked by comparing
two builds, before and after a change, run alternately on an idle machine: the change passes when the lower 95% bound of
the ratio new/old is above 0.97. Nothing is measured in advance: the
instrument is checked once, a build against itself must pass and against a copy slowed by about 5% must fail.

## 17. Decisions

A row marked "replaced" is kept for history only. "Refined by" means that the row holds with the change of the row it
names. Rows H are owner decisions; rows K record the choices that complete them.

| Id | Decision |
| :--- | :--- |
| Q1 | One index per table, shared by all its JSON indexes. Two created at once: K15. |
| Q2 | Near-real-time visibility with a refresh interval, as in OpenSearch. No refresh on search. |
| Q3 | First version queries through `expr(idx, '<JSON>')`. |
| Q4 | Numbers are `long` or `double`, in the index and in the matcher. Refined by D15. |
| Q5 | The number of dedicated paths is capped; beyond the cap values go to the catch-all fields. Revised by P3, P10. |
| Q6 | Replaced by P7: shards are placed on every data directory. |
| Q7 | Replaced by P11, then E10. |
| Q8 | Replaced by P1. |
| Q9 | Aggregations read one replica per range. Which replica supplies the rows at `ONE`: E14. Large tables: E15. Limits on a coordinator: K6. |
| Q10 | A document index must exist before any path index, and is dropped last. |
| Q11 | Alias `JsonIndex`, package `org.apache.cassandra.index.json`. |
| Q12 | `refresh_interval_ms` defaults to 1000. |
| Q13 | Deep paging of sorted queries uses the explicit `"after"` cursor in the expression. |
| Q14 | Filter queries without sort keep the requested consistency level, with replica filtering protection. Restricted by E18. |
| O1 | Arrays and paths follow the Data API model: positional paths, no implicit traversal. |
| O2 | An index ahead of the base table after a crash is repaired at startup. |
| O3 | Cursor compaction is kept for tables whose indexes ignore compaction. |
| O4 | Superseded by P1. |
| O5 | Queries restricted to a partition key bypass Lucene. `"refresh": "wait_for"` is in phase 1. |
| O6 | `_id` is the partition key only. The partition key may have any supported type. |
| O7 | Aggregations are approximate by default, with an option to verify against the base table. |
| O8 | Replaced by P9. |
| O9 | Filter queries do no read repair; documented. |
| O10 | Indexing is asynchronous: bounded queues ordered per key, indexer threads, flush waits for the queue, within a bound. What does not fit in the queue: E7, H1. |
| O11 | The table's index is split into Lucene indexes by token range. |
| O12 | Sort only on paths declared in the index options. |
| O13 | Aggregations flatten arrays, as OpenSearch; filters and sort do not. |
| O14 | Fork changes are made as needed (section 13). |
| O15 | No limit on the vector dimension in the design; a configurable guardrail states the practical ceiling. |
| O16 | A vector index is created and dropped by a scan, without rebuilding the Lucene index. Mechanism: P4, D14. |
| O17 | Several vector indexes per table, each on its own path. At most `vector_max_indexes_per_table`. |
| O18 | Heap is bounded by settings, with the stated exceptions of [section 6.7](04-WRITE-PATH.md). The rest, on FusedPQ, is replaced by E2. |
| O19 | Vector segments store NVQ vectors inline for re-scoring and keep the full vectors. |
| O20 | A full indexing queue fails client writes. Refined by D3, E6 and H1: only on the coordinator, before anything is sent. |
| O21 | `$match` on an array treats the tokens of all elements as one bag, as OpenSearch. |
| O22 | Every limit and budget is configurable, with the defaults of [section 20](09-OPERATIONS.md), which also lists the constants that are not settings. Per-table overrides: E32. |
| O23 | The on-disk format has a `major.minor` version; a minor change never requires a rebuild. |
| O24 | CNDB is not supported. |
| O25 | A release reads and writes the format of the release it upgrades from. The new format is written only after the upgrade is confirmed. Mechanism: D8, E5, E26. |
| P1 | Sorted queries, BM25 and vector search are search-then-fetch: replicas return keys and sort values, the coordinator fetches rows by key at the requested consistency level. Contract: D1. Completed by E13, E14, E16. |
| P2 | Replaced by D9. |
| P3 | Documents over a limit are rejected at validation. What bypasses validation is marked per path. `max_analyzed_tokens` is no longer a validation limit: E19. |
| P4 | Creating a vector index writes a backfill file in the vector store; no in-place update of Lucene documents. |
| P5 | Vector graph segments of 2 million vectors with the defaults; tens of millions need a compaction that does not hold the graph on heap. The heap rule is a formula with stated exceptions. |
| P6 | Graph compaction by rebuild first; jvector's compactor once measured. First version: E22. |
| P7 | Shards have a target size, are created and split in place, and are placed on every data directory. Size: D6. Vector stores are not split: E23. |
| P8 | The shard is the unit of failure and rebuild. Availability: D5. |
| P9 | A top-level `_id` equality inside `expr` is a point read. |
| P10 | `dedicated_paths` option; the dedicated paths are recorded per shard, in its Lucene commits (N20), and `max_paths` counts the undeclared ones. Undeclared paths become dedicated in order of arrival: a deterministic choice across replicas was not adopted, because replicas do not see the same data in the same order; only cost differs. |
| P11 | The index can be part of snapshots (phase 2). Refined by E10: only on request. |
| P12 | The index has its own retention for tombstones and expired documents, `index_gc_grace`. Mechanism: D16. Tables with a short `gc_grace_seconds`: E8. |
| P13 | Replaced by D3. |
| P14 | `CREATE INDEX` is rejected on tables with encryption at rest. |
| P15 | Several vectors per document in one vector index: later phase. Its fields: K9. |
| P16 | `count(*)` is checked against the base rows and bounded; `json_index_count` is index-only and approximate. Whole tables: E15. |
| P17 | Search-verb queries are routed to one copy of the data on whole nodes. Requirement: D2. |
| D1 | Search-verb queries find rows through one replica per range at every consistency level; this is the stated contract. Replicas report ranges that are not completely indexed and the coordinator searches them elsewhere. Searching as many replicas as the level asks is a later opt-in. |
| D2 | Racks equal to the replication factor is the recommended deployment for search-heavy tables: one rack is then one copy. Otherwise a greedy cover of more than half the nodes. For vector indexes: E24. |
| D3 | Commit log replay waits for a full index queue; no other write waits for it. Its second half, a refusal of client writes received from another coordinator, is replaced by H1: a replica never refuses. A write that does not fit records a gap (E7), not a refresh entry. Refresh entries remain for placeholders, late documents, stale keys and reconcile. Refined by E6, K89. |
| D4 | A slow flush never fails a shard: its sstable is pending for the shards behind. Shards fail on corruption, a tragic event or a thread without progress. |
| D5 | A node keeps serving its healthy shards: an unindexed range is reported per range and served by another replica. What makes a whole node not queryable: H4. |
| D6 | Shard target 64 GiB, segments of at most 5 GiB; on heaps below 8 GB, 1 GiB: K30. |
| D7 | Merged shards with different dedicated paths keep a "both" state per path. |
| D8 | The format written changes only by an operator command, gated by the cluster's minimum version. The command arrives with the second format: E26. |
| D9 | Replaced by E5. What stays: the index reaches Lucene only through an engine interface, and a codec change migrates through merges, without a rebuild. |
| D10 | Generation builds run one group of nodes at a time (a rack when racks equal RF, [section 9.4](05-BUILDS-LIFECYCLE.md)), coordinated by a build record in a distributed system table. |
| D11 | Only options that shape documents or validation are frozen in the schema; the rest is node-wide. Which settings can be set per table: E32. No `ALTER INDEX`. |
| D12 | A kill switch per node (`nodetool json_index disable`) and a reads-only switch. Phase 1: E29. Write validation is a switch of its own: H2. |
| D13 | The first release is phases 1 and 2. The first `CREATE INDEX` of this type is a point of no return for the release that introduces it. Content of phase 1: E29. Repair in phase 1: H6. |
| D14 | Vector stores are independent of Lucene shards, with logical ids, a manifest, codes by ordinal, and an exact rerank on the replica. Refined by E2 (codes in memory or fused on disk, not both), E23 (no split by vector count), N59 (what is live is derived from the documents, not stored) and K26 (kept by ordinal). |
| D15 | Numbers have a canonical form with exact, transitive equality and order. |
| D16 | The short index retention is kept, with the `_late` mark and a refresh when a write loses to a late document. |
| D17 | Limits follow the Data API's definitions and defaults; duplicate member names are rejected. |
| E1 | Bootstrap and replace do not wait for the index: the node joins when streaming ends and the received ranges are reported "not indexed" until built. An opt-in bounded wait (`bootstrap_index_wait`, default 0 = no wait) applies to a first bootstrap only: never after a restart, never for a same-address replace. Replaces the earlier rule that a node joins only with a complete index. |
| E2 | Vector traversal data: PQ codes resident in memory and no FusedPQ by default; FusedPQ on disk is an index option for cold or low-rate data. Heap stays flat in both; the difference is page cache. Not both at once. Replaces the part of O18 on FusedPQ, refines D14. |
| E3 | Vector target of the first version: about 1 billion vectors on tens of nodes; 5 billion depends on larger graph segments. |
| E4 | Recommended density: up to 1 billion documents per node with every query shape; more is allowed, for point-like filters only ([section 18.1](08-SCALABILITY.md)). The exception: N41. |
| E5 | The first release uses the fork's Lucene 9.8, shared with SAI; a relocated previous Lucene is produced only when Lucene is upgraded, for the rollback window ([section 19](09-OPERATIONS.md)). Replaces D9. |
| E6 | Overload is refused on the coordinator before anything is sent, in `Index.validate`; replicas report queue pressure so that every coordinator can do it. Its second line, a refusal on the replica, is replaced by H1; the rule for a coordinator that is a replica, by H1 and K2. Refines O20, D3. |
| E7 | A shard that cannot keep up, was reopened or was disabled records missing epochs (a gap); the sstables of those epochs are pending for it and are indexed by the incremental build. Replaces the dirty ranges and their limit `max_dirty_keys`; refines O10, D3. |
| E8 | Tables with `gc_grace_seconds` below the hint window are supported, with a client warning at `CREATE INDEX`. |
| E9 | The write cost goal is stated for a reference document; the ratio is published for wide documents. |
| E10 | Index files are in a snapshot only on request; never in automatic snapshots (truncate, drop). Refines P11. |
| E11 | `nodetool import` and `refresh`: ranges not indexed when the import is large, a warning when small. The same rule for repair: H5. |
| E12 | Dropping an analyzer or a sort path needs no rebuild; field naming allows it in format 1.0. |
| E13 | A sorted query when every replica of a range is incomplete answers with a client warning by default; `"strict": true` in the expression makes it fail. |
| E14 | Sorted queries at `ONE` / `LOCAL_ONE` fetch the row from the replica that supplied the entry. |
| E15 | Whole-table counts and aggregations are supported: their own `aggregation_timeout`, no fixed document limit, node concurrency 1 or 2. |
| E16 | The largest `LIMIT + skip` of a sort stays 10,000, with a share-then-continue protocol between coordinator and replicas. |
| E17 | An unsorted filter that reaches a guardrail continues until the deadline instead of failing (short pages to the client: later). How it continues: K25. |
| E18 | `expr` combined with restrictions on other columns above `ONE`: rejected in the first release. Restricts Q14. |
| E19 | A text over `max_analyzed_tokens` is accepted: the first tokens are indexed and the document is a `$match` candidate. Refines P3. |
| E20 | `$not` at the logical level only. |
| E21 | Positions are kept in analyzed fields, for a later phrase operator: adding them later would be a schema major. |
| E22 | Vector graph hierarchy off, with rebuild compaction, in the first version. Refines P6. |
| E23 | No vector store split: one store per vector index and data directory. Refines D14, P7. |
| E24 | Racks equal to RF for tables with a vector index: a warning at `CREATE INDEX`; capacity figures are published for that topology only. Refines D2. |
| E25 | Heap defaults with a vector index: the vector fractions are halved (smaller graph segments accepted). |
| E26 | First release: version header, the unreadable-format check and the per-node format written only. The cluster-wide `upgrade_format` command and the cluster-agreed format arrive with the first release that has a second format. Refines D8. |
| E27 | Replaced by H2. What stays: the kill switch leaves write validation on. |
| E28 | The double count of returned rows in range reads is fixed only for plans that opt in. |
| E29 | Phase 1 also contains the transaction commit hook, pending and covered sstables and a minimal scan, so that restart after a compaction works. The kill switch with its `nodetool` command is phase 1; `degraded_index_reads` is phase 2. Refines D13. Refined by N80, H6. |
| E30 | The remote row estimate is dropped; one round is used. |
| E31 | The `IndexStatusManager` changes apply only to index classes that ask for them. |
| E32 | Per-table runtime overrides exist only for the settings marked "override" in [section 20](09-OPERATIONS.md). Refines D11, O22. |
| E33 | `CREATE INDEX` is rejected on tables with materialized views or with a masked JSON column (and the reverse). |
| E34 | The implementation plan in the repository holds milestones, tasks and gates only. Confirmed by K17. |
| N1 | A gap has no journal record of its own: it is in memory, then in the `flush` record of each of its epochs; the commit log covers it before that. Sections [6.5](04-WRITE-PATH.md), [9.3](05-BUILDS-LIFECYCLE.md). The exception, a gap marked after that record: K60. |
| N2 | While a shard has a gap for an epoch, all its entries of that epoch are dropped and the index asks for a flush when the pressure falls: overload costs one sstable scan instead of one base read per write. Section [6.5](04-WRITE-PATH.md). A replica never refuses (H1), so this is what happens to every write beyond the admission of the coordinators. |
| N3 | A version tie becomes a placeholder without a version plus a refresh entry, so that a tie survives a crash or a gap and the winner is the base table's. Section [6.2](04-WRITE-PATH.md). |
| N4 | An entry with the version already stored rewrites the document when the stored epoch is open and older, and always in a range that waits for a checked build. Section [6.2](04-WRITE-PATH.md). |
| N5 | The memtable's callbacks are not used and nothing is enqueued before the memtable update completed: one entry per write, no hidden entries. Section [6.3](04-WRITE-PATH.md). |
| N6 | Replaced by H1: a replica refuses no write. |
| N7 | A coordinator refuses a write when more than half of the key's replicas in its datacenter are under pressure: one slow replica falls behind alone. Refined by K2: the coordinator's own shard counts as one of them; and by K40. Section [6.3](04-WRITE-PATH.md). |
| N8 | `flush_wait_timeout` stays 30 seconds, 5 of them for the journal record; a shard that expired, or on a stalled directory, is not waited for; at most `memtable_flush_writers − 1` flush threads (at least one) wait the whole time. The others: K1. Section [6.5](04-WRITE-PATH.md). Refined by K88. |
| N9 | **Proposed, to be confirmed by measurements:** an indexed table sustains at least one fifth of the write throughput of the same table without the index, for the 1 KB, 20-path document; gate of phase 1. The baseline is a rate held for an hour with compaction keeping up; the default of `indexer_threads` is that of H3. Section [6.7](04-WRITE-PATH.md). |
| N10 | Low disk space never refuses writes: the shards of the directory are paused with a gap. Section [6.6](04-WRITE-PATH.md). |
| N11 | A clock jump above `purge_max_clock_jump` suspends the purge; at startup only a clock behind the newest journal time does, since a clock ahead cannot be told from a long stop. Section [7](04-WRITE-PATH.md). |
| N12 | An entry that loses to a deletion past `gc_grace_seconds`, or a scanned deletion of that kind that would replace a live document, is decided by the base row. Section [6.2](04-WRITE-PATH.md). |
| N13 | A shard being built takes as many indexer threads as are idle; a serving shard one or two. Section [6.3](04-WRITE-PATH.md). |
| N14 | `nodetool rebuild_index` does the same as `nodetool json_index rebuild` of the whole table. Section [8.2](04-WRITE-PATH.md). |
| N15 | `builds cancel` stops a generation build and deletes the unfinished generation on every node, beside dropping the path index. Sections [8.2](04-WRITE-PATH.md), [9.4](05-BUILDS-LIFECYCLE.md). `builds resume` after it: K39. |
| N16 | No Lucene compound files: they would put the per-field files that must stay in memory together with the rest. Section [4.6](02-DOCUMENT-MODEL.md). |
| N17 | Two path indexes that conflict because they were created concurrently: every node ignores the same one, which is reported and not repaired; the operator drops it. Section [5.1](03-CQL.md). Extended to two document indexes: K15, K98. |
| N18 | What is not indexed is one pending set by token range and generation, not by shard. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| N19 | Reconcile is a checked range build: one merged scan of the base beside the documents of the shard, with refresh entries only for documents that differ. Section [9.1](05-BUILDS-LIFECYCLE.md). |
| N20 | The dedicated paths of a shard are recorded only in the user data of its Lucene commits. Sections [4.5](02-DOCUMENT-MODEL.md), [9.3](05-BUILDS-LIFECYCLE.md). |
| N21 | Index files are in a snapshot only through an option of the command; there is no setting. Section [12](05-BUILDS-LIFECYCLE.md). |
| N22 | The build of a new node starts when its streaming has ended, not session by session: the shards are cut once and each token is scanned once. Section [9.2](05-BUILDS-LIFECYCLE.md). |
| N23 | Every ownership change, `nodetool rebuild` included, leaves ranges "not indexed"; small imports and small repairs leave them "incomplete". Repair was always "incomplete"; H5 classes it by size. What counts toward `max_unindexed_percent`: H4. Sections [9.2](05-BUILDS-LIFECYCLE.md), [10.6](06-READ-PATH.md). |
| N24 | When racks differ from RF, generations are built by max(RF, 3) groups of nodes chosen to share few ranges. Section [9.4](05-BUILDS-LIFECYCLE.md). |
| N25 | A node with too little disk for a generation counts as failed; more than 10% of failures in a group pause the build. Section [9.4](05-BUILDS-LIFECYCLE.md). |
| N26 | Shards merge below half of the target and never below the initial number of shards. Section [3.1](01-ARCHITECTURE.md). The initial number is at most 8: K29. |
| N27 | A replace with a new address counts as a first bootstrap for `bootstrap_index_wait`. Section [9.2](05-BUILDS-LIFECYCLE.md). |
| N28 | A `CREATE INDEX` that repeats the output of `DESCRIBE` gets a new nonce: restoring index files into an index dropped and created again is a build. Sections [9.3](05-BUILDS-LIFECYCLE.md), [12](05-BUILDS-LIFECYCLE.md). |
| N29 | A slow attempt is moved to another replica when at most `search_max_moved` are unanswered and it takes more than 3 times the time expected from the answers so far, once per range, instead of after a fixed time. Section [10.3](06-READ-PATH.md). |
| N30 | In a sorted query a replica reads again, and does not drop, an entry whose key has a newer write. Section [10.4](06-READ-PATH.md). |
| N31 | A sorted query has no limit of rounds: it ends when its rows are proven or at the deadline. Section [10.4](06-READ-PATH.md). A replica that is replaced: K4. |
| N32 | Rows are accepted at the sort key of the fetched row, and the query stops when nothing unseen can precede the last row. Section [10.4](06-READ-PATH.md). |
| N33 | JSON range queries need grouped range reads: with grouping off or in DSE compatibility mode they are rejected, while point reads work. Section [10.1](06-READ-PATH.md). |
| N34 | The sort key of a number is the `double` rounded down, followed by the `long` for magnitudes of 2^53 or more. Section [4.7](02-DOCUMENT-MODEL.md). |
| N35 | The cursor carries no token, which is computed from the key, except in the hash form for keys over 1,024 bytes. Section [10.4](06-READ-PATH.md). |
| N36 | The first gossip state carries the index statuses, so an unknown status keeps its meaning: no reset and no waiting for peers. Section [10.6](06-READ-PATH.md). |
| N37 | One setting, `max_recheck_rows` (1,000 per request), bounds the rows read again from the base table by filters and sorts. Refined by K27: superseded entries have a budget of their own, and `max_recheck_bytes` bounds the size. Sections [10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md), [10.6](06-READ-PATH.md). |
| N38 | `"strict": true` applies to every index query, not only to sorts. Section [10.6](06-READ-PATH.md). |
| N39 | `INDEX_OVERLOADED` is a read failure reason, of searches and parked reads; an overloaded search is a read failure, not the protocol's overloaded error, which drivers retry on the next coordinator. Its use for refused writes ended with H1. Sections [6.4](04-WRITE-PATH.md), [10.4](06-READ-PATH.md). |
| N40 | `LIMIT + skip` is at most `search_max_limit`, one rule for all sorted queries. Section [10.4](06-READ-PATH.md). |
| N41 | Filters made only of negations take a full pass of the node: about 14 seconds of one thread per pass at 1 billion documents (10 at `ONE`, 17 at `QUORUM` with 16 tokens), a stated exception to E4. Section [10.7](06-READ-PATH.md). |
| N42 | `degraded_index_reads` applies to unsorted filters only. Section [10.5](06-READ-PATH.md). |
| N43 | The fields `_big` and `_lossy` are removed: equality on a large integer uses its `long` term, and the length of a string says whether its term is exact. Sections [4.3](02-DOCUMENT-MODEL.md), [4.4](02-DOCUMENT-MODEL.md). |
| N44 | Negations never look at `_trunc`, and `_recheck` is added once at the root of the query: a term that is present is true evidence. Section [5.3](03-CQL.md). |
| N45 | Two kinds of cut are recorded for a path, "cut at" and "cut below"; more than 100 terms collapse into "cut at the root". Section [4.5](02-DOCUMENT-MODEL.md). Revised by K139. |
| N46 | A number that is too long or beyond `double` exists, equals nothing, is outside every range, satisfies negations and sorts last. Section [4.4](02-DOCUMENT-MODEL.md). |
| N47 | `$all: []` is an error, as in the Data API. Section [5.2](03-CQL.md). |
| N48 | The value hash in `_ver` has 128 bits, since a crafted collision would make the index skip a write. Section [4.7](02-DOCUMENT-MODEL.md). |
| N49 | Fields owned by a path index are named by its full nonce. Section [4.1](02-DOCUMENT-MODEL.md). |
| N50 | `as:p` holds every scalar but null with its type; the numeric fields stay for the numeric aggregations. Sections [4.7](02-DOCUMENT-MODEL.md), [11](06-READ-PATH.md). |
| N51 | `xp` terms carry a 2-byte position of the entry, from 0, instead of the path. Section [4.7](02-DOCUMENT-MODEL.md). |
| N52 | The index's searcher skips Lucene's count of clauses; the limits of the parser bound a query, and the process-wide limit shared with SAI is not changed. Section [5.3](03-CQL.md). |
| N53 | E18 applies to point reads too. Section [5.2](03-CQL.md). |
| N54 | `{"a": [1, 2]}` is accepted as implicit equality; an empty `sort` means no sort, and `sort` may be an array. Section [5.2](03-CQL.md). |
| N55 | A `$binary` value has only `_exists` at every path. Section [4.3](02-DOCUMENT-MODEL.md). |
| N56 | `_id` literals are converted from their text, so that a `decimal` keeps its scale. Section [5.4](03-CQL.md). |
| N57 | JSON nested more than 1,000 levels is "not valid" for the index. Section [4.3](02-DOCUMENT-MODEL.md). |
| N58 | The option of E2 is `traversal_codes`, `memory` or `disk`; codes in memory are read from a mapped and locked file by the index's own score function. Section [14.2](07-SEARCH.md). |
| N59 | Which vectors are live is derived from the Lucene documents at every start; no dead marks are stored, and neither the journal nor a Lucene commit names a store. In memory the set is kept by ordinal: K26. Section [14.2](07-SEARCH.md). |
| N60 | Vector ids are the boot counter of the table (24 bits) and a sequence (40 bits). Section [14.2](07-SEARCH.md). |
| N61 | Builds write bulk logs that become full-size segments directly, without the insert queue; until they are converted a range keeps, for that vector index only, the report of its build (not indexed or incomplete). Section [14.2](07-SEARCH.md). |
| N62 | `dot_product` with vectors that are not unit length is accepted with a warning at `CREATE INDEX`. Section [14.2](07-SEARCH.md). |
| N63 | Filter results are not cached between queries in the first version. Section [14.2](07-SEARCH.md). |
| N64 | Graph compaction and bulk segments count in `merge_throughput`, with no limiter of their own. Section [14.2](07-SEARCH.md). |
| N65 | **Proposed, to be confirmed by measurements:** recall of 0.95 without a filter, 0.90 with one and with 1% of identical vectors; 99th percentile of 100 ms at `LIMIT 10` on 125 million vectors on data 10 times larger than memory. Section [14.2](07-SEARCH.md). The rate at which the latency holds: K10. |
| N66 | One (striped) data directory is recommended for tables where vectors dominate. Section [18.1](08-SCALABILITY.md). |
| N67 | A cut text is ranked by BM25 on its indexed tokens, with a warning. Section [14.1](07-SEARCH.md). |
| N68 | Heap budgets are the same fractions on every heap. Section [20](09-OPERATIONS.md). |
| N69 | `queue_space` is 1/32 of the heap instead of 1/16. Section [20](09-OPERATIONS.md). |
| N70 | `max_shards_per_node` counts only shards above an eighth of the target size, and never prevents the initial shards or the opening of a shard. Section [20](09-OPERATIONS.md). |
| N71 | The reference deployments hold 250 million, 625 million and 1 billion documents per node, with 5,000, 10,000 and 20,000 documents per second. Section [18.1](08-SCALABILITY.md). Machines: K12, K28. |
| N72 | The default of `merge_throughput` comes from `disk_optimization_strategy`. Section [20](09-OPERATIONS.md). |
| N73 | Running index queries are listed and not cancelled one by one; `disable_reads [<table>]` ends those of a table. Section [21.2](09-OPERATIONS.md). |
| N74 | The `dtest-jar` concatenates service files and is multi-release, although Lucene is not relocated. Section 13. |
| N75 | The search verbs are constants of `Verb` with fixed ids. Section 13. |
| N76 | The agreed format of a later release has a table of its own, since it belongs to the cluster and not to a table. Section [19.4](09-OPERATIONS.md). |
| N77 | Replaced by H2: skipping validation is a runtime setting, not an option of `disable`. |
| N78 | Long expressions are cut in the audit log. The part on the slow query log is replaced by K13. Sections [20](09-OPERATIONS.md), [21](09-OPERATIONS.md). |
| N79 | The alert thresholds are starting points. Section [21.1](09-OPERATIONS.md). |
| N80 | The checked range build is in phase 1, since a pending sstable that was compacted away needs it; phase 2 has the builds of streams, repair and import, with resume, share and reports by source. Refines E29. Section 16. |
| N81 | In phase 1 a corrupt shard, a lost journal and an `enable` that needs a rebuild leave ranges "not indexed" until a range build ends: plain for a shard replaced by an empty one, checked otherwise. The shard rebuild beside the serving one is phase 2. Confirmed by H6. Section 16. |
| N82 | The first release rejects `path` and `sort_paths` at `CREATE INDEX`, naming the feature; each feature is enabled by the cluster's minimum version. Section [5.1](03-CQL.md). |
| N83 | Vector stores have their own format version, frozen at the release that ships vector search; format 1.0 only reserves the document fields for vectors. Sections [14.2](07-SEARCH.md), [19.2](09-OPERATIONS.md). |
| N84 | A `"refresh": "wait_for"` read over its limits fails with `INDEX_OVERLOADED`, which is retriable on another replica. Section [6.4](04-WRITE-PATH.md). |
| N85 | Replicas report queue pressure in the custom parameters of the write response, not in gossip; the coordinator keeps the last value for a short time. Section [6.3](04-WRITE-PATH.md), row C9. Only the replicas of the coordinator's datacenter count (H1). Refined by K86. |
| N86 | `build_threads` is one pool for the node, and several of its threads can scan sub-ranges of one shard. Sections [9.1](05-BUILDS-LIFECYCLE.md), [20](09-OPERATIONS.md). |
| N87 | Creating an index of another class when the gossiped status is too long logs a warning and is not refused. Section [10.6](06-READ-PATH.md), row C30. |
| N88 | The request of `aggs` and its result follow OpenSearch for a fixed list of kinds, with fixed date intervals only and no sub-aggregations. Section [11](06-READ-PATH.md). |
| N89 | `json_index_similarity(doc)` and `json_index_score(doc)` return a `float` and can be selected only with a vector sort and a BM25 sort. Sections [5.2](03-CQL.md), [14](07-SEARCH.md). |
| N90 | Other workloads lose at most 3%, checked by comparing the builds before and after a change, run alternately: the lower 95% bound of new/old is above 0.97. No stored baselines. Section 16. |
| H1 | A replica never refuses a write for the index. Overload is refused only on the coordinator, before anything is sent; beyond that the shard records a gap and catches up from the sstables. The base table is never affected by index overload, and no hint is created because of the index. Revises E6, D3, O20; replaces N6. Section [6.3](04-WRITE-PATH.md). Refined by K76. |
| H2 | Skipping write validation is a separate runtime switch per node, `skip_validation`, not tied to `disable`, with the consequences of [section 4.5](02-DOCUMENT-MODEL.md) stated. Revises E27, N77. Sections [8.2](04-WRITE-PATH.md), [20](09-OPERATIONS.md). Refined by K32. |
| H3 | `indexer_threads` defaults to half of the cores, at least 2 and at most 32, **to be confirmed by the measurement of the write cost**. Revises N9. Section [20](09-OPERATIONS.md). |
| H4 | `max_unindexed_percent` stays 25 and counts only bootstrap and first builds; failed shards and gaps are not counted. Refines D5, N23. Section [10.6](06-READ-PATH.md). |
| H5 | Repair streams are classed by size as imports are, with a higher limit, `large_repair_percent` (10%): "incomplete" when small, "not indexed" when large. Refines N23. Section [9.2](05-BUILDS-LIFECYCLE.md). Refined by K44, K58. |
| H6 | Phase 1 repairs a corrupt shard and a lost journal with a range build, as N80 and N81 say. Section 16. |
| H7 | The remaining open choices are decided as K1 to K24 say. The rows after K24 complete the design under the decisions above. |
| K1 | A flush beyond the ones that may wait does not give up at once: it always waits a fixed time, enough for healthy shards to commit, also when another flush has waited longer. Refines N8. The time, 10 seconds here, is revised by K81. Section [6.5](04-WRITE-PATH.md). |
| K2 | A coordinator that is itself a replica follows the majority rule: the pressure of its own shard counts as one report. Refines E6, N7. Section [6.3](04-WRITE-PATH.md). |
| K3 | A rebuilt shard or a new generation is switched in when nothing is pending for it, or after three passes, with what is left reported by its cause. Section [9.1](05-BUILDS-LIFECYCLE.md). Refined by K128. |
| K4 | When a replica is replaced during a sorted query its ranges are read again from the start of the page: bounds of two replicas are not over the same order. Refines N31. Section [10.4](06-READ-PATH.md). |
| K5 | A row that an update moves past the page being built can be missed until the index of its replica is refreshed. It is documented, not avoided, in the first release of the search verb. Section [3.2](01-ARCHITECTURE.md). |
| K6 | A coordinator runs at most a quarter of `native_transport_max_threads` search-verb statements at once, and 8 counts or aggregations; beyond, they are refused at once. Asynchronous execution only if that proves too low. Section [10.4](06-READ-PATH.md). Refined by K61. |
| K7 | The terms of `_exists`, `_null` and `_trunc` hold the path up to 64 bytes and its hash beyond. It is part of format 1.0. Section [4.7](02-DOCUMENT-MODEL.md). |
| K8 | Empty filters (`{}`, `$and: []`, `$or: []`) are simplified away by the parser, and the filter objects of one expression are limited by a setting of their own, `max_filter_objects`. Section [5.2](03-CQL.md). |
| K9 | Several vectors per document (P15) will use new field names, a minor change of the format: nothing is reserved for them now. Section [4.6](02-DOCUMENT-MODEL.md). |
| K10 | The latency target of vector search holds at half of the maximum query rate and without a filter; the maximum rate is published separately. Refines N65. Section [14.2](07-SEARCH.md). |
| K11 | `vector_compaction_dead_percent` stays 20, with the rate it allows: about 500 to 1,000 changed vectors per second. Section [14.2](07-SEARCH.md). |
| K12 | Reference deployment B runs 16 indexer threads on 32 cores: a tuning rule for wide documents that holds whatever the default of H3 becomes. Refines N71. Section [18.1](08-SCALABILITY.md). |
| K13 | The slow query log stays as it is: it prints the name of the index and never the expression. Replaces a part of N78. Section [21](09-OPERATIONS.md). |
| K14 | The audit log records a statement that does not parse in full, as today: cutting it would change the audit of other workloads. Section [21](09-OPERATIONS.md). |
| K15 | Two document indexes created at once: the lowest id wins on every node, as N17 says for path indexes; the other is reported and not dropped automatically. Section [5.1](03-CQL.md). Revised by K98. Refined by K130. |
| K16 | Of the shared changes that come first, the commit hook leads, then what the index code waits for, then the grouped range reads. Implementation plan. |
| K17 | The plan in the repository holds no roles, models or work organization: E34 as written. |
| K18 | Only tables with `Murmur3Partitioner` can be indexed. Section [2](01-ARCHITECTURE.md). |
| K19 | `json_index.allow_create`, false by default, is the operator's consent to the first index. Section [2](01-ARCHITECTURE.md). |
| K20 | On a node with more than `max_unindexed_percent` of its span not built yet, the JSON indexes of the table are not queryable. What counts: H4. Section [10.6](06-READ-PATH.md). |
| K21 | The journal is kept in two copies; when none can be written, the table's JSON indexes are not queryable and the base table is not affected. Section [9.3](05-BUILDS-LIFECYCLE.md). Refined by K45. Refined by K95. |
| K22 | When the boot counter cannot be written, the index stays disabled until the next start. Section [6.5](04-WRITE-PATH.md). |
| K23 | At most half of the read threads run JSON filters. Section [10.3](06-READ-PATH.md). |
| K24 | With several datacenters `system_distributed` must use `NetworkTopologyStrategy` in each of them: a warning at `CREATE INDEX` and an operator rule, not a keyspace of its own. Phase 3. Sections [9.4](05-BUILDS-LIFECYCLE.md), [21](09-OPERATIONS.md). |
| K25 | A filter that reaches a guardrail or a limit is continued with one stop position per replica, not from the lowest one: the rounds are then the steps of the busiest node. Refines E17. Section [10.3](06-READ-PATH.md), row C24. Refined by K49, K79. |
| K26 | The live set and the filter bitmaps of the vector stores are indexed by the ordinal of the vector in its segment, so their heap is bounded by the vectors present. Refines D14, N59. Section [14.2](07-SEARCH.md). Refined by K56. |
| K27 | Superseded entries of a sorted query have a budget of `max_recheck_rows` of their own, and `max_recheck_bytes` bounds the size of the rows read again. Refines N37. Section [10.4](06-READ-PATH.md). |
| K28 | Reference deployment A has 96 GB of RAM: 64 GB beside a 31 GB heap do not hold its keys. Refines N71. Section [18.1](08-SCALABILITY.md). |
| K29 | The initial number of shards of a table, which is also the floor for shard merges, is at most 8, and at least one per data directory. Refines N26. Section [3.1](01-ARCHITECTURE.md). |
| K30 | `min_free_space` takes at most 100 GiB from the 5% rule, and `max_segment_size` is 1 GiB on heaps below 8 GB. Section [20](09-OPERATIONS.md). |
| K31 | The text that indexer threads parse at once is limited by `parse_space`, and the guaranteed share of a table in `queue_space` is never below its `max_document_bytes`. Section [20](09-OPERATIONS.md). Refined by K73, K83, K140. |
| K32 | `skip_validation` is a node-wide setting that a restart resets to `cassandra.yaml`, not a state of the journal: a node that validation keeps from working at startup can still turn it off. It also turns off the refusal under pressure, which lives in the same hook. Refines H2. Sections [8.2](04-WRITE-PATH.md), [20](09-OPERATIONS.md). |
| K33 | `set ... --reset` removes the override of a table, and `get` prints the values in force. Section [20](09-OPERATIONS.md). Refined by K93. |
| K34 | A name whose index class changed in one schema change is dropped and created again on every node (row C47). Section 13. |
| K35 | The virtual tables have one prefix, `system_views.json_index_*`; overrides and switches are columns of `json_index_tables`. Section [8.2](04-WRITE-PATH.md). |
| K36 | A gap leaves admission open for the rest of its epoch and does not count as pressure: writes would otherwise be refused for as long as shards are rebuilt or indexes are disabled. Section [6.5](04-WRITE-PATH.md). |
| K37 | The gap of a failed flush lasts until the node restarts, with an alert: the base table needs that restart too. Section [6.5](04-WRITE-PATH.md). |
| K38 | A data directory in which a thread or a commit does nothing for 10 seconds is stalled: no indexer thread and no flush waits for its shards. Section [6.3](04-WRITE-PATH.md). Refined by K73. Refined by K90. |
| K39 | `pause` is recorded in the journal and survives a restart. `builds resume` restarts a cancelled build from its first group; no command starts a build on the whole cluster. Section [8.2](04-WRITE-PATH.md). Refined by K92. |
| K40 | A coordinator whose datacenter holds no replica of the table refuses nothing. Refines N7. Section [6.3](04-WRITE-PATH.md). |
| K41 | A pending entry is cleared by a window only when the window read its sstable, or started after the entry was written. An sstable compacted away before that becomes a checked range entry: one more scan instead of a proof by descent. Section [9.3](05-BUILDS-LIFECYCLE.md). Refined by K78. |
| K42 | A pending entry has a cause beside its report: H4 and K3 need it. Only bootstrap, replace and first builds count toward `max_unindexed_percent`. The entries of a target that does not serve are not reported. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K43 | The ranges of an entry are pieces of the whole ring cut at the bounds of the local ranges, not the local ranges only: a receiver does not know the ranges of a stream. Section [9.2](05-BUILDS-LIFECYCLE.md). |
| K44 | The size of pending repairs, and that of pending imports, is summed per range, and a report is never lowered before the build. Refines H5. Section [9.2](05-BUILDS-LIFECYCLE.md). |
| K45 | One journal thread per data directory; a copy that does not answer within `flush_wait_timeout` is dropped, and its directory is not used for journals until its thread returns. Refines K21. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K46 | At the limit of mapped files the coordinator refuses `CREATE INDEX`; the initial shards of an index in the schema are always created. Section [12](05-BUILDS-LIFECYCLE.md). Refined by K117. |
| K47 | A finished or cancelled build record is replaced as a whole by the next definition, only by a node whose schema version the live nodes agree on; a node builds once per step. Section [9.4](05-BUILDS-LIFECYCLE.md). |
| K48 | The storage compatibility mode is checked on the coordinator of `CREATE INDEX` only. Section [2](01-ARCHITECTURE.md). |
| K49 | A replica ahead of the others is not continued when the rows received up to its stop position would fill the page; one whose rows were discarded is continued only when the lowest stop position reaches it. Refines K25. Section [10.3](06-READ-PATH.md). Refined by K79, K112. |
| K50 | An answer of a sort whose bound does not advance is a failed attempt, tried on another replica. Section [10.4](06-READ-PATH.md). |
| K51 | Documents without a sort key and moved entries share one mark, "out of place": sent whatever the limits, never discarded by the coordinator. A BM25 sort treats placeholders over `max_recheck_rows` as a sort by path does. Section [10.4](06-READ-PATH.md). Revised by K114. |
| K52 | `json_index_aggs` returns no `relation`. `min` and `max` give dates only when no matching document has a number at the path. Section [11](06-READ-PATH.md). |
| K53 | Without speculative retry the supplier of an entry has a tenth of the read timeout before another replica is asked. Section [10.4](06-READ-PATH.md). |
| K54 | `"strict": true` in an expression wins over `degraded_index_reads`; `strict` and `degraded` in one expression are an error. Section [5.2](03-CQL.md). |
| K55 | The ids of a vector store that are cleared while they have no bit are kept in a set of at most 1 million; beyond, the liveness pass runs again. Section [14.2](07-SEARCH.md). |
| K56 | The live set of the vector stores has no budget: one bit per stored vector, counted in `LiveDocsBytes`. Refines K26. Section [14.2](07-SEARCH.md). |
| K57 | Vector compactions take segments that are neighbours in id order. Section [14.2](07-SEARCH.md). Refined by K111. |
| K58 | One limit, `large_repair_percent`, decides both the report and the method (point reads or a scan) for vectors absent from a store. Refines H5. Section [14.2](07-SEARCH.md). |
| K59 | Stored and query vectors follow the validation of SAI. A stopped vector search that found fewer entries than asked is not continued and gives a warning. A backfill entry holds the value hash of its row. Section [14.2](07-SEARCH.md). |
| K60 | A gap marked for an epoch whose `flush` record is already written, but whose sstables are not live yet, is recorded with a `pending` record. Section [9.3](05-BUILDS-LIFECYCLE.md). Refined by K132. |
| K61 | `aggregation_max_statements` is at most an eighth of the native threads, so that the defaults respect the half on small configurations. Refines K6. Section [20](09-OPERATIONS.md). At startup: K82. |
| K62 | `vector_search_threads` stays 4 × cores: these threads, not the CPU, saturate first when nothing is cached. With `traversal_codes: disk`, unit-length `dot_product` codes are compared by cosine too. Section [14.2](07-SEARCH.md). |
| K63 | The fingerprint is ASCII text before the client's text, `1:<nonce>[:<nonce>...]`, so the value stays valid UTF-8 for any code that decodes it as `text`; 33 bytes per index. Section [5.2](03-CQL.md). |
| K64 | The value of a message and that of a statement enter the index by two methods, `customExpressionForReplica` and `customExpressionFor` (row C19). Section [5.2](03-CQL.md). |
| K65 | A replica compares the nonces of a point read with its schema, not with its serving generation: point reads work while the index is being built. Section [5.2](03-CQL.md). |
| K66 | At most 64 sort paths, those of path indexes included, and 256 dedicated paths: constants. A path in both lists at creation is an error. Section [5.1](03-CQL.md). |
| K67 | The cost of a range or a set of terms walks 256 terms per segment, then reports the documents that have the field. Section [5.3](03-CQL.md). |
| K68 | `$binary` accepts what `Base64.getDecoder()` accepts: the standard alphabet, padding complete or absent, the empty string. Section [4.3](02-DOCUMENT-MODEL.md). |
| K69 | Nothing inside a top-level `_id` or a reserved field is counted or checked beyond JSON syntax, duplicates and surrogates. Section [4.5](02-DOCUMENT-MODEL.md). |
| K70 | On a point read `route`, `rerank_factor` and `verify` are ignored, as `strict`, `degraded` and `refresh` are. Section [5.2](03-CQL.md). |
| K71 | An `$and` or `$or` left with one filter is that filter, so `{"$or": [{"_id": 1}]}` is a point read. Section [5.2](03-CQL.md). |
| K72 | An operand with `$match` holds nothing else, and a double `$not` over `$match` is accepted. Section [5.2](03-CQL.md). |
| K73 | When a data directory stalls, the `parse_space` permits held by threads inside it are given back, so a stuck disk cannot stop every indexer thread. Refines K31, K38. Section [6.3](04-WRITE-PATH.md). |
| K74 | `NODE_LOCAL` is accepted for point reads only: a filter would run without the coordinator that continues it, and could end short without a sign. Section [10.5](06-READ-PATH.md), row C23. |
| K75 | A build stopped by the operator stays paused until `resume`, `enable` or a restart; only a build that failed is retried with back-off. Sections [8.2](04-WRITE-PATH.md) and [9.2](05-BUILDS-LIFECYCLE.md). |
| K76 | The merge backlog counts only the segments that a merge can still reduce, those below half of `max_segment_size`. Above 1.5 times the limit admission closes; above 3 times, until it is under 1.5 times, the shard counts as full: writes leave a gap, and builds, background tasks and purge replacements wait. Admission does not protect a single slow replica or a remote datacenter, whose mapped files would grow without a bound. Refines H1. Sections [6.3](04-WRITE-PATH.md), [6.7](04-WRITE-PATH.md). Refined by K117, K118, K122. |
| K77 | A window or a source scan fails for the slice of a shard that was not open at some moment, or that dropped one of its entries: that slice stays pending and is scanned again, the others are cleared. It ends only when the refresh entries it caused are applied; a gap does not drop those. Sections [6.3](04-WRITE-PATH.md), [9.1](05-BUILDS-LIFECYCLE.md). Refined by K125. |
| K78 | Every token range of every pending entry has the sequence of the journal record that added it or moved it to its present target. `built` has a kind (source scan, range build) and the start sequence, taken before the view of the tracker, and clears only ranges with a lower one. It is part of the journal format. Refines K41. Sections [9.1](05-BUILDS-LIFECYCLE.md), [9.3](05-BUILDS-LIFECYCLE.md). |
| K79 | When rows of a replica are discarded while it has an unanswered request, that answer is ignored; when they came from an attempt that was replaced, the stop position of its substitute moves back too. The same rule holds for sorts. Refines K25, K49. Sections [10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md), rows C24, C26. Refined by K112. Refined by K133. |
| K80 | Looking a path up, testing whether the shard is full and adding the path are one atomic step per shard. Section [4.5](02-DOCUMENT-MODEL.md). |
| K81 | A flush beyond the ones that may wait the whole time waits a third of `flush_wait_timeout` plus 10 seconds, 20 seconds by default, not 10. Revises K1. Section [6.5](04-WRITE-PATH.md). |
| K82 | `search_max_statements` and `aggregation_max_statements` above half of the native threads are lowered at startup, neither below 1, with a warning; only `set` refuses. The index never keeps a node from starting. Refines K61. Section [20](09-OPERATIONS.md). |
| K83 | The share of `queue_space` guaranteed to a table is at least its `max_document_bytes` + 128 KiB, and `CREATE INDEX` is refused when these shares would pass half of the space. Refines K31. Section [20](09-OPERATIONS.md). |
| K84 | `CREATE INDEX` looks for an equal existing index before it applies the statement rules and the limits of `validateStatement`, so `IF NOT EXISTS` does nothing on an existing definition whatever these say today. `secondary_indexes_enabled`, the thresholds of `IndexGuardrails` and the ranges of the options still come first. Refined by K142. Section 13, row C2. |
| K85 | A masked key column is protected wherever `_id` appears in an expression, not only where it yields keys. Section [2](01-ARCHITECTURE.md), row C43. |
| K86 | The answers of the Paxos commits report queue pressure as those of ordinary writes do; the entry has a fixed key and layout. Refines N85. Section [6.3](04-WRITE-PATH.md), row C9. |
| K87 | With `"strict": true`, an answer that reports a range incomplete is a failed attempt for that range: another replica is asked, and the query fails only when none is left. Section 13, row C17. Refined by K135. |
| K88 | The wait of a flush for the index also ends when a write of any table is parked for memtable space, with a gap for the shards that are behind; the `flush` record then has 1 second instead of 5. When no journal copy syncs in it, the journal is unavailable until a new file is written. The rule is off during commit log replay. Refines N8. Section [6.5](04-WRITE-PATH.md), row C50. Refined by K120. |
| K89 | Commit log replay stops waiting for a stalled directory, or after `flush_wait_timeout` without space: the entry is dropped with a gap. An entry of any size is taken when its table has nothing queued. Refines D3. Section [6.3](04-WRITE-PATH.md). |
| K90 | The output of a merge is synced on the merge thread every 64 MiB and before the segment is published; the progress of a directory is measured in I/O calls completed. A thread blocked in the base read of a refresh entry counts for the directory of the sstable, and such reads are not started while it is stalled. Refines K38. Sections [6.3](04-WRITE-PATH.md), [6.5](04-WRITE-PATH.md). |
| K91 | A refresh for a scan entry that finds no space leaves a placeholder without a version. Section [6.3](04-WRITE-PATH.md). |
| K92 | `disable --drop-data` on an unreadable journal writes the new, disabled journal in `<nonce>.new`, then deletes, then renames; a start completes it. A `pause` that cannot be recorded takes effect in memory. Refines K39. Section [8.2](04-WRITE-PATH.md). Refined by K121. |
| K93 | `set <setting> --reset` without a table puts back the value the node started with. Refines K33. Section [20](09-OPERATIONS.md). |
| K94 | A journal record takes its number and changes the state in one step; what a switch changed is used only once it is durable, and no window starts meanwhile. An undone switch leaves its number unused, and the next file starts with a checkpoint that has a number of its own, as the one of startup does. Section [9.3](05-BUILDS-LIFECYCLE.md). Refined by K123. |
| K95 | The copy of the journal with the highest pair (boot counter, last sequence) is taken; the commits of the shards are compared with it by the same pair. Refines K21. Section [9.3](05-BUILDS-LIFECYCLE.md). Refined by K131. |
| K96 | A new shard of an existing table gets a gap for every epoch open after the write-order barrier. A shard whose replacement is being built is not split, merged or relocated. Section [9.1](05-BUILDS-LIFECYCLE.md). Refined by K124, K128. |
| K97 | A truncate cancels the running windows without waiting for their threads: each window carries a truncate counter that makes its entries ignored. A shard on a stalled directory is replaced by an empty one, opened outside the task. The epochs a truncate drops are in its own record. Section [12](05-BUILDS-LIFECYCLE.md). Refined by K129. |
| K98 | Two document indexes created at once: the lowest id wins; when the winner is dropped, the other is built as a new index on every node. Revises K15. Section [2](01-ARCHITECTURE.md). Refined by K130. |
| K99 | Dropping a path index changes no build record: a generation matches a definition when it contains every path index of it that is still in the schema. The record holds the set of nonces. Section [9.4](05-BUILDS-LIFECYCLE.md). |
| K100 | The failures of a shard are counted across reopenings; one after 1 hour open counts as the first. Section [9.3](05-BUILDS-LIFECYCLE.md). Refined by K127. |
| K101 | The root of a document is never read as an extended value: `{"$date": 5}` is rejected by validation, and is an ordinary object when validation was bypassed. Section [4.3](02-DOCUMENT-MODEL.md). |
| K102 | The root, and the value of a root member with an empty name, are never visited: no term, no dedicated path, not counted in `max_indexed_values`. Their members and elements are. Section [4.5](02-DOCUMENT-MODEL.md). |
| K103 | A path takes a place among the `max_paths` with the first value that writes one of its dedicated fields; `null`, `$binary`, an unrepresentable number, a reserved field and the path of a vector index take none. Section [4.5](02-DOCUMENT-MODEL.md). |
| K104 | `float` and `double` keys, and the literals compared with them, take the key type first and are ordered by the exact value of the result. A range on a key type that has equality only is an error. `$eq` and `$in` on `_id` inside an index query leave out the documents that are not valid JSON. Section [5.4](03-CQL.md). |
| K105 | An operator that can match nothing (`$match` without a token, empty key, `$size` too large, extreme date) is not simplified away by the parser; the builder writes a query without documents. The negation of an extreme date stays the opposite range. Section [5.3](03-CQL.md). |
| K106 | A concrete path under a pattern, by member name or by position, is not a `$match` target; a `*` counts as one segment and no character. Sections [5.1](03-CQL.md), [5.5](03-CQL.md). |
| K107 | The path of an index with `dimension` in the schema is a vector path for validation and for the walk in every release, supported or not; a release that does not support it checks neither the type nor the dimension of the value. Section [14.2](07-SEARCH.md). |
| K108 | A vector whose bit is set while a compaction that left it out runs is appended to the recent log before the inputs are released; above `vector_insert_queue` of them the output is discarded and made again. No set of files is published while a liveness pass looks up ids and sets bits. The list of ids replaced since the last commit outlives the failure of its shard. Section [14.2](07-SEARCH.md). |
| K109 | Backfill files are deleted by content, not by age: when every document of the committed segments has `_vord:<n>`, tested by counting. The "folded" mark of a segment is removed. Section [14.2](07-SEARCH.md). |
| K110 | An id is in a vector store once: a relocation does not copy an id that the target already has, it sets its bit. A round of the copy ends when its bulk logs are converted; the slice stays searchable. Section [14.2](07-SEARCH.md). |
| K111 | Vector stores: no compaction, and no segment dropped as dead, before the startup pass has ended; compaction takes neighbours of the same tier; the manifest holds the offset and the length of the full vectors. Refines K57. Section [14.2](07-SEARCH.md). |
| K112 | The first row that each attempt holds after the lowest stop position, and the first entry of each attempt of a sort after the frontier, are never discarded. Without this two replicas at the frontier can discard each other's rows for ever. The space is passed by one row or entry per attempt at most. Refines K49, K79. Sections [10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md). Refined by K133. |
| K113 | Unsorted filters reserve from `search_space`, starting with the page × the average row size (1 KiB when the node holds no data of the table). Without room to grow only the replicas at the frontier are continued; the query fails with `INDEX_OVERLOADED` only when one request cannot be reserved. A continuation asks for four times the rows. Section [10.3](06-READ-PATH.md). Refined by K136. |
| K114 | Entries out of place may take half of the space of a sort. Beyond it the furthest is discarded and its position is a limit: a result that ends before it is right, otherwise the query fails with `INDEX_RESULT_TOO_LARGE`. Revises K51. Section [10.4](06-READ-PATH.md). Refined by K137. |
| K115 | For a range reported not indexed the substitute starts at the stop position before the answer that reported it, and the rows of the first replica in that range after that position are dropped. In every sort the unverified entries of a replaced replica are dropped and their keys are not keys seen. Sections [10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md), row C26. Refined by K135. |
| K116 | The node-wide accounting of `search_space` is one object of the index per node. The shared range-read code reaches it through `Index.QueryPlan.rowSpace()`, which is null for every other index. Sections [10.3](06-READ-PATH.md) and 13 (C24, C27). Refined by K136. |
| K117 | The shards of a node share one effective backlog limit, computed at startup, when the number of open shards changes and once a minute: the smaller of `max_merge_backlog_segments` and the largest value for which every serving shard at 3 times the limit, and every shard not serving yet at the limit (K122), fits in `max_mapped_files_percent` of `vm.max_map_count` and in 1/8 of the heap for reader state, the larger segments included. It is at least 22, one more than the small segments a fully merged shard can hold; what would add shards for which 22 does not fit is refused with an error that names the two budgets (`CREATE INDEX`, a split, a generation build, a rebuild beside a serving shard); existing, initial and replacement shards are still opened, with a warning and a metric, and such a node is not protected. Merge threads and disks are shared, so all shards fall behind together. Refines K46, K76. Sections [6.3](04-WRITE-PATH.md), [6.7](04-WRITE-PATH.md). |
| K118 | Builds, background tasks and purge replacements into a shard wait above the effective backlog limit; admission closes above 1.5 times. A full shard that serves holds no build thread: its slice stays pending. The setting is at least 30. Refines K76. Section [6.3](04-WRITE-PATH.md). |
| K119 | The index calls `maybeMerge()` when it opens a writer, and at every tick of the refresh scheduler while a shard counts as full and has no merge pending or running: Lucene looks for merges only after a flush or a merge. Section [6.3](04-WRITE-PATH.md). |
| K120 | The wait of a flush for the shards ends for parked writes only after 500 ms of parking without interruption and when the sstable writers of the flush have finished; the wait for the record ends 1 second after a write is parked, whenever that is, or at once when one copy has synced it. The record stays queued: a copy is dropped, and the journal unavailable, only `flush_wait_timeout` after the record was queued. Refines K88. Section [6.5](04-WRITE-PATH.md), row C50. |
| K121 | A disable, a pause and its `resume` change the memory in any case, are not undone, and are in the next checkpoint. Refines K92. Section [8.2](04-WRITE-PATH.md). |
| K122 | A shard that does not serve yet (of a generation under construction, or built beside a serving shard) counts as full above 1 × the effective backlog limit, not 3 ×: its windows wait, live entries beyond it leave a gap that the build repairs. The node budgets count serving shards at 3 × and the others at 1 ×, so the reference node of 30 shards and 200 paths has room for a generation build, with up to about 1 MB of reader state per segment. Refines K76. Sections [6.3](04-WRITE-PATH.md), [9.1](05-BUILDS-LIFECYCLE.md). |
| K123 | While a switch waits for its record, the marks of the gaps are kept for the targets as they were before it and as they are after it: a dropped write marks both, a `flush`, `pending` or `drop` record lists both. Without it an undone switch loses a gap. A record that names a target that does not exist is ignored for it. Refines K94. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K124 | An empty shard that serves in place of a corrupt one is *opening* until its gap is marked; no window of a target being built starts before the gap of the target is marked. Refines K96. Section [9.1](05-BUILDS-LIFECYCLE.md). |
| K125 | The failure of a window is kept by token slice, not by shard, so it survives a split, a merge and a relocation. Refines K77. Section [9.1](05-BUILDS-LIFECYCLE.md). |
| K126 | The range entries of a `drop` that failed stay: once merged they cannot be told from older ones, and cost a build that finds nothing. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K127 | A shard that replaces a failed one takes its number of attempts, in the `shards` record; every other new shard starts at 0: a split, a merge, a relocation, `nodetool json_index rebuild`, a truncate. At startup a shard out of attempts stays failed, also with corrupt files, and is not replaced automatically; the operator's rebuild resets the count. It is part of the journal format. Refines K100. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K128 | While the only thing left for a build is the gap of a failed flush that the serving shards do not have, its switch waits for the restart. Refines K3, K96. Section [9.1](05-BUILDS-LIFECYCLE.md). |
| K129 | The truncate task cancels the windows and increases the truncate counter again, and writes the marker again when its timeout had cleared it. Refines K97. Section [12](05-BUILDS-LIFECYCLE.md). |
| K130 | A document index that serves stops, deletes its directory and reports `BUILD_FAILED` when a schema change brings one with a lower id. Refines K15, K98. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K131 | The new journal file of a startup has a number above every one found in any copy, and the files of the copies not chosen are then deleted. Refines K95. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K132 | A flush is no longer an open transaction once its sstables are in the tracker, also when its record is not durable yet and its epoch still open: a checkpoint that listed it as open could make a start drop its gaps. A gap marked after the `flush` record, while the epoch is open, is recorded by a `pending` record. Refines K60. Section [9.3](05-BUILDS-LIFECYCLE.md). |
| K133 | The rows held for a place of a range (one of the replicas the level asks for) and every open attempt for that place go together: when such rows are discarded, the attempt they came from and any other started for that place move back. Substitutes take all the ranges of the attempt they replace, those it had completed included. A request without room does not wait for answers that nobody will use; the space is then passed by one byte limit more for each of them. Refines K79, K112. Section [10.3](06-READ-PATH.md), rows C24, C26. |
| K134 | A substitute is a replica not contacted yet for that range by the statement; when there is none the statement fails. Taking back a replica that already answered at another place would need that place to be read again. A replica that had completed its ranges and is down when a completion read needs it is replaced in the same way. Section [10.3](06-READ-PATH.md), row C26. |
| K135 | A range reported incomplete with `"strict": true` is replaced as one reported not indexed: from the stop position before the answer. Refines K87, K115. Section [10.3](06-READ-PATH.md), row C26. |
| K136 | `Index.RowSpace` has `reserveUpTo(min, wanted)`, `reserveAnyway`, `release`, `maxPerStatement` and `maxWaitNanos`. No request of a filter is sent with a byte limit under 64 KiB, or under the largest row received when that is less; what a statement holds over its reservation is reserved too; the wait is `search_queue_timeout`. Refines K113, K116. Sections [10.3](06-READ-PATH.md) and 13 (C24, C27). |
| K137 | The space of a sort is `search_merge_space`, not the amount reserved: its half bounds the entries out of place. When the node has no room to grow, entries in place are discarded first; when only entries out of place and verified rows are left the query fails with `INDEX_OVERLOADED`. Refines K114. Section [10.4](06-READ-PATH.md). |
| K138 | A frozen option, `max_parsed_values`, limits the values of the whole text, those of `_id`, reserved fields and vectors included. It is tested while parsing, and bounds the memory of a parsed tree. It is never below `max_indexed_values` or `max_array_length`. A document over it that bypassed validation is treated as one over `max_document_bytes`; the matcher does not apply it. Section [4.5](02-DOCUMENT-MODEL.md). |
| K139 | Only the terms that come from a limit count in the 100 of `_trunc`, not those of vector paths nor the analysis cuts, so an accepted document is never cut at the root. A document cut at the root for its many cuts was parsed, and keeps its vector and its sort keys. `$vector` has no "cut at" term. Revises N45. Sections [4.5](02-DOCUMENT-MODEL.md), [14.2](07-SEARCH.md). |
| K140 | Validation on the coordinator takes permits from a space of its own, as large as `parse_space`, and waits at most the time left of the request before it refuses the write as overloaded: a stuck disk of the indexer threads cannot hold client writes. Refines K31. Section [6.3](04-WRITE-PATH.md). |
| K141 | A replica parses an expression without the settings and without the paths of the vector indexes: it applies the maxima of the limits, as constants, and leaves a vector path to the matcher. An expression it cannot parse fails with `INDEX_NOT_AVAILABLE`. A lone surrogate in an expression is an error. Section [5.2](03-CQL.md). |
| K142 | The default of a frozen index option never changes in a later release, and its range never narrows: an equal index is found by its complete options, and `CREATE CUSTOM INDEX IF NOT EXISTS` without a name must stay a no-op. A frozen option added by a later release is absent from older definitions: `sameDefinition` reads an absent option as its default, and so does the index. Refines K84. Sections [5.1](03-CQL.md), [19.2](09-OPERATIONS.md). |
