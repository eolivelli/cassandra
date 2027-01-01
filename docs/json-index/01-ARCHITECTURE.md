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

# JSON index design: architecture, shards and guarantees

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 2, 3; section numbers are shared by all the documents.

## 2. Table restrictions

`CREATE INDEX` is rejected unless all of these hold. The last column says where a rule is checked (below).

| Rule | Check |
| :--- | :--- |
| no clustering columns, no static columns, no counters, not compact storage (tested on the internal metadata) | metadata |
| the target is a regular `text` column, not masked | metadata |
| the partitioner is `Murmur3Partitioner` (the token is stored as a `long`) | metadata |
| no encryption at rest: the index files would hold keys, terms and vectors in clear. Index encryption is not designed yet | metadata, and at `ALTER TABLE ... WITH` |
| the memtable type flushes and replays the commit log (`PersistentMemoryMemtable` is rejected) | statement |
| the table has no materialized view (a view changes how streams and writes reach the table; not designed) | statement |
| no custom `IndexBuildDecider` is configured (CNDB) | statement |
| every node of the cluster runs a release that has the index, and `storage_compatibility_mode` of the coordinator is not before 5. A node whose release gossip does not know is a rejection | statement |
| the operator has set `json_index.allow_create` on the coordinator of the statement | statement |
| an index without `path`: the table has no document index yet. A path index: the table has a document index, on the same column | statement |
| every feature the options use is built ([section 5.1](03-CQL.md)) | statement |

**Where the rules are checked.**

- *Metadata* rules depend only on the table's metadata. They run in the option validation of the index
  (`validateOptions(options, table)`): for all the indexes of the table at `CREATE INDEX` and when `ALTER TABLE` adds a
  column or changes a mask, and for all the tables of the keyspace at `ALTER KEYSPACE` and `ALTER TYPE`. The document
  index always has options (its defaults are written at creation), so it is never skipped. They must never read the
  node's state: a rule that did would make an unrelated DDL fail on some coordinators.
- **`ALTER TABLE ... WITH` does not run the option validation**: `AlterTableStatement` does not validate the new
  metadata there. `Index.validateAlterTable` runs instead, so it checks what the options of the table can break: the
  memtable type and the encrypting compressor. It refuses only what the statement changes: a table that already breaks a
  rule still accepts a change of its other options.
- *Statement* rules depend on the node, on the cluster or on another object of the keyspace. They run on the coordinator
  of the statement only: at `CREATE INDEX` in `validateStatement`, a static method of the index class that runs after
  the check for an equal existing index, and at `ALTER TABLE ... WITH` (the memtable type, whose class is named in
  `cassandra.yaml`) and `CREATE MATERIALIZED VIEW` (always rejected) in new default methods of `Index`,
  `validateAlterTable` and `validateCreateView`, which these statements ask of every index of the table ([section
  13](10-PROJECT.md), C2 and C3). The option validation cannot see a view: it receives neither the keyspace nor the view
  being created. Outside daemon mode (`CQLSSTableWriter` applies the `CREATE INDEX` statements it is given) the
  statement rules are skipped: the index is inert there (section 3) and only the table is needed.

**A table that breaks a rule all the same.** The checks above see the schema of one coordinator, so two statements that
run at once on two nodes can leave a JSON index on a table with a view, a mask on the JSON column, an encrypting
compressor or a refused memtable type. Nor does any statement run when the class behind a memtable configuration changes
in `cassandra.yaml` at a restart; the class that `ALTER TABLE` checks is the one the coordinator has under that name.
Every node therefore checks the table of its index:

- when the index opens and at each reload of the schema of the table. The creation or removal of a view does not reload
  its base table, so for views the index listens to the changes of the schema (`SchemaChangeListener`);
- when one of these four rules is broken, the index reports `BUILD_FAILED` with the reason
  ([section 10.6](06-READ-PATH.md)) and stops indexing, as when it is disabled ([section 8.2](04-WRITE-PATH.md)). The
  base table is not affected;
- when the cause is removed (the view dropped, the mask or the table option changed, the configuration corrected and the
  node restarted), it goes on with the steps of `enable`, which index what was written meanwhile.

**Compatibility mode.** The shipped `cassandra.yaml` sets `storage_compatibility_mode: HCD_1`, which is before 5: with
it no JSON index can be created, and the error message names the setting. The operator first moves the cluster to
`UPGRADING` or `NONE` ([section 21](09-OPERATIONS.md)). Only the coordinator's own mode is checked. A node still in
`HCD_1` is harmless: it runs a release that has the index, which reads and writes its files in the same way in every
mode.

**Two document indexes created at once** by two coordinators can both pass the rule. Every node resolves it as for path
indexes ([section 5.1](03-CQL.md)): the index with the lowest id wins; the other owns no directory, handles no write
and reports `BUILD_FAILED` with the reason, also on a node that had begun to build it before it saw the winner. The
operator drops it. When the winner is dropped instead, the other becomes the document index of the table and is built as
a new one, by the schema reload that follows the drop ([section 9.3](05-BUILDS-LIFECYCLE.md)) or, on a node that was
down, when the table is opened: all nodes agree.

While a JSON index exists, `ALTER TABLE` to an unsupported memtable type or to an encrypting compressor, adding a
mask to the column, and `CREATE MATERIALIZED VIEW` on the table are therefore rejected. `cdc = true` is allowed:
streamed data then arrives through the write path ([section 6.3](04-WRITE-PATH.md)).

**`json_index.allow_create`** (default false) is the operator's consent, not a switch: it is read only by the
coordinator of a `CREATE INDEX` of this type, for every JSON index, path indexes included. It has no effect on
indexes that exist. The kill switch is `nodetool json_index disable` ([section 8.2](04-WRITE-PATH.md)).

**Creating the first JSON index is a point of no return for the release that introduces it**: an older release cannot
load a schema that names the index class, and refuses a `cassandra.yaml` that has a `json_index` section. The rollback
is: every node up, drop the JSON indexes, check that the schema agrees and that every node removed its index, remove
the section, then replace the binaries one node at a time ([section 21](09-OPERATIONS.md)). A node that missed the
drop can start the old release only with the system property that ignores unknown index classes: it then registers a
no-op index, and queries on it are kept away by the version gate per contacted replica ([section 5.2](03-CQL.md)).

**Accepted with a client warning**: a `gc_grace_seconds` below `max_hint_window`. A hint older
than the smallest `gc_grace_seconds` of its tables is not applied, so a write that a replica missed may stay missing
on it, in the base table too, until read repair or repair. `validateAlterTable` gives the same warning when `ALTER
TABLE` lowers `gc_grace_seconds` below `max_hint_window`.

**Masked keys.** `_id` in an expression is a restriction on the partition key. When a partition key column is
masked, an expression that uses `_id` in a filter or a sort is rejected with `UnauthorizedException` unless the
user has `UNMASK` or `SELECT_MASKED` on the table, as a CQL restriction on that column is. The check runs at
execution, because the expression can be a bound value.

The partition key may have any type and any number of columns. LWT conditions on the JSON column work as on any
`text` column; they do not use the index.

Consequences the design relies on: one row per partition, so **one Lucene document per partition key**; the
indexed value is one cell, so the document has **one version** ([section 6.2](04-WRITE-PATH.md)).

## 3. Architecture

```mermaid
flowchart LR
  subgraph node
    W[write path<br/>Indexer] -->|enqueue| Q1[indexer queues<br/>one per shard]
    B[build / stream scan] -->|enqueue| Q1
    Q1 --> IT[indexer threads]
    IT --> SH[(shards: one Lucene index<br/>per token slice, sorted by token)]
    IT -.refresh entry: read the base row.-> T
    M[merges + purge] --> SH
    S[Searcher] --> SH
    S --> T[(base table<br/>authoritative row)]
  end
  C[coordinator] -->|range read or search verb| S
  C -->|fetch by key, replica filtering protection| T
```

- `JsonIndex implements Index`: one instance per CQL index. `JsonIndexGroup implements Index.Group`: one per table.
  It owns the table's index and builds the `Indexer` and the `QueryPlan`. Flush, truncate and invalidate tasks are
  called once per index: only the document index acts, and only it prepares writes.
- **One logical index per table**, shared by all its JSON indexes. A **generation** is one complete copy of its Lucene
  side; normally there is one, two while a new one is being built ([section 9.4](05-BUILDS-LIFECYCLE.md)).
- **Indexing is asynchronous**: the write thread enqueues, indexer threads parse and update Lucene
  ([section 6.3](04-WRITE-PATH.md)).
- `JsonMatcher`: an in-memory evaluator of a query on one JSON value. It runs wherever a row is read: on replicas
  for every candidate of a filter query, and on coordinators.
- **The engine.** Everything that touches Lucene types (documents, queries, collectors, merge policy and scheduler,
  analyzers, per-field formats) sits behind a Lucene-free interface, `ShardEngine`: apply a batch, commit, refresh,
  search an expression, count, aggregate, merge, split. It uses the same Lucene 9.8 jars as SAI
  ([section 19](09-OPERATIONS.md)). It also has what vector search will need
  ([section 14.2](07-SEARCH.md)): a commit takes and returns its user data
  ([section 9.3](05-BUILDS-LIFECYCLE.md)), the list of the vector indexes maintained included; a document accepts named
  `long` doc values; a placeholder copies `_vord:*` and `_vvh:*`; one doc value of every document of a commit,
  tombstones included, can be read in token order.
- **The journal** ([section 9.3](05-BUILDS-LIFECYCLE.md)) is the only durable state outside the Lucene commits and the
  vector stores.
- **Only in a running node.** Outside daemon mode (offline tools, client mode, a table opened without its sstables)
  the index registers as an inert instance ([section 12](05-BUILDS-LIFECYCLE.md)).

### 3.1 Shards

A generation is split into **shards**: one Lucene index per slice of the token ring. Write cost, query cost per page,
heap and recovery time follow the size of one shard, not of the node. There is one vector store per vector index and
data directory, not cut by size ([section 14.2](07-SEARCH.md)).

- **Target size**: `shard_target_size` (default 64 GiB) or `shard_target_documents` (default 200 million), whichever
  is reached first, with segments of at most `max_segment_size` (5 GiB, 1 GiB when the heap is below 8 GB): up to about
  75 segments per shard, up to about 235 with 1 GiB. Through splits a shard holds 0.75 to 2.5 targets, 1.5 on average: a
  node with 2 TB of index has about 20 shards. Smaller shards multiply fixed costs: a refresh, a commit, a queue and
  reader state per shard, and one seek per segment and clause per query. Lucene's limit of 2,147,483,519 documents per
  index is far away.
- **The shards cover the whole ring.** The slices of the serving shards of a generation partition the full token ring,
  and so do those of a generation being built. Cut points are chosen inside the ranges the node owns, and the slices
  beside them extend to their neighbours. A write or a stream for a range the node did not own when the shards were cut
  therefore always has a shard. The rule is checked at every `shards` record.
- **Shards live on the data directories.** `DiskBoundaries` splits the node's token ranges across its data
  directories. The boundaries are used **to place new shards only**. They change on every ring change and when a
  directory is marked unwritable; existing shards do not move for that. A failed disk fails only the shards it
  holds. A node that owns no range yet has no boundaries: the ring is then cut evenly over the directories and their
  shards. The ranges the node owns are all those it replicates, as `DiskBoundaries` counts them, which is where its
  sstables are. The sizes of the shards of different directories follow the imbalance of these boundaries: with few
  vnodes and many directories one part of the ring can hold several times more than another.
- **Creation.** An empty table starts with `max(1, min(8, indexer_threads) / data directories)` shards per directory: up
  to 8 per table, at least one per directory, so that indexing is parallel from the first write. This **initial count**
  is also a floor: merges of shards never go below it. A directory whose part of the ring holds fewer owned
  tokens than its count gets fewer shards; the floor of merges in a directory is the count it was given, not the count
  it got. A generation built for an existing table starts with
  `size estimate / target` shards, or the initial count when that is higher. `max_shards_per_node` is checked by splits
  and by the start of a generation, and counts the shards above an eighth of `shard_target_size`; it never prevents the
  initial shards or the opening of a shard. The limit on mapped files has its own rule for the initial shards
  ([section 12](05-BUILDS-LIFECYCLE.md)).
- **A bootstrapping node** opens the table before any stream exists, so it starts as an empty table does, with the even
  cut. When streaming has ended, the size and the ranges of the received sstables are known: before their build starts,
  the shards, which hold only the writes received meanwhile, are cut again at the tokens that give
  `size estimate / target` shards and placed by the boundaries, which exist by then. The splits under load that would
  follow otherwise are avoided.

**Changing shards.** Split, merge, relocation and the replacement of a shard by a rebuilt one all end with **one
journal record that removes the old shards and adds the new ones** ([section 9.3](05-BUILDS-LIFECYCLE.md)).

- If that record cannot be made durable the operation is undone. For a split, a merge and a relocation the new
  directories are dropped, the source shards are reopened at their last commit, which holds everything they had, and
  the barrier is released. For a rebuild the new shard is kept, still being built, and the switch is tried again.
- What is not indexed yet is recorded by token range, not by shard, so no change of shards has to translate it.
  The new shards inherit the dedicated paths, through the commit they start from, and the `wait_for` watermark:
  the lowest one of their sources.
- These operations are serialized on a node and rate limited, and appear in `compactionstats`. A shard behind
  their barrier is exempt from `shard_stall_timeout`.
- A shard whose replacement is being built is not split, merged or relocated
  ([section 9.1](05-BUILDS-LIFECYCLE.md)).
- A crash at any step leaves directories the journal does not name. Startup moves them aside
  ([section 9.3](05-BUILDS-LIFECYCLE.md)).

**Split in place.** A shard is split at its median token when the documents of the ranges the node owns pass its
split threshold: the target times a **split factor** between 1.5 and 2.5, drawn when the shard is created and kept
in its journal record, so that shards of the same age, on all replicas, do not split in the same hour. 25% of
Lucene's document limit, counted with `IndexWriter.getPendingNumDocs`, is a second trigger. The median is the
median of each segment's middle `_token` doc value, weighted by live documents. The same procedure takes a **list
of tokens** and gives one shard more than the list has; "half" below stands for any of them.

1. A barrier in the shard's queue, covering every lane and the entries taken by a thread but not yet applied
   ([section 6.3](04-WRITE-PATH.md)). The shard refreshes, which empties its version maps, and commits. Running merges
   are aborted (commit, then `rollback()`: `close()` would wait for them).
2. Every file of the commit except `write.lock` is hard-linked into a new directory for each half.
3. Each half opens its writer, deletes the tokens of the other half by query (one range delete, the shard is
   sorted by token; a delete by query also reaches tombstone documents) and **commits**. This is
   no deleted range for the vectors: the other half still has them ([section 14.2](07-SEARCH.md)).
4. The journal record switches to the halves, then the barrier is released: queued entries are **routed by token
   when they are dequeued**, so none targets a shard that no longer exists. Queries in flight keep the old reader
   until they finish; every search restricts by the slice of its shard.
5. Merges reclaim the space. A linked file is freed only when both halves have rewritten it; the tiered policy
   picks a half-deleted segment by its prorated size and stops within `deletes_percent_allowed`.

No JSON is parsed and no sstable is read. Extra disk during a round approaches the size of the shards being split:
the space is reserved first, linked files are counted once, and a node starts the next split only when the
previous one has reclaimed its space.

**Merge.** Two adjacent shards of a directory are merged when the sum of their owned documents and sizes is **below
half the target**, and the number of shards of the directory is above the initial count. A shard splits at 1.5 times
the target or more, so a merged shard has to triple before it splits: the two cannot oscillate. `addIndexes` refuses
indexes created by different Lucene majors: such shards are not merged, which is reported, until the older one has
been rebuilt ([section 19](09-OPERATIONS.md)).

1. A barrier in both queues; both shards refresh, with all the steps of [section 14.2](07-SEARCH.md), which empties
   their version maps and changes the bits of their vectors; then both writers commit and close.
2. The commits are added to a new shard with `IndexWriter.addIndexes(Directory...)`. Lucene copies every file
   through `Directory.copyFrom`; the target directory implements it with a **hard link** for every file except the
   segment's `.si`, which Lucene rewrites. The merge is thus a metadata operation: with a real copy, two shards of
   32 GiB would hold the barrier for minutes. Verified on Lucene 9.8 with sorted segments, deletions and
   soft-deleted tombstones.
3. The new shard commits, the journal record switches, the barrier is released.

The dedicated-path sets of the two shards may differ: [section 4.5](02-DOCUMENT-MODEL.md) defines the "both" state
that keeps queries correct.

**Relocation** to another data directory happens on an operator command, or when the imbalance between directories
passes `shard_relocation_imbalance`: pin a commit, copy its files, copy the segments written meanwhile, take a barrier
for the last difference, commit, switch in the journal. A shard and its vectors share a data directory: its live vectors
and its entries of the backfill file are copied to the vector store of the target directory before the barrier, the
difference under it, and the store of the target is synced before the switch in the journal
([section 14.2](07-SEARCH.md)).

**A shard is the unit of failure** ([section 6.6](04-WRITE-PATH.md)), and the node keeps serving the other shards'
token ranges ([section 10.6](06-READ-PATH.md)). If a shard still reaches Lucene's limit, the shard is failed
explicitly. A write is never dropped silently.

### 3.2 Contract and guarantees

The contract between Lucene and the matcher has a direction:

- if the matcher accepts a stored row, the Lucene query must select its document. This is the correctness
  property; a property test checks it on random documents and queries, analyzers and the number boundaries of
  [section 4.4](02-DOCUMENT-MODEL.md) included;
- the Lucene query may select documents the matcher rejects. That only costs a read.

**Guarantee 1, every query that returns rows: a returned row always satisfies the filter.** The base table is
authoritative: the index produces candidate keys, each row is read from the base table, and the matcher is
applied to the row as stored.

**Guarantee 2: which rows are found.** It depends on the path ([section 10](06-READ-PATH.md)):

| Query | Rows are found through |
| :--- | :--- |
| Partition key or top-level `_id` equality | the base table: nothing can be missed |
| Unsorted filter (range read) | the index of **every replica of the consistency level**, merged |
| Sort, BM25, vector, `json_index_count`, aggregations (search verb) | the index of **one replica per range**, at every consistency level. The rows returned are read at the requested level, and the replica searched will be one of the replicas read once the fetch asks it (row 9.7 of the plan); the set of candidates has the consistency of one replica. **A sort at a quorum level can miss a row acknowledged at quorum until the searched replica has it indexed**, and with `"refresh": "wait_for"` it gives read-your-writes only on one node; with `sort_searches_quorum`, off by default, it searches as many replicas as the level reads: only the refresh lag is left, and `wait_for` avoids it |

**What a replica knows about its own gaps.** Everything a node knows to be missing from its index is in its set of
pending entries, by token range, with a report level ([section 9.3](05-BUILDS-LIFECYCLE.md)):

- **not indexed**: the replica may lack rows that a base read of this replica would find. The range is served by
  other replicas, for every query path; when none can serve it the query fails ([section 10.6](06-READ-PATH.md));
- **incomplete**: the replica may lack rows it received late, or few rows. Another replica is preferred; when there is
  none the range is used and the response carries a client warning, or the query fails with `"strict": true` in the
  expression.

Both can hold for **one vector index only**, whose vectors are built after the documents: only queries sorted by that
vector, hybrid ones included, use the report.

**Rows missed.** A matching row can be missed by one replica's index only in these cases:

| Case | Window | Told to the client |
| :--- | :--- | :--- |
| Refresh lag ([section 6.4](04-WRITE-PATH.md)) | the queue delay, plus up to `refresh_interval_ms` (1 s) and the refreshes of a tick; `refresh_max_interval_ms` (5 s) in its place for few changes when `refresh_min_bytes` is set | no; `"refresh": "wait_for"` avoids it |
| The replica did not receive the write: it was down, or the message was lost. A replica never refuses a write for the index ([section 6.3](04-WRITE-PATH.md)) | until hint delivery (hints are throttled: it can take hours), read repair or repair, as for a base read at `ONE`. A node that has just come back is left out of the sorts and the counts until then ([section 10.6](06-READ-PATH.md)) | only a sort or a count that no other replica was left for |
| A write that waits as a refresh entry: a version tie, a loss to a late document, a memtable update that failed ([sections 6.2, 6.3](04-WRITE-PATH.md)) | until the entry is applied: its place in the queue | no |
| A **gap**: writes the shard did not keep because its queue was full, it failed and was reopened, it was paused for lack of disk space, the index was disabled, or a flush stopped waiting for it | from the gap until its sstables are flushed and built | not indexed |
| A failed shard, or a shard rebuilt because its files are lost | until its build ends | not indexed |
| More placeholders after a crash than a query may re-read ([section 10.3](06-READ-PATH.md)) | until the background refresh has replaced them: minutes | not indexed |
| Sstables received by an ownership change: bootstrap, replace, decommission, `removenode`, `move`, `nodetool rebuild` ([section 9.2](05-BUILDS-LIFECYCLE.md)) | until their build ends: hours, more than a day for a dense node | not indexed |
| Sstables received by repair | until their build ends: minutes to hours | incomplete, or not indexed when they are a large part of the data |
| Import, refresh, `sstableloader`, a restore, files the journal never saw | until their build ends | not indexed, or incomplete when they are a small part of the data |
| Rows that survive a truncate ([section 12](05-BUILDS-LIFECYCLE.md)) | until their build ends | the same |
| A covered sstable that disappeared from the disk | until its range is reconciled ([section 9.3](05-BUILDS-LIFECYCLE.md)) | incomplete |
| A datacenter being populated by `nodetool rebuild`, before the rebuild | as for base reads ([section 10.6](06-READ-PATH.md)) | no |
| Sorted queries: an update moved the row to a sort position that is on a later page ([section 10.4](06-READ-PATH.md)) | until the index of the replica searched has been refreshed; a page that covers the new position before that misses it | no |
| Rows the operator actions of [section 7](04-WRITE-PATH.md) resurrected in the base table | until the shard is rebuilt | no |
| The purge ran with a clock far ahead ([section 7](04-WRITE-PATH.md)) | until the shard is rebuilt | no |
| A client-chosen `nowInSec` in the past (protocol v5) | rows the purge pass already reduced to tombstones | no |

**Consequences by path.**

| Path | A row is missed when |
| :--- | :--- |
| Unsorted filter | **every** replica of the consistency level misses it. After a `QUORUM` write, a `QUORUM` query finds the row once the refresh lag has passed on **every** replica that holds it: at least one of them is contacted, and which one is not known. Exceptions: a write that waits as a refresh entry (a version tie, a loss to a late document, a failed memtable update), and rows that reached a replica only through a small repair or import, which are missing from its index until their build ends; two replicas can then miss the row together, in the second case with a warning |
| Unsorted filter with `degraded_index_reads` ([section 10.5](06-READ-PATH.md)) | the replicas left after lowering the level of a range miss it; a client warning says so |
| Any search-verb query | the **one** replica searched for its range misses it, at every consistency level; for a sort with `sort_searches_quorum`, every replica of the consistency level, as for an unsorted filter, within one page. This is weaker than OpenSearch, where every in-sync copy holds every acknowledged write. An incomplete range is searched on a complete replica when there is one ([section 10.4](06-READ-PATH.md)); when every replica is incomplete the query answers with a warning, or fails with `"strict": true` |
| Sorted query, BM25, vector: the fetch | the replicas of the fetch do not return the row at the statement's level. At `ONE` and `LOCAL_ONE` the row is read from **the replica that supplied the entry**, so one replica having the row is enough; another replica is asked, and may miss it, only when that one does not answer |
| Sorted query | also when a write moved the row to an earlier position and the refresh has not shown it yet: the row is dropped where the index still puts it, and lies before the cursor afterwards. A row moved to a later position is returned at once when that position is on the page being built; otherwise a later page finds it only if the index of the replica searched has been refreshed before that page ([section 10.4](06-READ-PATH.md)). A client that pages faster than the refresh can miss a row that matched all the time |
| Sorted query | also when more than `max_recheck_rows` documents without a sort key, or more than `max_recheck_bytes` of them, lie in the ranges of a replica (cut at the root because they bypassed `max_document_bytes`, `max_parsed_values` or, with more than 100 cuts, the other limits; or rejected by Lucene, [section 6.6](04-WRITE-PATH.md)): the range is incomplete for that query, on every replica, until they are rewritten |
| BM25 | also when the document is a placeholder ([section 6.5](04-WRITE-PATH.md)), with a client warning. A text cut at `max_analyzed_tokens` is found by its indexed tokens only, and ranked on them ([section 14.1](07-SEARCH.md)) |
| Vector | also when the graph search does not reach it (recall below 1 is inherent), when more rows than a search reads have almost the same vector, when the document is a placeholder whose vector has changed, or when its vector changed, between the write and the refresh that shows the new document ([section 14.2](07-SEARCH.md)) |
| Hybrid | a row that one side misses, for a reason of the two rows above, comes with the rank of the other side only, or not at all when that side does not have it among its candidates. When one side cannot be searched the query fails ([section 14.3](07-SEARCH.md)) |

- A guardrail, a size limit or a deadline never shortens a result silently: every answer of a replica states the
  position up to which it is complete, and the query continues from there or fails with its reason.
- `expr` together with restrictions on other columns is rejected above `ONE`, point reads included: replicas could
  each drop a version of the row that the merged row satisfies.
- Sorts search as many replicas as the level asks, and merge entries by key, with the setting `sort_searches_quorum`,
  at that many times the search work. `"consistency": "all_replicas"` in the expression is a later option that does the
  same for one query, and for the other queries of the search verb.

**Rows returned twice, or out of order.**

| Path | Twice | Out of order |
| :--- | :--- | :--- |
| Unsorted filter | never: one entry per key, merged by token, and pages start after the last key | never: token order |
| Sorted query | never in a page. Across pages, when the row's sort value moved past the cursor after it was returned | never in a page: the order is computed from the rows fetched. A row whose indexed value is stale can appear on a later page than its value deserves, or not at all. Strings that share their first `sort_key_bytes` bytes are ordered by token, then key |
| BM25 | never: one page | scores use the statistics of the node that is searched ([section 14.1](07-SEARCH.md)) and the indexed version of the document, so the order of close scores differs between replicas and runs |
| Vector | never: duplicates of a key are removed | the similarity is recomputed from the fetched row; only the choice of the K rows is approximate |
| Hybrid | never: a row in both lists is returned once | the order is that of the ranks, which move with the two reasons above ([section 14.3](07-SEARCH.md)) |
| `json_index_count`, aggregations | never: each range is counted by one attempt on one replica | they are approximate: stale and late entries count until corrected, and a count estimates the documents that its index cannot decide on beyond `max_recheck_rows`, with a warning; expired rows do not count ([section 11](06-READ-PATH.md)) |

Pages are not a snapshot. Filter queries do no read repair, because their range reads are grouped by replica
([section 10.3](06-READ-PATH.md)).

### 3.3 Why the index is not attached to sstables

This is the founding choice of the design; the rest follows from it. A full comparison with SAI is in
[COMPARISON-SAI.md](COMPARISON-SAI.md).

An index attached to sstables has one index per sstable and shares its life: it is written when the sstable is
written and deleted with it. Every compaction therefore builds the index of its output again, although **a compaction
does not change the content of the table**: it moves the same rows into other files. The work is paid:

- once for every level or tier a row passes through, for the whole life of the row;
- again by every operation that rewrites an sstable: major compaction, `garbagecollect`, scrub, `upgradesstables`,
  relocation between disks, cleanup of an sstable that holds ranges the node no longer owns, and anticompaction of an
  sstable that straddles the repaired ranges;
- in proportion to the cost of indexing one row. For a JSON document that is one entry per path and per array
  element, not one per column; for a vector it is an insertion into a graph, one of the most expensive index
  structures.

In this design a document is indexed once per **change**; the merges of the index then copy what was indexed, without
indexing it again. Sstable compaction does no index work: it only records which sstables replaced which in the
journal ([sections 8.4](04-WRITE-PATH.md), [9.3](05-BUILDS-LIFECYCLE.md)). What the index needs from compaction, it
does itself and on its own schedule:

- **It holds what compaction would give it.** Each index document carries the write timestamp, the TTL and the
  deletion time of its JSON cell ([sections 4.2](02-DOCUMENT-MODEL.md), [6.2](04-WRITE-PATH.md)). The index resolves
  last-write-wins with Cassandra's rules, and asks the base row in the few cases it cannot decide. It keeps
  tombstones for a retention of its own (3 hours by default, never more than `gc_grace_seconds`), marks a write
  admitted over a purged deletion as late and lets the base row decide it, and purges them itself
  ([section 7](04-WRITE-PATH.md)). Cassandra's compaction adds no information the index lacks: the two are
  orthogonal. The exceptions are the operations that drop data the base table should have kept, listed in section 7;
  they need a rebuild of the range.
- **It has one version per key.** A shard keeps the newest version of a document and removes the older one when it
  applies the write. A query does not have to merge the answers of many sstables and reconcile their versions.
- **Its own compaction is sized for the index**, not for the table: Lucene merges segments by copying postings and
  columns, without parsing a document again; segment sizes, the number of segments and the rate of merges are chosen
  for query speed ([section 8](04-WRITE-PATH.md)). The table can use any compaction strategy, and change it, at no
  cost for the index ([section 8.2](04-WRITE-PATH.md)).
- **Vector graphs are untouched by merges** of the other fields and by sstable compaction. They are compacted by
  their own rule, by rebuild as SAI does, but only when the store's tiers or dead vectors call for it
  ([section 14.2](07-SEARCH.md)).

The price is a second lifecycle. The index must learn by itself what an sstable-attached index gets for free: which
sstables a flush, a stream or an import brought ([section 9.3](05-BUILDS-LIFECYCLE.md)), what was truncated or
dropped, and where it stood before a crash; this is what the journal, the builds and the hooks of
[section 13](10-PROJECT.md) are for. Data that arrives by streaming or import (bootstrap, repair, `nodetool import`)
is indexed after it arrives, in the background, and its ranges are reported until then; an attached index receives
its files with an sstable streamed whole, and builds them while the stream is written otherwise. The design accepts
this cost: it is paid when data moves between nodes, much less often and on much less data than compaction, in
exchange for not paying on every compaction, which never stops.
