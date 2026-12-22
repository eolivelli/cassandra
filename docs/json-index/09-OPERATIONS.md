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

# JSON index design: format versions, settings and operations

Part of the JSON index design (draft 9): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 19, 20, 21; section numbers are shared by all the documents.

## 19. Format versions and upgrades

The index is node-local: its files are never streamed or read by another node. The on-disk format concerns one
node at a time. What crosses nodes (the query grammar, the fingerprint, the search verb and its entries, sketches,
failure reasons, response parameters, the build record) is versioned separately and gated as
[section 5.2](03-CQL.md) says.

### 19.1 The libraries

**Lucene.** The index uses the Lucene 9.8 of this fork, the same jars as SAI. There is no private copy, no extra
artifact and no build step.

- Everything that touches Lucene types sits behind the `ShardEngine` interface
  ([section 3](01-ARCHITECTURE.md)). A test fails when a class of the index outside the
  engine package uses `org.apache.lucene`.
- The index's own formats (the `_pk` postings format and the version doc values format) are registered by SPI in
  this fork's `META-INF/services` files, under names that start with `JsonIndex`: they live in the same registry as
  the codecs SAI uses. The `dtest-jar` needs a change for that ([section 13](10-PROJECT.md), C36).
- Lucene is shared inside the JVM, so the index changes no process-wide state of it: no default query cache or
  caching policy set on `IndexSearcher`, no system property of `MMapDirectory`. It sets what it needs on its own
  writers, searchers and directories.
- **While the fork's Lucene stays at 9.8 there is no format question.** A Lucene upgrade in this fork is a planned
  step for the index (section 19.4), not a dependency bump: a test compares the Lucene version of the build with the
  one the index was released with, and fails when they differ.

**jvector** is shared with SAI too. The vector stores ([section 14.2](07-SEARCH.md)) pin the jvector file version they
write and use constructors that jvector marks deprecated, so a jvector upgrade made for SAI can change or drop what they
need. Tests open and write every file version in use and run at every jvector upgrade; when they fail, the upgrade
needs the same step as a Lucene upgrade.

### 19.2 The format version

`major.minor`, starting at `1.0` at the first release. It covers the journal, the document model, the Lucene codec
and the index's own per-field formats, and the analyzer implementations.

**The vector stores are not part of it.** They have a `major.minor` version of their own, which covers their files and
the jvector file version, is recorded in the manifest of each store ([section 14.2](07-SEARCH.md)) and is frozen at the
release that ships vector search. Format `1.0` of the index only reserves the fields that documents need for vectors
([section 4.6](02-DOCUMENT-MODEL.md)).

- **Recorded** in the header of the journal, which any release can read: the format the node **writes** for the table;
  and with each generation and each shard's commit: the format it was written in. The journal also records the Lucene
  major that **created** each shard.
- **The format written never changes by itself.** A node writes the format its journal records, whatever release it
  runs. A new journal records the highest format of the release that creates it.
- The index's own per-field formats keep a reader for their previous version.
- A generation records the version of the analyzers it was built with; its index and its queries use that version.

### 19.3 The first release

There is one format, `1.0`, and no command to change it. The first release contains what a later format needs from
it: the version header, the format recorded per node, generation and shard, and this check:

- **A node that finds a format it cannot read starts**, with its base tables serving and its JSON indexes disabled
  as by the kill switch, an error in the log and a metric. It does not write to that journal or to those files. The
  operator either rolls forward, or asks for a rebuild in the format the node writes. A node never refuses to start
  for an index and never rebuilds a dense node silently.
- Sstables written or compacted meanwhile are unknown to the journal when a release that reads it is back: they
  are pending ([section 9.3](05-BUILDS-LIFECYCLE.md)), and after a compaction of the large sstables that is close to
  a full build.
- The release that ships vector search makes the same check on each store: one it cannot read disables its vector index
  on the node, and nothing else.
- `storage_compatibility_mode` plays no part: it separates the 4.x and 5.x lines only. The one rule that uses it is
  that a JSON index cannot be created before 5.

**The first JSON index is itself a point of no return** for the release that introduces the feature
([section 2](01-ARCHITECTURE.md)): the rollback procedure is in section 21.

### 19.4 A later format

The first release with a second format, or with a newer Lucene, brings the command `upgrade_format` and the rules
below. None of it is in the first release.

| Change | What a node does when the new format is enabled |
| :--- | :--- |
| **Minor**: new optional field, new journal record | nothing. The old release reads what the new one writes as long as the format written is the old one |
| **Codec change** (a newer Lucene) | the shard's writer is reopened with the new engine. New segments are written with the new codec beside the old ones, and merges migrate the rest: no rebuild, no second copy. Verified by experiment with a newer Lucene and `backward-codecs` on a 9.8 index |
| **Schema major** (a field changes schema or encoding, an analyzer changes its tokens) | a new generation, a group of nodes at a time ([section 9.4](05-BUILDS-LIFECYCLE.md)) |
| jvector file format (the version of the vector stores, not of the index) | new segments are written in the new format; compaction rewrites the old ones |

**Upgrading Lucene.** Lucene N reads what N-1 wrote but cannot keep writing the old format, and N-1 cannot read what
N wrote. A node that started writing with N could not be rolled back. So the release that upgrades Lucene ships
**both**:

- the new Lucene, for SAI and for the index once the upgrade is confirmed;
- the **previous Lucene as a relocated copy**, its packages renamed (for instance to
  `org.apache.cassandra.index.json.lucene98`), behind the same `ShardEngine` interface. The index keeps using it
  until the operator confirms. It receives bug fixes only and is removed one release later.

Relocation does not change the files: codecs and formats are looked up by their SPI name, not by their Java package.
Verified by experiment: an index written by a relocated 9.8 is opened and written by a plain 9.8, and back. What that
step has to respect, found by the same experiment and in the 9.8 jars:

| Part of the jars | Rule |
| :--- | :--- |
| Classes under `META-INF/versions/` (19, 20 and 21 in 9.8) | relocated too, and `Multi-Release: true` kept: as built by the default tooling the jar fails on JDK 21 |
| Class names held in strings (the memory-mapping provider, the vectorization provider and its list of allowed callers) | relocated too |
| Service files | renamed and rewritten; those of the three jars that have the same name are concatenated. The index's own formats are registered under the relocated names as well |
| Resources (stop word lists) | moved with their package |
| `module-info` | dropped |
| System properties of Lucene | renamed by the relocation: one more reason to set everything through the API |
| Licences and security | the jar carries Lucene's LICENSE and NOTICE and has its own entry in the dependency scan, since a renamed package hides it |

Two copies of Lucene can live in one class loader because no class name is shared; in the in-JVM tests each instance
has its own class loader and loads both.

**Confirming the upgrade.**

1. Upgrade the binaries, one node at a time. Each node keeps writing the format of its journal, with the previous
   engine when the codec differs. Any node can be rolled back.
2. **Point of no return: `nodetool json_index upgrade_format`.** It is refused unless every node of the cluster runs
   a release that supports the target, checked on the cluster's minimum version, which must be known. It records the
   target as the cluster-agreed format; each node then switches its journal and acts as the first table says.

| Question about the agreed format | Rule |
| :--- | :--- |
| Where it is | a distributed system table of its own with one row for the cluster: it is not a property of a table, unlike the build record |
| No row | the oldest format that the release still writes: a cluster just upgraded must keep writing what the previous release reads. A cluster whose first JSON index is created on the new release writes the row then, with the highest format every node supports |
| Consistency | written at `EACH_QUORUM`. Nodes read it at `LOCAL_QUORUM` when they start and once a minute |
| A node that was down | reads it when it starts |
| It cannot be read | the node keeps the format of its journal. A joining node, which has no journal, retries before it creates a shard: the base table does not wait for the index |
| Rolling back afterwards | `upgrade_format --revert <version>` rewrites the row when every node can read the target. A node whose files are newer than the agreed format disables its JSON indexes and is rebuilt on request |

- **Matching while nodes differ.** The coordinator's matcher uses the analyzer version of the agreed format.
- **Supported paths.** A release reads the formats of the releases it can be upgraded from; skipping a release is
  possible when both write formats the new one reads, which is the case inside one Lucene major. The format command
  for A→B must have run, and its schema-major builds must be finished, before the upgrade to C.
- **Lucene majors.** Lucene refuses an index **created** two majors back, whatever was merged since: a shard is
  rebuilt in the background before a second Lucene major is adopted. `IndexWriter.addIndexes` refuses indexes
  created by different majors, so two adjacent shards whose created majors differ are **not merged**
  ([section 3.1](01-ARCHITECTURE.md)): the merge is skipped and reported until the older one has been rebuilt.

## 20. Settings

Every limit and budget is configurable, except the constants listed at the end of this section.

- **Frozen in the index options** at `CREATE INDEX` (they shape documents or validation; every node must agree):
  changing one is a new index.
- **Node-wide**, in `cassandra.yaml` under `json_index`. The column "Change" says how:
  - `restart`: read at startup;
  - `runtime`: also `nodetool json_index set <setting> <value>`, which changes the running node only, as other
    runtime settings do; the yaml value is back after a restart;
  - `override`: as `runtime`, and in addition per table with `nodetool json_index set <table> <setting> <value>`.
    The table's value is persisted in the node's journal and wins over the node-wide one. **No other setting has a
    per-table value.**
- **What is in force.** The settings virtual table shows the yaml section and the runtime changes, which are
  written to `Config`; the virtual table of the index shows the overrides of each table on that node. An override
  belongs to one node: a replaced node, or one that lost its journal, starts without it.
- The section is shipped commented out: an older release refuses to start when it finds it.
- A test checks that every setting of the code is in these tables, with the same default.

**Frozen in the index options**

| Setting | Default |
| :--- | :--- |
| `sort_paths`, `dedicated_paths` | none |
| `max_paths` | 200 undeclared dedicated paths per shard; 0 to 1,000 |
| `max_exact_bytes` | 1024; 64 to 8,192 |
| `sort_key_bytes` | 256; 16 to 1,024 |
| `max_document_bytes`, `max_depth`, `max_properties`, `max_array_length`, `max_path_length`, `max_number_length`, `max_indexed_values`, `max_analyzed_tokens` | [section 4.5](02-DOCUMENT-MODEL.md), with their ranges. A text over `max_analyzed_tokens` is accepted and cut; the others reject the document |
| path index: `path`, `index_analyzer`, `query_analyzer`, `sortable` | [section 5.1](03-CQL.md) |
| vector index: `dimension`, `similarity_function`, `source_model`, `maximum_node_connections`, `construction_beam_width`, `pq_code_bytes`, `traversal_codes` (`memory` by default, or `disk`) | [section 14.2](07-SEARCH.md) |

**Node-wide: shards and write path**

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `allow_create` | false | runtime | consent of the operator, read only by the coordinator of a `CREATE INDEX` of this type ([section 2](01-ARCHITECTURE.md)) |
| `disabled_on_startup` | false | restart | the kill switch, on at startup ([section 8.2](04-WRITE-PATH.md)) |
| `shard_target_size`, `shard_target_documents` | 64 GiB, 200 million | override | split at 1.5 to 2.5 times the target |
| `shard_relocation_imbalance` | 30% | runtime | between data directories |
| `max_shards_per_node` | heap / 256 MB | restart | checked when shards are created by a split or by the start of a generation. Counts the shards above an eighth of `shard_target_size`: the others cost little. Existing shards are always opened and a new index always gets its initial shards |
| `max_indexed_tables`, `max_path_indexes_per_table` | 32, 32 | runtime | guardrails, checked by the coordinator of `CREATE INDEX` |
| `indexer_threads` | cores / 4, at least 2, at most 32 | restart | shared round-robin by tables, then by shards |
| `commit_threads` | the larger of data directories × 2 and cores / 4, at most 16 | restart | a flush commits every shard of the table |
| `queue_space` | 1/32 of the heap, at most 2 GiB | restart | live writes. Every table is guaranteed an equal share of half of it and competes for the other half ([section 6.3](04-WRITE-PATH.md)) |
| `admission_high_mark`, `admission_replica_mark` | 60%, 85% | runtime | pressure of a shard above which a coordinator, then a replica, refuses client writes |
| `admission_pressure_ttl` | 1 s | runtime | how long a coordinator remembers the pressure a replica reported |
| `refresh_queue_space` | 1/128 of the heap | restart | refresh entries |
| `refresh_share` | 10% | runtime | of indexer time, for refresh entries while live writes wait |
| `gap_flush_min_interval` | 1 minute | runtime | between two flushes asked to close a gap ([section 6.5](04-WRITE-PATH.md)) |
| `build_queue_space` | 1/32 of the heap | restart | builds, streams, reconcile, placeholders |
| `build_share` | 20% of indexer time | runtime | 50% for a shard whose range is not indexed; what live writes leave idle is always lent to builds |
| `indexing_buffer_space` | 1/16 of the heap | restart | Lucene indexing buffers of all shards |
| `version_map_space` | 1/64 of the heap | restart | reaching a shard's share forces its refresh |
| `flush_wait_timeout` | 30 s | runtime | then the sstable is pending for the shards behind; also the longest wait for a journal record |
| `shard_stall_timeout` | 120 s | runtime | time observed by the detector without progress: the shard is failed. A pause of the process does not count (section 21.2) |
| `shard_rebuild_max_attempts`, `shard_rebuild_backoff` | 3, 1 minute | runtime | the back-off doubles at each attempt, up to 1 hour ([section 6.6](04-WRITE-PATH.md)) |
| `enable_rebuild_percent` | 50 | runtime | at `enable`, the pending share of the table above which the shards are rebuilt instead ([section 8.2](04-WRITE-PATH.md)) |
| `max_startup_placeholders` | 5 million | runtime | per shard; beyond, it is rebuilt at startup ([section 6.5](04-WRITE-PATH.md)) |
| `min_free_space` | the larger of 5% of the disk and `max_segment_size` × `merge_threads` | runtime | per data directory: builds pause below twice this, the shards of the directory below it ([section 6.6](04-WRITE-PATH.md)) |
| `journal_file_size` | 16 MiB | restart | size at which a journal file is replaced, and of the spare file kept for a full disk ([section 9.3](05-BUILDS-LIFECYCLE.md)) |
| `orphan_retention` | 1 day | runtime | how long directories that the journal does not name are kept ([section 9.3](05-BUILDS-LIFECYCLE.md)) |
| `max_mapped_files_percent` | 80 | runtime | of `vm.max_map_count`; beyond, no shard is created, split or built ([section 12](05-BUILDS-LIFECYCLE.md)) |
| `max_unindexed_percent` | 25 | runtime | beyond, the table's indexes are not queryable on the node |
| `refresh_interval_ms`, `refresh_min_bytes`, `refresh_max_interval_ms` | 1000, 1 MiB, 5000 | override | raise the interval on dense nodes with many updates ([section 18.1](08-SCALABILITY.md)) |
| `refresh_wait_max_requests` | 1024 | runtime | parked `"refresh": "wait_for"` requests; each waits at most `refresh_max_interval_ms` |
| `index_gc_grace` | 3 hours | override | the live `gc_grace_seconds` when that is lower |
| `truncate_marker_timeout` | 1 hour | runtime | |

**Node-wide: merges, builds, purge**

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `merge_threads` | cores / 4, at least 2, at most 16 | restart | smallest merges first, one slot reserved for them; round-robin over tables |
| `merge_throughput` | per data directory: 400 MiB/s, or 100 MiB/s when `disk_optimization_strategy` is `spinning` | runtime | its own limiter. Set it to what the disk sustains: a SATA SSD does not reach the default |
| `merge_live_share` | 60% | runtime | of the rate, guaranteed to merges of live indexing; the rest to builds, splits, relocations and rebuilds. A share that is not used is lent |
| `max_merge_backlog_segments` | 100 | runtime | per shard: above, live merges take the share of builds; above 1.5 times, admission closes ([section 6.7](04-WRITE-PATH.md)) |
| `max_segment_size` | 5 GiB | restart | |
| `deletes_percent_allowed` | 20 | override | 5 to 50 |
| `build_threads` | cores / 4, at least 2, at most 16 | restart | node-wide pool of the threads that scan the base table. A build divides the token range of a shard into sub-ranges, so several threads can work on one shard ([sections 6.6](04-WRITE-PATH.md), [9.1](05-BUILDS-LIFECYCLE.md)) |
| `build_window_bytes` | 2 GiB | runtime | data scanned between two commits of a build; also the largest sstable that is referenced while it is pending |
| `bootstrap_index_wait` | 0 (no wait) | restart | longest time a first bootstrap waits for its index before it joins; never after a restart, never for a same-address replace ([section 9.2](05-BUILDS-LIFECYCLE.md)) |
| `generation_build_group_timeout` | 1 hour | runtime | a down node does not hold its group ([section 9.4](05-BUILDS-LIFECYCLE.md)) |
| `generation_build_max_failures_percent` | 10 | runtime | failed nodes of a group beyond which the build pauses |
| `large_import_percent` | 1 | override | added keys, in percent of the keys of the ranges they touch, beyond which an import makes them not indexed instead of incomplete ([section 9.2](05-BUILDS-LIFECYCLE.md)) |
| `purge_interval`, `purge_full_interval` | 10 minutes, 1 day | runtime | the incremental pass, the full pass |
| `purge_merge_threshold_percent` | 10 | runtime | purgeable share of a segment that makes it a candidate for a merge ([section 8.1](04-WRITE-PATH.md)) |
| `purge_max_clock_jump` | 10 minutes | runtime | a larger jump of the clock suspends the purge ([section 7](04-WRITE-PATH.md)) |
| `rebuild_marks_index_building` | false | runtime | [section 10.6](06-READ-PATH.md) |

**Node-wide: queries**

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `max_in_values`, `max_filter_properties`, `max_filter_depth` | 100, 64, 16 | runtime | coordinator. At most 1,000 for the first and 100 for the second ([section 5.3](03-CQL.md)). The depth counts nested `$and`, `$or`, `$not` |
| `logged_expression_max_bytes` | 1,024 | runtime | an `expr` value longer than this is cut in the slow query log and in the audit log: it can carry filter values and vectors |
| `filter_max_concurrent` | half of `concurrent_reads` | runtime | range reads with a JSON plan that run at once on the read stage; the next ones are parked without a thread ([section 10.3](06-READ-PATH.md)) |
| `max_docs_visited` | 10 million | runtime | per replica request of a range read; the request ends with a stop position and the coordinator continues |
| `max_rejected_candidates` | 10,000 | runtime | as above; at least 10 × the page; placeholders are not counted |
| `max_recheck_rows` | 1,000 | runtime | per replica request: placeholders and, for a sort, cut and rejected documents and superseded entries, read from the base table. Beyond it, placeholders make their slices not indexed, and cut and rejected documents make the range incomplete for the sort (sections [10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md), [10.6](06-READ-PATH.md)) |
| `count_max_rows` | 1000 | runtime | aggregates on the row path |
| `search_max_moved` | 2 | runtime | an attempt is moved for slowness only when at most this many are unanswered |
| `search_max_concurrent` | 2 × `search_threads` | restart | slots; a request costs the part of the node's ranges it covers, at least 1/8 slot. Vector requests are admitted by estimated cost instead ([section 14.2](07-SEARCH.md)) |
| `search_queue_timeout` | 250 ms | runtime | wait for a slot before the replica answers overloaded |
| `search_max_statements` | 128 | runtime | search-verb statements a coordinator runs at once |
| `search_threads` | cores / 2, at least 2, at most 32 | restart | the only threads that run search-verb requests; one request holds at most half |
| `search_max_limit` | 10,000 | runtime | largest `LIMIT + skip` of a sorted query, largest single request to a replica |
| `fetch_margin`, `fetch_window`, `fetch_min_time` | 10% (at least 10), 128, 500 ms | runtime | [section 10.4](06-READ-PATH.md); `fetch_window` also bounds the batches of completion reads |
| `search_space` | 1/32 of the heap | restart | all coordinator requests of the node |
| `search_merge_space` | 64 MiB, at most a quarter of `search_space` | restart | per coordinator request. A request reserves what it is expected to need (entries × entry size), not the maximum |
| `aggregation_space` | 64 MiB per replica request, at most a quarter of its node-wide limit of 1/32 of the heap | restart | reserved in the same way |
| `aggregation_timeout` | 60 s | runtime | `json_index_count` and `json_index_aggs`, instead of the range timeout; the timeout of the driver must match |
| `aggregation_max_concurrent`, `aggregation_max_queued` | 1, 16 | runtime | requests per node: running, waiting. Beyond, overloaded. 2 running is the largest value recommended |
| `aggregation_threads` | half of `search_threads` | restart | the part of the search threads that counts and aggregations may use |
| `aggregation_max_buckets` | 65,535 | runtime | per request, as OpenSearch |
| `verify_max_rows` | 1,000,000 | runtime | |
| `degraded_index_reads` | false | override | |
| `range_status_ttl` | 10 s | runtime | how long a coordinator remembers a range reported not indexed or incomplete ([section 10.6](06-READ-PATH.md)) |
| `gossip_status_max_bytes` | 48 KiB | runtime | beyond, `CREATE INDEX` of a JSON index is refused ([section 10.6](06-READ-PATH.md)) |

**Node-wide: vector search** (budgets are allocated only when a vector index exists)

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `vector_max_dimension` | 8,192 | runtime | guardrail |
| `vector_max_indexes_per_table` | 4 | runtime | guardrail |
| `vector_max_limit` | 1,000 | runtime | largest `LIMIT` of a vector sort |
| `vector_recent_space` | 1/32 of the heap | restart | recent graphs, those being frozen included, of all vector indexes. The largest is frozen when they pass half of it |
| `vector_codes_space` | half of (physical memory − maximum heap) | restart | code and id files locked in memory, off heap; beyond it files are mapped without a lock and an alert is raised; 0 disables locking |
| `vector_insert_queue` | 5,000 vectors | restart | per store. It holds positions in the vector log, 32 bytes each, inside `vector_recent_space`; what limits it is the cost of scoring it in every search |
| `vector_compaction_space` | 1/16 of the heap | restart | graph compaction by rebuild, bulk segments of builds, codebook training; a quarter reserved for small tiers |
| `vector_max_segment_vectors` | what `vector_compaction_space` allows: 3/4 of it / (387 bytes + `pq_code_bytes`) | restart | the setting can only lower it. 2.0 million at 1,536 dimensions with a 31 GB heap |
| `vector_pq_training_vectors` | 64,000 | restart | |
| `vector_compaction_dead_percent` | 20 | runtime | |
| `vector_build_threads` | cores / 2, at least 2, at most 16 | runtime | graph insertion and compaction, at a lower priority than indexing |
| `vector_search_threads` | 4 × cores, at most 128 | restart | sized for I/O |
| `vector_filter_space` | 1/64 of the heap | restart | filter bitmaps, node-wide |
| `vector_rerank_factor` | 1.0; 0.5 to 10 | runtime | multiplies the over-query of the beam and of the exact rerank; `rerank_factor` in the expression multiplies it for one query |
| `vector_segment_beam_min` | 64 | runtime | smallest beam per graph segment |
| `vector_filter_after_percent` | 25 | runtime | above this share of matches, search first and filter afterwards |
| `vector_scan_cost_ratio` | 80 with codes in memory, 1 on disk | runtime | cost of a graph node read divided by that of a score: decides between scanning the matches and the graph |
| `vector_max_visits` | 20,000 | runtime | graph nodes expanded per segment search, and at most 4 × the expected number |

**Constants, not settings.** The shard split factor (drawn between 1.5 and 2.5); one split, shard merge or
relocation at a time on a node; two indexer threads at most per serving shard, while a shard being built takes the
idle ones; the half of a range's data beyond which pending sstables are built by one range build; the lease of a node
in the build record (10 minutes, renewed every minute); in admission ([section 6.3](04-WRITE-PATH.md)), a third of
`flush_wait_timeout` as the pressure limit, more than half of the local replicas under pressure, and half of
`refresh_queue_space` for the stale keys of coordinators; 256 token slices per shard for the counts of placeholders;
512 tokens in a `$match` or BM25 text; 100 `_trunc` terms per document; 1,000 levels of nesting in any JSON the index
reads; as part of the format, the position gap of 100 between the elements of an analyzed array and the 8,192 bytes
beyond which an analyzed token is dropped; in the search protocol, the factors written in
[section 10](06-READ-PATH.md): 1.5 × the share with a floor of 32 entries, growth by 4, 3 × the median for a slow
attempt.

**Heap.** The budgets are the same fractions on every heap:

| | Share of the heap | 4 GB | 31 GB |
| :--- | :--- | :--- | :--- |
| `queue_space` + `refresh_queue_space` + `build_queue_space` | 7.0% | 128 + 32 + 128 MB | 992 + 248 + 992 MB |
| `indexing_buffer_space` + `version_map_space` | 7.8% | 256 + 64 MB | 1,984 + 496 MB |
| `search_space` + aggregations | 6.3% | 128 + 128 MB | 992 + 992 MB |
| **Index without vectors** | **21%** | 0.8 GB | 6.5 GB |
| `vector_recent_space` + `vector_compaction_space` + `vector_filter_space` | 10.9% | 128 + 256 + 64 MB | 992 + 1,984 + 496 MB |
| **Index with vectors** | **32%** | 1.3 GB | 9.9 GB |
| Memtables, at Cassandra's default | 25% | 1 GB | 7.8 GB |
| **Sum** | **46%, 57% with vectors** | 1.8, 2.3 GB | 14.3, 17.7 GB |

- Outside the budgets: reader state and live-document bitsets ([section 6.7](04-WRITE-PATH.md)), up to about 4 GB on
  the largest reference node while it builds a generation ([section 18.1](08-SCALABILITY.md)); and Cassandra's own
  requests in flight (10%) and repair sessions (up to 6%).
- **A startup check** adds the budgets, the memtables and the estimated reader state and bitsets of the shards it
  opens, logs the sum, and warns above 70% of the heap. It never refuses to start.

**Threads and effective values** on three machines:

| | Laptop: 4 GB heap, 8 cores, 1 directory | 31 GB heap, 16 cores, 1 directory | 31 GB heap, 128 cores, 4 directories |
| :--- | :--- | :--- | :--- |
| `indexer_threads`, `commit_threads` | 2, 2 | 4, 4 | 32, 16 |
| `merge_threads`, `build_threads` | 2, 2 | 4, 4 | 16, 16 |
| `search_threads`, of which `aggregation_threads` | 4, 2 | 8, 4 | 32, 16 |
| Index threads without vectors | 12 | 24 | 112 |
| `vector_build_threads`, `vector_search_threads` | 4, 32 | 8, 64 | 16, 128 |
| `max_shards_per_node` | 16 | 124 | 124 |
| `min_free_space` | 10 GiB or 5% | 20 GiB or 5% | 80 GiB or 5% |
| `search_merge_space`, `aggregation_space` per request | 32 MiB | 64 MiB | 64 MiB |
| Vectors per freeze, per segment (1,536 dimensions, one store per directory) | 10,000, 260,000 | 78,000, 2 million | 20,000, 2 million |
| `vector_codes_space` | half of the RAM beside the heap | the same | the same |

The pools without `vector_search_threads` can use every core at once, beside Cassandra's reads and compactions.
Builds, merges and graph construction run at a lower priority than indexing, and `vector_search_threads` mostly wait
for reads. The queues of a 128-core node hold a few seconds of writes with a 31 GB heap: raise the heap or
`queue_space` before adding indexer threads.

## 21. Operations

What an operator has to know, in one place; the runbook is written with the first release.

| Topic | Rule |
| :--- | :--- |
| Density | up to 1 billion documents per node with every query shape; the sizing rule is in [section 18.1](08-SCALABILITY.md) |
| Disk headroom | on each data directory: twice the shard being split (up to 160 GiB each) + `max_segment_size` × `merge_threads` + sstable compaction + the sstables kept while pending (at most `build_threads` × `build_window_bytes`). On a node that builds a generation: a second copy of the Lucene side (checked before the build starts; a build that runs out of space pauses). Vector stores: 1.4 × the live vectors ([section 14.2](07-SEARCH.md)), which covers dead vectors, logs and compaction outputs beside their inputs. Each retained snapshot that includes the index: up to a full copy of it |
| Memory | about 100 bytes of page cache per document for keys and versions; heap as section 20; for vectors [section 18.1](08-SCALABILITY.md). `RLIMIT_MEMLOCK` unlimited, or at least `vector_codes_space` |
| CPU during a generation build | live writes are indexed twice, plus the scan: start one only when the indexer threads are busy less than half of the time and live merges use less than half of `merge_throughput` |
| Alerts | section 21.1 |
| Incidents | section 21.2; the first answer to an incident caused by the index is `nodetool json_index disable`: the base table keeps serving reads and writes. `enable` afterwards |
| Overload | writes that a **replica** refuses become hints and arrive late in the base table as well, at the rate of `hinted_handoff_throttle`. Treat a sustained rate of refused writes as an alert: lower the write rate or add indexer threads. Set `max_hints_size_per_host`, which has no limit by default. If refusals last longer than `max_hint_window`, run a repair of the table |
| Bootstrap, replace | the node serves the base table when streaming ends; its ranges are reported not indexed until built. Add or replace the next node of the same ranges only when `nodetool json_index status` shows no range not indexed. Apply the per-table overrides again on a replaced node |
| Snapshots | an ordinary snapshot, and every automatic one (truncate, drop), holds sstables only. `nodetool snapshot --with-json-index` includes the index ([section 12](05-BUILDS-LIFECYCLE.md)). Merges soon rewrite what a snapshot links, so a retained one grows to a full copy of the index: its size is in `listsnapshots` |
| Restore | node stopped, `json_index/` deleted in every data directory, then sstables and index files, the index journal included, of the same snapshot on the same token layout, with the index not dropped since: no build. After a restore of the whole cluster without index files, index queries fail until the builds end. Sstables alone, or another layout: they are pending and their ranges are not indexed until built. `nodetool refresh` and `import`: not indexed when the import is large, a warning when small. Sections [9.2](05-BUILDS-LIFECYCLE.md), [12](05-BUILDS-LIFECYCLE.md) |
| Offline tools | they never open the index (it is inert outside daemon mode). Prefer `nodetool scrub` and `upgradesstables`, whose rewrites the journal records. After `sstablescrub`, `sstableupgrade` or `sstablesplit` the rewritten sstables are unknown and are built again: the ranges are not indexed for about the time of a full build, one node at a time |
| Rolling restart | at most one node of a range at a time, as for the base table; restarting during a generation build is safe: the lease is taken again |
| Upgrade | binaries, one node at a time. The first release has one format and nothing to confirm; later formats: section 19.4 |
| Rollback to a release without the index | with all nodes up: drop the JSON indexes; check that the schema agrees and that no node lists them; **remove the `json_index` section from every `cassandra.yaml`** (an older release refuses to start with it); then the binaries, one node at a time. A node that was down during the drop still has the index in its schema: start it on the new release first, or on the older one with the system property that ignores unknown index classes (`cassandra.index.unknown_custom_class.ignore`) |
| Whole-table counts and aggregations | one at a time per node; set the driver's request timeout to `aggregation_timeout` |
| Moving the index | `nodetool json_index relocate` |
| Security | the index adds no permission: `SELECT` on the table is enough for `expr`. `nodetool json_index` needs the JMX permissions of any operator command. The virtual tables show path names, which come from user documents, to whoever may read them. Long expressions are cut in the slow query and audit logs (`logged_expression_max_bytes`) |

### 21.1 Metrics and alerts

Table metrics are under `type=JsonIndex` with keyspace and table; node metrics have no table. A test checks that
every metric of this section exists. The thresholds are the starting point of the operator's alerts.

| Metric | Type | Scope | Meaning | Alert |
| :--- | :--- | :--- | :--- | :--- |
| `QueueDelay` | timer | table | time of a write between enqueue and apply | p99 over 10 s for 5 minutes |
| `QueueUsedPercent` | gauge | node, table | share of `queue_space` in use | over 80% for 5 minutes |
| `RefreshLag` | gauge | table | age of the oldest write not visible | over 30 s for 5 minutes |
| `WritesRefusedByCoordinator`, `WritesRefusedByReplica` | meter | table | admission | any sustained; by replica: at once |
| `EntriesDropped`, `Gaps` | meter, gauge | table | writes that left a gap; shards that have one | any gap older than 15 minutes |
| `PendingSSTables`, `PendingSSTablesAge` | gauge | table | sstables not indexed yet, age of the oldest | age over 1 hour outside a bootstrap |
| `UnindexedPercent` | gauge | table | share of the node's tokens not indexed | over 0 for 1 hour; over 20 at once |
| `FailedShards`, `ShardsNeedOperator` | gauge | table | failed shards; shards that no longer retry | over 0 for 30 minutes; over 0 at once |
| `Placeholders`, `RecheckDocuments` | gauge | table | documents to refresh; documents always checked against the row | placeholders not falling for 1 hour |
| `FlushWaitsExpired` | meter | table | flushes that did not wait for every shard | more than 1 per hour |
| `ShardCommitTime` | timer | table | commit of one shard | p99 over 5 s |
| `JournalWriteFailures`, `JournalCopies` | meter, gauge | table | records that could not be written; good copies (2 normally, 0 = unavailable) | any; below 2 for 1 hour, 0 at once |
| `OrphanedDirectories` | gauge | table | directories the journal does not name | over 0 |
| `PurgeSuspended`, `GenerationBuildPaused` | gauge | table | a clock jump; too many failed nodes | 1 at once |
| `MergeBacklogBytes` | gauge | node | bytes of the merges waiting | growing for 6 hours |
| `BuildProgress`, `BuildStalled` | gauge | table | share done; seconds without a new window | stalled over 30 minutes |
| `FreeSpaceMargin` | gauge | directory | free space minus `min_free_space` | below 20% of `min_free_space`; below 0 at once |
| `BudgetUsedPercent` | gauge | node, budget | each heap budget of section 20 | over 95% for 15 minutes |
| `ReaderStateBytes`, `LiveDocsBytes` | gauge | node | heap outside the budgets | sum with the budgets over 70% of the heap |
| `MappedFiles` | gauge | node | mapped index files, beside `vm.max_map_count` | over 70% of the limit; at `max_mapped_files_percent` splits and builds are refused |
| `QueriesFailed` | meter | table, reason | one per failure reason | any reason above 1% of the queries |
| `IncompleteAnswers` | meter | table | answers that carried an "incomplete" warning | sustained outside a build |
| `ActiveSearches`, `SearchesRefused` | gauge, meter | node | running searches; requests over the concurrency limit | refused sustained |
| `Disabled`, `UnreadableFormat` | gauge | node, table | the kill switch; a format this release cannot read | 1 for 1 hour; 1 at once |
| `VectorCodesUnlockedBytes` | gauge | table | codes and ids not locked in memory, per vector index | over 0 |
| `VectorBulkLogVectors`, `VectorRowsRejected` | gauge, meter | table | vectors of a build not in a segment yet; rows rejected for their vector | not falling for 1 hour; any sustained |
| `VectorSearchLimited`, `VectorSegmentsSearchedAgain` | meter | table | searches stopped by the visit limit or the deadline; second searches of a segment | above 1% of the vector queries; no alert |
| `VectorQueue`, `VectorDeadPercent`, `VectorCompactionBacklog` | gauge | table | per vector index | queue full for 5 minutes; dead over 30%; backlog growing for 1 day |

### 21.2 Incidents

| Incident | Seen in | What to do |
| :--- | :--- | :--- |
| The node dies, or restarts in a loop, because of the index | the log names the index; heap exhaustion while shards open | start with `json_index.disabled_on_startup: true`: no shard is opened. Correct the cause (heap, `shard_target_size`, the number of tables), then `enable` |
| Heap pressure | `BudgetUsedPercent`, `ReaderStateBytes`, `LiveDocsBytes` | raise `refresh_interval_ms`; fewer dedicated paths or larger shards for reader state; a larger heap |
| A slow disk | `ShardCommitTime`, `FlushWaitsExpired`, `PendingSSTables` | nothing fails by itself: flushes leave sstables pending. Lower `merge_throughput`; replace the disk |
| A full disk | `FreeSpaceMargin` | builds and splits pause by themselves, then the shards of the directory, with a gap; the base table goes on ([section 6.6](04-WRITE-PATH.md)). Clear the snapshots that include the index, add space, or give the index's space back on this node with `nodetool json_index disable --drop-data`: `enable` then rebuilds ([section 8.2](04-WRITE-PATH.md)) |
| **A dead index disk** | `FailedShards`, disk failure policy | the sstables of those tokens were on the same disk, so the base rows are gone too. Replace the disk or the node **and repair**, as for the base table. The lost ranges are reported not indexed until the rebuild of their shards has ended ([section 6.6](04-WRITE-PATH.md)): the index then holds what the base table of the node holds. The repair is needed for the base table; what it streams is reported incomplete until indexed ([section 9.2](05-BUILDS-LIFECYCLE.md)) |
| A long GC pause, a suspended machine | the stall detector logs the pause | nothing to do: the detector adds only the intervals between its own ticks, each counted at most twice its period, so a pause of minutes does not fail the shards |
| A query that costs too much | the virtual table of running index queries: expression (truncated), age, phase, documents visited | every query ends at its deadline. Lower `aggregation_timeout` or `max_docs_visited`; `disable_reads` ends the running searches of a table on the node and refuses new ones |
| A build that does not advance | `BuildStalled` | `builds` shows the reason: paused, no space, a group that waits. `resume`, or free the space |
| An abandoned generation build, a rack that is down during one | the build record: leases expired, group not finished | the next group starts after `generation_build_group_timeout`; a node that was down builds when it returns; `builds start --force` builds one node now. A record paused by failures needs `builds resume`. To give up: `builds cancel`, which deletes the unfinished generation on every node, or drop the path index |
| The purge is suspended | `PurgeSuspended` | correct the clock, then `nodetool json_index resume_purge` |
| Schema disagreement | `QueriesFailed` with the fingerprint reason | the base table's rule: resolve the disagreement; no action on the index |
| A shard in "needs operator" | `ShardsNeedOperator` | `verify` tells corruption from an environment problem; correct the disk or the space, then `rebuild` with the shard's token range. The range is served by the other replicas meanwhile |
| Sustained overload | `WritesRefusedByCoordinator`, `QueueDelay`, `Gaps` | the overload rule of section 21; gaps repair themselves when the load falls |
| Mapped files near the limit, splits refused | `MappedFiles` | raise `vm.max_map_count` to Cassandra's recommended value (1,048,575) |
