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

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 19, 20, 21; section numbers are shared by all the documents.

## 19. Format versions and upgrades

The index is node-local: its files are never streamed or read by another node. The on-disk format concerns one
node at a time. What crosses nodes (the query grammar, the fingerprint, the search verb and its entries, sketches,
failure reasons, the build record) is versioned separately and gated as [section 5.2](03-CQL.md) says.

**The index has its own Lucene.** A separately built artifact contains Lucene `core`, `analysis-common` and
`backward-codecs` under a versioned package (`org.apache.cassandra.index.json.lucene98`), and the index is
compiled against it, behind the `ShardEngine` interface.

- Package names never change between releases; SAI can move to another Lucene independently, and the index is not
  forced to follow.
- Relocation does not change the files: codec and format names are looked up by their SPI name, not by Java
  package. Verified by experiment: an index written by a relocated 9.8 is opened and written by a plain 9.8, and
  back.
- Packaging rules found by the same experiment: classes under `META-INF/versions/` must be relocated too (as
  built by the default tooling the jar fails on JDK 21); Lucene's system properties are renamed by the
  relocation, so the index sets what it needs through the API; the artifact carries Lucene's LICENSE and NOTICE,
  has its own entry in the dependency scan, and security fixes to it are this project's to apply.
- The index's Lucene is upgraded only for a reason (security, a JDK, a feature the index needs), not with SAI's.
  Lucene 10 needs Java 21, which this fork does not require.

**Version.** `major.minor`, starting at `1.0` at the first release. It covers the journal, the document model,
the Lucene codec and the index's own per-field formats, the analyzer implementations, and the vector stores
(their files and the jvector file format: FusedPQ needs 6, the current is 7, the writers accept the version to
write). The journal records, per table, the **format the node writes**; each generation and each vector store
record theirs.

| Change | What the node does after the operator's command |
| :--- | :--- |
| **Minor**: new optional field, new journal record | nothing. The old release reads what the new one writes while the format written is still the old one |
| **Codec change** (a newer Lucene for the index) | the shard's writer is reopened with the new engine. New segments are written with the new codec beside the old ones, and merges migrate the rest: no rebuild, no second copy. Verified by experiment with a newer Lucene and `backward-codecs` on a 9.8 index |
| **Schema major** (a field changes schema or encoding, an analyzer changes its tokens) | a new generation, a rack at a time ([section 9.4](05-BUILDS-LIFECYCLE.md)) |
| jvector file format | new segments are written in the new format; old ones are rewritten by compaction |

- Only a **transition release** carries two engines: the old one frozen, receiving bug fixes only, and removed one
  release later.
- Lucene refuses an index **created** two majors back, whatever was merged since: the journal records the created
  version of each shard, and a shard is rebuilt in the background before a second Lucene major is adopted.
- The index's own per-field formats keep a reader for their previous version.
- **Analyzers.** A generation records the analyzer version it was built with; its index and its queries use that
  version, and the coordinator's matcher uses the version the format command agreed on while nodes differ.

**The format written never changes by itself.**

1. Upgrade the binaries, one node at a time. Each node opens its files as they are and keeps **writing the format
   recorded in its journal**, with the old engine when the codec differs. Any node can be rolled back.
2. **Point of no return: `nodetool json_index upgrade_format`.** It is refused unless every node of the cluster
   runs a release that supports the target, checked on the cluster's minimum version, which must be known. It
   records the target as the cluster-agreed format (in the same distributed table as the build records); each
   node then switches its journal and acts as the table above says. New indexes and joining nodes use the agreed
   format.
3. `storage_compatibility_mode` plays no part: it separates the 4.x and 5.x lines only, so it is not a point of
   no return for upgrades inside a line. The only rule that uses it is that a JSON index cannot be created before
   5.

- **A node that finds a format it cannot read** (a rollback after step 2, a skipped release) **starts**, with its
  base tables serving and its JSON indexes disabled as by the kill switch, an error in the log and a metric. The
  operator rolls forward, or asks for a rebuild in the format the node writes. A node never refuses to start for
  an index and never rebuilds a dense node silently. The first release already contains this check, and the
  journal header is readable by any release.
- **Supported paths.** A release reads the format of the releases it can be upgraded from; skipping a release is
  possible when both write formats the new one reads, which is the case inside one Lucene major. The format
  command for A→B must have run, and its schema-major builds must be finished, before the upgrade to C.
- **The first JSON index** is itself a point of no return for the release that introduces the feature ([section 2](01-ARCHITECTURE.md)).

## 20. Settings

Every limit and budget is configurable.

- **Frozen in the index options** at `CREATE INDEX` (they shape documents or validation; every node must agree):
  changing one is a new index.
- **Node-wide**, in `cassandra.yaml` under `json_index`, visible in the settings virtual table. Those marked
  *override* can be set per table with `nodetool json_index set`, at runtime, persisted in the node's journal.

**Frozen in the index options**

| Setting | Default |
| :--- | :--- |
| `sort_paths`, `dedicated_paths` | none |
| `max_paths` | 200 dedicated paths per shard |
| `max_exact_bytes` | 1024 |
| `sort_key_bytes` | 256 |
| `max_document_bytes`, `max_depth`, `max_properties`, `max_array_length`, `max_path_length`, `max_number_length`, `max_indexed_values`, `max_analyzed_tokens` | [section 4.5](02-DOCUMENT-MODEL.md) |
| vector index: `dimension`, `similarity_function`, `source_model`, `maximum_node_connections`, `construction_beam_width`, `pq_code_bytes` | [section 14.2](07-SEARCH.md) |

**Node-wide: shards and write path**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `enabled`, `disabled_on_startup` | false, false | sections 2, 8.2 |
| `shard_target_size`, `shard_target_documents` | 64 GiB, 200 million | override; split at 1.5 to 2.5 times the target |
| `shard_relocation_imbalance` | 30% | between data directories |
| `max_shards_per_node` | heap / 256 MB | guardrail |
| `max_indexed_tables`, `max_path_indexes_per_table` | 32, 32 | guardrails |
| `indexer_threads` | max(2, cores / 4), at most 32 | |
| `commit_threads` | data directories × 2 | |
| `queue_space` | 1/16 of the heap, at most 4 GiB | live writes; each shard also bounded in drain time |
| `refresh_queue_space` | 1/128 of the heap | refresh entries |
| `build_queue_space` | 1/32 of the heap | builds, streams, rescans |
| `build_share` | 20% of indexer time | 50% for a shard whose range is not indexed |
| `indexing_buffer_space` | 1/16 of the heap | Lucene indexing buffers of all shards |
| `version_map_space` | 1/64 of the heap | reaching a shard's share forces its refresh |
| `flush_wait_timeout` | 30 s | then the sstable is pending for the shards behind |
| `shard_stall_timeout` | 120 s | no progress at all: the shard is failed |
| `shard_rebuild_max_attempts` | 3 | |
| `max_dirty_keys`, `max_placeholders` | 100,000, 100,000 | per shard; beyond, its range is not indexed |
| `max_unindexed_percent` | 25 | beyond, the node's indexes are not queryable |
| `refresh_interval_ms`, `refresh_min_bytes`, `refresh_max_interval_ms` | 1000, 1 MiB, 5000 | override |
| `refresh_wait_max_requests` | 1024 | parked `"refresh": "wait_for"` requests |
| `index_gc_grace` | 3 hours | override; the live `gc_grace_seconds` when that is lower |
| `truncate_marker_timeout` | 1 hour | |

**Node-wide: merges, builds, purge**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `merge_threads` | max(2, cores / 4), at most 16 | smallest merges first, one slot reserved for them |
| `merge_throughput` | per data directory: 400 MiB/s on NVMe, 100 MiB/s otherwise | runtime; its own limiter |
| `merge_live_share` | 60% | of the rate, guaranteed to merges of live indexing; the rest to builds, splits, rebuilds |
| `max_segment_size` | 5 GiB | |
| `deletes_percent_allowed` | 20 | override; 5 to 50 |
| `build_threads` | max(2, cores / 4), at most 16 | |
| `build_window_bytes` | 2 GiB | data scanned between two commits of a build |
| `generation_build_rack_timeout` | 1 hour | a down node does not hold its rack |
| `purge_interval` | 10 minutes | |
| `purge_merge_threshold_percent` | 10 | |
| `rebuild_marks_index_building` | false | [section 10.6](06-READ-PATH.md) |

**Node-wide: queries**

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `max_in_values`, `max_filter_properties` | 100, 64 | coordinator |
| `max_docs_visited` | 10 million | per replica request of a range read |
| `max_rejected_candidates` | 10,000 | per replica request, and relative: at least 10 × the page |
| `count_max_rows` | 1000 | aggregates on the row path |
| `search_attempt_timeout` | a third of the range timeout | |
| `search_max_concurrent` | 2 × `search_threads` | search-verb requests per node |
| `search_threads` | cores / 2, at most 32 | parallel segments of search-verb requests |
| `search_max_docs_visited` | 500 million | per replica request of the search verb |
| `search_max_limit` | 10,000 | largest `LIMIT` (plus `skip`) of a sorted query |
| `search_max_rounds`, `fetch_margin`, `fetch_window`, `fetch_min_time` | 3, 10%, 128, 500 ms | [section 10.4](06-READ-PATH.md) |
| `search_merge_space` | 64 MiB | per coordinator request |
| `search_space` | 1/32 of the heap | all coordinator requests of the node |
| `aggregation_space` | 64 MiB | per replica request, inside 1/32 of the heap node-wide |
| `aggregation_max_buckets` | 65,535 | per request, as OpenSearch |
| `verify_max_rows` | 1,000,000 | |
| `degraded_index_reads` | false | runtime, override |
| `gossip_status_max_bytes` | 48 KiB | [section 10.6](06-READ-PATH.md) |

**Node-wide: vector search** (budgets are allocated only when a vector index exists)

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `vector_max_dimension` | 8,192 | guardrail |
| `vector_store_target_vectors` | 64 million | a store splits beyond it |
| `vector_recent_space` | 1/16 of the heap | recent graphs of all vector indexes |
| `vector_min_freeze_vectors` | 50,000 | |
| `vector_insert_queue` | 100,000 vectors | per store |
| `vector_compaction_space` | 1/8 of the heap | graph compaction by rebuild; a quarter reserved for small tiers |
| `vector_max_segment_vectors` | what `vector_compaction_space` allows; 32 million with jvector's compactor | |
| `vector_pq_training_vectors` | 64,000 | |
| `vector_compaction_dead_percent` | 20 | |
| `vector_build_threads` | cores / 2 | graph insertion and compaction |
| `vector_search_threads` | 4 × cores, at most 256 | sized for I/O |
| `vector_filter_space` | 1/32 of the heap | filter bitmaps, node-wide |
| `vector_max_visits` | 20,000 | graph nodes per segment search |
| `vector_max_limit` | 1,000 | largest `LIMIT` of a vector sort |

**Profiles.** Heap budgets at their limits: about a fifth of the heap without a vector index (queues, indexing
buffers, version maps, search and aggregation space), about 40% with one, beside memtables. Below an 8 GB heap
the fractions are halved and each thread pool has 2 threads; the per-pool maxima above keep a 128-core machine
from starting hundreds of threads.

## 21. Operations

What an operator has to know, in one place; the runbook is written with the first release.

| Topic | Rule |
| :--- | :--- |
| Disk headroom | the largest merge of a shard on each disk; the shards being split; a second copy of the Lucene side on a rack that builds a generation (checked before the build starts; a build that runs out of space pauses) |
| Memory | about 100 bytes of page cache per document for keys and versions; heap as [section 6.7](04-WRITE-PATH.md); for vectors [section 14.2](07-SEARCH.md) |
| Alerts | queue delay, refresh lag, writes rejected and downgraded, dirty ranges, pending sstables and their age, failed shards, placeholders, journal write failures, free space |
| An incident caused by the index | `nodetool json_index disable`: the base table keeps serving reads and writes; `enable` afterwards |
| A dead index disk | its shards are rebuilt on the remaining directories or on the replaced disk; the node serves the other ranges meanwhile |
| Restore | sstables and index files of the same snapshot on the same token layout: no rebuild. Anything else: the sstables are pending and their ranges not indexed until built |
| Rolling restart | at most one node of a range at a time, as for the base table; restarting during a generation build is safe: the lease is taken again |
| Upgrade | binaries first; `upgrade_format` when the upgrade is confirmed |
| Rollback | before `upgrade_format`: roll back the binaries. After it: the old release starts with the indexes disabled and rebuilds on request. Before the first release that has the index: drop the JSON indexes first |
| Moving the index | `nodetool json_index relocate` |
