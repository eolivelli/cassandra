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

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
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
  engine package uses `org.apache.lucene`. Documents and queries are described outside the package without Lucene
  types; the engine translates them into Lucene documents and queries, the two query classes of
  [section 5.3](03-CQL.md) included.
- The index's own format, the postings format of `_pk` (`JsonIndexKey1`), is registered by SPI in this fork's
  `META-INF/services` file: it lives in the same registry as the codecs SAI uses. The version doc values are a second
  instance of Lucene's own format, under its stock name. The `dtest-jar` needs a change for that
  ([section 13](10-PROJECT.md), C36).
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

`major.minor`, starting at `1.0` in the release that introduces the index. It covers the journal, the document model,
the Lucene codec and the index's own per-field format, and the analyzer implementations. The codec is `Lucene95`; the
index's own format is a per-field format found by its name. The version of a per-field format's files is part of the
format version: a newer one is refused with `UNSUPPORTED_FORMAT`, a damaged one is corruption.

**The vector stores are not part of it.** They have a `major.minor` version of their own, which covers their files and
the jvector file version, and is recorded in the manifest of each store ([section 14.2](07-SEARCH.md)). Format `1.0` of
the index only reserves the fields that documents need for vectors ([section 4.6](02-DOCUMENT-MODEL.md)). The two are
frozen together, last, when the whole feature is ready for production.

- **Recorded** in the header of the journal, which any release can read: the format the node **writes** for the table;
  and with each generation and each shard's commit: the format it was written in. The journal also records the Lucene
  major that **created** each shard.
- **The format written never changes by itself.** A node writes the format its journal records, whatever release it
  runs. A new journal records the highest format of the release that creates it.
- **Before the freeze** no format is promised, and an older one must be refused, not read wrongly. The first builds
  wrote `1.0` with another form of the terms of `_any` below an array. From the change of that form on ([section
  4.7](02-DOCUMENT-MODEL.md)), builds write **`0.2`**, and each later change of a byte before the freeze adds one to the
  minor. A build that writes a major of 0 reads only the version that it writes itself: both an old `1.0` and another
  `0.x` are an unreadable format (section 19.3), in the journal and in a shard's commit, and the index is built again.
  The freeze sets the version to `1.0`, whose releases refuse every `0.x`. They cannot tell a `1.0` of the first builds
  from their own, so data directories written before the freeze are deleted at the freeze and never given to a release.
- The index's own per-field format keeps a reader and a writer for its previous version: a node writes the version of
  the format its journal records.
- A generation records the version of the analyzers it was built with; its index and its queries use that version.
- **The major version of Java is part of what an analyzer gives**: its Unicode decides what a letter is, and the lower
  case of one ([section 4.5](02-DOCUMENT-MODEL.md)). After a change of it, `nodetool rebuild_index` of a document index
  with analyzers makes the words with characters newer than the old version found again; the others do not change. While
  the nodes of a cluster run different versions, a `$match` on such words can miss rows.
- **Settings are not part of the format.** A name in the journal's overrides that the running release does not know is
  kept and ignored, with a warning, so that a node can go back to an older release of the same format.
- **The frozen options of an index are not part of it either**: they are in the schema, complete. No release, whatever
  its format, changes the default of one or narrows its range, or a repeated `CREATE CUSTOM INDEX IF NOT EXISTS` would
  no longer find the index it created ([section 5.1](03-CQL.md)).
- **No release drops a name of an analyzer that an earlier one supports, or narrows an argument of it**
  ([section 5.5](03-CQL.md)): the indexes that have it would fail, and a node with the name in `allowed_analyzers` or in
  one of the three lists beside it would not start. A name can leave a default of these settings, which acts on new
  indexes only.

### 19.3 The release that introduces the index

There is one format, `1.0`, and no command to change it. This release contains what a later format needs from it: the
version header, the format recorded per node, generation and shard, and this check:

- **A node that finds a format it cannot read starts**, with its base tables serving and its JSON indexes disabled
  as by the kill switch, an error in the log and a metric (`UnreadableFormat`). It does not write to that journal or
  to those files. The operator either rolls forward, or gives the index up on this node and builds it again: `nodetool
  json_index disable --drop-data <keyspace>.<table>`, which is allowed in this state, deletes the index data of the
  table on the node and starts a new journal, in the state disabled and in the highest format of the running release;
  `enable` then rebuilds. The order of the steps ([section 8.2](04-WRITE-PATH.md)) keeps the index disabled after a
  crash in the middle. A node never refuses to start for an index and never rebuilds a dense node silently.
- Sstables written or compacted meanwhile are unknown to the journal when a release that reads it is back: they
  are pending ([section 9.3](05-BUILDS-LIFECYCLE.md)), and after a compaction of the large sstables that is close to
  a full build.
- The same check is made on each vector store: one that cannot be read disables its vector index on the node, and
  nothing else.
- `storage_compatibility_mode` plays no part in the format: it separates the 4.x and 5.x lines only. The one rule that
  uses it is that a JSON index cannot be created before 5: with the shipped `cassandra.yaml` (`HCD_1`) `CREATE INDEX` is
  rejected (section 21).

**The first JSON index is itself a point of no return** for the release that introduces the feature
([section 2](01-ARCHITECTURE.md)): the rollback procedure is in section 21.

### 19.4 A later format

The release that brings a second format, or a newer Lucene, also brings the command `upgrade_format` and the rules
below. None of it is in the release that introduces the index.

| Change | What a node does when the new format is enabled |
| :--- | :--- |
| **Minor**: new optional field, new journal record | nothing. The old release reads what the new one writes as long as the format written is the old one, which a node keeps writing until the upgrade is confirmed; after the confirmation binaries are not rolled back, so in a supported procedure an older release never reads a later minor. Its readings of unknown codes ([section 9.3](05-BUILDS-LIFECYCLE.md)) are a safety net, not a supported way back |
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
| Service files | renamed and rewritten; those of the three jars that have the same name are concatenated. The index's own format is registered under the relocated name as well |
| Resources (stop word lists) | moved with their package |
| `module-info` | dropped |
| System properties of Lucene | renamed by the relocation: one more reason to set everything through the API |
| Licences and security | the jar carries Lucene's LICENSE and NOTICE and has its own entry in the dependency scan, since a renamed package hides it |

Two copies of Lucene can live in one class loader because no class name is shared; in the in-JVM tests each instance
has its own class loader and loads both.

**Confirming the upgrade.**

1. Upgrade the binaries, one node at a time. Each node keeps writing the format of its journal, with the previous
   engine when the codec differs. Any node can be rolled back, once the settings that only the new release knows are
   removed from its `cassandra.yaml`: an unknown key under `json_index` stops the start.
2. **Point of no return: `nodetool json_index upgrade_format`.** It is refused unless every node of the cluster runs
   a release that supports the target, checked on the cluster's minimum version, which must be known. It records the
   target as the cluster-agreed format; each node then switches its journal and acts as the first table says.

| Question about the agreed format | Rule |
| :--- | :--- |
| Where it is | a distributed system table of its own with one row for the cluster: it is not a property of a table, unlike the build record |
| No row | the oldest format that the release still writes: a cluster just upgraded must keep writing what the previous release reads. A cluster whose first JSON index is created on the new release writes the row then, with the highest format every node supports |
| Consistency | written at `EACH_QUORUM`, which needs `NetworkTopologyStrategy` on `system_distributed` (section 21). Nodes read it at `LOCAL_QUORUM` when they start and once a minute |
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

Every limit and budget is configurable, except the constants listed near the end of this section.

- **Frozen in the index options** at `CREATE INDEX` (they shape documents or validation; every node must agree):
  changing one is a new index.
- **A system property**, `cassandra.json_index.max_dedicated_paths`: the ceiling of `dedicated_paths`, which only the
  coordinator of `CREATE INDEX` reads ([section 5.1](03-CQL.md)).
- **Node-wide**, in `cassandra.yaml` under `json_index`. The column "Change" says how:
  - `restart`: read at startup;
  - `runtime`: also `nodetool json_index set <setting> <value>`, which changes the running node only, as other
    runtime settings do; the yaml value is back after a restart;
  - `override`: as `runtime`, and in addition per table with `nodetool json_index set <keyspace>.<table> <setting>
    <value>`. The table's value is persisted in the node's journal and wins over the node-wide one until `nodetool
    json_index set <keyspace>.<table> <setting> --reset` removes it: writing the present default instead would hide
    later changes of the node-wide value. **No other setting has a per-table value.**
  - `nodetool json_index set <setting> --reset`, without a table, puts back the value the node started with (yaml or
    default). The node keeps that value beside the one in force: this is how `get` tells *runtime* from *yaml*.
- **No setting has a value per table yet** (row 7.1 of the [plan](IMPLEMENTATION-PLAN.md)): until then an `override`
  setting is a `runtime` one.
- **`set` checks the whole section** as the start of the node does, and refuses what it cannot take: a setting marked
  `restart`, and a value out of its range or that contradicts another one, as a `refresh_interval_ms` above
  `refresh_max_interval_ms`. Change the other one first.
- **Settings that nothing reads in this release.** `get` says that they have no effect. The runtime ones are accepted,
  and `set` says it too; `max_shards_per_node`, `disabled_on_startup` and `bootstrap_index_wait` are `restart` ones:
  `shard_target_documents`, `shard_relocation_imbalance`, `max_shards_per_node`, `shard_stall_timeout`,
  `shard_rebuild_max_attempts`, `enable_rebuild_percent`, `min_free_space`, `orphan_retention`,
  `max_unindexed_percent`, `index_gc_grace`, `truncate_marker_timeout`, `purge_interval`, `purge_full_interval`,
  `purge_max_clock_jump`, `rebuild_marks_index_building`, `filter_max_concurrent`, `degraded_index_reads`,
  `range_status_ttl`, `disabled_on_startup` and `bootstrap_index_wait`.
- **What is in force.** `nodetool json_index get [<setting>]` prints every setting, or one, with its value and where it
  comes from: default, yaml, runtime or, later, override. The settings virtual table shows the yaml section and the
  runtime changes, which are written to `Config`; `system_views.json_index_tables` shows the overrides of each table on
  that node ([section 8.2](04-WRITE-PATH.md)). An override belongs to one node: a replaced node, or one that lost its
  journal, starts without it.
- The section is shipped commented out: an older release refuses to start when it finds it.
- A test checks that every setting of the code is in these tables, with the same default.
- **A setting arrives with the phase that reads it** ([section 16](10-PROJECT.md)): `generation_build_*` with phase 3;
  `search_*`, `fetch_margin`, `fetch_min_time` and `max_recheck_bytes` with phase 4, as those of the count
  (`aggregation_timeout`, `aggregation_max_statements`, `aggregation_max_concurrent`, `aggregation_max_queued`); the
  other `aggregation_*` and `verify_max_rows` with phase 5; the vector table with phase 6. The rest is in the first
  release, with `search_space`, `search_merge_space`, `search_queue_timeout`,
  `search_max_moved` and `fetch_window`, which filter queries use too.

**Frozen in the index options**

| Setting | Default |
| :--- | :--- |
| `sort_paths`, `value_paths`, `dedicated_paths` | none; at most 64 entries, 32 entries, and at most `cassandra.json_index.max_dedicated_paths` entries (a system property, 256 by default, read only by the coordinator of `CREATE INDEX`) ([section 5.1](03-CQL.md)) |
| `indexed_paths`, `excluded_paths` | none: every path is indexed; one of the two at most, `*` or a list of paths ([section 5.1](03-CQL.md)) |
| `id_format` | none; or `data_api`, for a partition key `tuple<tinyint, text>` ([section 5.1](03-CQL.md)) |
| `max_paths` | 200 undeclared dedicated paths per shard; 0 to 1,000 |
| `max_exact_bytes` | 1024; 64 to 8,192 |
| `sort_key_bytes` | 256; 16 to 1,024 |
| `max_document_bytes`, `max_depth`, `max_properties`, `max_array_length`, `max_path_length`, `max_number_length`, `max_indexed_values`, `max_parsed_values`, `max_analyzed_tokens` | [section 4.5](02-DOCUMENT-MODEL.md), with their ranges. A text over `max_analyzed_tokens` is accepted and cut; the others reject the document |
| path index: `path`, `index_analyzer`, `query_analyzer`, `sortable`, `wildcard`, `values` | sections [5.1](03-CQL.md), [5.6](03-CQL.md) |
| vector index: `dimension`, `similarity_function`, `source_model`, `maximum_node_connections`, `construction_beam_width`, `code_type` (`pq`, the only value), `code_bytes`, `traversal_codes` (`memory` by default, or `disk`) | [section 14.2](07-SEARCH.md) |

**Node-wide: shards and write path**

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `allow_create` | false | runtime | consent of the operator, read only by the coordinator of a `CREATE INDEX` of this type ([section 2](01-ARCHITECTURE.md)). Set it only once every node runs a release with the index: the coordinator cannot detect an HCD 2 build without it (section 21, K160) |
| `disabled_on_startup` | false | restart | the kill switch, on at startup ([section 8.2](04-WRITE-PATH.md)). It stays on at every restart until it is set back to false: `enable` logs a warning about it |
| `skip_validation` | false | runtime | `Index.admitWrite` and `Index.validate` return at once for the writes this node coordinates: no document check, and no refusal under pressure. For a fault or a cost in validation itself; it does not disable the index. Set it on every coordinator, or in `cassandra.yaml` for a node that validation keeps from working at startup. Consequences: sections [4.5](02-DOCUMENT-MODEL.md), [8.2](04-WRITE-PATH.md) |
| `shard_target_size`, `shard_target_documents` | 64 GiB, 200 million | override | split at 1.5 to 2.5 times the target |
| `shard_relocation_imbalance` | 30% | runtime | between data directories |
| `max_shards_per_node` | heap / 256 MB | restart | checked when shards are created by a split or by the start of a generation. Counts the shards above an eighth of `shard_target_size`: the others cost little. Existing shards are always opened and a new index always gets its initial shards, at most 8 ([section 3.1](01-ARCHITECTURE.md)) |
| `max_indexed_tables`, `max_path_indexes_per_table` | the lower of 32 and half of `queue_space` / 4 MiB (16 on a 4 GB heap); 32 | runtime | guardrails, checked by the coordinator of `CREATE INDEX`. It also refuses a document index when the shares guaranteed to the indexed tables (row `queue_space`) would pass half of its `queue_space` together |
| `allowed_analyzers` | standard, simple, whitespace, stop, lowercase, keyword, english | runtime | the built-in analyzers that a new path index can have, by name and in any case, read only by the coordinator of `CREATE INDEX`; an index that exists does not need them, but running a saved schema again is a `CREATE INDEX`. Each must be one that the index supports, or the node does not start ([section 5.5](03-CQL.md)). Use the same four lists on every node, or a `CREATE INDEX` depends on its coordinator |
| `allowed_tokenizers` | standard, whitespace, keyword | runtime | as `allowed_analyzers`, for the tokenizer of a definition in JSON |
| `allowed_token_filters` | lowercase, stop, porterstem, asciifolding | runtime | the same, for its `filters` |
| `allowed_char_filters` | no name | runtime | the same, for its `charFilters`; `""` in the file |
| `indexer_threads` | cores / 2, at least 2, at most 32 | restart | shared round-robin by tables, then by shards. They compete with the base table only when there is work. **The default is to be confirmed by the measurement of the write cost** ([section 6.7](04-WRITE-PATH.md)). Wide documents: [section 18.1](08-SCALABILITY.md) |
| `commit_threads` | the larger of data directories × 2 and cores / 4, at most 16 | restart | a flush commits every shard of the table |
| `queue_space` | 1/32 of the heap, at most 2 GiB | restart | live writes. Every table is guaranteed an equal share of half of it, and never less than its `max_document_bytes` + 128 KiB, and competes for the rest ([section 6.3](04-WRITE-PATH.md)) |
| `parse_space` | 30/1024 of the heap, at least 120 MiB | restart | bytes of heap for the parsed trees and the descriptions of the documents that the indexer threads build at once. A thread takes one permit before it parses a text, for a bound of the tree and of the description of the document that follows from the length of the text and the limits of the index, and returns it with the document. A document whose bound is above the space is parsed alone. The formula, the measurements and the number of documents parsed at once are in [section 6.3](04-WRITE-PATH.md). `Index.validate` on the coordinator has **a second space of the same size**, which indexer threads do not take from: a write waits for it at most the time left of the request, then it is refused with `OverloadedException`. Its permits are for the tree alone. The permits held inside a stalled data directory are given back, and their threads do not return them a second time, so a stuck disk cannot stop the other threads; permits are granted in the order of the requests ([section 6.3](04-WRITE-PATH.md)) |
| `admission_high_mark` | 60% | runtime | pressure of a shard from which a replica counts as overloaded. A coordinator refuses a client write when more than half of the key's replicas in its datacenter do, itself included. Replicas never refuse ([section 6.3](04-WRITE-PATH.md)). A replica that is down, or whose index has failed, counts too once another one is over the mark. A replica alone over it goes on taking writes, but for 30 seconds at most when it holds 80% of its room in `queue_space`: it refuses the index queries of the slice of a shard that drops writes until it has built them, and counts for that slice as a failed one |
| `admission_pressure_ttl` | 1 s | runtime | how long a coordinator remembers the pressure a replica reported; a replica without a report since then does not count |
| `refresh_queue_space` | 1/128 of the heap | restart | refresh entries |
| `refresh_share` | 10% | runtime | of indexer time, for refresh entries while live writes wait |
| `gap_flush_min_interval` | 1 minute | runtime | between two flushes asked to close a gap ([section 6.5](04-WRITE-PATH.md)) |
| `build_queue_space` | 1/32 of the heap | restart | builds, streams, reconcile, placeholders |
| `build_share` | 20% of indexer time | runtime | 50% for a shard whose range is not indexed; what live writes leave idle is always lent to builds |
| `indexing_buffer_space` | 1/16 of the heap | restart | Lucene indexing buffers of all shards |
| `version_map_space` | 1/64 of the heap | restart | equal shares for the open shards, but at least the keys of four batches, 56,064 bytes per shard; reaching a shard's share forces its refresh, and a shard holds up to twice its share while that refresh runs. The floor acts only above about 9,276 open shards on a 31 GB heap and 1,197 on a 4 GB heap: such a node can pass the setting by the floor for each shard that takes writes, twice while they refresh |
| `flush_wait_timeout` | 30 s, at least 15 s | runtime | longest time a flush thread waits for the index in total, 5 s of it kept for the journal record; then the sstable is pending for the shards behind. Also the longest wait for any other journal record; a journal copy that has not synced a record this long after it was handed to its thread is dropped from use, also when the caller stopped waiting earlier (sections [6.5](04-WRITE-PATH.md), [9.3](05-BUILDS-LIFECYCLE.md)). Also the longest time that a `TRUNCATE` waits for the index, after the flush: the index is then failed, and [section 12](05-BUILDS-LIFECYCLE.md) gives the way out. An index that comes back while the node still closes it waits for twice this time before it opens, and then fails. The creation of an index, and its opening at the start of the node, wait this long for the first files of the journal, then at most 5 seconds for their close: the disk is then taken for stuck and the index fails |
| `shard_stall_timeout` | 120 s | runtime | time observed by the detector without progress: the shard is failed. A pause of the process does not count (section 21.2) |
| `shard_rebuild_max_attempts`, `shard_rebuild_backoff` | 3, 1 minute | runtime | the back-off doubles at each attempt, up to 1 hour. Waiting for the old writer to close is not an attempt ([section 6.6](04-WRITE-PATH.md)). A failure after the shard has been open for 1 hour counts as the first. A shard that replaces a failed one takes its count ([section 9.3](05-BUILDS-LIFECYCLE.md)). **Until the journal exists** only the back-off applies, to the builds of a table: there is no limit of attempts ([section 9.1](05-BUILDS-LIFECYCLE.md)) |
| `enable_rebuild_percent` | 50 | runtime | at `enable`, the pending share of the table above which the shards are rebuilt instead ([section 8.2](04-WRITE-PATH.md)) |
| `max_startup_placeholders` | 5 million | restart | per shard; beyond, it is rebuilt at startup ([section 6.5](04-WRITE-PATH.md)) |
| `min_free_space` | 5% of the disk but at most 100 GiB, and never less than `max_segment_size` × `merge_threads` | runtime | a size per data directory: builds pause below twice this, the shards of the directory below it ([section 6.6](04-WRITE-PATH.md)). On a small disk that is nearly full, set it lower, down to the second term: a lower value is raised to it at startup, with a warning; `set` refuses it |
| `journal_file_size` | 16 MiB | restart | size at which a journal file is replaced, and of the spare file kept for a full disk ([section 9.3](05-BUILDS-LIFECYCLE.md)) |
| `orphan_retention` | 1 day | runtime | how long directories that the journal does not name are kept ([section 9.3](05-BUILDS-LIFECYCLE.md)) |
| `max_mapped_files_percent` | 80 | runtime | of `vm.max_map_count`, read at startup: the budget of the index for the effective backlog limit ([section 6.3](04-WRITE-PATH.md)); the rest is the reserve for the sstables and their SAI components. A change counts within a minute. When the process is beyond it, or when an effective limit of 10 would not fit with the shards to add, no shard is split, no generation and no rebuild beside a serving shard is started, and the coordinator refuses `CREATE INDEX`. Initial shards and replacements of lost shards are always created ([section 12](05-BUILDS-LIFECYCLE.md)) |
| `max_unindexed_percent` | 25 | runtime | share of the node's token span not built yet after a bootstrap, a replace or a first build, beyond which the table's indexes are not queryable on the node. Failed shards and gaps are not counted: their ranges are reported one by one ([section 10.6](06-READ-PATH.md)) |
| `refresh_interval_ms`, `refresh_min_bytes`, `refresh_max_interval_ms` | 1000, 0, 5000 | override | a shard with changes is refreshed at every interval, and one with less than `refresh_min_bytes` of them after the greatest interval only: raise it on a node with many shards that take few writes each, to make fewer small segments, at the price of up to that much more delay. `refresh_interval_ms` is at most `refresh_max_interval_ms`: raise both on dense nodes with many updates ([section 18.1](08-SCALABILITY.md)). A new `refresh_interval_ms` is followed at once |
| `refresh_wait_delay_ms` | 50, at most `refresh_interval_ms` | runtime | how long after a `"refresh": "wait_for"` request starts to wait the shards that it waits for are refreshed. Between 0, at once, and `refresh_interval_ms`. A shard is refreshed for these requests at most once per delay: a lower one shortens the wait and makes more small segments, up to 1000 / delay per second and shard, for the merges ([section 6.4](04-WRITE-PATH.md)). Raise it on dense nodes with many updates. While a build and client writes reach a shard together these requests take longer, whatever the delay: about 410 ms instead of 90 ms was measured, and each page of a read waits again ([section 6.4](04-WRITE-PATH.md)) |
| `refresh_wait_max_requests` | 1024 | runtime | parked `"refresh": "wait_for"` requests; each waits at most `refresh_max_interval_ms`, and never beyond its deadline. It limits the rate of these queries: when each waits 50 to 100 ms, for the delay and one refresh, 1,024 places serve an estimated 10,000 to 20,000 requests per second and node, and 1,000 to 2,000 while the merge backlog of their shards is over its limit, as each then waits up to a `refresh_interval_ms`. Beyond that **queries fail** with `INDEX_OVERLOADED`, they do not queue. The requests that one refresh ends enter the read stage together, ahead of the point reads that arrive next, until `filter_max_concurrent` applies (row 4.4 of the plan). With `refresh_wait_delay_ms` at or above `range_request_timeout` a query that has something to wait for times out |
| `index_gc_grace` | 3 hours | override | the live `gc_grace_seconds` when that is lower |
| `truncate_marker_timeout` | 1 hour | runtime | |

**Node-wide: merges, builds, purge**

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `merge_threads` | cores / 4, at least 2, at most 16 | restart | smallest merges first, with one thread reserved for merges of at most 256 MiB; the tables take turns one merge each; within a table the live merges of shards above the effective backlog limit go first, and a merge passed over 8 times for another of its table takes at least every other turn ([section 8.1](04-WRITE-PATH.md)) |
| `merge_throughput` | per data directory: 400 MiB/s, or 100 MiB/s when `disk_optimization_strategy` is `spinning` | runtime | more than 0. Its own limiter. Set it to what the disk sustains: a SATA SSD does not reach the default |
| `merge_live_share` | 60% | runtime | 10% to 90%, of the rate, guaranteed to merges of live indexing; the rest to builds, splits, relocations, rebuilds and forced merges. A share that is not used is lent. 100% would stop the other merges while live ones run, each holding its merge thread: a value out of the range is logged and the nearest one used |
| `max_merge_backlog_segments` | 100 | runtime | per shard. The backlog counts the small segments beyond those the merge policy allows for their bytes, of the segments below half of `max_segment_size`: a fully merged shard has none, whatever its size and that of its flushes. At least 30. The shards use the **effective limit**, which is lower when the node has many shards for its maps or its heap: every serving shard at 3 times the limit, and every shard not serving yet at the limit, must fit with all their other segments in `max_mapped_files_percent` and in 1/8 of the heap for reader state; never below 10. Above it no merge that is not live starts in the data directory of the shard, and builds into the shard wait; above 1.5 times the shard is at full pressure, which closes admission; above 3 times it counts as full (a shard not serving yet: above 1 time), so live entries open a gap (sections [6.3](04-WRITE-PATH.md), [6.7](04-WRITE-PATH.md)) |
| `max_segment_size` | 5 GiB; 1 GiB when the heap is below 8 GB | restart | a fully merged shard has up to about 75 segments with 5 GiB, up to about 235 with 1 GiB ([section 3.1](01-ARCHITECTURE.md)) |
| `deletes_percent_allowed` | 20 | override | 5 to 50 |
| `build_threads` | cores / 4, at least 2, at most 16 | restart | node-wide pool of the threads that scan the base table, and as many more, idle otherwise, for the build of a new sort path ([section 9.4](05-BUILDS-LIFECYCLE.md)). A build divides the token range of a shard into sub-ranges, so several threads can work on one shard ([sections 6.6](04-WRITE-PATH.md), [9.1](05-BUILDS-LIFECYCLE.md)) |
| `build_window_bytes` | 2 GiB | runtime | data scanned between two commits of a build; also the largest sstable that is referenced while it is pending |
| `bootstrap_index_wait` | 0 (no wait) | restart | longest time a first bootstrap waits for its index before it joins; never after a restart, never for a same-address replace. While it waits other bootstraps are refused; after a crash during the wait, repair the node ([section 9.2](05-BUILDS-LIFECYCLE.md)) |
| `generation_build_group_timeout` | 1 hour | runtime | a down node does not hold its group ([section 9.4](05-BUILDS-LIFECYCLE.md)) |
| `generation_build_max_failures_percent` | 10 | runtime | failed nodes of a group beyond which the build pauses |
| `large_import_percent`, `large_repair_percent` | 1, 10 | override | keys added by all the pending imports of a range together, or by all its pending repair streams, in percent of the keys the table holds there, beyond which the range is not indexed instead of incomplete; up to 1,024 keys never make it so, unless those added pass the percentage in the whole table ([section 9.2](05-BUILDS-LIFECYCLE.md)). The second also decides for vectors absent from a store: read by key below it, scanned above ([section 14.2](07-SEARCH.md)) |
| `purge_interval`, `purge_full_interval` | 10 minutes, 1 day | runtime | the incremental pass, the full pass |
| `purge_merge_threshold_percent` | 10 | runtime | share of the bytes of a segment taken by removed tombstones above which the segment is merged alone, one segment per shard at a time ([section 8.1](04-WRITE-PATH.md)) |
| `purge_max_clock_jump` | 10 minutes | runtime | a larger jump of the clock suspends the purge ([section 7](04-WRITE-PATH.md)) |
| `rebuild_marks_index_building` | false | runtime | **no effect yet**: nothing reads it. [Section 10.6](06-READ-PATH.md) |

**Node-wide: queries**

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `max_in_values`, `max_filter_properties`, `max_filter_objects`, `max_filter_depth` | 100, 64, 256, 16 | runtime | coordinator. At most 1,000 for the first and the third, 100 for the second; a replica applies these maxima to the expressions it receives, and they bound the depth too. What each one counts: [section 5.2](03-CQL.md) |
| `max_pattern_bytes`, `max_filter_patterns` | 256, 4 | runtime | coordinator. Bytes of one pattern or `$fuzzy` value, and the number of `$wildcard`, `$regexp` and `$fuzzy` of a filter. At most 1,000 and 16, which a replica applies: [sections 5.6, 5.7](03-CQL.md) |
| `max_pattern_terms` | 10 million | runtime | replica, from 1 million to 100 million. The terms that the patterns of one request (`$wildcard`, `$regexp`, `$fuzzy`, on exact strings and on words) may read, and those of its `$elemMatch`, with 10 for each lookup and one for each 10 documents read ([section 5.8](03-CQL.md)), **per shard**: a request that reaches it after a finished shard ends there and is continued. About 0.1 µs each when cached: about 1 s at the default and 10 s, the default `range_request_timeout`, at the maximum. The work is repeated by each page, continuation and round. When one shard alone needs more, the request reads doc values, or leaves the operator to the matcher behind another clause, in bounded steps; it fails with `INDEX_RESULT_TOO_LARGE`, not tried on another replica, when it can do neither, or accepts no row and has more than ten steps to go. Before raising it, add a literal start, a selective condition or a wildcard index ([section 5.6](03-CQL.md)). What is built first has a simpler rule, at the end of the same section before the wildcard index: no doc values and no steps |
| `logged_expression_max_bytes` | 1,024 | runtime | an `expr` value longer than this is cut in the audit log and in the virtual table of running queries: it can carry filter values and vectors |
| `filter_max_concurrent` | half of `concurrent_reads` | runtime | range reads with a JSON plan that run at once on the read stage; the next ones are parked without a thread ([section 10.3](06-READ-PATH.md)). Together they hold at most `filter_max_concurrent` × `filter_read_space` of heap, 1 GiB with 32 read threads and a 31 GB heap, 256 MiB with a 4 GB heap |
| `filter_read_space` | 64 MiB, at most 1/256 of the heap | runtime | heap that one range read with a JSON plan holds in the shard it searches; it searches its shards one after the other. It counts 2 KiB per segment, the plans and iterators of the segments, the sets of documents they build and the matches held or read ahead. Beyond it the read releases segments and closes iterators, and is slower, never refused, but for a pattern whose set of documents does not fit and has no other way ([section 5.6](03-CQL.md)), or whose automaton does not fit ([section 5.7](03-CQL.md)): when the iterators along one path of its filter do not fit, it runs in reduced mode, counted by `ReadsInReducedMode` and logged at most once a minute, and may reach the read timeout. Exceptions: the matches of one token, and the internal deletions of purges and cleanups ([section 10.3](06-READ-PATH.md)) |
| `max_docs_visited` | 10 million | runtime | per replica request of a range read; the request ends with a stop position and the coordinator continues |
| `max_rejected_candidates` | 10,000 | runtime | as above; placeholders are not counted. For a page of a sort, on the coordinator: the rows read for the documents that the index cannot decide on, beside the other limits; beyond it the query is too expensive ([section 10.4](06-READ-PATH.md)) |
| `max_recheck_rows` | 1,000 | runtime | per replica request, rows read again from the base table: the placeholders of a filter; for a count, those of the documents that the index cannot decide on, the ones beyond it being estimated, with a client warning ([section 11](06-READ-PATH.md)); for a sort, one budget of this size for the documents without a key (placeholders, cut, rejected) and another for superseded entries. Beyond it placeholders make their slices not indexed, cut and rejected documents make the range incomplete for sorts by path, and superseded entries end the answer (sections [10.3](06-READ-PATH.md), [10.4](06-READ-PATH.md), [10.6](06-READ-PATH.md)) |
| `max_recheck_bytes` | 64 MiB | runtime | per replica request of a sort: the size of the cut and rejected documents read again, and apart that of the superseded entries, with the same effect as the number ([section 10.4](06-READ-PATH.md)). Per replica request of a count: that of all the rows it reads |
| `count_max_rows` | 1000 | runtime | rows that the aggregates of a range read may read on the row path: in the whole statement when it is not paged, has an `OFFSET` or has no `GROUP BY`, else on each client page |
| `search_max_moved` | 2 | runtime | a slow replica is replaced for its ranges only while at most this many replicas owe an answer, however many attempts each has. An abandoned read of a slow replica is not cancelled: it ends at its timeout and holds at least 1/8 of a search slot until then |
| `search_move_after` | 3 s | runtime | sorted queries and counts: the first replica of a range is slow after this time, or a third of the timeout of the statement if less, while no replica has answered the statement. Another one searches the range too, and the first goes on. A statement whose replicas all need more time is started again on others, while at most `search_max_moved` owe an answer: up to three searches of a range with the defaults and three replicas. A node without a free place refuses such a copy of a count |
| `search_max_concurrent` | 2 × `search_threads` | restart | slots; a request costs the part of the node's ranges it covers, at least 1/8 slot. Vector requests are admitted by estimated cost instead ([section 14.2](07-SEARCH.md)) |
| `search_returning_node_after` | 1 hour | runtime | sorted queries and counts: how long they search other replicas than this node, when they can, after it was down and until its hints are delivered ([section 10.6](06-READ-PATH.md)); 0 searches it at once |
| `search_queue_timeout` | 250 ms | runtime | wait for a slot before the replica answers overloaded; also how long a statement of the coordinator waits for its first reservation in `search_space`; a filter or a sort that waits longer fails with the protocol's overloaded error, which names `search_space` and which a driver retries on another coordinator when the statement is marked idempotent |
| `search_max_statements` | a quarter of `native_transport_max_threads` (32), at least 1 | runtime | sorted, BM25, vector and hybrid statements a coordinator runs at once; each holds a native request thread. Beyond, the protocol's overloaded error at once, naming the setting |
| `aggregation_max_statements` | 8, at most an eighth of `native_transport_max_threads`, at least 1 | runtime | the same for `json_index_count` and `json_index_aggs`, which can last `aggregation_timeout`. The sum of the two is at most half of `native_transport_max_threads`. At startup larger values are lowered to fit, neither below 1, with a warning: the node never refuses to start for them. `set` refuses a value that breaks the rule |
| `search_threads` | cores / 2, at least 2, at most 32 | restart | the only threads that run search-verb requests; one request holds at most half |
| `search_max_limit` | 10,000 | runtime | largest `LIMIT + skip` of a sorted query, largest single request to a replica |
| `search_max_sort_words` | 64 | runtime | coordinator. Tokens of the text of a BM25 sort as the query analyzer gives them, repeated ones included. From 1 to 512; a replica applies this maximum, for which the memory of a search is planned, to the expressions it receives. The time of the search grows with them ([section 14.1](07-SEARCH.md)) |
| `search_max_hybrid_candidates` | 100 | runtime | coordinator. Largest `candidates` of each side of a hybrid sort, 50 by default in the expression. `search_max_limit`, and `vector_max_limit` for the vector side, hold too when they are lower. From 1 to 1,000; a replica applies this maximum to the expressions it receives. Up to twice as many rows are read by key and held in `search_merge_space`, whatever the `LIMIT` ([section 14.3](07-SEARCH.md)) |
| `sort_searches_quorum` | false | runtime | coordinator. Searches for a sorted query as many replicas of each range as the consistency level reads, for about that many times the search work. With the default one is searched: a sorted find at a quorum level can miss a row acknowledged at quorum until the searched replica has it indexed, and `"refresh": "wait_for"` gives read-your-writes on one node only ([sections 10.4, 10.5](06-READ-PATH.md)) |
| `fetch_margin`, `fetch_window`, `fetch_min_time` | 10% (at least 10), 128, 500 ms | runtime | [section 10.4](06-READ-PATH.md); `fetch_window`, up to 32, also bounds the batches of completion reads, to which the thresholds of `replica_filtering_protection` in the yaml do not apply: they are bounded by `search_merge_space`, and their rows are in the metric `ReplicaFilteringProtectionRowsCachedPerQuery`, updated each time that rows are merged, so several times for one query |
| `search_space` | 1/32 of the heap | restart | all coordinator requests of the node, unsorted filters included, and the entries of the sorted searches that the node runs as a replica: 1 KiB per entry asked for, at most the byte limit of the request, once for the answer and once for each shard searched at the same time, at most `search_merge_space` in all, or 64 KiB for each of these shares if that is more. Such a search takes what is free when it starts, and gives fewer entries for less; without 64 KiB for each share (or what it asks for, if less) it fails with `INDEX_OVERLOADED` at once: it does not wait for `search_queue_timeout`. The positions of the rows read apart, at most twice `max_recheck_rows`, are not reserved. A filter sent to N replicas at once needs N × 64 KiB for its first requests: with 48 replicas 3 MiB, so on a 4 GB heap (128 MB) about 42 such filters run at full width at once, and the others send fewer requests at a time ([section 10.3](06-READ-PATH.md)) |
| `search_merge_space` | 64 MiB, at most a quarter of `search_space` | restart | per coordinator request. A request reserves what it is expected to need (a sort: entries × entry size; a filter: the page × the average row size, at least 64 KiB) and grows up to this value. A filter may pass it by one row per attempt, one first byte limit per request not waited for, and, above `ONE`, by one window of completion reads when the versions of a replica that did not return the rows are much larger than any read before (at most 32 × replicas read × largest row, 4 in place of 32 for the first window of a round), a sort by one entry per attempt; all are reserved in `search_space` all the same. No setting bounds the requests not waited for; in practice each one more takes a slow move ([sections 10.3, 10.4](06-READ-PATH.md)) |
| `aggregation_space` | 64 MiB per replica request, at most a quarter of its node-wide limit of 1/32 of the heap | restart | reserved in the same way |
| `aggregation_timeout` | 60 s | runtime | `json_index_count` and `json_index_aggs`, instead of the range timeout; the timeout of the driver must match |
| `aggregation_max_concurrent`, `aggregation_max_queued` | 1, 16 | runtime | requests per node: running, waiting. Beyond, overloaded. 2 running is the largest value recommended |
| `aggregation_threads` | half of `search_threads` | restart | the part of the search threads that counts and aggregations may use |
| `aggregation_max_buckets` | 65,535 | runtime | per request, as OpenSearch |
| `verify_max_rows` | 1,000,000 | runtime | |
| `degraded_index_reads` | false | override | |
| `range_status_ttl` | 10 s | runtime | how long a coordinator remembers a range reported not indexed or incomplete ([section 10.6](06-READ-PATH.md)) |
| `gossip_status_max_bytes` | 24 KiB | runtime | size of the gossiped index statuses, about 64 bytes per index of the schema; at most 32,767 bytes, the most a node can gossip. Beyond, `CREATE INDEX` of a JSON index is refused and that of another index gives a warning ([section 10.6](06-READ-PATH.md)) |

**Node-wide: vector search** (budgets are allocated only when a vector index exists)

| Setting | Default | Change | Notes |
| :--- | :--- | :--- | :--- |
| `vector_max_dimension` | 8,192 | runtime | guardrail |
| `vector_max_indexes_per_table` | 4 | runtime | guardrail |
| `vector_max_limit` | 1,000 | runtime | largest `LIMIT` of a vector sort, and largest `candidates` of the vector side of a hybrid sort when it is below `search_max_hybrid_candidates` |
| `vector_recent_space` | 1/32 of the heap | restart | recent graphs of all vector indexes. A frozen one counts until the last view that has it is released; a freeze that waits for space releases the views kept for continuations. The largest is frozen when they pass half of it. 1/64 of it is for the ids replaced since the last commit of their shard ([section 14.2](07-SEARCH.md)) |
| `vector_codes_space` | half of (physical memory − maximum heap) | restart | code and id files, and those of shared nodes, locked in memory, off heap; twice as much for each live vector when half of the stored ones are dead copies; beyond it files are mapped without a lock and an alert is raised; 0 disables locking |
| `vector_insert_queue` | 5,000 vectors | restart | per store. It holds positions in the vector log, 32 bytes each, inside `vector_recent_space`; what limits it is the cost of scoring it in every search |
| `vector_compaction_space` | 1/8 of the heap | restart | graph compaction by rebuild, bulk segments of builds, codebook training; a quarter reserved for small tiers. In use only while they run. The first setting to lower when the heap is short: half of it gives segments of half the size, and about twice as many to search. 1/4 suits a node with few documents beside its vectors, or smaller memtables: see the heap table below |
| `vector_max_segment_vectors` | what `vector_compaction_space` allows: 3/4 of it / (412 bytes + `code_bytes`) | restart | the setting can only lower it. With a 31 GB heap 6.1 million vectors at 384 dimensions, 5.2 million at 768, 3.9 million at 1,536 |
| `vector_code_training_vectors` | 64,000 | restart | |
| `vector_compaction_dead_percent` | 20 | runtime | dead graph nodes of a segment that start its rebuild. At 20, about 330 changed vectors per second and node of 1,536 dimensions with 8 build threads (calculated from a laptop); a higher value costs fewer rebuilds and more segments, locked codes and disk ([section 14.2](07-SEARCH.md)) |
| `vector_compaction_dead_ids_percent` | 50 | runtime | dead vectors of a segment that start its rebuild, those of live nodes included: it gives back the space of dead copies. The rebuild starts at the first of the two limits |
| `vector_build_threads` | cores / 2, at least 2, at most 16 | runtime | graph insertion and compaction, at a lower priority than indexing |
| `vector_search_threads` | 4 × cores, at most 128 | restart | sized for I/O; when nothing is cached these threads, not the CPU, set the maximum query rate |
| `vector_filter_space` | 1/64 of the heap | restart | filters and liveness passes, node-wide: runs of ids, ordinals, bitmaps of one bit per stored vector |
| `vector_rerank_factor` | 1.0; 0.5 to 10 | runtime | multiplies the over-query of the beams and of the candidates, and the extra rows; `rerank_factor` in the expression multiplies it for one query |
| `vector_extra_rows_percent` | 20; 0 to 50 | runtime | rows that the coordinator reads beyond the `LIMIT` of a vector search, at least 2 unless it is 0, to put them in the order of their exact similarity. 12 rows for `LIMIT 10` lost nothing in one measurement; chosen for the others ([section 14.2](07-SEARCH.md)) |
| `vector_segment_beam_min` | 64 | runtime | smallest beam per graph segment, in graph nodes. The default is chosen from benchmark runs at the recall of SAI, and can change before the release: in one graph of 1 million vectors the nearest one was found in 96.8% of the searches at 32 and in 99.3% at 64 |
| `vector_native_space` | 1/16 of the heap | restart | native memory of the vector stores, outside the heap: the vectors of the recent graphs, the records kept by searches, the buffers of freezes and compactions. A search without room answers overloaded, a compaction waits. Mapped files are not in it |
| `vector_stopped_scan_codes` | 16 million | runtime | codes that one request of a replica may score in the scans that follow walks stopped by their limit: about 4 full segments at 1,536 dimensions, 3 at 768 and 2.6 at 384. Chosen, not measured. Each continuation has a new budget. Past it the client gets a warning that nearer rows may exist ([section 14.2](07-SEARCH.md)) |
| `vector_shared_node_reads` | not set: `rerank_k` of the search, 72 for `LIMIT 10` | runtime | graph records that one search of a replica may read, after one for each candidate, for the other vectors of shared graph nodes, those of the best node first. At worst the reads of a search beyond its walk double. A number sets it for all searches, but never below the entries asked for. Beyond it, which vectors of one node are returned is approximate: they are almost equal ([section 14.2](07-SEARCH.md)) |
| `vector_filter_after_percent` | 25 | runtime | above this share of matches, search first and filter afterwards |
| `vector_scan_cost_ratio` | 80 with codes in memory, 1 on disk | runtime | cost of a graph node read divided by that of a score: decides between scanning the matches and the graph, and stops a walk with a filter at the cost of the scan, which then runs |
| `vector_max_visits` | 20,000 | runtime | graph nodes expanded per segment search. A walk that reaches it is followed by a scan of the codes of the segment, within `vector_stopped_scan_codes`; with `traversal_codes: disk` only when no more nodes than this are accepted, else the client gets a warning ([section 14.2](07-SEARCH.md)) |
| `vector_request_visits` | 400,000 | runtime | graph nodes that one request of a replica expands in all its segments together, beside the first 1,000 of each. About 100 times an ordinary search. Chosen, not measured. Past it a walk is stopped as by `vector_max_visits`. Each continuation has a new budget ([section 14.2](07-SEARCH.md)) |

**Constants, not settings.** Every other limit that the text names. A constant that an operator turns out to need
becomes a setting; adding one is not a change of format unless the last row names it.

| Area | Constants |
| :--- | :--- |
| Shards ([3.1](01-ARCHITECTURE.md)) | split factor between 1.5 and 2.5, drawn per shard; split also at 25% of Lucene's document limit; merge below half of the target; at most 8 initial shards per table, at least one per directory; an eighth of the target as the size from which `max_shards_per_node` counts a shard; one split, shard merge or relocation at a time on a node |
| Indexer threads ([6.3](04-WRITE-PATH.md)) | two at most per serving shard, the second from half of `shard_target_size`, all the idle ones for a shard being built; with several data directories the shards of one never occupy the last thread; a directory is stalled after 10 seconds without an I/O call completed, a batch applied, or 1 ms of CPU time per second used by a thread that works there: a long refresh or commit that computes is not a stuck disk, but a disk so slow that no thread makes about 20 reads per second, as an overloaded hard disk or a throttled network volume, is taken for one ("The JVM does not tell the CPU time of its threads" in the log at the start: on this JVM it may be taken for one); a shard's directory syncs every file larger than 64 MiB in steps of that size; the stall detector counts each interval between its ticks at most twice its period |
| Admission ([6.3](04-WRITE-PATH.md)) | a third of `flush_wait_timeout` as the pressure limit; `flush_wait_timeout` less 5 seconds (25 seconds by default) as the longest that the oldest live write of a shard waits before the shard drops the next one, a pause of the process counted for 2 seconds; more than half of the local replicas under pressure, the coordinator's own shard included, one that is down, whose index has failed or that does not serve the slice counted once another is; 80% of the space of a table as where one replica alone has its writes refused, for 30 seconds at most; the effective backlog limit: 25 maps per segment, 1/8 of the heap for reader state, 1 MB per segment when no shard is open, at least 10, computed again once a minute; builds wait above 1 ×, pressure at its limit above 1.5 ×, the queue full above 3 × and until it is under 1.5 × again, for a shard not serving yet above 1 ×; a segment counts below half of `max_segment_size`, beyond what the merge policy allows; 128 KiB above `max_document_bytes` in the guaranteed share of a table; half of `refresh_queue_space` for the stale keys of coordinators |
| Refresh and flush ([6.3, 6.5](04-WRITE-PATH.md)) | back-off of failed reads of refresh entries from 1 minute to 1 hour; a flush to close a gap is asked when the pressure is below `admission_high_mark`, looked at once a second; rounds of the reads of placeholders from 1 minute to 1 hour apart, each ended when one entry finds no room, or the shard applies none, for 10 seconds, and after 5 minutes, the next one going on from there; a round that `nodetool rebuild_index` asks for fails after 5 minutes of such a wait; 256 token slices per shard for their counts; a third of `flush_wait_timeout` plus 10 seconds (20 seconds by default) for the flushes beyond `memtable_flush_writers` − 1, and `flush_wait_timeout` less the 5 seconds of the record (25 seconds by default) for the others, at least one: with several data directories `memtable_flush_writers` is 1 by default, and its only thread takes the long wait; below a `flush_wait_timeout` of 22.5 seconds both waits are equal; 5 seconds of `flush_wait_timeout` kept for the journal record, at most 1 second more once a write is parked for memtable space; writes parked for 500 ms without interruption, with the sstable writers of the flush finished, end the wait for the shards |
| Merges ([8.1](04-WRITE-PATH.md)) | the tiers of the merge policy: 10 segments per tier, 10 merged at once, 2 MiB below which segments count as that size; at least 100 bytes per document in the size of a segment, at most 100 for a removed tombstone; one thread for merges of at most 256 MiB; a merge passed over 8 times for another of its table takes at least every other turn of the table; a merge pauses for its rate once it is 5 ms ahead, and checks every 50 ms, while it waits, whether it is stopped or the rate has changed; the live share is 10% to 90% |
| Disk space ([6.6](04-WRITE-PATH.md)) | twice `min_free_space`: builds pause below it, shards that were paused open again above it |
| Builds and journal ([9.2, 9.3, 9.4](05-BUILDS-LIFECYCLE.md)) | a journal file is replaced only when it is also twice as large as its own checkpoint; the half of a range's data beyond which pending sstables are built by one range build; the lease of a node in the build record, 10 minutes, renewed every minute, and its poll every minute; three passes over what is pending before a rebuilt shard or a new generation is switched in; 1 hour open, after which the failures of a shard are counted from one again |
| Filters ([5.2, 5.3, 5.5](03-CQL.md), [10.1, 10.3](06-READ-PATH.md)) | on a replica, 1,000 values in a list, 100 operators and 1,000 filter objects, so at most 99 levels in a parsed filter; 512 tokens in a `$match` or `$phrase`, and in a BM25 text whatever `search_max_sort_words` is; for a ranking over several paths (designed, not built) 512 over all of them, 16 paths and weights from 0.01 to 100; 64 places and a `slop` of at most 50 in a phrase; 256 terms walked for the cost of a range or a set of terms; for `$wildcard` ([5.6](03-CQL.md)): a sample of 256 values, for ranges of at least 5,000 terms, 23 terms for the cost of a value looked up in doc values, 1,000 terms for that of a candidate left to the matcher, ten more steps as the most that a request without a row may leave, 65,536 answers remembered per operator in at most 1/32 of `filter_read_space`, 65,536 bytes compared between two questions to the stop signal, an automaton for a head of at most 256 bytes with a literal among its first two characters; with a wildcard index, 32 grams looked up and 8 read, the first 32,768 bytes of a string and 262,144 grams of a document; 10 terms for the cost of a seek; for `$regexp` ([5.7](03-CQL.md)): 32 nested groups, a length of 1,000 with the repetitions written out, 64 different characters and ranges, 2,000 states before a determinization, 40,000 states × ranges before it and 20,000 after it, a determinization of 2,000, 65,536 of its units between two looks at the deadline, 1,000 states after each step and 20,000 in all, a table of 1 million entries; for `$fuzzy` a value of 64 characters and 128 bytes and a distance of 2; 16 MiB of automata in the cache of the node, built by at most a quarter of the processors; for `$phrase` 16 MB of positions of one row in the matcher, 65,536 steps between two questions to the stop signal, a document as 10 in `max_docs_visited` plus 1 for each 1,000 steps; 500 tokens analyzed as one more rejected candidate, 2 terms for each token of the average text, 4,096 characters of the text or of the tokens analyzed between two looks at the deadline; 1,048,576 of them for a query text and 1,024 for each of `max_analyzed_tokens` of a document; in the definition of an analyzer 16 filters, grams of 256 characters, shingles of 16 words, words of 255 characters for `standard` and for the stemmers, and 64 MiB held by the filters; for `$elemMatch` ([5.8](03-CQL.md)) at most 4 segments of a whole path that can be a position, 32 positions held open at once, at most 1,000 terms of `_trunc` read per segment in place of lookups, 1,000 terms for a candidate left to the matcher as for `$wildcard`, 10 documents read for one term of the budget, and 1,024 elements in the matcher between two looks at the deadline; the row estimate on the 8 largest segments, kept 10 seconds; at most 1,000 sub-ranges per list in an answer; 64 KiB, or the largest row received when that is less, as the smallest byte limit of a request |
| Slow attempts ([10.3, 10.4](06-READ-PATH.md)) | 3 × the expected time, at least 100 ms, and for a sort or a count at most a third of the time left to the statement; a third of the statement's timeout when none has answered, for the first replica of a sort or a count at most `search_move_after`; a tenth of the read timeout before another replica is asked for a row when the table has no speculative retry |
| Search protocol ([10.4](06-READ-PATH.md)) | 1.5 × the share with a floor of 32 entries, growth by 4; a term walk is abandoned at 4 × its estimate; 1,000 keys per stale-keys message; half of `search_merge_space` for the entries out of place of a sort; 1 KiB as the row size assumed by a coordinator without data of the table |
| Remembered ranges ([10.6](06-READ-PATH.md)) | 10,000 per table |
| Index options ([5.1](03-CQL.md)) | 64 sort paths per table: the bounds of `parse_space` were compared with documents of at most 64 sort paths ([6.3](04-WRITE-PATH.md)) |
| Vector stores ([14.2](07-SEARCH.md)) | compaction tiers of 4, segments 75% full; reads of records for shared nodes in groups of 16; a freeze at 500,000 vectors in the log, or a quarter of a full segment when that is less; a scan of codes in parts of 1 million; a pooled searcher is dropped above 1 MiB; runs of 2 million ids in filters and liveness passes; 1 million ids set aside per store; graph records kept per segment search, 1.25 × the beam; a bitmap instead of a list of ordinals above 1 match in 32; codebooks trained again at ten times the size; a search repeated with 4 times the K; pages of 512 bytes in the versions of the live set; 1/64 of `vector_recent_space` for the ids replaced since the last commit; places for the views kept for the continuations of sorts by score: twice the sets of views used in the busiest of the last ten seconds, from 64 to 256, each until its statement ends; a similarity of 0.995 on the scale (1 + cosine) / 2, a cosine of 0.99, for two vectors of one code to share a graph node, and at most 8 nodes of its code that a vector is compared with;  a quarter of the cores, at least one, for the scans after stopped walks, in which a vector read from disk counts as 80 codes; 1,000 visits of each segment that the budget of the request does not count (these three chosen, not measured); 16 runs of a shared node searched for a token during a walk |
| Hybrid sort ([14.3](07-SEARCH.md)) | 50 candidates for each side by default; 60 in the fused value `1 / (60 + rank)` |
| JSON ([4.3, 4.5](02-DOCUMENT-MODEL.md)) | 100 `_trunc` terms per document from the limits, besides one per path index; 1,000 levels of nesting in any JSON the index reads |
| Part of the format ([4.7](02-DOCUMENT-MODEL.md), [5.5](03-CQL.md)) | the position gap of 100 between the elements of an analyzed array; the 8,192 bytes beyond which an analyzed token is dropped; the 255 characters beyond which a word is not stemmed; the 64 bytes up to which `_exists`, `_null` and `_trunc` hold the path |

**Heap.** The budgets are the same fractions on every heap, but for `filter_read_space`, at most 64 MiB:

| | Share of the heap | 4 GB | 31 GB |
| :--- | :--- | :--- | :--- |
| `queue_space` + `refresh_queue_space` + `build_queue_space` | 7.0% | 128 + 32 + 128 MB | 992 + 248 + 992 MB |
| `indexing_buffer_space` + `version_map_space` | 7.8% | 256 + 64 MB | 1,984 + 496 MB |
| `search_space` + aggregations | 6.3% | 128 + 128 MB | 992 + 992 MB |
| `filter_max_concurrent` × `filter_read_space`, 16 range reads | 6.3% at most; 3.2% of 31 GB | 256 MB | 1,024 MB |
| **Index without vectors** | **27%; 24% of 31 GB** | 1.1 GB | 7.5 GB |
| `vector_recent_space` + `vector_compaction_space` + `vector_filter_space` | 17.2% | 128 + 512 + 64 MB | 992 + 3,968 + 496 MB |
| **Index with vectors** | **44%; 41% of 31 GB** | 1.8 GB | 12.8 GB |
| Memtables, at Cassandra's default | 25% | 1 GB | 7.8 GB |
| **Sum of the budgets** | **52%, 69% with vectors; 49%, 66% of 31 GB** | 2.1, 2.8 GB | 15.3, 20.6 GB |
| Reader state at its limit | 12.5% | 0.5 GB | 3.9 GB |
| Cassandra's requests in flight | 10% | 0.4 GB | 3.1 GB |
| **All at their limits** | **74%, 92% with vectors; 72%, 89% of 31 GB** | 3.0, 3.7 GB | 22.2, 27.5 GB |

- **With a vector index little is left.** The last row leaves 8 to 11% of the heap for everything that the next point
  lists, and for the collector. What gives way first when it is not enough is the collector, with full pauses, and not a
  budget. That all limits are reached at once is rare: `vector_compaction_space` is empty while no segment is built, and
  a full segment takes 2.9 of its 3.9 GB for about 25 minutes.
- **`vector_compaction_space` at 1/4 does not fit with the other defaults**: the last row would be 104%, and 101% of 31
  GB. It fits with smaller memtables, or on a node whose reader state stays small, which has few documents beside its
  vectors. It is measured on neither; row 11.13 of the [plan](IMPLEMENTATION-PLAN.md) measures both values.
- Outside the budgets: reader state, live-document bitsets and the positions of the tombstones that the merge policy
  keeps, up to 1 bit per document, 125 MB per billion documents ([section 6.7](04-WRITE-PATH.md)), up to about 3 GB on
  the largest reference node while it builds a generation ([section 18.1](08-SCALABILITY.md)). When merges fall behind
  the effective backlog limit keeps the reader state within 1/8 of the heap, 0.5 GB of 4 and 3.9 GB of 31, unless not
  even its floor of 10 fits; the parsed trees and the descriptions of the indexer threads, at most `parse_space`, 2.9%
  of the heap, unless one document takes more (0.46 GB with the limits at their maximum), and as much again for the
  trees of validation; the trees of the matchers on the read stage, one document at a time per read thread, which take
  no permit: about 1.1 GB for 32 read threads that all read the worst accepted documents with the limits at their
  defaults, at most 4.7 GB, the bound of their trees, with the limits at their maximum; the live set of the vector
  stores, one bit per stored vector, or up to two when vectors share graph nodes (20 to 40 MB for 125 million, [section
  14.2](07-SEARCH.md)); and Cassandra's own requests in flight (10%) and repair sessions (up to 6%).
- **A startup check** adds the budgets, the memtables, the **limit** of the reader state, which is low at the start and
  grows later, and a tenth of the heap for Cassandra's requests, and logs the sum. It warns above 93% of the heap, just
  over the defaults with a vector index, and names the settings that take most; above 100% it logs an error. It also
  warns when a JSON index exists and the value of `memtable_flush_writers` is 1. It never refuses to start, since the
  table must stay available. It logs the effective backlog limit with the `vm.max_map_count` it read, and again when the
  limit changes, and warns when even 10 does not fit: `JSON index: <n> open shards do not fit in <maps | reader state>:
  <needed> needed, <budget> available. Raise vm.max_map_count (now <value>) | the heap (now <value>), or drop an index`,
  with both budgets when neither is enough. The node starts, and is not protected when all its shards fall behind
  ([section 6.7](04-WRITE-PATH.md)).

**Threads and effective values** on three machines:

| | Laptop: 4 GB heap, 8 cores, 1 directory | 31 GB heap, 16 cores, 1 directory | 31 GB heap, 128 cores, 4 directories |
| :--- | :--- | :--- | :--- |
| `indexer_threads`, `commit_threads` | 4, 2 | 8, 4 | 32, 16 |
| `merge_threads`, `build_threads` | 2, 2 | 4, 4 | 16, 16 |
| `search_threads`, of which `aggregation_threads` | 4, 2 | 8, 4 | 32, 16 |
| Index threads without vectors | 14 | 28 | 112 |
| `vector_build_threads`, `vector_search_threads` | 4, 32 | 8, 64 | 16, 128 |
| `max_shards_per_node` | 16 | 124 | 124 |
| Initial shards of a table ([section 3.1](01-ARCHITECTURE.md)) | 4 | 8 | 8 |
| `min_free_space`, per directory | 5% of the disk, at least 2 GiB | 5%, from 20 to 100 GiB | 5%, from 80 to 100 GiB |
| `search_merge_space`, `aggregation_space` per request | 32 MiB | 64 MiB | 64 MiB |
| `filter_read_space` | 16 MiB | 64 MiB | 64 MiB |
| Vectors per freeze, per segment (1,536 dimensions, one store per directory) | 10,000, 500,000 | 78,000, 3.9 million | 20,000, 3.9 million |
| `vector_codes_space` | half of the RAM beside the heap | the same | the same |

The pools without `vector_search_threads` can use every core at once, and compete with Cassandra's reads and
compactions. Builds, merges and graph construction run at a lower priority than indexing, and `vector_search_threads`
mostly wait for reads. The queues of a 128-core node hold a few seconds of writes with a 31 GB heap: raise the heap or
`queue_space` before adding indexer threads.

**With several data directories, prefer at least 3 `indexer_threads`**; the default is 2 on a node with up to 5 cores.
With 2 threads, while a build or a refresh reads rows from a slow directory and live writes fill another one, the place
kept in the second one for those reads costs the live writes there up to about 40% of their indexing throughput, until
the reads end ([section 6.3](04-WRITE-PATH.md)). With 3 threads or more no loss was measured: raise the setting on a
node that suffers from it, which takes a restart.

## 21. Operations

What an operator has to know, in one place; the runbook is written with the release that introduces the index.

| Topic | Rule |
| :--- | :--- |
| Density | up to 1 billion documents per node with every query shape; the sizing rule is in [section 18.1](08-SCALABILITY.md) |
| Disk headroom | on each data directory: twice the shard being split (up to 160 GiB each) + `max_segment_size` × `merge_threads` + sstable compaction + the sstables kept while pending (at most `build_threads` × `build_window_bytes`) + the sstables that a build of the whole table reads and that are compacted meanwhile, up to a copy of the table, also after a restart that builds an index again + 2 × `min_free_space`, below which builds pause. On a node that builds a generation: a second copy of the Lucene side (checked before the build starts; a build that runs out of space pauses). Vector stores, 2.5 KB for each vector of 1,536 dimensions: 1.4 × the live vectors, at least 1.25 × and two full segments (20 GB), or 2.25 × with many copies of few vectors ([section 14.2](07-SEARCH.md)), which covers dead vectors, logs and compaction outputs beside their inputs. Each retained snapshot that includes the index: up to a full copy of it |
| Memory | about 100 bytes of page cache per document for keys and versions, out of RAM − heap − `memtable_offheap_space` − `file_cache_size` − locked vector codes, beside what sstables need ([section 18.1](08-SCALABILITY.md)); heap as section 20. `RLIMIT_MEMLOCK` unlimited: a limit is shared with the lock of the JVM at startup, which takes the whole virtual size of the process, so with a limit either the JVM is not locked or the vector codes may not fit. The packages set it in `limits.d`, which systemd units ignore: set `LimitMEMLOCK=infinity` there. Vector searches use direct memory: 20 MB with 64 threads, 72 MB with `traversal_codes: disk`, inside `vector_native_space`. The bloom filters of the segments being written use native memory: about 107 MB per 5 GiB segment, at most (`merge_threads` − 1) × 107 MB + 5 MB for the merges ([section 6.7](04-WRITE-PATH.md)) |
| JDK with vectors | 22, with which the vector indexes are measured. They work on 21 without the native kernels, and on 17 and 11 with scalar code: several times the CPU for graphs and searches, and a warning in the log ([section 14.2](07-SEARCH.md)) |
| Before the first JSON index | (1) `storage_compatibility_mode` at `UPGRADING` or `NONE` on every node: the shipped `cassandra.yaml` says `HCD_1`, with which `CREATE INDEX` is rejected. It is a rolling restart that ends the possibility to go back to the 4.x line, with or without an index. (2) `memtable_flush_writers` at least 2: the default is 1 with several data directories, and every flush of an indexed table would hold the flushes of all tables during its commits ([section 6.5](04-WRITE-PATH.md)). (3) `json_index.allow_create`, only once every node runs a release with the index. (4) a heap of at least 4 GB: the reader state may take 1/8 of the heap, at 1 MB per segment until it is measured, and each serving shard needs room for 30 segments, so 1 GB has room for 4 shards. Existing shards are opened on a smaller heap, with the warning of section 20 |
| A node without the index when one is created | the coordinator does not detect an HCD 2 build without the index. On that node the definition is saved in its schema but the index is not created; its schema version stays apart (schema disagreement in `nodetool describecluster`), every later schema change of the table fails there, the writes it coordinates are not validated, `expr` on it fails with a server error, and it **does not start again on its old build**. Recovery: upgrade that node to a release with the index; or start it with `-Dcassandra.index.unknown_custom_class.ignore=true`; or drop the index from another node |
| Several datacenters | `system_distributed` with `NetworkTopologyStrategy` in every datacenter before the first path index: it is created with `SimpleStrategy`, which can put all the replicas of a build record in one datacenter (a warning at `CREATE INDEX`). Changes of the record are lightweight transactions at `SERIAL` with `QUORUM`, which need a majority across the datacenters ([section 9.4](05-BUILDS-LIFECYCLE.md)) |
| A new sort path (`CREATE INDEX` with `sortable`) | every node writes its documents again at the same time ([section 9.4](05-BUILDS-LIFECYCLE.md)), so every replica of a range is slower meanwhile: choose a quiet time. `build_threads`, the compaction throughput and the pressure of the queues bound it. Keep free, in each data directory, one and a half times the size of the index, for the replaced documents and the merges that drop them; about one times stays in use until later merges |
| CPU during a generation build | live writes are indexed twice, plus the scan: start one only when the indexer threads are busy less than half of the time and live merges use less than half of `merge_throughput` |
| Alerts | section 21.1 |
| Incidents | section 21.2; the first answer to an incident caused by the index is `nodetool json_index disable`: the base table keeps serving reads and writes. `enable` afterwards. Until those two are built (row 4.5 of the [plan](IMPLEMENTATION-PLAN.md)): `disable_reads` against the cost of queries, `set skip_validation true` against that of the validation, and `DROP INDEX` for the rest |
| Overload | coordinators refuse client writes with `OverloadedException` when most local replicas of a key are behind. Nothing was sent, so the write can be tried again with a back-off; drivers do it by themselves only for statements marked idempotent. A single slow replica, or a slow remote datacenter, refuses nothing: its base table takes every write, its index gets gaps and is not indexed there until the load falls. The index never creates hints. Treat a sustained rate of refused writes, or of gaps, as an alert: lower the write rate, add indexer threads or nodes |
| Bootstrap, replace | the node serves the base table when streaming ends; its ranges are reported not indexed until built. **With racks equal to RF expand one rack at a time**: its nodes share no range, so they can be added one after the other without waiting for their builds; start the next rack when `nodetool json_index status` shows no range not indexed on them. In any other layout wait after every node. After a crash during `bootstrap_index_wait`, repair the node. Apply the per-table overrides again on a replaced node |
| Snapshots | an ordinary snapshot, and every automatic one (truncate, drop), holds sstables only. `nodetool snapshot --with-json-index` includes the index ([section 12](05-BUILDS-LIFECYCLE.md)). Merges soon rewrite what a snapshot links, so a retained one grows to a full copy of the index: its size is in `listsnapshots` |
| Restore | node stopped, `json_index/` deleted in every data directory, then sstables and index files, the index journal included, of the same snapshot on the same token layout, with the index not dropped since: no build. After a restore of the whole cluster without index files, index queries fail until the builds end. Sstables alone, or another layout: they are pending and their ranges are not indexed until built. `nodetool refresh` and `import`: until the rows are built the node refuses the index queries of the ranges received when they are many, and answers with a warning when they are few. Files put in the table's directory over sstables of the same name, with the node stopped, are seen at the start, which builds again the shards that they meet. Sections [9.2](05-BUILDS-LIFECYCLE.md), [12](05-BUILDS-LIFECYCLE.md) |
| Offline tools | they never open the index (it is inert outside daemon mode). Prefer `nodetool scrub` and `upgradesstables`, whose rewrites the journal records. After `sstablescrub`, `sstableupgrade` or `sstablesplit` the rewritten sstables are unknown and are built again: the ranges are not indexed for about the time of a full build, one node at a time |
| Rolling restart | at most one node of a range at a time, as for the base table. Restart the next one once `json_index_status` of the last one is `built` and has no reason: any other reason hides `Awaits hints since` while that wait goes on. Each restart gives it, for a few seconds when there are no hints, for a minute or more when a node of the ring is down, and while all the replicas of a range have it each count and sorted query has a warning ([section 10.6](06-READ-PATH.md)); restarting during a generation build is safe: the lease is taken again. Stop a node with `nodetool drain`. A start opens the index as the stop left it and builds only what was still to build. It builds shards again when it cannot trust them: without the journal of the index, after sstables left the table with no rewrite known to it, **after a flush that did not wait for the index and whose sstable was compacted before the index caught up with it** (`FlushWaitsExpired` over 0; only for an sstable over `build_window_bytes`, or when the node stopped before the index caught up: a node that misses nothing, whose restart builds its index again all the same), or after one of two stops. The first is a crash between the record of a stream and its commit; the second a drain that ends, by its timeouts, before a compaction has recorded its outputs. These three build again only the shards that the sstables concerned meet, which are all of them when an sstable covers the whole ring. The log warns with the reason, and `StartupRebuilds` is over 0; the node refuses the index queries until these builds end: wait for them before the next restart, or `LOCAL_QUORUM` fails. **When every file of an index is gone**, as after the loss of its directories, the node cannot tell it from an index that is new to it: the start builds the whole table without a warning, and `StartupRebuilds` stays 0. Until the build ends the node refuses the index queries, and `json_index_status` shows the index building |
| Topology operations, bulk loads | a node that takes the ranges of another one, by `decommission`, `removenode` or `move`, or receives them by `nodetool rebuild`, refuses only those until it has built them: index queries are served at `LOCAL_QUORUM` with RF 3 when the other replicas are up, and fail at `ALL`. In a new datacenter where every node runs `nodetool rebuild`, `LOCAL_QUORUM` fails on the ranges received and not built yet, but **the ranges not received yet are answered without their rows and without a warning**, as by a read of the table without the index: send no `LOCAL_*` query to the datacenter until `nodetool rebuild` has ended without a failure, for all the ranges, on every node of it, and `UnindexedRanges` is then 0 on each. The index of a node that reports only some ranges is listed as built meanwhile; the log says when each build ends (`Built the JSON index of`), and `nodetool compactionstats` lists those that run. During the build of a small repair or import the answers go on, with a client warning that they can miss rows. The ranges of a large one are refused until they are built: `sstableloader`, or an import on every replica, leaves no other replica for them, and their queries fail at every level until the builds end. **Import, then wait for the build** before the queries are sent again: `UnindexedRanges` and `IncompleteRanges` are then 0 on every node. See the table of [section 9.1](05-BUILDS-LIFECYCLE.md). Do one operation at a time, and wait until every build has ended before the next one |
| A stopped build | `nodetool stop INDEX_MAINTENANCE` stops the builds of every table. **A stopped build is not tried again, and nothing that the node receives meanwhile is built either**, until `nodetool rebuild_index <keyspace> <table> <index>`, a truncate or the next start of the node: run `rebuild_index` for each index that had a build. Until then the index goes on refusing the queries, or the ranges, that wait for the rows; for those of a small repair or import it goes on **answering with a warning, and can miss the rows as long as nobody builds them**. `UnindexedRanges` and `IncompleteRanges` stay over 0, as do the columns of `json_index_status`. The state stays `built` when it was, with the reason |
| An index that dropped writes | after an overload the node refuses the index queries of the token slices of the shards that dropped writes, and answers the others: `SlicesBeingHealed` is over 0, and `json_index_status` has the reason, `writes of the table were dropped without being indexed`. The reason counts those dropped because `an older write of their shard had waited as long as a flush waits`: the node is too slow for the write rate, or a disk of the index did not answer for 25 seconds. **It heals by itself**: once the shard is under `admission_high_mark` the node flushes their memtable, once per `gap_flush_min_interval` at most, builds the sstables that hold them once the pressure of the shard is under 50% (or under `admission_high_mark` less 10, when that is lower), and serves the slice again. The log has a line when a slice is refused, and one when it is served again, with the rows built and the time. While the write rate stays too high the shards go on dropping writes and the slices stay refused: lower it. **What needs you**: *A slice that stays refused* below |
| A slice that stays refused | `SlicesBeingHealed` over 0 with a low `Pressure`. See `json_index_status`: (1) the reason ends with `nodetool rebuild_index`: some rows can only be built from the whole table, as the sstable that held them was compacted before its build (one over `build_window_bytes`, or beyond `build_threads` × `build_window_bytes` in all). `nodetool rebuild_index <keyspace> <table> <index>` empties the shards and builds the whole table, and the node refuses every index query meanwhile; a restart, or a truncate, ends it too. While a disk is slow do not run it: a batch or a commit that lasts longer than `flush_wait_timeout` while the shards are emptied makes them fail. (2) The state is `built` and the reason says that the build was stopped, by `nodetool stop`: `nodetool rebuild_index` builds the table without emptying the shards, and the other slices are answered meanwhile. (3) The log has a failed flush of the table: correct the disk and restart the node. (4) The state is `failed`, with `failed and takes no entry any more` and the cause: a shard has failed, and the command is refused. Correct the cause and restart the node. The command also fails, at once, when a shard drops writes again while it runs: the node goes on building those by itself |
| `rebuild_index` refused by the journal | the message is `its journal cannot record that its shards are emptied`. Nothing was emptied, and the index goes on as before. When the disk of the journal was only slow (`a disk does not answer in time`), the record can still reach it, and the next start then builds every shard again: correct the disk, and give the command again before a restart |
| Upgrade | binaries, one node at a time. The release that introduces the index has one format and nothing to confirm; later formats: section 19.4 |
| Rollback to an earlier release with the index, same format | the binaries, one node at a time, after removing from `cassandra.yaml` the `json_index` settings that release does not know: an unknown key stops the start. Nothing is rebuilt |
| Rollback to a release without the index | with all nodes up: drop the JSON indexes; check that the schema agrees and that no node lists them; **remove the `json_index` section from every `cassandra.yaml`** (an older release refuses to start with it); then the binaries, one node at a time. A node that was down during the drop still has the index in its schema: start it on the new release first, or on the older one with the system property that ignores unknown index classes (`cassandra.index.unknown_custom_class.ignore`). That node then answers that the index is queryable; coordinators of this release do not route index queries to it, because of its version ([section 5.2](03-CQL.md)) |
| Whole-table counts and aggregations | one at a time per node; set the driver's request timeout to `aggregation_timeout` |
| Moving the index | `nodetool json_index relocate` |
| Security | the index adds no permission: `SELECT` on the table is enough for `expr`. `nodetool json_index` needs the JMX permissions of any operator command. The virtual tables show path names, which come from user documents, to whoever may read them. Expressions carry values from documents: the slow query log prints only the name of the index; the audit log and `system_views.json_index_queries` cut them at `logged_expression_max_bytes`; a statement that did not parse or was not valid, a value made by a function or a cast in the audit log, and the full query log, keep them whole. So do, for every statement: `system_traces.sessions`, for a traced request; `system.prepared_statements`, when the value is in the prepared text; and `system_views.queries`, while a `QUERY` or a `PREPARE` runs. Binding the expression keeps its value out of the text in all of them |

**What the clients of a restarted node see.** The node opens its indexes and replays the commit log before it listens for clients: until then a connection is refused, and the coordinators of the other nodes send their reads elsewhere. From then on it answers the index queries, the first ones in up to a second as the caches are empty. None is refused, unless the start has something to build. Measured on one node, so with a replication factor of 1, with 16 cores, busy with other work, a heap of 4 GB, one sort path, and the files in the page cache:

| 1 million documents, of 330 bytes if not said, then | Connections refused | First right filter, sort and count after that | Refused queries |
| :--- | :--- | :--- | :--- |
| a clean stop | 5.6 to 8.9 s | 0.1 to 0.5 s | none |
| `kill -9`, no load | 6.5 to 7.2 s | 0.2 to 0.3 s | none |
| `kill -9` under 32,000 to 41,000 writes a second for 30 s, up to 2.7 million documents in the end | 23 to 37 s | 0.3 to 0.6 s | none |
| the same with documents of 2 KB, 16,000 writes a second, up to 1.7 million documents in the end | 19 to 23 s | 0.2 to 0.5 s | none |

The write rates are those that the index accepted: the client with documents of 2 KB sent the writes refused as overloaded again. The first two rows come from an earlier version of the code, with another load on the machine, so they do not compare with the last two.

Two things make the start after a crash under writes long. The replay writes the documents to the index as well, 29,000 to 39,000 of 330 bytes a second here, or 11,000 to 13,000 of 2 KB: its time grows with what the commit log holds, and a clean stop leaves it nothing to do. When the crash interrupts a flush, the start first replaces the documents that the shards have committed ahead of it, one shard after the other: 14 of the 36 s of one start here, for 552,000 documents. A start that builds the whole index refuses its index queries with `INDEX_BUILD_IN_PROGRESS` once the clients are connected, for 17 to 23 s here; reads by key are answered meanwhile.

**Is an index usable?** One query to any node tells, from what the node has in memory: it reads no file and no table.

`SELECT * FROM system_views.json_index_status WHERE keyspace_name = 'ks' AND table_name = 't'`

| Column | Meaning |
| :--- | :--- |
| `index_name` | one row for each JSON index of the table |
| `kind`, `path`, `options` | `document`, or `path` with the path; the options of the index |
| `queryable` | whether this node answers the queries of the index, as it decides itself for each of them. False: it refuses them all. A path index also needs the document index. True with `pending_ranges` over 0: it refuses only those ranges |
| `state`, `reason` | on this node: `built`, `building`, `failed`, `stopped` or `reads disabled`, and why it is not built or its last build failed. An index that is `built` has a reason too while the slices of shards that dropped writes are refused, which `reads disabled` tells as well after its own reason, when a build of what the node has received failed or was stopped, or when no build of it runs or is asked for, as after a stream or an import that failed once the table had its sstables: `nodetool rebuild_index` then builds it. The last one can show for a moment for an import that did not fail, until its build is asked for. When an sstable cannot be read, only a restart helps ([section 9.1](05-BUILDS-LIFECYCLE.md)). `stopped`: by `nodetool stop`, until `nodetool rebuild_index`. `Awaits hints since <time>`: the node was down, and the sorts and the counts search other replicas until it has its hints; it names the nodes that have hints for this one and are down, or whose delivery is paused; `queryable` stays true, and filters use it. Any other reason is shown in its place, that of disabled reads too: the wait goes on meanwhile. A path index with a feature of a later release stays `building`, and the reason says so |
| `progress` | percentage of the build that runs, null when none does. A shard counts as much as another |
| `pending_ranges` | token ranges received and not built yet, for which the node refuses the queries, null when no shard is open or when another index is the document index of the table |
| `incomplete_ranges` | the same for those of small repairs and imports, for which it answers with a warning |
| `placeholders` | documents of the table that wait for their rows to be read again, as the metric `Placeholders`: over `max_recheck_rows`, sorts can be refused |
| `nodes` | the state on every node of the ring by `address:port`, this one included, as this node knows it from gossip, some seconds late: `built`, `building`, `failed`, `unknown` or `down`. One whose reads are disabled is `building` here. Ranges and stopped builds are not told by gossip. A node that holds no replica of the keyspace is listed too, as `built`: count only the replicas |

What a node reports and does when it dropped writes, when its reads are disabled and while it awaits hints:

| Dropped writes | Reads disabled | Awaits hints | `state`, `reason` | The other nodes see | Filters | Sorts and counts | Admission |
| :-: | :-: | :-: | :--- | :--- | :--- | :--- | :--- |
| - | - | - | `built` | `built` | served | served | by its pressure |
| x | - | - | `built`, the losses | `built` | the slice is refused | the slice is refused | as a failed one |
| - | x | - | `reads disabled`, since when | `building` | refused | refused | by its pressure |
| - | - | x | `built`, `Awaits hints since` | `built` | served | other replicas first | by its pressure |
| x | x | - | `reads disabled`, since when, the losses | `building` | refused | refused | as a failed one |
| x | - | x | `built`, the losses | `built` | the slice is refused | the slice is refused, other replicas first for the rest | as a failed one |
| - | x | x | `reads disabled`, since when | `building` | refused | refused | by its pressure |
| x | x | x | `reads disabled`, since when, the losses | `building` | refused | refused | as a failed one |

*As a failed one*: for the slice, while the pressure is under `admission_high_mark`, the replica counts only once
another one is over it. Over the mark it counts as any other in every row. Its dropped writes are built, and its hints
come, also while its reads are disabled. A failed index refuses everything.

A client that chooses between a sort in the index and one in memory asks `nodes`: the index can serve `LOCAL_QUORUM`
when enough replicas of the keyspace are `built`. The answer can be out of date when the query comes, so the client
still handles `INDEX_NOT_AVAILABLE` and `INDEX_BUILD_IN_PROGRESS`. With an authorizer it needs `SELECT` on the table
`system_views.json_index_status`.

### 21.1 Metrics and alerts

Table metrics are under `type=JsonIndex` with keyspace and table; node metrics have no table. A test checks that
every metric of the phases delivered so far exists. The thresholds are the starting point of the operator's alerts.

A gauge marked *total* counts since the shards of the table opened, and restarts at 0 when they open again, as after a
restart of the node: monitoring treats it as a counter that can reset. The table metrics are removed at the drop of the
index, and an index created again starts from 0. The name of a bean is `org.apache.cassandra.metrics:type=JsonIndex`,
then `keyspace` and `table` for a table metric, then `name`.

| Metric | Type | Scope | Meaning | Alert |
| :--- | :--- | :--- | :--- | :--- |
| `QueueDelay` | timer, µs | table | time of a write between its enqueue and the end of the apply of its batch | p99 over 10 s for 5 minutes |
| `QueueUsedPercent` | gauge, % | node, table | of the node, the share of `queue_space` in use; of a table, what it holds there over what it can hold now, its own share and the room left to all | over 80% for 5 minutes |
| `Pressure` | gauge, % | table | the highest pressure that a shard of the table on this node reports ([section 6.3](04-WRITE-PATH.md)): a write is refused when more than half of its local replicas are at `admission_high_mark`; at 100 the shard is full: the builds and the replay of the commit log wait for it. It is an estimate, and no live write is dropped for it | at or over `admission_high_mark` for 1 minute |
| `AdmissionClosedForSpace` | gauge, total ms | table | how long this node asked the coordinators to refuse the writes for it alone, as the table held over 80% of its room in `queue_space`: 30 seconds at most each time ([section 6.3](04-WRITE-PATH.md)). It counts also while the index of the node has failed, when they do not listen | growing |
| `RefreshLag` | gauge, ms | table | age of the oldest write that may not be visible, from the watermark of the shard the most behind; the failed shards do not count. Without writes it goes back near 0 at each tick of the refreshes | over 30 s, or 6 times `refresh_max_interval_ms` when that is more, for 5 minutes |
| `WritesRefusedByCoordinator` | meter | table | writes refused by the admission, and those that found no space for their validation in time | any sustained |
| `ValidationSkipped` | gauge, 0 or 1 | node | `skip_validation` is true | 1 for 1 hour |
| `RejectedDocuments` | gauge, total | table | documents that could not be made or that Lucene rejected: every query reads their rows | growing |
| `MatchFailures` | meter | table | rows left out of an answer because their test against the filter, or the making of their sort key, failed unexpectedly: the log names the key. A row on which an analyzer fails is not one of them: it fails the read, and the log has `an analyzer failed on it` with its key | any |
| `TruncatedDocuments`, `LateDocuments` | gauge | table | documents cut at a limit; applied after the purge of their tombstone | no alert |
| `AnalysisCutDocuments` | gauge, documents | table | documents whose text was cut for a path index with an analyzer, at `max_analyzed_tokens` or because the analyzer failed: every `$match` on that index reads and analyzes their rows. It is as of the last look at the placeholders | growing: raise `max_analyzed_tokens`, unless the log has `on which its analyzer failed`: that line names the key of a row, whose document must change |
| `EntriesDropped` | gauge, total | table | entries dropped without being indexed: the queries of the slices of their shards are refused until the node has built them (`SlicesBeingHealed`) | growing |
| `SlicesBeingHealed` | gauge, slices | table | shards that dropped writes and whose token slices are refused until their rows are built, which the node does by itself ([section 6.5](04-WRITE-PATH.md)) | over 0 for 15 minutes with `Pressure` under 50% (*A slice that stays refused*) |
| `EntriesDroppedOverCeiling` | gauge, total | table | those of `EntriesDropped` whose shard held a live write that had waited as long as a flush waits, 25 seconds by default | growing |
| `Gaps` | gauge, shards | table | shards that have a gap for an epoch that has not ended | over 0 for 15 minutes |
| `GapFlushes` | gauge, total | table | flushes that the index asked for to build the writes that it dropped, once per `gap_flush_min_interval` at most | growing for 1 hour: the shards go on dropping writes |
| `GapAge` | gauge | table | age of the oldest gap | over 15 minutes |
| `GapsNeedRestart` | gauge | table | gaps of an epoch whose flush failed, which only a restart ends; the switch of a rebuilt shard or of a new generation may wait for it ([section 9.1](05-BUILDS-LIFECYCLE.md)) | over 0 at once |
| `StalledDirectories` | gauge, directories | node | data directories in which an indexer thread or a commit does nothing | over 0 for 1 minute |
| `IndexerBusyPercent` | gauge, % | node | share of `indexer_threads` that work at the moment of the read: average it over some minutes. A thread that died and could not be replaced counts as one that does not work | over 80% for 1 hour; over 50%: do not start a generation build |
| `MergeRateUsedPercent` | gauge | directory, live or other | share of `merge_throughput` in use | live over 50%: do not start a generation build |
| `RefreshReadFailures` | gauge, total | table | base reads of refresh entries that failed | growing |
| `BarrierWait` | timer | table | time a barrier waits in the queues | over `flush_wait_timeout` |
| `PendingSSTables`, `PendingSSTablesAge` | gauge | table | sstables not indexed yet, age of the oldest | age over 1 hour outside a bootstrap |
| `UnindexedPercent` | gauge | table, cause | share of the node's tokens not indexed, in all and by cause: bootstrap and first build, which count toward `max_unindexed_percent`; failed shard; gap; other | over 0 for 1 hour; at once when the node's indexes are not queryable |
| `UnindexedRanges` | gauge, token ranges | table | ranges received from a node that leaves or moves, by `nodetool rebuild`, or by a large repair or import, and those of sstables unknown at the start, whose rows are not built: the index reports them, and answers for the others ([section 9.1](05-BUILDS-LIFECYCLE.md)) | over 0 with no build running: `nodetool rebuild_index` |
| `IncompleteRanges` | gauge, token ranges | table | ranges received by a small repair or import whose rows are not built, also when their build failed or was stopped: the answers for them can miss rows, and carry a warning ([section 9.1](05-BUILDS-LIFECYCLE.md)) | over 0 with no build running: `nodetool rebuild_index` |
| `BuildFailures` | gauge, total | table | builds that failed since the index opened, each tried again after a back-off; meanwhile the index refuses its queries, or reports the ranges not built | growing |
| `RowsReadByBuilds` | gauge, total | table | rows that builds have read since the index opened, without those of path indexes | about the size of the table soon after a restart: see `StartupRebuilds` |
| `StartupRebuilds` | gauge | table | what the last start of the node built from nothing although it found files of the index: 1 for the whole index, else the number of shards. The log says why ([section 9.3](05-BUILDS-LIFECYCLE.md)) | over 0 |
| `FailedShards` | gauge, shards | table | failed shards | over 0 for 30 minutes |
| `ShardsNeedOperator`, `PausedShards` | gauge | table | shards that no longer retry; shards paused for space | over 0 at once |
| `ShardLimitReached` | gauge | node | `max_shards_per_node` reached, or an effective backlog limit of 10 does not fit with the open shards: no split, no generation build, and in the second case no `CREATE INDEX` and no rebuild beside a serving shard | 1 at once |
| `NotOwnedBytes` | gauge | table | index data outside the ranges of the node, until a cleanup | none |
| `Placeholders` | gauge | table | documents to make again from their rows, as counted by the last round of the background task, up to an hour ago ([section 6.5](04-WRITE-PATH.md)) | not falling for 2 hours: `RefreshReadFailures` and the log tell reads that fail from deletions that no compaction purges |
| `RecheckDocuments` | gauge | table | documents always checked against the row | no alert |
| `FlushWaitsExpired` | gauge, total | table | flushes that did not wait for every shard, each counted once | more than 1 per hour |
| `ShardCommitTime` | timer, µs | table | commit of one shard, when it has something to commit; one that fails counts too | p99 over 5 s |
| `JournalWriteFailures`, `JournalCopies` | meter, gauge | table | records that could not be written; good copies (2 normally, 0 = unavailable) | any; below 2 for 1 hour, 0 at once |
| `OrphanedDirectories` | gauge | table | directories the journal does not name | over 0 |
| `PurgeSuspended`, `GenerationBuildPaused` | gauge | table | a clock jump; too many failed nodes | 1 at once |
| `MergeBacklogBytes` | gauge, bytes | node | size of the segments that the shards still have to merge, measured once a second; the failed shards do not count | growing for 6 hours |
| `BuildProgress`, `BuildStalled` | gauge | table | share done; seconds without a new window | stalled over 30 minutes |
| `FreeSpaceMargin` | gauge | directory | free space minus `min_free_space` | below 100% of `min_free_space`: builds are paused; below 0 at once: shards are paused |
| `BudgetUsedPercent` | gauge | node, budget | each heap budget of section 20 | over 95% for 15 minutes |
| `ReaderStateBytes`, `LiveDocsBytes` | gauge | node | heap outside the budgets; the second includes the live set of the vector stores | sum with the budgets and the memtables over 85% of the heap |
| `MappedFiles` | gauge | node | mapped index files, beside `vm.max_map_count` | over 70% of the limit; at `max_mapped_files_percent` splits and builds are refused |
| `MergeBacklogLimit` | gauge, segments | node | the effective backlog limit in segments per shard ([section 6.3](04-WRITE-PATH.md)) | 10, the floor, for 10 minutes: no room for more shards; raise `vm.max_map_count` or the heap |
| `Queries` | timer | table, kind | index queries: filter, sort, BM25, vector, count, aggregation | the service's own target |
| `QueriesFailed` | meter | table, reason | one per failure reason | any reason above 1% of `Queries` |
| `DegradedReads` | meter | table | reads answered with fewer replicas ([section 10.5](06-READ-PATH.md)) | any, unless expected |
| `StaleEntriesNotRepaired` | meter | table | stale entries that read repair does not correct (`read_repair = 'NONE'`) | none |
| `StatusEntriesOmitted` | gauge | node | JSON indexes left out of the gossiped status for its size ([section 10.6](06-READ-PATH.md)); does not cover a status that is not sent at all | over 0 |
| `StatusNotSent` | gauge | node | 1 while the status is too long to be gossiped also without the JSON indexes that can be left out: the other nodes have older statuses, or none ([section 10.6](06-READ-PATH.md)) | over 0: drop unused indexes |
| `IncompleteAnswers` | meter | table | answers that carried an "incomplete" warning, or the one of an estimated count | sustained outside a build and the time after nodes were down or restarted |
| `ReadsInReducedMode` | gauge, total | table | searches and counts of a shard whose filter did not fit `filter_read_space` once the other segments were released, so that they closed and opened again its iterators at each use, also those that then stopped at their timeout ([section 10.3](06-READ-PATH.md)) | growing: raise `filter_read_space`, or simplify the filter |
| `PatternTermsRead` | gauge, total | table | terms read for `$wildcard`, `$regexp` and `$fuzzy` ([sections 5.6, 5.7](03-CQL.md)), and what an `$elemMatch` counts in the same budget ([section 5.8](03-CQL.md)); the reads that failed for `max_pattern_terms` are in `QueriesFailed` | sustained above 10 million per second, about one read thread: create a wildcard index |
| `ActiveSearches`, `SearchesRefused` | gauge, meter | node, kind | running searches; requests over a concurrency limit, on replicas and on coordinators | refused sustained |
| `SearchMessages`, `SearchRounds`, `SearchFetchedRows` | meter | table, kind | with the search verb: messages to replicas, rounds, rows fetched per statement | none |
| `SearchContinuations`, `SearchMovedAttempts`, `SearchEntriesDropped`, `SearchIncompleteRanges` | meter | table, kind | with the search verb: requests that continue an answer; attempts moved to another replica; entries received and not used; incomplete ranges used | none |
| `SearchLatency`, `SearchFetchLatency`, `SearchQueueTime` | timer | table, kind | with the search verb: the search part and the fetch part of a statement; the time a request waits for a slot | none |
| `Disabled`, `UnreadableFormat` | gauge | node, table | the kill switch; a format this release cannot read | 1 for 1 hour; 1 at once |
| `VectorCodesUnlockedBytes` | gauge | table | codes, ids and lists of shared nodes not locked in memory, per vector index, without the inputs and outputs of a running compaction | over 0 |
| `VectorFreezeBytes`, `VectorMergeBytes` | counter, bytes | table | per vector index: written by freezes, and by merges with the bulk logs and bulk segments. Divided by the vectors added they are the cost of writing | none |
| `VectorMergeTime` | timer | table | per vector index: each merge and each bulk segment, from its start to its publication | none |
| `VectorDiskBytes` | gauge, bytes | table | per vector index: all the files on disk, the outputs of running merges and the files that wait for their last reader included | none; `FreeSpaceMargin` has the alert |
| `VectorWorkPending` | gauge | table | per vector index: scans of a build that run or are due, bulk logs, freezes and merges that run or are due, a running liveness pass, vectors to be added again, and the vectors of the insert queue. **0 says that builds and merges have finished**; `nodetool json_index wait_for_vectors` waits for it | with `VectorCompactionBacklog` |
| `VectorNativeBytes` | gauge, bytes | node | native memory in `vector_native_space` | over 95% of its limit for 15 minutes |
| `VectorBulkLogVectors`, `VectorRowsRejected` | gauge, meter | table | vectors of a build not in a segment yet; rows rejected for their vector | not falling for 1 hour; any sustained |
| `VectorSearchLimited`, `VectorSegmentsScanned`, `VectorSegmentsSearchedAgain`, `VectorSharedNodeReadsLimited` | meter | table | searches with the note "search stopped"; segments scanned after a walk that reached its limit or the budget of its request; second searches of a segment; searches that reached `vector_shared_node_reads` | above 1% of the vector queries; no alert for the others |
| `VectorQueue`, `VectorDeadPercent`, `VectorDeadIdsPercent`, `VectorCompactionBacklog` | gauge | table | per vector index; the second counts dead graph nodes, the third dead vectors, those of live nodes included | queue full for 5 minutes; dead graph nodes over 30%; dead vectors over 60%; backlog growing for 1 day |

### 21.2 Incidents

| Incident | Seen in | What to do |
| :--- | :--- | :--- |
| The node dies, or restarts in a loop, because of the index | the log names the index; heap exhaustion while shards open | start with `json_index.disabled_on_startup: true`: no shard is opened. Correct the cause (heap, `shard_target_size`, the number of tables), then `enable` and set `disabled_on_startup` back to false: otherwise the next restart disables the index again |
| Validation rejects or slows writes by mistake | client errors, CPU of the coordinators | `nodetool json_index set skip_validation true` on every coordinator, and back to false after the correction; consequences in [section 8.2](04-WRITE-PATH.md) |
| Sorts refused after a crash | sorts fail with `INDEX_NOT_AVAILABLE` while filters answer; the log of the node says `documents wait for their rows to be read again, more than max_recheck_rows`, with their number, and `Placeholders` is high | a power loss can leave documents of writes that the commit log had not synced. The other replicas serve the sorts. The node reads the rows again by itself once it has started, and removes the documents without a row. If `Placeholders` does not fall, look for failed reads in the log, then run `nodetool rebuild_index`, which reads them all at once and ends when it has |
| Sorts refused by old rows | sorts fail with `INDEX_NOT_AVAILABLE` while filters answer; the log of the coordinator says `a sort by its JSON index <name> read more than <n> rows for <m>, and the index could not decide on <u> documents: many of the other rows are old versions, searched on <replicas>` | the replicas searched missed writes that the others have. Wait for the hints, or run `nodetool repair` on the table. When the rows are right and the index cannot decide on them, the client gets the error of a query that is too expensive instead ([section 5.2](03-CQL.md)): it needs a more selective filter, or a higher `max_rejected_candidates`. Old rows get that error too when the filter leaves more than `max_rejected_candidates` documents undecided: the log then has `A sort of <table> by its JSON index <name>, searched on <replicas>, was refused`, so check these replicas for missed writes |
| A node was down, and counts or sorted queries have the warning `can miss rows written while a replica was down, until its hints are delivered` | the node logs `The sorts and the counts of the JSON indexes search other replicas than this node`, then `search this node again`; `json_index_status` on it has the reason `Awaits hints since` | the hints bring the rows. The warning says that no other replica of a range could be searched: look for the ones that are down or build their index. Raise `hinted_handoff_throttle` on all the nodes when it takes long. When more than `max_hints_delivery_threads` (2) nodes come back together, the last ones get their hints only after the others, and wait longer: raise the setting in `cassandra.yaml` to have the hints of more nodes sent at once. When the reason names nodes whose delivery is paused, run `nodetool resumehandoff` on them; when it names nodes that are down, start them, or remove them from the ring and repair. **When the log says `These nodes are down or of an older release, and can still have some`**, counts and sorted queries can miss the rows of their hints without a warning, until these nodes are back and `nodetool listpendinghints` on them has none for this one. The log says so when `search_returning_node_after` is over before the hints: until they are delivered, counts and sorted queries can then miss rows without a warning. After an outage longer than `max_hint_window`, run `nodetool repair` |
| The journal is not available | `JournalWriteFailures`, `JournalCopies` | one copy bad: replace its disk, a new copy is written by itself. None can be written: the table's indexes are not queryable and the base table goes on; correct the disk or the permissions, and a new file is written by itself. Both copies lost: the ranges are rebuilt ([section 9.3](05-BUILDS-LIFECYCLE.md)) |
| A format this release cannot read | `UnreadableFormat` | start the release that reads it, or `disable --drop-data` and `enable` for the table (section 19.3) |
| A failed flush with a gap | `GapsNeedRestart` | correct the disk, then restart the node: the commit log replays the data |
| Two definitions of one index | `json_index_status`: the reason names the conflict | drop the index that lost ([section 5.1](03-CQL.md)) |
| Heap pressure | `BudgetUsedPercent`, `ReaderStateBytes`, `LiveDocsBytes` | at once: raise `refresh_interval_ms`, or a larger heap. For reader state: a larger `shard_target_size`, which acts only as shards merge or are rebuilt; fewer `dedicated_paths`, which are frozen, so a new index |
| A slow disk | `ShardCommitTime`, `FlushWaitsExpired`, `PendingSSTables` | nothing fails by itself: flushes leave sstables pending until the shards commit. A restart before that builds these sstables, and refuses the queries of the token ranges of the shards that were behind until then, or builds the index of the node again when one was compacted (*Rolling restart*): restart once `FlushWaitsExpired` no longer grows and `ShardCommitTime` is back to its usual value; `RefreshLag` does not tell, as it is about visibility and not about commits. Lower `merge_throughput`; replace the disk |
| A full disk | `FreeSpaceMargin` | builds and splits pause by themselves, then the shards of the directory, with a gap; the base table goes on ([section 6.6](04-WRITE-PATH.md)). Clear the snapshots that include the index, add space, or give the index's space back on this node with `nodetool json_index disable --drop-data`: `enable` then rebuilds ([section 8.2](04-WRITE-PATH.md)) |
| **A dead index disk** | `FailedShards`, disk failure policy | the sstables of those tokens were on the same disk, so usually the base rows are gone too. If only the index files are lost, the startup finds the shards missing and rebuilds their ranges from the sstables ([section 9.3](05-BUILDS-LIFECYCLE.md)): nothing to repair. Lost sstables whose shard survived on another disk are reconciled at startup, as known sstables that are gone. Otherwise replace the disk or the node **and repair**, as for the base table. The lost ranges are reported not indexed until the rebuild of their shards has ended ([section 6.6](04-WRITE-PATH.md)): the index then holds what the base table of the node holds. The repair is needed for the base table; what it streams is reported incomplete until indexed ([section 9.2](05-BUILDS-LIFECYCLE.md)) |
| "The refresh of the JSON index shard ... has run for ... seconds" in the log | a refresh takes more than 10 seconds: a slow or stuck disk, or many replaced documents at once. What was written to the shards of that data directory since is not visible to searches | nothing when it stops by itself; when the time in the message grows from one minute to the next, look at the disk. A refresh that computes does not stall the directory, one that is blocked does when nothing else progresses there |
| A long GC pause, a suspended machine | the stall detector logs the pause | nothing to do: the detector adds only the intervals between its own ticks, each counted at most twice its period, so a pause of minutes does not fail the shards |
| A query that costs too much | `system_views.json_index_queries`: expression (cut), age, phase, documents visited, terms read for patterns | every query ends at its deadline. Lower `range_request_timeout` for filters, `aggregation_timeout` for aggregations, `max_pattern_terms` for patterns without a literal start; not `max_docs_visited`, which only cuts the same work into more requests. `nodetool json_index disable_reads <table>` refuses new searches of the table on the node and ends the running ones; `enable_reads <table>` ends that. The coordinator retries the ended searches on another replica. A query that finds no replica left fails with `INDEX_BUILD_IN_PROGRESS`, or with `INDEX_NOT_AVAILABLE` if it was ended; `json_index_status` on the node says `reads disabled` and since when |
| A build that does not advance | `BuildStalled` | `builds` shows the reason: paused, no space, a group that waits. `resume`, or free the space |
| An abandoned generation build, a rack that is down during one | the build record: leases expired, group not finished | the next group starts after `generation_build_group_timeout`; a node that was down builds when it returns; `builds start --force <table>` builds one node now. A record paused by failures needs `builds resume <table>`. To give up: `builds cancel <table>`, which deletes the unfinished generation on every node, or drop the path index |
| The purge is suspended | `PurgeSuspended` | correct the clock, then `nodetool json_index resume_purge <table>` |
| The purge ran while the clock was ahead | the clock's own monitoring | tombstones and expired values may be gone too early: `nodetool json_index rebuild <table>` on the node, after the clock is right |
| Schema disagreement | `QueriesFailed` with `INDEX_NOT_AVAILABLE` while `nodetool describecluster` shows several schema versions | the base table's rule: resolve the disagreement; no action on the index |
| A shard in "needs operator" | `ShardsNeedOperator` | `verify` tells corruption from an environment problem; correct the disk or the space, then `rebuild` with the shard's token range. The range is served by the other replicas meanwhile |
| Sustained overload | `WritesRefusedByCoordinator`, `QueueDelay`, `Gaps` | the overload rule of section 21; once the load has fallen, the node builds by itself what its index dropped (*An index that dropped writes*) |
| Mapped files near the limit, splits or `CREATE INDEX` refused, builds that wait | `MappedFiles`, `MergeBacklogLimit`, `ShardLimitReached` | raise `vm.max_map_count` to Cassandra's recommended value (1,048,575); when reader state is the limit, a larger heap or fewer indexed tables |
