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

# JSON index design: scalability

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds section 18; section numbers are shared by all the documents.

## 18. Scalability

Nothing here is measured on a cluster. The figures are estimates built from Lucene's and jvector's encodings and
from single-node test programs, except where "measured" is written; they say what grows with what and where the
limits are.

Notation: `D` documents in the table, `N` nodes in a datacenter, `RF` its replication factor. A node holds
`D × RF / N` documents.

### 18.1 Reference deployments

**Recommended density: up to 1 billion documents per node with every query shape.** The three deployments below stay
within it, at RF 3 with three racks.

**Index size.** Measured on synthetic data with the schema of [section 4.6](02-DOCUMENT-MODEL.md), merged to one
segment: 81 bytes of system fields; 842 bytes for 20 paths in a 1 KB document, 956 with 3 sort paths; 2,166 for 200
short paths. Each distinct string is stored twice (term dictionary and doc values); arrays add an element term and a
positional entry per element, and an object at a value path 6 to 8 bytes per member and 1.6 to 2 µs of indexing
(measured on 20 members; 9 to 11 bytes and up to about 4 µs in the reference documents,
[section 6.7](04-WRITE-PATH.md)). Per value: about 25 bytes plus the value for a dedicated scalar, about 40 plus the
value on a catch-all path. A **live** index is up to 1.25 times larger, since 20% of its documents may be deleted
and not merged yet.

| Per node | A: 1 billion documents of 1 KB, 20 paths, 12 nodes | B: 10 billion of 4 KB, 200 paths, 48 nodes | C: 16 billion of 1 KB, 20 paths, 48 nodes |
| :--- | :--- | :--- | :--- |
| Documents | 250 million | 625 million | 1 billion |
| Machine: cores, NVMe data directories, RAM, heap | 16, 1, 96 GB, 31 GB | 32, 4, 128 GB, 31 GB | 32, 2, 192 GB, 31 GB |
| `indexer_threads` (the default, half of the cores) | 8 | 16 | 16 |
| JSON (sstables taken at the same size) | 250 GB | 2.5 TB | 1 TB |
| Index, merged: 0.95 KB per document at 20 paths, 2.2–3.5 KB at 200 | 240 GB | 1.4–2.2 TB | 0.95 TB |
| Index, live | 300 GB | 1.7–2.7 TB | 1.2 TB |
| Shards: 0.75 to 2.5 targets of 64 GiB, 1.5 on average, and at least the initial number ([section 3.1](01-ARCHITECTURE.md)) | 8 (the initial number) | 17–26 | 12 |
| Disk: data + live index + its second copy during a generation build + 20% of the data for compaction + shards being split | 1.2 TB | 10 TB | 4.5 TB |
| **Disk to buy**: the same + 2 × `min_free_space` on each data directory, the level where builds pause | 1.35 TB | 11 TB | 5 TB |
| Page cache for keys and versions: 100 bytes per document, plus 2 of bloom filter | 26 GB | 65 GB | 102 GB |
| Memory left for the page cache (rule below), sstables and other index files included | 57 GB | 89 GB | 153 GB |
| Heap beside the budgets of [section 20](09-OPERATIONS.md): reader state; twice that in a generation build | 40 MB | 0.9–1.3 GB; up to 2.6 GB | 60 MB |
| Effective limit of the merge backlog, segments per shard ([section 6.3](04-WRITE-PATH.md)); the same during a generation build | 100; 100 | 33–100; 12–100 | 100; 100 |
| Heap: live-document and tombstone bitsets, 2 bits per document; up to 3 in segments with tombstones, whose positions the merge policy keeps | 0.06–0.09 GB | 0.16–0.23 GB | 0.25–0.38 GB |
| Sustained ingest assumed | 5,000 documents/s | 10,000 | 20,000 |
| Indexer threads busy at that rate; the same during a generation build, when each write is indexed twice | 4–9%; 8–19% | 19–31%; 38–63% | 8–19%; 15–38% |
| Full build, idle node | 0.6–1.3 hours | 3.3–5.4 hours | 1.3–2.6 hours |
| Rebuild per 64 GiB of shard, idle node, all the indexer threads | 11–23 minutes | 11–16 minutes | 11 minutes |
| The largest shard, 2.5 targets (160 GiB) | 30–60 minutes | 30–40 minutes | 30 minutes |
| Streaming of a new node at the default 24 MiB/s per sender: 4 senders on A, 8 on B and C | 40 minutes | 3.5 hours | 1.4 hours |

- **Reader state** is about 50 MB per shard with 200 dedicated paths and a tenth of that with 20.
- **When merges fall behind**, segments accumulate up to 3 times the effective limit in a serving shard, and up to the
  limit in one that does not serve yet. The limit is computed so that the maps stay inside `max_mapped_files_percent`
  and the reader state inside 1/8 of the heap, 3.9 GB here. The table assumes `vm.max_map_count` at 1,048,575 and, on B,
  0.5 to 1 MB of reader state per segment.
- **Room for a generation build.** The limit is never below 10, and a generation build whose shards do not fit at 10 is
  refused. With 200 paths it fits on a 31 GB heap only when a segment has little reader state: up to about 1.1 MB with
  the 26 shards of B, about 0.9 MB with the 30 of [section 6.7](04-WRITE-PATH.md) (1.4 and 1.2 MB with flushes of
  16 MiB). The reader state is an estimate, to
  be measured with phase 1. Beyond these figures use a larger heap, or fewer shards per node.
- **Bitset copies.** A refresh copies the bitset of every segment that got a deletion. Updates spread over the
  whole key space touch every segment, so C copies up to 125 MB per refresh: raise `refresh_interval_ms` there.
- **Builds** follow the formulas of [section 9.1](05-BUILDS-LIFECYCLE.md); under live load they take 2 to 5 times
  longer. A build waits while the merge backlog of its shard is above the effective limit. The merges take at least 11
  minutes per 64 GiB at 400 MiB/s, since a shard is on one directory: more indexer threads do not go below that.
- **Memory rule.** The memory left for the page cache is RAM − heap − `memtable_offheap_space` (a quarter of the heap by
  default) − `file_cache_size` (512 MB) − the locked codes of vectors. The keys and versions must fit in it beside what
  sstables and the frequent index files need. With 64 GB of RAM, deployment A would have 25 GB left, less than its keys.
- **Tuning rule for wide documents.** A document of 200 paths costs 0.3 to 0.5 ms of indexer time, so B needs 3 to 5
  threads for its writes alone, twice that in a generation build, and builds of ranges that are not indexed may take
  half of the pool. Keep `indexer_threads` at 16 on such a node, whatever the default is.
- **Senders.** With racks equal to RF and Cassandra's strict range movement a new node streams from the nodes of its own
  rack: 4 on A, 16 on B and C, where 8 is a cautious figure.
- **Time without the index of a node.** During a replace it is the streaming plus the build. During a bootstrap the old
  owners serve until the node joins, so it is the build only.

**Ingest.** The ceiling of a node is the lower of two:

| Ceiling | Formula | A | B | C |
| :--- | :--- | :--- | :--- | :--- |
| CPU | `indexer_threads` / time per document (60–150 µs at 20 paths, 0.3–0.5 ms at 200) | 53,000–133,000/s | 32,000–53,000/s | 107,000–267,000/s |
| Merges, updates only | `merge_live_share` × merge rate / (index bytes × 3.8 to 5.3 rewrites) | 49,000–69,000/s | 54,000–121,000/s | 100,000–140,000/s |

The rewrites are estimates, to be measured in phase 1: 3.0 to 5.3 for uniform updates, 2 to 3.8 for inserts, 5.7 to 9.3
with half updates and half deletes, the higher figures with flushes of 2 MiB ([section 6.7](04-WRITE-PATH.md)). The
assumed rates leave room for the guaranteed share of builds, and for a second index during a generation build: the table
above has the share of the indexer threads in both cases. They need the keys in memory: one disk read per update divides
the CPU ceiling by two or more.

**TTL.** An expired document can be purged as soon as it expires when its TTL is longer than `index_gc_grace`,
because its retention runs from the write time ([section 7](04-WRITE-PATH.md)): it is not kept as a tombstone. The
cost is dead space that waits for merges, 10 to 25% of the index, and one full turnover of the index per TTL period in
the merge rate.

**Query cost per node.** 50 segments per shard, with segments of 5 GiB; 10–50 µs per segment, clause and token window
when the terms are cached, 100 µs from disk; one thread per replica for unsorted queries. A filter that is not selective
takes the time of the busiest replica: 0.7 (`ONE`) to 1.2 (`QUORUM`) times a pass over the documents of an average node
with 16 tokens per node. A selective filter needs a few windows per page ([section 10.3](06-READ-PATH.md)): multiply its
two rows accordingly. With a cold cache one window is 40 ms on A, 85 to 130 on B and 60 on C, which gives the 0.1 to 0.4
seconds of [section 10.7](06-READ-PATH.md). That section says what bounds each shape.

| Shape | A | B | C | When nodes are added |
| :--- | :--- | :--- | :--- | :--- |
| Selective filter, per clause and window, terms cached | 4–20 ms | 9–65 ms | 6–30 ms | same latency, same throughput: every query costs every contacted node this much |
| the same for the whole cluster at `QUORUM`, with half of the cores, one window. Every node is contacted, for a part of its ranges, and visits all its segments. At `ONE` with racks equal to RF one rack can be enough: up to three times more | 400–2,000 queries/s | 250–1,800 | 530–2,700 | none |
| Filter that fills a page of 100 rows | about 10 ms | about 10 ms | about 10 ms | throughput grows with `N` |
| Sort on one path, K = 10, no filter or a dense one, cold terms | 20 ms | 50–100 ms | 30 ms | same latency |
| `json_index_count` with a filter that matches everything | 1 s | 1.1 s | 2 s | time and throughput improve with `N` |
| Terms aggregation over everything | 2–4 s | 2–5 s | 4–8 s | as above |

The last two rows use `aggregation_threads` (4, 8 and 8 here) at 70 million documents per second and thread
(measured in memory), one request at a time per node.

**Denser nodes** are allowed. The number of documents a node can hold is the lowest of:

| Limit | Rule |
| :--- | :--- |
| Memory | the memory left for the page cache (rule above) minus what sstables need, / 100 bytes. Beyond it every update reads the disk |
| Recovery | the longest acceptable time without the index of a replaced node: streaming + full build |
| Disk | data + 2 × live index + room for compaction and splits + 2 × `min_free_space` |
| Query shapes | 1 billion for every shape |
| Shards | the open shards, those of a generation build included, must fit in the maps and in 1/8 of the heap at a backlog limit of 10 ([section 6.3](04-WRITE-PATH.md)); beyond, no shard is added, and the node is not protected when all its merges fall behind |

Above 1 billion documents a node serves **point-like filters** well: `_id`, and selective or page-filling filters on
dedicated paths. It gives up:

- counts, aggregations and sorts over most of the node, which pass their timeouts;
- negation-only filters, which are already past the default range timeout at 1 billion;
- cheap updates, when the keys do not fit in memory. 3 billion documents need more than 300 GB of page cache for
  keys alone, and about 14 TB of disk at 1 KB.

**Vector column.** The target of the first version is about **1 billion vectors on tens of nodes**. For 1,536
dimensions at RF 3, with as many racks as the replication factor; [section 14.2](07-SEARCH.md) has the assumptions, the
queries per second and the latency:

| Per node | 24 nodes | 48 nodes |
| :--- | :--- | :--- |
| Vectors | 125 million | 62.5 million |
| Disk to plan, with dead vectors, logs and compactions | 0.44 TB | 0.22 TB |
| Locked in memory: codes and ids, with 20% dead vectors | 60 GB: needs 192 GB of RAM with a 31 GB heap and the default `vector_codes_space` | 31 GB: fits 128 GB of RAM |
| Other per-vector data in the page cache | 6 GB | 3 GB |
| Graph segments, at most 7.8 million vectors each with a 31 GB heap | 27 | 17 |
| Build of all the graphs | about 13 hours | about 6.5 hours |
| New vectors sustained, 8 build threads | 700/s | the same |
| Changed vectors sustained: each one also leaves a dead one in a full segment, about 4 more constructions at `vector_compaction_dead_percent` 20 | 330/s | the same |

- The build and the two rates are calculated from a construction measured on a laptop, and are to be measured on a
  server.
- These come on top of the document index: size the memory of such a node for both.
- A node with **one data directory** (striped disks) is recommended for a table where vectors dominate: each directory
  has its own store, so more directories mean more and smaller graph segments to search.
- 5 billion vectors depend on graph segments of 20 million and more, and are not a target of the first version.

### 18.2 Horizontal: adding nodes

**What scales linearly with nodes.** Writes (each replica indexes its own copy), point reads and `_id` lookups,
index size, memory and merge work per node.

**What does not: queries that must look at the whole ring.** The index is local to each node, so a query without
a partition key is a scatter-gather:

| Query | Nodes contacted | Effect of adding nodes |
| :--- | :--- | :--- |
| Filter that fills its page quickly | those of the first ranges | none |
| Selective filter (few matches in the table) | every node at `QUORUM`, down to one rack at `ONE`; one round, one request per node | more requests per query; latency follows the slowest node, and up to `search_max_moved` slow nodes are replaced |
| Filter that reaches `max_docs_visited` on a node | the same; each node is continued from its own stop position | as many requests to a node as its own work has steps, so a query bound by data is faster with more nodes |
| Sorted query, BM25, vector, `json_index_count`, aggregation | one copy of the data: one rack when racks equal RF (a third of the nodes at RF 3), else 56–71% of the nodes with 16 tokens | each node holds less, so a query bound by data is faster |

- Throughput of queries whose work is proportional to the data is proportional to `N / D`: it grows with nodes
  and does not depend on RF. Throughput of queries with a small fixed cost per node (selective filters, top-K
  that skips) does not grow with nodes.
- A node that is an outlier has its ranges moved to another replica, one that the statement has not contacted yet for
  them ([section 10.3](06-READ-PATH.md)). The probability of meeting one grows with `N`.
- **Coordinator memory.** A sorted query holds about 1.5 × (`skip` + `LIMIT`) entries in all, whatever the number of
  nodes, of up to 257 bytes per string sort path plus the key; a terms aggregation holds contacted nodes × `shard_size`
  buckets. An unsorted filter needs at least 64 KiB for each replica it asks at once, 3 MiB with 48; with less it asks
  fewer at a time.
- The Data API on its shredded schema has the same shape: SAI is node-local too.

**Topology.**

- **Bootstrap and replace.** The node joins when streaming ends and builds afterwards
  ([section 9.2](05-BUILDS-LIFECYCLE.md)). Until the build ends its ranges have one index replica fewer. This time,
  with memory, bounds the density of a node.
- **Expansion.** With racks equal to RF, two nodes of one rack never hold the same range, so the nodes of one rack can
  be added and build together: the expansion takes one build per rack, not one per node ([section
  21](09-OPERATIONS.md)).
- **The other nodes** run cleanup, which for the index is one delete by token range per shard.
- **Vnodes**: a replica receives its ranges in one request; the cost is in the coordinator's fan-out, and in the
  greedy cover when racks differ from RF.
- **Several datacenters**: `LOCAL_*` levels keep queries in one datacenter; each datacenter indexes independently.
- **Schema changes**: a new sort path or analyzer is a generation build, one group of nodes at a time: number of
  groups (the racks, when they equal RF) × one node's build time under load, with twice the Lucene side and twice the
  indexing work on the group that is building.
- **Many tables**: heap, threads and mapped files are shared by the node. Each table has a guaranteed share of the write
  queue, and indexer and merge threads are shared out by table first ([section 20](09-OPERATIONS.md)), so one overloaded
  table does not make the writes of the others fail. Guardrails bound the number of indexed tables and of large shards
  per node. The effective backlog limit falls as shards are added: 35 with 32 tables of 8 small shards of 20 paths. With
  200 paths a node has room for 9 to 18 such tables only, and `CREATE INDEX` is refused beyond ([section
  6.7](04-WRITE-PATH.md)).

### 18.3 Vertical: larger machines

**Disk.** More and faster disks mean more shards and faster merges. The index needs room for the largest merge of
a shard on each disk, for the shards being split, twice its Lucene side during a generation build, and twice
`min_free_space`, below which builds pause. Set
`merge_throughput` to what a disk sustains: it bounds ingest and build time.

**Memory.**

- *Heap*: [section 6.7](04-WRITE-PATH.md). The budgets scale with the heap; reader state and bitsets with shards and
  documents. A larger heap also raises the effective backlog limit where reader state decides it.
- *Page cache* is what makes the index fast, and the index competes for it with sstables. What must stay
  resident: the `_pk` bloom filters and term files, the version doc values, then the fields of the frequent
  queries; for vector search, the ids and codes by ordinal, then the graph files. They are in their own files,
  so the operating system can keep them without keeping the rest.
- **Limit:** when keys and versions no longer fit, each update costs a disk read, indexer throughput drops and
  client writes start failing on admission. Memory, not CPU, is then the resource to add.

**CPU.**

| Work | Runs on | Setting |
| :--- | :--- | :--- |
| Indexing (parse, analyze, Lucene update) | indexer threads: one or two per serving shard, all the idle ones for a shard being built | `indexer_threads` |
| Shard commits | the commit executor | `commit_threads` |
| Merges, purge, splits | the merge executor | `merge_threads`, `merge_throughput` |
| Builds: reading the base table | the build executor; the documents are indexed by the indexer threads | `build_threads`, `build_share` |
| Graph construction and compaction | their own threads | `vector_build_threads` |
| Unsorted queries | the read stage | `concurrent_reads`, `filter_max_concurrent` |
| Search-verb requests | the search executors only | `search_threads`, `aggregation_threads`, `vector_search_threads` |

- Indexing and merging scale with cores until the disk or the page cache becomes the limit.
- **Limit:** one unsorted query runs on one thread per replica.
- **Limit:** the entries of one **serving** shard are applied by one or two threads, so a token range that receives
  more than they apply is refused by its coordinators. A shard being built takes all the idle indexer threads.
- **Limit:** a memtable flush waits for the indexers and for one commit per shard, within `flush_wait_timeout`. The
  commits run on `commit_threads`: about 1 second per shard with full indexing buffers.

**Scaling up or out.** Up is the answer to ring-wide query latency for queries with fixed costs per node (fewer,
larger nodes mean less fan-out), until 1 billion documents per node, the memory for keys or the replace time. Out is
the answer to data volume, write throughput and data-bound queries.
