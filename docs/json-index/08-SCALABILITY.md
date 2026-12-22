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

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds section 18; section numbers are shared by all the documents.

## 18. Scalability

Nothing here is measured on a cluster. The figures are estimates built from Lucene's and jvector's encodings and
from the reviewers' single-node test programs; they say what grows with what and where the limits are.

Notation: `D` documents in the table, `N` nodes in a datacenter, `RF` its replication factor. A node holds
`D × RF / N` documents.

### 18.1 Reference deployments

Index bytes per document were measured on synthetic data with the schema of [section 4](02-DOCUMENT-MODEL.md).6, merged to one segment:
81 bytes of system fields; 842 bytes for 20 paths in a 1 KB document, 956 with 3 sort paths; 2,166 for 200 short
paths. Each distinct string is stored twice (term dictionary and doc values); arrays add an element term and a
positional entry per element. Per value: about 25 bytes plus the value for a dedicated scalar, about 40 plus the
value on a catch-all path.

| Per node | 1 billion documents of 1 KB, 20 paths, 12 nodes | 10 billion of 4 KB, 200 paths, 48 nodes | 50 billion of 1 KB, 20 paths, 48 nodes |
| :--- | :--- | :--- | :--- |
| Documents | 250 million | 625 million | 3.1 billion |
| JSON | 250 GB | 2.5 TB | 3.1 TB |
| Index, 0.95 KB per document at 20 paths and 2.2–3.5 KB at 200 | 240 GB | 1.4–2.2 TB | 3 TB |
| Shards (between one and two targets of 64 GiB) | 3–4 | 15–30 | 30–45 |
| Disk: data + index + a second index copy during a generation build + compaction and merge room | 1 TB | 8 TB | 12 TB |
| Page cache for keys and versions, about 100 bytes per document, plus 2 bytes of bloom filter | 26 GB | 65 GB | 320 GB |
| Heap: budgets, memtables, reader state, bitsets ([section 6.7](04-WRITE-PATH.md)), 31 GB heap | fits | fits; 2–3 GB of reader state | does not fit comfortably: bitsets 0.8 GB, reader state 3 GB during a build |
| Sustained ingest assumed | 5,000 documents/s | 20,000 | 20,000 |
| Full build, idle node, NVMe merge rate | 3–4 hours | about a day | about a day and a half |
| Rebuild of one full shard, all build threads | 20 minutes | 1 hour | 1 hour |
| With a 1-day TTL on a 10-day `gc_grace_seconds` | the index holds live data plus 3 hours of expired documents as tombstones (system fields only): a few percent | | |

The third column shows the practical bound on density: 3 billion small documents per node need more memory for
key lookups than most machines have, and 12 TB of disk. **A node should hold at most what keeps its keys in
memory**: about 100 bytes of RAM per document, beside what sstables need. Beyond that, add nodes. For vector
search add the rows of [section 14.2](07-SEARCH.md): 20 KB of disk and 0.4 KB of memory per 1,536-dimension vector.

### 18.2 Horizontal: adding nodes

**What scales linearly with nodes.** Writes (each replica indexes its own copy), point reads and `_id` lookups,
index size, memory and merge work per node.

**What does not: queries that must look at the whole ring.** The index is local to each node, so a query without
a partition key is a scatter-gather:

| Query | Nodes contacted | Effect of adding nodes |
| :--- | :--- | :--- |
| Filter that fills its page quickly | those of the first ranges the estimate asks for | none |
| Selective filter (few matches in the table) | every node, once, in one round | more requests per query; latency follows the slowest node, bounded by the attempt timeout |
| Sorted query, BM25, vector, count, aggregation | one copy of the data: one rack when racks equal RF (a third of the nodes at RF 3), else 56–71% of the nodes with 16 tokens | each node holds less, so a query bound by data is faster |

- Throughput of queries whose work is proportional to the data is proportional to `N / D`: it grows with nodes
  and does not depend on RF. Throughput of queries with a small fixed cost per node (selective filters, top-K
  that skips) does not grow with nodes.
- A node that is slow has its ranges moved to another replica after the attempt timeout. The probability of
  meeting one grows with `N`.
- The coordinator of a sorted query holds contacted nodes × (skip + limit) entries of up to 257 bytes per string
  sort path plus the key; of a terms aggregation, contacted nodes × `shard_size` buckets.
- The Data API on its shredded schema has the same shape: SAI is node-local too.

**Topology.**

- **Bootstrap and replace** take about the time of a full build of the node ([section 9.2](05-BUILDS-LIFECYCLE.md)): hours to more than a
  day on a dense node, with one replica fewer for a replace. This, with memory, bounds the density of a node.
- **The other nodes** run cleanup, which for the index is one delete by token range per shard.
- **Vnodes**: a replica receives its ranges in one request; the cost is in the coordinator's fan-out, and in the
  greedy cover when racks differ from RF.
- **Several datacenters**: `LOCAL_*` levels keep queries in one datacenter; each datacenter indexes independently.
- **Schema changes**: a new sort path or analyzer is a generation build, a rack at a time: racks × one node's
  build time, with twice the Lucene side on the rack that is building.
- **Format changes**: a codec change costs merges only ([section 19](09-OPERATIONS.md)).
- **Many tables**: the node-wide budgets (heap, threads, mapped files) are shared; guardrails bound the number of
  indexed tables and of shards per node.

### 18.3 Vertical: larger machines

**Disk.** More and faster disks mean more shards and faster merges. The index needs room for the largest merge of
a shard on each disk, for the shards being split, and twice its Lucene side during a generation build. Merge
throughput should follow what the disks sustain: it is what bounds ingest and build time.

**Memory.**

- *Heap*: [section 6.7](04-WRITE-PATH.md). The budgets scale with the heap; reader state and bitsets with shards and documents.
- *Page cache* is what makes the index fast, and the index competes for it with sstables. What must stay
  resident: the `_pk` bloom filters and term files, the version doc values, then the fields of the frequent
  queries; for vector search, the ids and codes by ordinal, then the graph files. They are in their own files,
  so the operating system can keep them without keeping the rest.
- **Limit:** when keys and versions no longer fit, each update costs a disk read, indexer throughput drops and
  client writes start failing on admission. Memory, not CPU, is then the resource to add.

**CPU.**

| Work | Runs on | Setting |
| :--- | :--- | :--- |
| Indexing (parse, analyze, Lucene update) | indexer threads, one at a time per shard | `indexer_threads` |
| Shard commits | the commit executor | `commit_threads` |
| Merges, purge, splits | the merge executor | `merge_threads`, `merge_throughput` |
| Builds | the build executor | `build_threads`, `build_share` |
| Graph construction and compaction | their own threads | `vector_build_threads` |
| Searches | the read stage; segments of search-verb requests in parallel | `concurrent_reads`, `search_threads`, `vector_search_threads` |

- Indexing and merging scale with cores until the disk or the page cache becomes the limit.
- **Limit:** one unsorted query runs on one thread per replica.
- **Limit:** the entries of one shard are applied by one or two threads.
- **Limit:** a memtable flush waits for the indexers and for one commit per shard, within `flush_wait_timeout`.

**Scaling up or out.** Up is the answer to ring-wide query latency for queries with fixed costs per node (fewer,
larger nodes mean less fan-out), until memory for keys and replace time limit the density. Out is the answer to
data volume, write throughput and data-bound queries.
