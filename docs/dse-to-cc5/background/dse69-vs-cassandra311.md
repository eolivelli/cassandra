# DSE 6.9 vs Apache Cassandra 3.11 — Technical Differences

This document provides a deep technical comparison between **DataStax Enterprise (DSE) 6.9** (this `bdp` / `origin` codebase) and **Apache Cassandra 3.11** (the `apache/cassandra-3.11` branch). It covers on-disk SSTable formats, wire protocols, gossip, coordination, compaction, streaming, and repair.

---

## Table of Contents

1. [Overview](#1-overview)
2. [SSTable Disk Format](#2-sstable-disk-format)
3. [Native Protocol (CQL Binary Protocol)](#3-native-protocol-cql-binary-protocol)
4. [Internode Messaging Protocol](#4-internode-messaging-protocol)
5. [Gossip and Cluster Coordination](#5-gossip-and-cluster-coordination)
6. [Compaction](#6-compaction)
7. [Streaming](#7-streaming)
8. [Repair](#8-repair)
9. [Commit Log](#9-commit-log)
10. [NodeSync (DSE-Exclusive Feature)](#10-nodesync-dse-exclusive-feature)
11. [Summary Matrix](#11-summary-matrix)

---

## 1. Overview

| Property | Apache Cassandra 3.11 | DSE 6.9 |
|---|---|---|
| Codebase | `apache/cassandra` | `riptano/bdp` (this repo) |
| Cassandra base version | 3.11.x | 4.0-pre (with DSE extensions layered on top) |
| SSTable format(s) | BigFormat only (`ma`–`md`) | BigFormat (`ma`–`me`) + **TrieIndexFormat** (`aa`–`cc`) |
| Native protocol max version | V4 | DSE_V2 (superset of V4) |
| Internode messaging version | `10` (integer constant) | `DSE_697` (structured enum) |
| TPC architecture | ❌ | ✅ Thread-per-core scheduling |
| NodeSync | ❌ | ✅ |
| Trie-based memtables & indices | ❌ | ✅ |
| Encryption at rest | ❌ | ✅ (SSTable indices, metadata, commit log) |

---

## 2. SSTable Disk Format

### 2.1 BigFormat — Version History

Both projects share the `BigFormat` ("bigtable") SSTable format. The version string encodes the on-disk layout. Apache Cassandra 3.11 tops out at **`md`**; DSE 6.9 extends it with **`me`**.

| Version | Cassandra 3.11 | DSE 6.9 | Changes |
|---|---|---|---|
| `ma` | ✅ | ✅ | Base 3.0 format; native row storage; BF hash-order swap |
| `mb` | ✅ | ✅ | Commit-log lower bound included |
| `mc` | ✅ | ✅ | Commit-log intervals included |
| `md` | ✅ (latest) | ✅ | Corrected SSTable min/max clustering |
| `me` | ❌ | ✅ (latest) | Added **`originatingHostId`** — records which node created the SSTable |
| `na` | ❌ (future OSS 4.0) | ❌ intentionally **disabled** | Uncompressed chunks, pending-repair field, checksummed metadata, new BF format, hostId — disabled in DSE 6.0 to prevent accidental upgrade |

Key source files:
- [`dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java`](dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java) — `BigVersion` inner class (lines 170–231)

### 2.2 TrieIndexFormat — DSE-Exclusive Format

DSE 6.0 introduced a completely new SSTable format based on trie data structures. It replaces the flat `Index.db` + `Summary.db` pair with two new trie-indexed files.

| File component | BigFormat | TrieIndexFormat |
|---|---|---|
| Partition index | `Index.db` (linear) | `Partitions.db` (trie) |
| Row index | n/a | `Rows.db` (trie, may be 0-length) |
| Index summary | `Summary.db` | ❌ (not needed with trie) |
| Data | `Data.db` | `Data.db` |
| Bloom filter | `Filter.db` | `Filter.db` |
| Statistics | `Statistics.db` | `Statistics.db` |

#### TrieIndexFormat Version History

| Version | DSE Release | Changes |
|---|---|---|
| `aa` | DSE 6.0 | Initial trie-index format |
| `ab` | pre-6.8 (LABS) | Illegal/LABS; remapped to `b` |
| `ac` | DSE 6.0.11 | Corrected min/max clustering |
| `ad` | DSE 6.0.14 | Added `originatingHostId` |
| `b` | DSE 6.8 LABS | Early 6.8 features (incomplete) |
| `ba` | DSE 6.8 | **Encrypted indices & metadata**; new BloomFilter serialization; incremental NodeSync support; improved min/max; partition-deletion presence marker |
| `bb` | DSE 6.8.5 | Added `originatingHostId` (DB-4629) |
| `ca` / `cb` | CNDB-6318 | Converged-Cassandra (AstraDB) bulk-load interop |
| `cc` | CNDB-9360 | Identical to `cb`; introduced to sanction undocumented CNDB encoding changes |

Key source file:
- [`dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java`](dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java) — `TrieIndexVersion` inner class (lines 189–381)

### 2.3 Bloom Filter Serialization Change

| Version threshold | BigFormat | TrieIndexFormat |
|---|---|---|
| Old BF format (big-endian longs) | `< na` (all 3.x) | `< ba` |
| New BF format (byte array) | `>= na` (disabled in DSE) | `>= ba` |

DSE 6.8+ (`ba`+) changes the bloom filter from big-endian 64-bit words to a byte-array format (CASSANDRA-9067 / DB-2648).

### 2.4 Zero-Copy Streaming Metadata (DSE-Exclusive)

`ZeroCopyMetadata` is stored inside `StatsMetadata` and records the physical byte offsets needed for direct file-range transfers during streaming:

| Field | Description |
|---|---|
| `startOffset` | Disk offset where the first row begins |
| `endOffset` | Disk offset where the last row ends |
| `chunkSize` | Chunk size if chunked, else 0 |
| `estimatedKeys` | Key count estimate |
| `firstKey` / `lastKey` | Byte representations of boundary keys |
| `startOffsetAligned` | Chunk-aligned start for actual I/O |

Zero-copy support matrix:

| Format / Version | Zero-copy supported? |
|---|---|
| BigFormat (all) | ❌ |
| TrieIndex `aa`–`b` | ❌ |
| TrieIndex `ba`–`bb` | ✅ |
| TrieIndex `ca`/`cb`/`cc` (CNDB) | ❌ (explicitly disabled — encoding mismatch with CNDB byte-comparable keys) |

Source files:
- [`dse-db/src/java/org/apache/cassandra/io/sstable/metadata/ZeroCopyMetadata.java`](dse-db/src/java/org/apache/cassandra/io/sstable/metadata/ZeroCopyMetadata.java)
- [`dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java`](dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java)

### 2.5 Metadata Encryption (DSE-Exclusive, TrieIndex only)

Starting with TrieIndex version `ba` (DSE 6.8):

- `Statistics.db` (metadata) is encrypted
- `Partitions.db` and `Rows.db` (index files) are encrypted

BigFormat never encrypts metadata or indices. Apache Cassandra 3.11 has no encryption at the SSTable layer.

### 2.6 StatsMetadata Extensions

DSE adds two new fields to `StatsMetadata` not present in Cassandra 3.11:

| Field | Type | Purpose |
|---|---|---|
| `zeroCopyMetadata` | `ZeroCopyMetadata` | Physical offsets for zero-copy streaming |
| `incrementalNodeSyncInfo` | `IncrementalNodeSyncInfo` | NodeSync clock timestamp for repair tracking |

### 2.7 Other Format Capabilities Summary

| Capability | Apache Cassandra 3.11 | DSE BigFormat (`me`) | DSE TrieIndex (`ba`+) |
|---|---|---|---|
| Accurate min/max clustering | ❌ (before `md`) / ✅ | ✅ | ✅ |
| Improved min/max (DB-3691) | ❌ | ❌ | ✅ |
| Partition-deletion presence marker | ❌ | ❌ | ✅ |
| OriginatingHostId | ❌ | ✅ | ✅ |
| Commit-log lower bound | ✅ (`mb`+) | ✅ | ✅ |
| Commit-log intervals | ✅ (`mc`+) | ✅ | ✅ |
| Checksummed metadata | ❌ | ❌ | ✅ |
| Zero-copy streaming metadata | ❌ | ❌ | ✅ |
| Incremental NodeSync info | ❌ | ❌ | ✅ |
| Encrypted indices/metadata | ❌ | ❌ | ✅ |

---

## 3. Native Protocol (CQL Binary Protocol)

### 3.1 Protocol Version Numbering

Apache Cassandra 3.11 supports native protocol versions **V1–V4**.  
DSE 6.9 extends the protocol with **DSE-specific versions** using a separate bit namespace:

| Version | Value | Cassandra 3.11 | DSE 6.9 |
|---|---|---|---|
| V1 | 0x01 | ✅ (legacy) | ❌ unsupported |
| V2 | 0x02 | ✅ (legacy) | ❌ unsupported |
| V3 | 0x03 | ✅ | ✅ |
| V4 | 0x04 | ✅ (latest) | ✅ |
| V5 | 0x05 | ❌ | ✅ (beta) |
| **DSE_V1** | **0x41** (`0x40 \| 1`) | ❌ | ✅ |
| **DSE_V2** | **0x42** (`0x40 \| 2`) | ❌ | ✅ **(default)** |

The 7th bit (`0x40`) acts as a namespace bit: when set, the version is in the DSE namespace. This avoids collision with future OSS protocol versions. The current default for DSE clients is `DSE_V2`.

Source file:
- [`dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java`](dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java)

### 3.2 DSE-Specific Message Types

DSE adds one new message opcode not present in Cassandra 3.11:

| Opcode | Message | Purpose |
|---|---|---|
| 255 | `REVISE_REQUEST` | Client-to-server control for **Continuous Paging** sessions |

`REVISE_REQUEST` sub-types:
- `CONTINUOUS_PAGING_CANCEL` (id=1) — cancel an in-flight paging session
- `CONTINUOUS_PAGING_BACKPRESSURE` (id=2) — signal the server to slow page delivery

Source file:
- [`dse-db/src/java/org/apache/cassandra/transport/messages/ReviseRequestMessage.java`](dse-db/src/java/org/apache/cassandra/transport/messages/ReviseRequestMessage.java)

### 3.3 STARTUP Message Extensions

DSE adds new option keys to the `STARTUP` handshake:

| Key | Cassandra 3.11 | DSE 6.9 | Purpose |
|---|---|---|---|
| `CQL_VERSION` | ✅ | ✅ | CQL language version |
| `COMPRESSION` | ✅ | ✅ | Compression algorithm |
| `SERVER_VERSION` | ❌ | ✅ | Server version string |
| `PRODUCT_TYPE` | ❌ | ✅ | `DSE` vs `CASSANDRA` |
| `EMULATE_DBAAS_DEFAULTS` | ❌ | ✅ | Enable DBaaS-compatible defaults |

### 3.4 OPTIONS / SUPPORTED Extensions

In `SUPPORTED` responses, DSE advertises extra capabilities:

| Field | Purpose |
|---|---|
| `PAGE_UNIT` | Unit for continuous paging (rows vs bytes) |
| `PRODUCT_TYPE` | Whether server is DSE or OSS Cassandra |
| `EMULATE_DBAAS_DEFAULTS` | Whether DBaaS mode is supported |

---

## 4. Internode Messaging Protocol

### 4.1 Version Architecture

**Apache Cassandra 3.11** uses a single integer constant:
```
MessagingService.current_version = 10
```

**DSE 6.9** uses a structured enum with 11 named versions across two lineages:

| Version | Lineage | Notes |
|---|---|---|
| `OSS_30` | Apache | Cassandra 3.0 |
| `OSS_3014` | Apache | Cassandra 3.0.14 |
| `OSS_40` | Apache | Cassandra 4.0 |
| `DSE_60` | DSE | DSE 6.0 |
| `DSE_603` | DSE | DSE 6.0.3 |
| `DSE_68` | DSE | DSE 6.8 |
| `DSE_681` | DSE | DSE 6.8.1 |
| `DSE_69` | DSE | DSE 6.9 |
| `DSE_697` | DSE | **Current** (DSE 6.9.7) |

Source file:
- [`dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java`](dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java)

### 4.2 Verb Groups

Cassandra 3.11 has no verb group concept — all message types are flat enumerations.

DSE 6.9 organises message verbs into **groups**, each with its own version counter:

| Group ID | Name | DSE-specific? |
|---|---|---|
| 0 | `READS` | ❌ |
| 1 | `WRITES` | ❌ |
| 2 | `LWT` | ❌ |
| 3 | `HINTS` | ❌ |
| 4 | `OPERATIONS` | ❌ |
| 5 | `GOSSIP` | ❌ |
| 6 | `REPAIR` | ❌ |
| 7 | `SCHEMA` | ❌ |
| 8 | `AUTH` | ✅ (dedicated auth group) |
| 9 | `NODESYNC` | ✅ |
| 10 | `BACKUP` | ✅ |

This allows independent protocol evolution per verb category without bumping a single global version.

Source file:
- [`dse-db/src/java/org/apache/cassandra/net/Verbs.java`](dse-db/src/java/org/apache/cassandra/net/Verbs.java)

### 4.3 Handshake Protocol Version Encoding

DSE encodes the internode protocol version in the connection handshake using a shifted namespace:

```
DSE version N  → handshake value = N << 8
OSS version N  → handshake value = N
```

This avoids any collision between OSS and DSE version numbers.

Connection flags (32 bits):

```
Bits 31–30: UNU (unused)
Bit  29:    CMP (compression enabled)
Bit  28:    MOD (connection mode: 0=messaging, 1=streaming)
Bits 27–20: VERSION (8-bit protocol version)
Bits 19–0:  unused
```

Source file:
- [`dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java`](dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java)

### 4.4 Message Serialization

DSE 6.9 ships **two message serializers**:

| Serializer | Used for | Notes |
|---|---|---|
| `MessageSerializer` | DSE-to-DSE internode | Enforces `version.isDSE()` |
| `OSSMessageSerializer` | DSE-to-OSS or OSS-to-DSE | Backward compatibility |

**Additional message flags in DSE** (not in Cassandra 3.11):

| Flag | Value | Purpose |
|---|---|---|
| `REQUEST_FORWARDS_FLAG` | 0x10 | This request has been forwarded |
| `REQUEST_FORWARDED_FLAG` | 0x20 | Flag that the request is a forwarded copy |

Source file:
- [`dse-db/src/java/org/apache/cassandra/net/MessageSerializer.java`](dse-db/src/java/org/apache/cassandra/net/MessageSerializer.java)

### 4.5 `PROTOCOL_MAGIC`

Both Cassandra 3.11 and DSE 6.9 use the same 4-byte connection magic:
```
0xCA552DFA
```

---

## 5. Gossip and Cluster Coordination

### 5.1 ApplicationState Extensions

Apache Cassandra 3.11 has 23 `ApplicationState` values; the slot at position 13 is named `X_11_PADDING` and is intentionally unused.

DSE 6.9 **replaces** `X_11_PADDING` with:

```
DSE_GOSSIP_STATE  ← position 13
```

This single state carries a JSON blob (optionally LZ4-compressed) with all DSE-specific node metadata:

| Field in DSE_GOSSIP_STATE | Description |
|---|---|
| Indexing status | Per-core Solr indexing state (`INDEXING`, `FAILED`, `FINISHED`) |
| Secondary index status | LZ4-compressed map of index → status |
| Workload types | Set of `{Analytics, Search, Cassandra, Graph}` |
| Node health score | Float 0.0–1.0 |
| Active flag | Whether node has finished startup |
| Blacklisted flag | Whether node is excluded from search query routing |
| Server ID | Identifies the DSE instance (multi-instance nodes) |
| DSE version string | Full DSE version |
| Cluster name | Used for cross-cluster validation |
| Partitioner name | Used for cross-cluster validation |
| Graph node flag | Is this node a Graph server? |
| DSEFS state | DataStax Enterprise File System state |

Source files:
- [`dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java`](dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java)
- [`dse-db/src/java/com/datastax/bdp/gms/DseState.java`](dse-db/src/java/com/datastax/bdp/gms/DseState.java)

### 5.2 GossipDigestSyn Extensions

The gossip `SYN` message — the first message in every gossip exchange — has two additional fields in DSE 6.9:

```
[clusterId: UTF-8 string]   ← NEW in DSE
[partitioner: UTF-8 string] ← NEW in DSE
[digest list]               ← existing
```

At receipt, both fields are validated against local configuration:
- If `clusterId` mismatches → log warning, discard message
- If `partitioner` mismatches → log warning, discard message

This prevents cross-cluster gossip contamination during network partitions or misconfiguration — a safety measure not present in Cassandra 3.11.

Source files:
- [`dse-db/src/java/org/apache/cassandra/gms/GossipDigestSyn.java`](dse-db/src/java/org/apache/cassandra/gms/GossipDigestSyn.java)
- [`dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java`](dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java)

### 5.3 Cluster Version Barrier

DSE 6.9 adds a `ClusterVersionBarrier` field to `Gossiper` that continuously monitors the following states across all cluster nodes:

- `RELEASE_VERSION`
- `SCHEMA`
- `DSE_GOSSIP_STATE` (DSE version specifically)

This barrier gates version-dependent DSE features and prevents their activation until all nodes have been confirmed to have the required DSE version. There is no equivalent in Cassandra 3.11.

### 5.4 Shadow Round Enhancements

During startup, DSE's gossip shadow round:
1. Includes `clusterId` and `partitioner` in shadow-round SYN messages (early validation)
2. Non-seed nodes wait **twice as long** as seed nodes for shadow round completion
3. Tracks seeds contacted and endpoint state maps separately

### 5.5 Workload and Multi-Instance Tracking

DSE 6.9 supports nodes running **multiple workloads simultaneously** (Cassandra + Search, Cassandra + Analytics, etc.). The `EndpointStateTrackerBase` exposes:

- `getWorkloads(InetAddress)` → `Set<Workload>`
- `getDatacenterWorkloads()` → `Map<String, Set<Workload>>`
- `getIsGraphServer(InetAddress)` → `boolean`

All of this metadata flows through `DSE_GOSSIP_STATE`. There is no equivalent in Cassandra 3.11.

---

## 6. Compaction

### 6.1 New Strategies

**Cassandra 3.11 built-in strategies:** STCS, LCS, DTCS  
**DSE 6.9 adds:**

#### Unified Compaction Strategy (UCS)
DSE-specific strategy combining time-based and size-based compaction:
- **Sharding**: Token-range based sharding (`num_shards`) for parallelism
- **Arena selection** (`ArenaSelector`): Separates SSTables by repair status (repaired / unrepaired / pending), disk boundaries, and shard boundaries
- **Sharded writer** (`ShardedCompactionWriter`): Splits output files at partition boundaries aligned to shard tokens
- Configuration: `dse.unified_compaction.dataset_size_in_gb`, `dse.unified_compaction.num_shards`

#### Time Window Compaction Strategy (TWCS) Enhancements
- `TWCSMultiWriter`: Splits partition output across time windows
- Window bucket splitting on flush (up to 12 buckets: 10 recent + 2 special)
- `split_during_flush` parameter (boolean)

### 6.2 Cursor-Based Compaction Architecture

DSE 6.9 introduces a cursor-based compaction pipeline (`SSTableCursor`, `SSTableCursorMerger`, `BigTableCursor`, `PurgeCursor`, `SkipEmptyDataCursor`) that replaces iterator-based merge for improved performance and backpressure support. Cassandra 3.11 uses iterator chains only.

### 6.3 Streaming Level Picking

| Parameter | Default | Description |
|---|---|---|
| `pick_level_on_streaming` | `true` | For LCS: assign the appropriate LCS level to streamed SSTables rather than landing in L0 |
| `pick_level_on_streaming_min_sstable_size_bytes` | configurable | Minimum size for level picking to apply |

This prevents L0 pile-up after large streaming operations. Not present in Cassandra 3.11.

---

## 7. Streaming

### 7.1 Zero-Copy Streaming (DSE-Exclusive)

DSE 6.9 can stream TrieIndex SSTables (version `ba`+) directly at the filesystem level without deserializing and re-serializing row data:

| Component | Purpose |
|---|---|
| `ZeroCopyStreamWriter` | Sends raw SSTable file ranges via `sendFile()` / Netty `FileRegion` |
| `ZeroCopyStreamReader` | Receives and reconstructs from raw byte ranges |
| `ZeroCopyComponentManifest` | Manifest describing which byte ranges of which components to transfer |
| `ZeroCopyMetadata` | Embedded in `StatsMetadata` to provide offset information |

**Restriction**: Only available for `SSTableFormat.Type.TRIE_INDEX`. BigFormat and CNDB versions (`ca/cb/cc`) do not support zero-copy.

### 7.2 Netty-Based Async Streaming

DSE 6.9 (like OSS Cassandra 4.0) uses Netty for streaming I/O:
- `StreamingMessageSender` — async Netty pipeline for outbound stream messages
- `StreamingInboundHandler` — Netty channel handler for inbound
- `ByteBufDataOutputStreamPlus` — direct memory buffer integration

Cassandra 3.11 uses blocking Java NIO for streaming.

### 7.3 Pending Repair UUID Validation

During streaming in DSE 6.9, stream file headers carry a `pendingRepairId` UUID. The receiver validates this against locally tracked pending repair sessions, preventing data from a different repair session from being accepted. Not present in Cassandra 3.11.

---

## 8. Repair

### 8.1 Consistent/Incremental Repair

Cassandra 3.11 has no consistent repair. DSE 6.9 implements a full **distributed consistent repair** framework:

| Class | Role |
|---|---|
| `ConsistentSession` | Abstract base for repair session state machine |
| `CoordinatorSession` | Coordinator-side session; tracks participant states |
| `LocalSession` / `LocalSessions` | Participant-side session; persists to `system.repairs` table |
| `PendingAntiCompaction` | Isolates unrepaired SSTables during active repair via pending-repair arena |

### 8.2 Repair State Machine Messages

| Message | Direction | Purpose |
|---|---|---|
| `PrepareConsistentRequest` | coordinator → participants | Start consistent repair session |
| `PrepareConsistentResponse` | participant → coordinator | Acknowledge readiness |
| `FinalizeCommit` | coordinator → participants | Commit completed repair |
| `FailSession` | any | Abort session |
| `StatusRequest` / `StatusResponse` | coordinator ↔ participants | Poll session state |

### 8.3 Repair Isolation in Compaction

SSTables participating in an in-progress repair are isolated into a **pending-repair arena** and excluded from normal compaction until the repair completes or is cancelled. The `PendingRepairHolder` / `PendingRepairManager` classes manage this lifecycle. There is no equivalent in Cassandra 3.11.

---

## 9. Commit Log

### 9.1 Segment Types

**Cassandra 3.11**: Standard file-backed segments only.

**DSE 6.9 adds:**

| Segment type | Class | Notes |
|---|---|---|
| Standard | `CommitLogSegmentManagerStandard` | Same as Cassandra |
| Memory-mapped | `MemoryMappedSegment` | Low-latency writes via mmap |
| Compressed | `CompressedSegment` | Per-segment compression |
| Encrypted | `EncryptedSegment` | Per-segment AES encryption |
| CDC | `CommitLogSegmentManagerCDC` | Separate manager for Change-Data-Capture segments |

### 9.2 Commit Log Services

DSE 6.9 adds `GroupCommitLogService` (backported from Cassandra 4.0): groups multiple mutation flushes into one fsync, improving throughput under concurrent write load. Cassandra 3.11 has only `PeriodicCommitLogService` and `BatchCommitLogService`.

---

## 10. NodeSync (DSE-Exclusive Feature)

NodeSync is a continuous, low-impact background validation and repair service that has no equivalent in Apache Cassandra 3.11.

### How it Works
- Continuously scans all token ranges across all tables, verifying replicas agree
- Stores validation state in `system_distributed.nodesync_status`
- Tracks progress via `IncrementalNodeSyncInfo` embedded in SSTable `StatsMetadata` (TrieIndex `ba`+)

### Gossip Integration
`DSE_GOSSIP_STATE` propagates NodeSync activation status, so coordinators can direct repair traffic to healthy NodeSync participants.

### Messaging
NodeSync uses its own **verb group** (`NODESYNC`, id=9) in the DSE internode messaging framework, with dedicated request/response verb types independent of Cassandra's repair subsystem.

### SSTable Integration
- The `IncrementalNodeSyncInfo` field in `StatsMetadata` records the NodeSync clock timestamp for each SSTable
- This enables NodeSync to efficiently determine which SSTables need re-validation after a node restart

---

## 11. Summary Matrix

### Disk Format

| Feature | Cassandra 3.11 | DSE 6.9 |
|---|---|---|
| BigFormat latest version | `md` | `me` |
| TrieIndex format | ❌ | ✅ (`aa`–`cc`) |
| `originatingHostId` in SSTable | ❌ | ✅ |
| Zero-copy streaming metadata | ❌ | ✅ |
| Encrypted SSTable indices | ❌ | ✅ |
| Encrypted SSTable metadata | ❌ | ✅ |
| Checksummed SSTable metadata | ❌ | ✅ |
| Incremental NodeSync info in SSTable | ❌ | ✅ |
| Partition-deletion presence marker | ❌ | ✅ |
| Improved min/max clustering | ❌ | ✅ |
| CNDB/AstraDB interop versions | ❌ | ✅ (`ca`/`cb`/`cc`) |

### Wire Protocol

| Feature | Cassandra 3.11 | DSE 6.9 |
|---|---|---|
| Max native protocol version | V4 | DSE_V2 (`0x42`) |
| `REVISE_REQUEST` opcode | ❌ | ✅ (Continuous Paging control) |
| Product-type identification in STARTUP | ❌ | ✅ |
| Internode messaging versioning | Integer constant `10` | Structured enum (`DSE_697`) |
| Verb groups with independent versioning | ❌ | ✅ (11 groups) |
| Dual serializers (DSE + OSS compat) | ❌ | ✅ |
| Request forwarding flags | ❌ | ✅ |
| DSE version namespace in handshake | ❌ | ✅ (`version << 8`) |

### Gossip

| Feature | Cassandra 3.11 | DSE 6.9 |
|---|---|---|
| `DSE_GOSSIP_STATE` ApplicationState | ❌ | ✅ |
| Cluster/partitioner in SYN message | ❌ | ✅ |
| Cross-cluster gossip filtering | ❌ | ✅ |
| Cluster version barrier | ❌ | ✅ |
| Workload type propagation | ❌ | ✅ |
| Node health score in gossip | ❌ | ✅ |
| Multi-workload per node | ❌ | ✅ |
| Graph server flag | ❌ | ✅ |
| DSEFS state in gossip | ❌ | ✅ |
| Compressed gossip state payloads | ❌ | ✅ (LZ4) |

### Compaction & Repair

| Feature | Cassandra 3.11 | DSE 6.9 |
|---|---|---|
| Unified Compaction Strategy | ❌ | ✅ |
| TWCS with flush-time window splitting | ❌ | ✅ |
| Cursor-based compaction pipeline | ❌ | ✅ |
| LCS level picking on streaming | ❌ | ✅ |
| Consistent/incremental repair | ❌ | ✅ |
| Repair isolation in compaction arenas | ❌ | ✅ |

### Streaming & Commit Log

| Feature | Cassandra 3.11 | DSE 6.9 |
|---|---|---|
| Zero-copy SSTable streaming | ❌ | ✅ |
| Netty-based async streaming | ❌ | ✅ |
| Pending repair UUID in stream | ❌ | ✅ |
| Encrypted commit log segments | ❌ | ✅ |
| Compressed commit log segments | ❌ | ✅ |
| Group commit log service | ❌ | ✅ |
| CDC commit log manager | ❌ | ✅ |

---

*Generated from source analysis of `riptano/bdp` (DSE 6.9.27) vs `apache/cassandra-3.11`.*
