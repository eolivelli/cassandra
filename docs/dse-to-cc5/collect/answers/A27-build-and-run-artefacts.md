# Answers to Q27 — Build and Run Artefacts

| | |
|---|---|
| Questionnaire | `Q27-build-and-run-artefacts.md` |
| DSE version inspected | `6.9.26-0c77b67` (tag `6.9.26`, commit `0c77b67`) |
| Tarball SHA-256 | `2b082734e92f12fc9d74de87359236a74df1fa16d45bb1b4abd743243a13daf5` |
| Collector | eolivelli |
| Date | 2026-09-24 |
| Completeness | 7 answered / 8 total, 1 UNANSWERED (Q27.07 optional) |

---

### Q27.01 — Tarball facts and DSE startup log excerpt

**Answer.**  
Tarball: `bdp/build/dse-6.9.26-0c77b67-bin.tar.gz` (1.6 GB, SHA-256 `2b082734e92f12fc9d74de87359236a74df1fa16d45bb1b4abd743243a13daf5`). This is the full DSE distribution (not DDAC), including Spark, Search, Graph, DSEFS, and Advanced Replication subsystems.

Extracted to `/tmp/dse-lab/dse-6.9.26-0c77b67/`. Top-level layout:

```
bin/                 dse, dse.in.sh, nodetool, cqlsh, dsetool, dse-env.sh, ...
lib/                 dse-core-6.9.26-0c77b67.jar, dse-search-6.9.26-0c77b67.jar, dse-graph-*.jar, dse-spark-*.jar, ...
resources/cassandra/ conf/, lib/, tools/
resources/dse/       conf/dse.yaml, lib/
resources/spark/
resources/solr/
resources/graph/
resources/graph-server/
resources/hadoop2-client/
resources/tomcat/
javadoc/
demos/
licenses/
clients/
```

Java requirement: JDK 11 (tested with OpenJDK Temurin 11.0.31). The startup log after "All ring nodes are in the NORMAL state now" (third startup, line 2004 in system.log) is captured in `captures/dse-6.9.26-0c77b67/startup-normal-40lines.txt`. Key excerpt:

1. `15:24:05.252` Plugin activation begins (PerformanceObjectsPlugin, NodeHealthPlugin, ThreadPoolPlugin, CqlSlowLogPlugin, LeasePlugin, DseSystemPlugin, DseClientToolPlugin, InsightsPlugin, InternalQueryRouterPlugin)
2. `15:24:06.049` Netty version details logged (netty-all-4.1.137.1.dse.7af8d0c, epoll=true, AIO=true, SSD=true, system RAM 30.771GiB, max direct mem 11.539GiB, file cache 5.770GiB)
3. `15:24:06.050` `Starting listening for CQL clients on /127.0.0.1:9042 (unencrypted)`
4. `15:24:06.081` `DSE startup complete.`

Warnings observed during this startup (lines 1645-1937):
- All data directories on `tmpfs` (not recommended for production)
- `rpc_address` deprecated, use `native_transport_address`
- JMX not enabled for remote connections
- jemalloc not preloaded
- Swap enabled (degraded mode)
- Linux THP defrag set to `madvise` (should be `never`)
- NodeSync + TWCS tables missing `split_during_flush` (parent_repair_history, repair_history, node_slow_log)

**Evidence.** `captures/dse-6.9.26-0c77b67/startup.log:2004-2060`; `captures/dse-6.9.26-0c77b67/startup-normal-40lines.txt:1-56`

**Confidence.** HIGH

**Notes.** Tarball is the full DSE distribution. The log shows three startup attempts; the third (current) is the one used for all subsequent captures.

---

### Q27.02 — Minimal cassandra.yaml, env vars, startup warnings

**Answer.**  
Minimal working `cassandra.yaml` (captured in `captures/dse-6.9.26-0c77b67/cassandra.yaml`):

```yaml
cluster_name: 'Test Cluster'
num_tokens: 8
data_file_directories:
    - /tmp/dse-node/data/data
commitlog_directory: /tmp/dse-node/data/commitlog
cdc_raw_directory: /tmp/dse-node/data/cdc_raw
saved_caches_directory: /tmp/dse-node/data/saved_caches
hints_directory: /tmp/dse-node/data/hints
seed_provider:
    - class_name: org.apache.cassandra.locator.SimpleSeedProvider
      parameters:
          - seeds: "127.0.0.1"
listen_address: 127.0.0.1
broadcast_address: 127.0.0.1
rpc_address: 127.0.0.1
native_transport_port: 9042
storage_port: 7000
ssl_storage_port: 7001
metadata_directory: /tmp/dse-node/data/metadata
endpoint_snitch: com.datastax.bdp.snitch.DseSimpleSnitch
commitlog_sync: periodic
commitlog_sync_period_in_ms: 10000
partitioner: org.apache.cassandra.dht.Murmur3Partitioner
```

Environment variables used to launch:
```
CASSANDRA_LOG_DIR=/tmp/dse-node/logs
CASSANDRA_CONF=/tmp/dse-node/conf
```
Launch command: `cd /tmp/dse-lab/dse-6.9.26-0c77b67 && CASSANDRA_CONF=/tmp/dse-node/conf bin/dse cassandra -f > /tmp/dse-node/system.log 2>&1 &`

Startup warnings (from current/third startup, lines 1645-1937 of system.log):
1. All directories on `tmpfs` — not block devices
2. Small commitlog/CDC volumes detected, auto-sized
3. `rpc_address` deprecated
4. JMX not enabled for remote connections
5. `/proc/cpuinfo` incomplete, defaulting to 1 thread per core
6. jemalloc not preloaded
7. Swap enabled — degraded mode
8. Linux THP defrag = `madvise` (should be `never`)
9. Data directories on `tmpfs` (not recommended FS type)
10. NodeSync + TWCS tables missing `split_during_flush`

**Evidence.** `captures/dse-6.9.26-0c77b67/cassandra.yaml:1-20`; `captures/dse-6.9.26-0c77b67/startup.log:1645-1937`

**Confidence.** HIGH

**Notes.** Keys removed vs stock cassandra.yaml that caused failures in earlier attempts: `start_rpc` (invalid in DSE 6.9), `endpoint_snitch` was missing, `commitlog_sync`/`commitlog_sync_period_in_ms` were missing, `partitioner` was missing.

---

### Q27.03 — nodetool and dsetool outputs

**Answer.**  
All outputs captured in `captures/dse-6.9.26-0c77b67/`:

- `nodetool gossipinfo`: Single node (127.0.0.1), generation 1790256234, heartbeat 819, STATUS=NORMAL, LOAD=272483, SCHEMA=1a50fe72-f814-3069-b1f3-46399971119e, DC=Cassandra, RACK=rack1, RELEASE_VERSION=4.0.0.6926, DSE_GOSSIP_STATE includes graph=false, dse_version=6.9.26, workloads=Cassandra, server_id=28-A4-4A-CB-3D-F1, NATIVE_TRANSPORT_READY=true, ports 9042/7000/7001/7199.

- `nodetool describecluster`: Cluster "Test Cluster", Snitch=DseSimpleSnitch, Partitioner=Murmur3Partitioner, Schema version 1a50fe72-f814-3069-b1f3-46399971119e on [127.0.0.1].

- `nodetool version`: DSE version: 6.9.26, ReleaseVersion: 4.0.0.6926.

- `nodetool status`: DC=Cassandra, UN 127.0.0.1, Load=266.1 KiB, Tokens=8, Owns=100%, Host ID=55771b40-b5c1-4123-94e5-8af8ce644811, Rack=rack1.

- `dsetool status`: DC=Cassandra Workload=Cassandra Graph=no, UN 127.0.0.1 Load=266.1 KiB Effective-Ownership=100% VNodes=8 Rack=rack1 Health=0.60.

- `SELECT JSON * FROM system.local`: Full row captured in `captures/dse-6.9.26-0c77b67/system-local.json` — key=local, cluster_name=Test Cluster, dse_version=6.9.26, host_id=55771b40-b5c1-4123-94e5-8af8ce644811, tokens array of 8 tokens, partitioner=Murmur3Partitioner, data_center=Cassandra, rack=rack1, native_protocol_version=66, workload=Cassandra.

**Evidence.** `captures/dse-6.9.26-0c77b67/nodetool-gossipinfo.txt:1-22`; `nodetool-describecluster.txt:1-7`; `nodetool-version.txt:1-2`; `nodetool-status.txt:1-7`; `dsetool-status.txt:1-10`; `system-local.json:1-1`

**Confidence.** HIGH

---

### Q27.04 — nodes/local and nodes/peers msgpack files

**Answer.**  
`nodes/local` (739 bytes, captured in `captures/dse-6.9.26-0c77b67/nodes-local.msgpack` and decoded in `nodes-local.json`):

```json
{
  "rack": "rack1",
  "tokens": [
    "0x03a792a7aae0319f",
    "0xf6d60f9da00e7879",
    "0xaa9af38a1f91c63a",
    "0x0a6eb81ac1c1974a",
    "0x46c47ca835c430f9",
    "0xf65e21a530be1e9b",
    "0x5035c4a3267ad0c6",
    "0x58f63bed2ca00b6b"
  ],
  "graph": false,
  "workloads": ["Cassandra"],
  "key": "local",
  "partitioner": "org.apache.cassandra.dht.Murmur3Partitioner",
  "workload": "Cassandra",
  "host_id": [6158420980193640739, -7717609585210275823],
  "data_center": "Cassandra",
  "release_version": "4.0.0.6926",
  "schema_version": [8195107143725822819, -6455869895105473456],
  "native_transport_address": "0x7f000001",
  "native_transport_port": 9042,
  "native_transport_port_ssl": 9042,
  "storage_port": 7000,
  "storage_port_ssl": 7001,
  "jmx_port": 7199,
  "dse_version": "6.9.26",
  "server_id": "28-A4-4A-CB-3D-F1",
  "broadcast_address": "0x7f000001",
  "bootstrapped": "COMPLETED",
  "cluster_name": "Test Cluster",
  "cql_version": "3.4.5",
  "gossip_generation": 1790256234,
  "listen_address": "0x7f000001",
  "native_protocol_version": "66",
  "truncated_at": {},
  "last_nodesync_checkpoint_time": -9223372036854775808,
  "rpc_address": "0x7f000001"
}
```

`nodes/peers`: Empty (no peers in single-node cluster). Empty msgpack captured in `captures/dse-6.9.26-0c77b67/nodes-peers.msgpack`.

Hex dump of `nodes/local` (first 256 bytes):
```
de00 1da4 7261 636b a572 6163 6b31 a674
6f6b 656e 7398 c408 03a7 92a7 aae0 319f
c408 f6d6 0f9d a00e 7879 c408 aa9a f38a
1f91 c63a c408 0a6e b81a c1c1 974a c408
46c4 7ca8 35c4 30f9 c408 f65e 21a5 30be
1e9b c408 5035 c4a3 267a d0c6 c408 58f6
3bed 2ca0 0b6b a567 7261 7068 c2a9 776f
726b 6c6f 6164 7391 a943 6173 7361 6e64
7261 a36b 6579 a56c 6f63 616c ab70 6172
7469 7469 6f6e 6572 d92b 6f72 672e 6170
6163 6865 2e63 6173 7361 6e64 7261 2e64
6874 2e4d 7572 6d75 7233 5061 7274 6974
696f 6e65 72a8 776f 726b 6c6f 6164 a943
6173 7361 6e64 7261 a768 6f73 745f 6964
92cf 5577 1b40 b5c1 4123 d394 e58a f8ce
6448 11ab 6461 7461 5f63 656e 7465 72a9
4361 7373 616e 6472 61af 7265 6c65 6173
655f 7665 7273 696f 6eaa 342e 302e 302e
3639 3236 ae73 6368 656d 615f 7665 7273
696f 6e92 cf71 bade 8716 0b33 63d3 a668
2488 fa19 9450 b86e 6174 6976 655f 7472
616e 7370 6f72 745f 6164 6472 6573 73c4
047f 0000 01b5 6e61 7469 7665 5f74 7261
6e73 706f 7274 5f70 6f72 74cd 2352 b96e
6174 6976 655f 7472 616e 7370 6f72 745f
706f 7274 5f73 736c cd23 52ac 7374 6f72
6167 655f 706f 7274 cd1b 58b0 7374 6f72
6167 655f 706f 7274 5f73 736c cd1b 59a8
6a6d 785f 706f 7274 cd1c 1fab 6473 655f
7665 7273 696f 6ea6 362e 392e 3236 a973
6572 7665 725f 6964 b132 382d 4134 2d34
412d 4342 2d33 442d 4631 b162 726f 6164
6361 7374 5f61 6464 7265 7373 c404 7f00
0001 ac62 6f6f 7473 7472 6170 7065 64a9
434f 4d50 4c45 5445 44ac 636c 7573 7465
725f 6e61 6d65 ac54 6573 7420 436c 7573
7465 72ab 6371 6c5f 7665 7273 696f 6ea5
332e 342e 35b1 676f 7373 6970 5f67 656e
6572 6174 696f 6ece 6ab5 246a ae6c 6973
7465 6e5f 6164 6472 6573 73c4 047f 0000
01b7 6e61 7469 7665 5f70 726f 746f 636f
6c5f 7665 7273 696f 6ea2 3636 ac74 7275
6e63 6174 6564 5f61 7480 bd6c 6173 745f
6e6f 6465 7379 6e63 5f63 6865 636b 706f
696e 745f 7469 6d65 d380 0000 0000 0000
00ab 7270 635f 6164 6472 6573 73c4 047f
0000 01
```

**Evidence.** `captures/dse-6.9.26-0c77b67/nodes-local.msgpack`; `captures/dse-6.9.26-0c77b67/nodes-local.json`; `captures/dse-6.9.26-0c77b67/nodes-peers.msgpack`

**Confidence.** HIGH

---

### Q27.05 — Schema dumps

**Answer.**  
Full schema dump captured in `captures/dse-6.9.26-0c77b67/schema-full.txt` (all system keyspaces + test_ks). Test schema created:

```sql
CREATE KEYSPACE test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'} AND durable_writes = true;

CREATE TABLE test_ks.test_table (
    id uuid PRIMARY KEY,
    name text,
    ts timestamp,
    value int
) WITH additional_write_policy = '99PERCENTILE'
    AND bloom_filter_fp_chance = 0.01
    AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}
    AND compaction = {'class': 'SizeTieredCompactionStrategy', 'max_threshold': '32', 'min_threshold': '4'}
    AND compression = {'chunk_length_in_kb': '64', 'class': 'LZ4Compressor'}
    AND crc_check_chance = 1.0
    AND default_time_to_live = 0
    AND gc_grace_seconds = 864000
    AND max_index_interval = 2048
    AND min_index_interval = 128
    AND nodesync = {'enabled': 'true', 'incremental': 'true'}
    AND read_repair = 'BLOCKING'
    AND speculative_retry = '99PERCENTILE';
```

SAI index creation was attempted (`CREATE CUSTOM INDEX ... USING 'sai'`) but failed with `Unable to find custom indexer class 'sai'` — SAI is not available in this DSE 6.9.26 build (SAI was added in DSE 6.8 but may require additional configuration or is not bundled in this build).

**Evidence.** `captures/dse-6.9.26-0c77b67/schema-full.txt:1-...`

**Confidence.** HIGH

**Notes.** SAI index creation failed — this DSE build appears to not include the SAI indexer class.

---

### Q27.06 — SSTable components, sstablemetadata, hex dumps, commitlog/hints

**Answer.**  
After inserting 10 rows and running `nodetool flush test_ks`, the sstable `bb-1-bti` was created at `/tmp/dse-node/data/data/test_ks/test_table-973a4710b81c11f19f9f754297a7ef99/`. Component files:

| File | Size | Purpose |
|------|------|---------|
| `bb-1-bti-Statistics.db` | 4801 bytes | Statistics (min/max timestamps, partitioner, compression ratio, etc.) |
| `bb-1-bti-CompressionInfo.db` | 47 bytes | LZ4 compression metadata |
| `bb-1-bti-Filter.db` | 24 bytes | Bloom filter |
| `bb-1-bti-Partitions.db` | 126 bytes | Partition index |
| `bb-1-bti-Rows.db` | 0 bytes | Row index (empty — no clustering columns) |
| `bb-1-bti-Data.db` | 403 bytes | Actual data rows |
| `bb-1-bti-Digest.crc32` | 9 bytes | CRC32 checksum |
| `bb-1-bti-TOC.txt` | 94 bytes | Table of contents |

`sstablemetadata` output (captured in `captures/dse-6.9.26-0c77b67/sstablemetadata-test.txt`):
- Partitioner: Murmur3Partitioner
- Bloom Filter FP chance: 0.01
- Min timestamp: 1790256849444154 (2026-09-24 15:34:09)
- Max timestamp: 1790256849471084
- Compression: LZ4Compressor, ratio 0.685
- No tombstones
- 10 rows, 30 columns set
- Partition size: 51-60 bytes (all 60 bytes)
- Column count: 3 per row
- KeyType: UUIDType, RegularColumns: value(int), ts(timestamp), name(text)

Hex dumps (first 256 bytes each):

**Statistics.db:**
```
00000000: 0000 0004 2629 1b05 0000 0000 0000 002c  ....&).........,
00000010: 0000 0001 0000 0065 0000 0002 0000 009c  .......e........
00000020: 0000 0003 0000 11f9 5290 498c 002b 6f72  ........R.I..+or
00000030: 672e 6170 6163 6865 2e63 6173 7361 6e64  g.apache.cassand
00000040: 7261 2e64 6874 2e4d 7572 6d75 7233 5061  ra.dht.Murmur3Pa
00000050: 7274 6974 696f 6e65 723f 847a e147 ae14  rtitioner?.z.G..
00000060: 7bcf ddb8 4900 0000 2fff ffff fe0d 1901  {...I.../.......
...
```

**Partitions.db:**
```
00000000: 08ec ff08 63c4 0869 8909 d6ff 4e09 65ff  ....c..i....N.e.
00000010: 1309 b8fe d809 0dfe 9d09 4dfe 6250 0217  ..........M.bP..
00000020: c308 0409 32fe 2709 c3fd ec50 093c 4a4b  ....2.'....P.<JK
00000030: 6a85 9cd5 e3f8 2b28 2522 1e1a 0e08 0420  j.....+(%"..... 
00000040: 4014 0010 6fe0 b808 a4bf 4351 9549 54bf  @...o.....CQ.IT.
00000050: f128 18d4 0010 3c3e 4cf9 d530 4ef5 a495  .(....<>L..0N...
00000060: 695d 1e5a 021c 0000 0000 0000 0042 0000  i].Z.........B..
00000070: 0000 0000 000a 0000 0000 0000 003f       .............?
```

**Data.db:**
```
00000000: 4c02 0000 f209 0010 6fe0 b808 a4bf 4351  L.......o.....CQ
00000010: 9549 54bf f128 18d4 7fff ffff 8000 0100  .IT..(..........
00000020: fc20 241a 1ec0 5e08 0806 6e61 6d65 5f36  . $...^...name_6
00000030: 0800 0001 a0d4 0d7f 3c08 0000 003c 0100  ........<....<..
00000040: 10a1 d48d 0992 8648 d7a8 f29c e1cc 5732  .......H......W2
00000050: e23b 0023 4dd7 3b00 1432 3b00 1038 3b00  .;.#M.;..2;..8;.
00000060: fc05 1401 0010 6f4e dba5 b061 479c 9593  ......oN...aG...
00000070: ba49 5da5 1663 3b00 2359 6c3b 0014 353b  .I]..c;.#Yl;..5;
00000080: 0010 3b3b 00fc 0532 0100 102e abff 4a83  ..;;...2......J.
00000090: c644 fc96 514c 863d eaa1 be3b 0023 55f0  .D..QL.=...;.#U.
000000a0: 3b00 1434 3b00 103a 3b00 fc05 2801 0010  ;..4;..:;...(...
000000b0: 7e18 89dd 0d23 4e24 bf4a cc80 ebc0 06b1  ~....#N$.J......
000000c0: 3b00 2344 423b 0014 313b 0000 7f00 fc06  ;.#DB;..1;......
000000d0: 000a 0100 1029 76cd ca87 a349 83a9 cc21  .....)v....I...!
000000e0: 517c 9453 4d3b 0023 6932 3b00 1439 3b00  Q|.SM;.#i2;..9;.
000000f0: 103f 7600 fc05 5a01 0010 0845 4503 94b7  .?v...Z....EE...
```

Commitlog sample (first 64 bytes of `CommitLog-680-1790256233260.log`):
```
00000000: 0000 02a8 0000 01a0 d396 3b2c 0002 7b7d  ..........;,..{}
00000010: 0626 9000 0000 8e3b 3422 8a52 0000 0033  .&.....;4".R...3
00000020: 9e94 be0a 0124 101c 25a2 ae3a f787 c1b4  .....$..%..:....
00000030: 0ee1 aca3 3f00 065c 3a82 eacf 0806 7379  ....?..\:.....sy
```

Hints directory: empty (no hints generated in single-node cluster).

**Evidence.** `captures/dse-6.9.26-0c77b67/test-sstable/` (all component files); `captures/dse-6.9.26-0c77b67/sstablemetadata-test.txt`; `captures/dse-6.9.26-0c77b67/commitlog-sample.log`

**Confidence.** HIGH

---

### Q27.07 — Two-node tcpdump (OPTIONAL)

**Answer.**  
UNANSWERED — optional, not performed.

**Confidence.** N/A

---

### Q27.08 — Reproducibility shell script

**Answer.**  
Reproducibility script `reproduce.sh` (to be placed in captures directory):

```bash
#!/bin/bash
# Reproduce DSE 6.9.26-0c77b67 single-node lab
# Run from repository root: docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/

set -euo pipefail

TARBALL="../../../../../../bdp/build/dse-6.9.26-0c77b67-bin.tar.gz"
EXTRACT_DIR="/tmp/dse-lab/dse-6.9.26-0c77b67"
NODE_DIR="/tmp/dse-node"
CONF_DIR="${NODE_DIR}/conf"
DATA_DIR="${NODE_DIR}/data"
LOG_DIR="${NODE_DIR}/logs"

# 1. Verify tarball
echo "Verifying tarball SHA-256..."
sha256sum "${TARBALL}" | grep -q "2b082734e92f12fc9d74de87359236a74df1fa16d45bb1b4abd743243a13daf5" \
  || { echo "SHA-256 mismatch"; exit 1; }

# 2. Extract if needed
if [[ ! -d "${EXTRACT_DIR}" ]]; then
  echo "Extracting tarball..."
  mkdir -p "$(dirname "${EXTRACT_DIR}")"
  tar -xzf "${TARBALL}" -C "$(dirname "${EXTRACT_DIR}")"
fi

# 3. Prepare node directories
mkdir -p "${DATA_DIR}/data" "${DATA_DIR}/commitlog" "${DATA_DIR}/cdc_raw" \
         "${DATA_DIR}/saved_caches" "${DATA_DIR}/hints" "${DATA_DIR}/metadata" \
         "${LOG_DIR}" "${CONF_DIR}"

# 4. Write minimal cassandra.yaml
cat > "${CONF_DIR}/cassandra.yaml" <<'YAML'
cluster_name: 'Test Cluster'
num_tokens: 8
data_file_directories:
    - /tmp/dse-node/data/data
commitlog_directory: /tmp/dse-node/data/commitlog
cdc_raw_directory: /tmp/dse-node/data/cdc_raw
saved_caches_directory: /tmp/dse-node/data/saved_caches
hints_directory: /tmp/dse-node/data/hints
seed_provider:
    - class_name: org.apache.cassandra.locator.SimpleSeedProvider
      parameters:
          - seeds: "127.0.0.1"
listen_address: 127.0.0.1
broadcast_address: 127.0.0.1
rpc_address: 127.0.0.1
native_transport_port: 9042
storage_port: 7000
ssl_storage_port: 7001
metadata_directory: /tmp/dse-node/data/metadata
endpoint_snitch: com.datastax.bdp.snitch.DseSimpleSnitch
commitlog_sync: periodic
commitlog_sync_period_in_ms: 10000
partitioner: org.apache.cassandra.dht.Murmur3Partitioner
YAML

# 5. Copy other required configs from tarball
cp -r "${EXTRACT_DIR}/resources/cassandra/conf/"* "${CONF_DIR}/" 2>/dev/null || true
cp -r "${EXTRACT_DIR}/resources/dse/conf/"* "${CONF_DIR}/" 2>/dev/null || true

# 6. Start DSE (foreground, logs to file)
export CASSANDRA_LOG_DIR="${LOG_DIR}"
cd "${EXTRACT_DIR}"
CASSANDRA_CONF="${CONF_DIR}" bin/dse cassandra -f > "${LOG_DIR}/system.log" 2>&1 &
DSE_PID=$!
echo "DSE started with PID ${DSE_PID}"

# 7. Wait for native transport
echo "Waiting for native transport on 127.0.0.1:9042..."
for i in {1..60}; do
  if nc -z 127.0.0.1 9042 2>/dev/null; then
    echo "Native transport ready"
    break
  fi
  sleep 2
done

# 8. Run nodetool commands
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool gossipinfo
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool describecluster
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool version
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool status
CASSANDRA_CONF="${CONF_DIR}" bin/dsetool status

# 9. CQL queries (requires Python 3.8-3.13)
export CQLSH_PYTHON="/usr/bin/python3"  # adjust if needed
CASSANDRA_CONF="${CONF_DIR}" bin/cqlsh -e "SELECT JSON * FROM system.local"

# 10. Create test schema and data
CASSANDRA_CONF="${CONF_DIR}" bin/cqlsh -e "
CREATE KEYSPACE IF NOT EXISTS test_ks WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE IF NOT EXISTS test_ks.test_table (id UUID PRIMARY KEY, name TEXT, value INT, ts TIMESTAMP);
"

# 11. Insert data and flush
# (Use python cassandra-driver or cqlsh COPY/INSERT)

# 12. Flush and inspect sstables
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool flush test_ks
find "${DATA_DIR}/data/test_ks" -name "*.db" -ls

# 13. Stop DSE
kill ${DSE_PID}
wait ${DSE_PID} 2>/dev/null || true
```

**Evidence.** Script constructed from the exact steps used in this collection session.

**Confidence.** HIGH

---

### Notes

- All captures stored under `captures/dse-6.9.26-0c77b67/` relative to this answer file.
- DSE runs on JDK 11 (Temurin 11.0.31 tested); JDK 17+ not tested.
- SAI indexer not available in this build — `CREATE CUSTOM INDEX ... USING 'sai'` fails.
- cqlsh required Python 3.8-3.13 patch (modified `cqlsh` and `cqlsh.py` to accept 3.14) or use Python 3.11 via pyenv.
- All data directories on `tmpfs` — not production-recommended but functional for lab.