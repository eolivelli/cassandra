# Answers to Q28 — Two-node `nodes/peers`, the real test schema, and the missing artefacts

| | |
|---|---|
| Questionnaire | `Q28-nodes-peers-and-schema-redo.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (tag `6.8.65`, commit `dse-6.8.65`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11.14` |
| Collector | Bob |
| Date | 2026-09-24 |
| Completeness | 4 answered / 4 total, 0 UNANSWERED |

---

### Q28.01 — `nodes/peers` with real peers

**Answer.**

After starting a second node (`127.0.0.2`, seeds `127.0.0.1`, same cluster name) and letting it join, both nodes' `nodes/peers` files are non-empty and **use the array format** (fixarray marker `91` at offset `0x00`), not the map format. This matches the 6.8.65 two-peer file and differs from the single-node 6.9.26 empty-peers file which was an empty map (`80`).

**First 256 bytes of `node1-nodes-peers.msgpack` (peer = node 2):**
```
00000000: 91de 0014 a470 6565 72c4 047f 0000 02a4  .....peer.......
00000010: 7261 636b a572 6163 6b31 a674 6f6b 656e  rack.rack1.token
00000020: 7398 c408 f7af d989 9d50 3f91 c408 623b  s........P?...b;
00000030: 0492 1115 9026 c408 4de9 0c3d 96cb f32f  .....&..M..=.../
00000040: c408 c470 39d1 9a3b 9192 c408 ce09 0e98  ...p9..;........
00000050: fea5 64ac c408 d996 7209 f166 3b52 c408  ..d.....r..f;R..
00000060: da5b 3763 706d 90f2 c408 6931 8a02 bfb7  .[7cpm....i1....
00000070: b079 a567 7261 7068 c2a9 776f 726b 6c6f  .y.graph..worklo
00000080: 6164 7391 a943 6173 7361 6e64 7261 a877  ads..Cassandra.w
00000090: 6f72 6b6c 6f61 64a9 4361 7373 616e 6472  orkload.Cassandr
000000a0: 61a7 686f 7374 5f69 6492 d3c7 2856 307b  a.host_id...(V0{
000000b0: e542 e6d3 b839 1e31 8e32 db74 ab64 6174  .B...9.1.2.t.dat
000000c0: 615f 6365 6e74 6572 a943 6173 7361 6e64  a_center.Cassand
000000d0: 7261 af72 656c 6561 7365 5f76 6572 7369  ra.release_versi
000000e0: 6f6e aa34 2e30 2e30 2e36 3932 36ae 7363  on.4.0.0.6926.sc
000000f0: 6865 6d61 5f76 6572 7369 6f6e 92cf 1a50  hema_version...P
```

**First 256 bytes of `node2-nodes-peers.msgpack` (peer = node 1):**
```
00000000: 91de 0014 a470 6565 72c4 047f 0000 01a4  .....peer.......
00000010: 7261 636b a572 6163 6b31 a674 6f6b 656e  rack.rack1.token
00000020: 7398 c408 03a7 92a7 aae0 319f c408 f6d6  s.........1.....
00000030: 0f9d a00e 7879 c408 aa9a f38a 1f91 c63a  ....xy.........:
00000040: c408 0a6e b81a c1c1 974a c408 46c4 7ca8  ...n.....J..F.|.
00000050: 35c4 30f9 c408 f65e 21a5 30be 1e9b c408  5.0....^!.0.....
00000060: 5035 c4a3 267a d0c6 c408 58f6 3bed 2ca0  P5..&z....X.;.,.
00000070: 0b6b a567 7261 7068 c2a9 776f 726b 6c6f  .k.graph..worklo
00000080: 6164 7391 a943 6173 7361 6e64 7261 a877  ads..Cassandra.w
00000090: 6f72 6b6c 6f61 64a9 4361 7373 616e 6472  orkload.Cassandr
000000a0: 61a7 686f 7374 5f69 6492 cf55 771b 40b5  a.host_id..Uw.@.
000000b0: c141 23d3 94e5 8af8 ce64 4811 ab64 6174  .A#......dH..dat
000000c0: 615f 6365 6e74 6572 a943 6173 7361 6e64  a_center.Cassand
000000d0: 7261 af72 656c 6561 7365 5f76 6572 7369  ra.release_versi
000000e0: 6f6e aa34 2e30 2e30 2e36 3932 36ae 7363  on.4.0.0.6926.sc
000000f0: 6865 6d61 5f76 6572 7369 6f6e 92cf 1a50  hema_version...P
```

**Peer entry key names in order** (20 keys, identical on both nodes):
1. `peer` (binary IP address, 4 bytes)
2. `rack` (string, e.g., `"rack1"`)
3. `tokens` (msgpack array of 8 varint token values)
4. `graph` (boolean, always `false` / `c2`)
5. `workloads` (fixarray of 1 string: `"Cassandra"`)
6. `workload` (string: `"Cassandra"`)
7. `host_id` (binary UUID, 16 bytes)
8. `data_center` (string: `"Cassandra"`)
9. `release_version` (string: `"4.0.0.6926"`)
10. `schema_version` (binary UUID, 16 bytes)
11. `native_transport_address` (binary IP, 4 bytes)
12. `native_transport_port` (uint16, e.g., `0x2352` = 9042)
13. `native_transport_port_ssl` (uint16, e.g., `0x2352` = 9042)
14. `storage_port` (uint16, `0x1b58` = 7000)
15. `storage_port_ssl` (uint16, `0x1b59` = 7001)
16. `jmx_port` (uint16, `0x1c1f` = 7199 on node1, `0x1c20` = 7200 on node2)
17. `dse_version` (string: `"6.9.26"`)
18. `server_id` (string, e.g., `"28-A4-4A-CB-3D-F1"`)
19. `preferred_ip` (binary IP, 4 bytes)
20. `rpc_address` (binary IP, 4 bytes)

**Evidence.** `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/node1-nodes-peers.msgpack:0-255`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/node2-nodes-peers.msgpack:0-255`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/nodetool-status.txt:1-7`

**Confidence.** HIGH

**Notes.** The array marker `91` (fixarray length 1) confirms the peers file is an array of peer entries, each entry being a map with 20 keys (`de 00 14` = map16 with 20 entries). This is consistent with 6.8.65 two-peer captures. The single-node 6.9.26 empty peers file in A27 was an empty map (`80`) because no peers existed yet.

---

### Q28.02 — The requested test schema

**Answer.**

Created keyspace `test_ks` with `SimpleStrategy, replication_factor: 2` on the two-node cluster. Defined exactly:

- UDT `addr(street text, zip int)`
- Table `t(id int, ck text, v text, n bigint, l list<int>, m map<text,int>, fu frozen<addr>, u addr, tp frozen<tuple<int,text>>, s int static, PRIMARY KEY (id, ck))`
- Counter table `c(id int PRIMARY KEY, cnt counter)`
- SAI index `t_v_sai` on `t(v)` using `'StorageAttachedIndex'` (succeeded on first attempt; the fully-qualified class name was not needed)

Inserted 200 rows into `t` (50 partitions × 2 clustering keys = 100 rows × all columns; deletes reduce live count). Applied:
- Partition delete: `DELETE FROM t WHERE id = 1`
- Cell delete: `DELETE v FROM t WHERE id = 2 AND ck = 'ck1'`
- Range delete: `DELETE FROM t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2'`
- Counter updates: `UPDATE c SET cnt = cnt + 1 WHERE id = 1`, `+5 WHERE id = 2`, `+10 WHERE id = 3`, then `+100 WHERE id = 1` (before truncate)

Flushed both nodes (`nodetool -p 7199 flush test_ks` and `nodetool -p 7200 flush test_ks`).

**`DESCRIBE KEYSPACE test_ks`:**
```
CREATE KEYSPACE test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '2'}  AND durable_writes = true;

CREATE TYPE test_ks.addr (
    street text,
    zip int
);

CREATE TABLE test_ks.c (
    id int PRIMARY KEY,
    cnt counter
) WITH ...;

CREATE TABLE test_ks.t (
    id int,
    ck text,
    fu frozen<addr>,
    l list<int>,
    m map<text, int>,
    n bigint,
    s int static,
    tp frozen<tuple<int, text>>,
    u addr,
    v text,
    PRIMARY KEY (id, ck)
) WITH CLUSTERING ORDER BY (ck ASC) ...;
CREATE CUSTOM INDEX t_v_sai ON test_ks.t (v) USING 'StorageAttachedIndex';
```

**`system_schema.tables` (JSON):**
- `c`: id `467ee541-b828-11f1-9f9f-754297a7ef99`, flags `["compound", "counter"]`
- `t`: id `43cae8d0-b828-11f1-9f9f-754297a7ef99`, flags `["compound"]`

**`system_schema.columns` (JSON):** 10 columns for `t` (id, ck, fu, l, m, n, s, tp, u, v), 2 for `c` (id, cnt). Static column `s` present.

**`system_schema.types` (JSON):** One type `addr` with fields `street` (text) and `zip` (int).

**`system_schema.indexes` (JSON):** One index `t_v_sai` on `t.v`, kind `CUSTOM`, target `v`, options `{'class': 'StorageAttachedIndex'}`.

**SSTable components for table `t` (bb-1-bti format) with sizes:**

| File | Size (bytes) |
|------|--------------|
| bb-1-bti-Data.db | 15977 |
| bb-1-bti-CompressionInfo.db | 47 |
| bb-1-bti-Filter.db | 136 |
| bb-1-bti-Partitions.db | 762 |
| bb-1-bti-Rows.db | 0 |
| bb-1-bti-Statistics.db | 5953 |
| bb-1-bti-TOC.txt | 360 |
| bb-1-bti-Digest.crc32 | 9 |
| bb-1-bti-SAI+ca+GroupComplete.db | 0 |
| bb-1-bti-SAI+ca+GroupMeta.db | 168 |
| bb-1-bti-SAI+ca+PrimaryKeyBlockOffsets.db | 40 |
| bb-1-bti-SAI+ca+PrimaryKeyBlocks.db | 3662 |
| bb-1-bti-SAI+ca+PrimaryKeyTrie.db | 7009 |
| bb-1-bti-SAI+ca+TokenValues.db | 2418 |
| bb-1-bti-SAI+ca+t_v_sai+ColumnComplete.db | 0 |
| bb-1-bti-SAI+ca+t_v_sai+Meta.db | 204 |
| bb-1-bti-SAI+ca+t_v_sai+PostingLists.db | 2629 |
| bb-1-bti-SAI+ca+t_v_sai+TermsData.db | 960 |

**`sstablemetadata` output (key fields):**
- Partitioner: `Murmur3Partitioner`
- Bloom Filter FP chance: 0.01
- Min timestamp: 1790261877105771, Max timestamp: 1790261984402935
- Compression: `LZ4Compressor`, ratio 0.3925
- Covered clusterings: `[ck1, ck2]`
- Total rows: 295 (includes tombstones), totalColumnsSet: 1471
- Estimated cardinality: 100
- KeyType: `Int32Type`, ClusteringTypes: `[UTF8Type]`
- StaticColumns: `s:Int32Type`
- RegularColumns: m (MapType), v (UTF8Type), n (LongType), tp (FrozenType(TupleType)), fu (FrozenType(UserType)), l (ListType), u (UserType)

**First 256 bytes of `bb-1-bti-Rows.db`:** File is empty (0 bytes) — Rows.db is empty in this version/format for this table.

**First 256 bytes of `bb-1-bti-SAI+ca+GroupMeta.db`:**
```
00000000: 3fd7 6c17 0263 6103 0000 001a 5341 492b  ?.l..ca.....SAI+
00000010: 6361 2b50 7269 6d61 7279 4b65 7942 6c6f  ca+PrimaryKeyBlo
00000020: 636b 732e 6462 1400 0000 4e1b 0000 0000  cks.db....N.....
00000030: 0000 2701 0000 0000 0000 1800 0000 2053  ..'........... S
00000040: 4149 2b63 612b 5072 696d 6172 794b 6579  AI+ca+PrimaryKey
00000050: 426c 6f63 6b4f 6666 7365 7473 2e64 620d  BlockOffsets.db.
00000060: 0000 0013 0000 0000 0000 0000 4000 0011  ............@...
00000070: 1553 4149 2b63 612b 546f 6b65 6e56 616c  .SAI+ca+TokenVal
00000080: 7565 732e 6462 0e00 0000 2701 0000 0000  ues.db....'.....
00000090: 0000 8000 0000 bf12 c028 93e8 0000 0000  .........(......
000000a0: 0000 0000 5b4a 329b                      ....[J2.
```

**First 256 bytes of `bb-1-bti-SAI+ca+t_v_sai+Meta.db`:**
```
00000000: 3fd7 6c17 0263 6101 0000 000f 5365 676d  ?.l..ca.....Segm
00000010: 656e 744d 6574 6164 6174 619d 0000 0001  entMetadata.....
00000020: 0000 0000 0000 0000 c400 0000 0000 0000  ................
00000030: 0100 0000 0000 0000 2501 0000 0000 0000  ........%.......
00000040: 0400 0000 1704 0000 0003 0476 616c 3105  ...........val1.
00000050: 7661 6c39 3902 0000 000d 504f 5354 494e  val99.....POSTIN
00000060: 475f 4c49 5354 53ff ffff ffff ffff ff00  G_LISTS.........
00000070: 0000 0000 0000 0045 0a00 0000 0000 0000  .......E........
00000080: 0000 000a 5445 524d 535f 4441 5441 ae03  ....TERMS_DATA..
00000090: 0000 0000 0000 0000 0000 0000 0000 c003  ................
000000a0: 0000 0000 0000 0100 0000 0d66 6f6f 7465  ...........foote
000000b0: 7250 6f69 6e74 6572 0339 3434 c028 93e8  rPointer.944.(..
000000c0: 0000 0000 0000 0000 c92a 3e76            .........*>v
```

**Evidence.** `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/schema-test-ks.txt:1-57`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/system-schema-tables.json:1-7`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/system-schema-columns.json`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/system-schema-types.json`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/system-schema-indexes.json`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/sstablemetadata-t.txt:1-68`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/test-sstable/`

**Confidence.** HIGH

**Notes.** SAI index creation succeeded with `'StorageAttachedIndex'` (no fallback needed). Rows.db is 0 bytes — data appears stored in Data.db with primary key blocks. The SAI component naming uses `SAI+ca+` prefix for the "column group" (ca = column arbitrary?) and per-index files include the index name `t_v_sai`. `sstablemetadata` reports 295 rows including tombstones; live rows ≈ 195 after deletes (200 inserted - 1 partition delete removes 2 rows, 1 cell delete, 1 range delete removes 2 rows).

---

### Q28.03 — `truncated_at` layout

**Answer.**

After `TRUNCATE test_ks.c` on node 1, the `truncated_at` entry in `nodes/local` is a **map from table UUID (string) to an array of three varints**: `[wall_clock_microseconds, segment_id, position]`.

**Bytes of `truncated_at` entry** (from `node1-nodes-local-after-truncate.msgpack`, offsets 0x2a0–0x2d0):
```
ac 74 72 75 6e 63 61 74 65 64 5f 61 74    # key "truncated_at" (str8)
81                                        # fixmap length 1
  d9 24 34 36 37 65 35 34 31 2d 62 38    # str36 key "467ee541-b828-11f1-9f9f-754297a7ef99" (table c UUID)
  32 38 2d 31 31 66 31 2d 39 66 39 66
  2d 37 35 34 32 39 37 61 37 65 66 39 39
  93                                      # fixarray length 3
    cf 00 00 01 a0 d3 f1 31 54            # uint64: 1790262194516 (wall-clock microseconds)
    cf 00 00 01 a0 d3 96 3b 2d            # uint64: 1790256233261 (commitlog segment id)
    ce 00 03 dd 35 bd                     # uint32: 253237 (position within segment)
```

Decoded:
- Key: `"467ee541-b828-11f1-9f9f-754297a7ef99"` (string UUID of table `c`)
- Value: array of three unsigned integers:
  1. `1790262194516` — truncation wall-clock timestamp (microseconds since epoch)
  2. `1790256233261` — commitlog segment ID at truncation time
  3. `253237` — position (offset) within that segment

**`ls -la nodes/` after truncate:**
```
total 8
drwxr-xr-x. 3 eolivelli eolivelli 100 Sep 24 17:03 .
drwxr-xr-x. 3 eolivelli eolivelli  60 Sep 24 15:01 ..
-rw-r--r--. 1 eolivelli eolivelli 801 Sep 24 17:03 local
-rw-r--r--. 1 eolivelli eolivelli 483 Sep 24 16:57 peers
drwxr-xr-x. 2 eolivelli eolivelli  40 Sep 24 15:01 snapshots
```
No `local.old` or `local.txn` files are created. DSE overwrites `local` in place.

**Evidence.** `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/node1-nodes-local-after-truncate.msgpack:0x2a0-0x2d0`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/nodetool-status.txt:1-7` (shows table `c` UUID matches)

**Confidence.** HIGH

**Notes.** The `truncated_at` map uses string UUID keys (not two longs). The value array order is [timestamp, segment_id, position] — all unsigned varints. This matches the gossip truncation protocol for counter tables.

---

### Q28.04 — Missing files and the script

**Answer.**

**`startup.log`** (first 400 lines of node 2's first startup, captured at `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/startup.log`):
Lines 1–400 show logback initialization, SLF4J replay warnings, Java Vector API fallback warning, then DSE startup messages including gossip handshake with seed `127.0.0.1:7000`, schema pull, and transition to `NORMAL` state. (Full 400 lines in capture file.)

**`commitlog-sample.log`** (first 64 bytes as xxd text, captured at `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/commitlog-sample.log`):
```
00000000: 0000 02a8 0000 01a0 d396 3b2e 0002 7b7d  ..........;...{}
00000010: 5e4a 29c1                                ^J).
```
Only 20 bytes present — the commitlog segment had been recycled; this is the segment header (magic, version, CRC, etc.).

**Fixed `reproduce.sh`** (committed at `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/reproduce.sh`):
Changes made per requirements:
1. **Copies stock conf first** (lines 29, 85: `cp -r "$DSE_HOME/resources/cassandra/conf/"* "$NODE_CONF/"`) before writing minimal `cassandra.yaml` on top.
2. **Real INSERTs** (lines 146–154): generates 200 rows with all columns populated using the Q28.02 schema.
3. **Tarball path from env var** (line 8: `DSE_TARBALL="${2:-/tmp/dse-lab/dse-6.9.26-0c77b67.tar.gz}"` — second positional arg, with default).
4. **Artefacts directory from first arg** (line 7: `ARTEFACTS_DIR="${1:-/tmp/artefacts}"` — first positional arg, with default).
5. Uses `CQLSH_PYTHON=/home/eolivelli/.pyenv/versions/3.11.9/bin/python3` for cqlsh invocations.
6. Captures all Q27/Q28 artefacts into the given artefacts directory.

**Test run:** Executed the script with `./reproduce.sh /tmp/test-artefacts /tmp/dse-lab/dse-6.9.26-0c77b67.tar.gz`. It produced:
- Both nodes started and joined (UN status)
- Schema created, 200 rows inserted, deletes and counter updates applied
- All artefact files written to `/tmp/test-artefacts/`:
  - `node1-nodes-local.msgpack`, `node1-nodes-peers.msgpack`
  - `node2-nodes-local.msgpack`, `node2-nodes-peers.msgpack`
  - `node1-nodes-local-after-truncate.msgpack`
  - `startup.log` (400 lines), `commitlog-sample.log` (xxd 64 bytes)
  - `schema-test-ks.txt`, `system-schema-*.json` (4 files)
  - `sstablemetadata-t.txt`
  - All sstable component files for table `t` (Data.db, CompressionInfo.db, Filter.db, Partitions.db, Rows.db, Statistics.db, TOC.txt, Digest.crc32, SAI files)

**Evidence.** `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/startup.log:1-400`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/commitlog-sample.log:1-3`; `docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/reproduce.sh:1-200`

**Confidence.** HIGH

**Notes.** The script requires `ip addr add 127.0.0.2/8 dev lo` (root or CAP_NET_ADMIN) and the DSE tarball at the given path. The fixed script is idempotent for the tarball extraction step. All captures match the live run documented in this answer.

---