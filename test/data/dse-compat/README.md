# Artefacts written by real DataStax Enterprise nodes

These files are the test fixtures of the DSE 6 internode compatibility mode
(`internode_compatibility_mode: DSE_6`, see `docs/dse-to-cc5/`). They were produced by running DSE,
never by hand, and are read through `org.apache.cassandra.dsecompat.DseFixtures`. Two DSE versions:

| Directory suffix | DSE build | `RELEASE_VERSION` | relative messaging version | origin |
|---|---|---|---|---|
| `dse-6.8.65` | 6.8.65, the public release (no build hash recorded) | `4.0.0.6865` | 4 | three-node lab cluster `dse-lab` (192.168.57.11–13, DC `dc1`) |
| `dse-6.9.26` | 6.9.26-0c77b67 (tag `6.9.26`, commit `0c77b67`) | `4.0.0.6926` | 6 | two different clusters, see below |

The 6.9.26 fixtures come from two clusters: `nodes/` from a two-node cluster on the loopback
interface (127.0.0.1 and 127.0.0.2, DC `Cassandra`, cluster `Test Cluster`; collection answer A28),
while `handshake/` (A31), `sstables/` (A29), `commitlog/` and `hints/` (A32) were taken on the
three-node lab cluster `dse-lab` at 192.168.57.11–13 running 6.9.26. The lab itself (Vagrant and
Ansible) is a private submodule, `docs/dse-to-cc5/lab`, pinned at `6b2e50b8e2`; everything needed to
reproduce the fixtures is spelled out below, so the submodule is not needed to read them.

## `nodes/<version>/`

DSE keeps node identity in msgpack files under `<metadata_directory>/nodes/`.

* `local`: a map with 29 keys (host id, tokens, DC, rack, release and DSE versions, addresses and
  ports, cluster name, bootstrap state, truncation records, …). 6.8.65: `dc1`/`rack1`, cluster
  `dse-lab`, 8 tokens. 6.9.26: `Cassandra`/`rack1`, cluster `Test Cluster`, 8 tokens.
* `peers`: an array of 20-key maps, one per peer (6.8.65: two peers; 6.9.26: one peer, from the
  two-node run of A28). Host ids are msgpack arrays `[int64 msb, int64 lsb]`.
* `dse-6.9.26/peers-empty`: what a single node writes before it has any peer: an empty map (`80`).
  It does not depend on the version; the tests use it for 6.8.65 as well.
* `dse-6.9.26/local-after-truncate`: `local` after `TRUNCATE test_ks.c`; the `truncated_at` map holds
  one record keyed by the table id string `467ee541-b828-11f1-9f9f-754297a7ef99`, value
  `[timestamp ms, commit log segment id, position]` = `[1790262194516, 1790256233261, 253237]`
  (the plain `local` has an empty `truncated_at` map).

Copied from `docs/dse-to-cc5/collect/answers/captures/dse-6.8.65-lab/` and
`…/captures/dse-6.9.26-0c77b67/{node1-nodes-*.msgpack, nodes-peers.msgpack}`.

## `sstables/<version>-t/`

One flush of the collection table, written by the first node of each cluster. Schema and data, as
run with `cqlsh` (keyspace `test_ks`, `SimpleStrategy` with replication factor = number of nodes):

```
CREATE KEYSPACE IF NOT EXISTS test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};
CREATE TYPE IF NOT EXISTS test_ks.addr (street text, zip int);
CREATE TABLE IF NOT EXISTS test_ks.t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, n bigint,
    s int static, tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck)) WITH CLUSTERING ORDER BY (ck ASC);
CREATE CUSTOM INDEX IF NOT EXISTS t_v_sai ON test_ks.t (v) USING 'StorageAttachedIndex';
-- for i in 1..100, for (j, ck) in (1, 'ck1'), (2, 'ck2'), with k = 2 * (i - 1) + j:
INSERT INTO test_ks.t (id, ck, fu, l, m, n, s, tp, u, v) VALUES (<i>, '<ck>', {street: 'Street<i>', zip: <100000 + i>},
    [<i>, <i + 1>, <i + 2>], {'m': <i>}, <100 * k>, <10 * i>, (<i>, 'tuple<i>'), {street: 'Avenue<i>', zip: <200000 + i>}, 'val<k>');
DELETE FROM test_ks.t WHERE id = 1;
DELETE v FROM test_ks.t WHERE id = 2 AND ck = 'ck1';
DELETE FROM test_ks.t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2';
```

followed by `nodetool flush test_ks`. The 200 inserted rows lose the two of partition 1 (partition
deletion) and the two of partition 3 (range deletion, inclusive at both ends); the cell deletion
removes no row. That leaves 196 live regular rows (`DseFixtures.COLLECTION_TABLE_LIVE_REGULAR_ROWS`).
The static row of partition 3 (`s = 30`) survives the range deletion, so `SELECT count(*) FROM t`
answers 197 (`COLLECTION_TABLE_COUNT_STAR`: one extra row for the one static-only partition,
`COLLECTION_TABLE_STATIC_ONLY_PARTITIONS`). `WHERE v = 'val50'` returns (25, ck2). Trie format `bb`,
numeric generation 1, with the SAI components in the `aa` naming (6.8.65, `SAI_…`) and the `ca`
naming (6.9.26, `SAI+ca+…`). Produced by the lab playbook `dse-write-t-sstable.yml` (6.8.65) and by
the collector (A29), both with the statements above. Both sets were read by this tree in the lab,
cold, with the index served in place (plan §6.17).

## `handshake/<version>.txt`

The first bytes of storage-port connections between two DSE nodes of the same version (three-node
lab, 192.168.57.11–13), taken with `tcpdump` while the third node restarted (lab playbook
`capture-handshake.yml`; A31 for 6.9.26). On every node the capture ran as

```
tcpdump -Z root -i <interface of the private IP> -s 256 'tcp port 7000 or tcp port 7001' -w <tag>-<node>.pcap
```

then the node `192.168.57.13` was drained and restarted, the capture stopped once it was `UN`
everywhere, and each file was trimmed to its first 6000 storage-port packets with
`tcpdump -r <in> -w <out> -c 6000 'tcp port 7000 or tcp port 7001'`. The pcaps are
`docs/dse-to-cc5/collect/answers/captures/hs-6865-lab/` and `…/hs-6926/`; the fixtures were extracted
from the `dse-node-3` files with `docs/dse-to-cc5/tools/extract_handshake.py --fixture <pcap>`;
the `#` comment lines at the top of each file were added by hand.

Per connection: `msg1` (8 bytes, `CA 55 2D FA <relative> 00 FF 00`), `msg2` (the 4-byte answer,
`relative << 8`), `msg3` (the 4-byte version, the 1-byte-length IPv4 address of the connecting
node, then the DSE parameter block `02 000e "BASE_TIMESTAMP" 10 <8-byte timestamp in ms>`, 35
bytes in all) and `frame1`, the first frame after the handshake in DSE's own framing (4-byte
big-endian length, then that many bytes; a gossip SYN). `frame1` is not a whole TCP segment: the
segment after `msg3` can carry more than one frame and, with the 256-byte snaplen, was captured only
up to 190 bytes of payload (66 bytes of Ethernet, IP and TCP headers + 190 = 256). Provenance of
`frame1`: TCP segment payload, snaplen 256, cut to the first frame (4 + its declared length). The
tool warns on stderr about packets cut by the snaplen and counts a retransmitted segment once. Two connections per
file: a peer connecting to the restarted node, and the restarted node connecting to a peer.

## `commitlog/<version>/`

One `CommitLog-680-<id>.log.gz`: the active commit log segment (DSE version 680) of the first node,
gzipped, taken right after it inserted the collection table into keyspace `test_ks_fixture`
(`SimpleStrategy`, RF 3; type `addr`; table `t`, the statements above with `test_ks_fixture` for
`test_ks`, run at `CONSISTENCY ONE`) while the last node was down. The segment also holds earlier
mutations of the lab's other keyspaces; a replay test creates only `test_ks_fixture.t` with the id
of the table on the DSE node and expects the 196 live regular rows (`count(*)` 197) and the three
deletions. Lab playbook `dse-fetch-commitlog-hints.yml`.

* 6.8.65: table id `269b3740-b8d4-11f1-acb3-9d12a1a4d70a`; the segment holds the 200 inserts and the
  three deletions once.
* 6.9.26: table id `bd1016f0-bb1d-11f1-afdb-fb0517c9d423` (collection answer A32, with the type
  `addr (street text, zip int)`; `docs/dse-to-cc5/collect/answers/A32-commitlog-hints-fixtures.md`
  on the documentation branch `dse-to-cc5`, where both files are also kept under
  `collect/answers/captures/dse-6.9.26-0c77b67/commitlog-hints/`). The playbook ran twice on that cluster while the segment was
  active (the keyspace, type and table created by the first run, `IF NOT EXISTS`), so the segment
  holds the 203 mutations of the collection table twice, the second time with later timestamps;
  replayed, they leave the same data set.

## `hints/<version>/`

The hints file the same node wrote for the node that was down during those inserts
(`<host id>-<timestamp>-v1.hints`, DSE's hints format). Same playbook.

* 6.8.65: 141 KB, fetched before the peer came back and the hints were delivered; the host id
  `ed39c7b2-7f97-4a0a-91fc-71398afe1d12` is the one of peer 192.168.57.13 in `nodes/dse-6.8.65/peers`.
* 6.9.26: host id `ac3923c3-6b54-4752-af03-ff2831b62388`, the lab's third node (not in
  `nodes/dse-6.9.26/peers`, which comes from another cluster). The cluster was mixed when the
  playbook ran, twice: nodes 1 and 2 on DSE 6.9.26, node 3 already upgraded to this software
  (milestone M1) and drained and stopped by the playbook; node 1, which wrote both fixtures, kept
  the hints of the first run for node 3. The file was 55 037 bytes after the first run and 109 526
  bytes when fetched after the second: it holds the hints of both runs (twice the 203 hints of the
  fixture table; A32 describes the growth as a re-delivery after node 3 came back, which the content
  does not support), and the tests do not pin how many there are.

The header starts with the int `0xFFFFFFFF` (not a Cassandra hints descriptor version), then the
timestamp (8 bytes) and the host id (16 bytes) of the file name, then the parameters as
`len = 2`, a crc, `{}`, a crc. The two crcs are those of Cassandra's `HintsDescriptor`: a CRC32
over the version, the timestamp, the host id and the length, each long fed as its low then its high
32 bits (not over the bytes as they lie in the file), then continued over the parameters. The
records that follow are framed as Cassandra frames its own: the size of the hint, the CRC32 of the
size, the hint (creation time, gc grace seconds, then the mutation), the CRC32 of the size and the
hint. Both files hold hints of `test_ks_fixture.t` and of `system_auth.role_permissions` (the
permissions DSE grants on the new keyspace and table); the 6.8.65 file also holds hints of DSE's
`system_distributed.nodesync_status`.
