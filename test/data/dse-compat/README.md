# Artefacts written by real DataStax Enterprise nodes

These files are the test fixtures of the DSE 6 internode compatibility mode
(`internode_compatibility_mode: DSE_6`, see `docs/dse-to-cc5/`). They were produced by running DSE,
never by hand, and are read through `org.apache.cassandra.dsecompat.DseFixtures`. Two DSE versions:

| Directory suffix | DSE build | `RELEASE_VERSION` | relative messaging version | origin |
|---|---|---|---|---|
| `dse-6.8.65` | 6.8.65 (released) | `4.0.0.6865` | 4 | three-node lab cluster (`docs/dse-to-cc5/lab`) |
| `dse-6.9.26` | 6.9.26-0c77b67 (built from the 6.9.25 branch) | `4.0.0.6926` | 6 | the collector's nodes, answers A27–A31 |

## `nodes/<version>/`

DSE keeps node identity in msgpack files under `<metadata_directory>/nodes/`.

* `local`: a map with 29 keys (host id, tokens, DC, rack, release and DSE versions, addresses and
  ports, cluster name, bootstrap state, truncation records, …). 6.8.65: `dc1`/`rack1`, cluster
  `dse-lab`, 8 tokens. 6.9.26: `Cassandra`/`rack1`, cluster `Test Cluster`, 8 tokens.
* `peers`: an array of 20-key maps, one per peer (6.8.65: two peers; 6.9.26: one peer, from the
  two-node run of A28).
* `dse-6.9.26/peers-empty`: what a single node writes before it has any peer: an empty map (`80`).
* `dse-6.9.26/local-after-truncate`: `local` after `TRUNCATE test_ks.c`; the `truncated_at` map holds
  one record keyed by the table id string, value `[timestamp ms, commit log segment id, position]`.

Copied from `docs/dse-to-cc5/collect/answers/captures/dse-6.8.65-lab/` and
`…/captures/dse-6.9.26-0c77b67/{node1-nodes-*.msgpack, nodes-peers.msgpack}`.

## `sstables/<version>-t/`

One flush of the collection table, written by the first node of each cluster:

```
CREATE TYPE addr (street text, zip int);
CREATE TABLE t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, n bigint,
                s int static, tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck));
CREATE CUSTOM INDEX t_v_sai ON t (v) USING 'StorageAttachedIndex';
```

100 partitions with rows `ck1`/`ck2`, `v = 'val<k>'` with k = 2(id−1)+{1,2}, `s = 10·id`,
`n = 100·k`, `l = [id, id+1, id+2]`, `m = {'m': id}`, `fu = {Street<id>, 100000+id}`,
`u = {Avenue<id>, 200000+id}`, `tp = (id, 'tuple<id>')`; then partition 1 deleted, cell `v` of
(2, ck1) deleted, clustering range ck1..ck2 of partition 3 deleted: 197 live rows, and
`WHERE v = 'val50'` returns (25, ck2). Trie format `bb`, numeric generation 1, with the SAI
components in the `aa` naming (6.8.65, `SAI_…`) and the `ca` naming (6.9.26, `SAI+ca+…`).
Produced by the lab playbook `dse-write-t-sstable.yml` (6.8.65) and by the collector (A29).
Both sets were read by this tree in the lab, cold, with the index served in place (plan §6.17).

## `handshake/<version>.txt`

The first bytes of storage-port connections between two DSE nodes of the same version, taken with
`tcpdump` while the third node restarted (lab playbook `capture-handshake.yml`; A31 for 6.9.26),
extracted with `docs/dse-to-cc5/tools/extract_handshake.py --fixture`. Per connection: `msg1`
(8 bytes, `CA 55 2D FA <relative> 00 FF 00`), `msg2` (the 4-byte answer, `relative << 8`), `msg3`
(version, 1-byte-length IPv4 address of the connecting node, DSE parameters block) and `frame1`, the
first frame after the handshake in DSE's own framing. Two connections per file: a peer connecting to
the restarted node, and the restarted node connecting to a peer.

## `commitlog/<version>/`

One `CommitLog-680-<id>.log.gz`: the active commit log segment (DSE version 680) of the first node,
gzipped, taken right after it inserted the collection table into keyspace `test_ks_fixture`
(`SimpleStrategy`, RF 3; type `addr`; table `t` with id `269b3740-b8d4-11f1-acb3-9d12a1a4d70a` on
6.8.65) while the last node was down. The segment also holds earlier mutations of the lab's other
keyspaces; a replay test creates only `test_ks_fixture.t` with that id and expects the 197 live rows
and the three deletions. Lab playbook `dse-fetch-commitlog-hints.yml`.

## `hints/<version>/`

The hints file the same node wrote for the node that was down during those inserts
(`<host id>-<timestamp>-v1.hints`, DSE's hints format, 6.8.65: 141 KB), fetched before the peer came
back and the hints were delivered. Same playbook.

## `gossip/<version>/gossipinfo.txt`

`nodetool gossipinfo` of the first 6.9.26 node (A27): the application states DSE publishes, with the
values a peer of this software receives at messaging version 11 (`DSE_GOSSIP_STATE` JSON,
`NET_VERSION` 1536, `RELEASE_VERSION` 4.0.0.6926, the DSE-only port states). The names map to DSE's
`ApplicationState` ordinals as listed in collection answer A14 Q14.01; `TOKENS` is printed hidden.
