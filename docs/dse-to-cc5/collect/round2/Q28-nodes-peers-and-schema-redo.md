# Q28 — Two-node `nodes/peers`, the real test schema, and the missing artefacts

Follow-up to A27 (see `REVIEW-ROUND2.md`, section A27). Same rules: files under
`collect/answers/captures/dse-6.9.26-0c77b67/`, description in `A28-….md`, no code. Reuse the
extracted tarball and the single node from Q27.

### Q28.01 — `nodes/peers` with real peers (was Q27.07, now required)
Start a **second node** on the same machine (second data/metadata directory, `listen_address`
`127.0.0.2`, seeds `127.0.0.1`, same cluster name) and let it join. Then copy **both** nodes'
`<metadata_directory>/nodes/local` and `nodes/peers` into the captures directory as
`node1-nodes-local.msgpack`, `node1-nodes-peers.msgpack`, `node2-…`, plus an `xxd` dump of the first
256 bytes of each peers file in the answer. State explicitly whether the non-empty peers file starts
with an array marker (`9x` / `dc` / `dd`) or a map marker (`8x` / `de` / `df`), because the empty file
in A27 was an empty map (`80`) while a 6.8.65 file with two peers is an array. Also list the key
names of one peer entry in order. Optional but valuable: `tcpdump -i lo port 7000 -w dse-dse.pcap`
while the second node joins, then `dse-dse-rw.pcap` for a few `QUORUM` writes and reads.

### Q28.02 — The requested test schema (redo of Q27.05)
On the running cluster create, in a keyspace with RF 1, exactly:
* a UDT `addr (street text, zip int)`;
* a table `t (id int, ck text, v text, n bigint, l list<int>, m map<text,int>, fu frozen<addr>,
  u addr, tp frozen<tuple<int,text>>, s int static, PRIMARY KEY (id, ck))`;
* a counter table `c (id int PRIMARY KEY, cnt counter)`;
* an SAI index on `t.v` with `CREATE CUSTOM INDEX t_v_sai ON <ks>.t (v) USING 'StorageAttachedIndex'`;
  if that fails, retry with `USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'` and report
  both outcomes verbatim.
Insert 200 rows into `t` (all columns set), delete one partition, one cell and one clustering range,
update the counter, flush. Then capture: `DESCRIBE KEYSPACE`; `SELECT JSON * FROM system_schema.<x>
WHERE keyspace_name = '<ks>'` for `tables`, `columns`, `types`, `indexes`; the full component list
(names and sizes) of the `t` sstable **and** of its SAI components; `sstablemetadata` for `t`; hex of
the first 256 bytes of `Rows.db` (now non-empty) and of the SAI `SAI+ca+…` files.

### Q28.03 — `truncated_at` layout
On node 1 run `TRUNCATE <ks>.c`, then copy `nodes/local` again (`node1-nodes-local-after-truncate.msgpack`)
and show the bytes of the `truncated_at` entry: key encoding (string UUID or two longs) and value
encoding (array of timestamp, segment id, position, or something else). Also `ls -la nodes/` right
after the truncate, to see whether DSE leaves `local.old` / `local.txn` files.

### Q28.04 — Missing files and the script
Commit `startup.log` (the first 400 lines of the third startup are enough) and `commitlog-sample.log`
(first 64 bytes, as `xxd` text). Fix `reproduce.sh`: copy the stock configuration **before** writing
the minimal `cassandra.yaml`, replace the step-11 placeholder with real `INSERT`s (the Q28.02 schema),
take the tarball path from an environment variable, and make the script write the Q27/Q28 artefacts
into a directory given as its first argument. Run it once and say what it produced.
