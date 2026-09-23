# Q11 — Test infrastructure, binaries, lab material

Goal: build a lab where real DSE 6.9 nodes run next to our build, without DSE source. Also learn
which tests DSE itself uses for OSS compatibility, so we mirror their coverage.

### Q11.01 — Obtaining DSE 6.9 binaries
How a DSE 6.9 tarball is produced from the repository (build target name, output path, size) and
where released tarballs and Docker images are published (URL patterns, credential requirements,
redistribution constraints for use in CI). Whether a tarball can run with only the Cassandra
workload and no licence prompt.

### Q11.02 — Minimal single-node and three-node run
The minimal set of files/config to start DSE 6.9 from a tarball on Linux with a custom data directory,
listen address and cluster name (command line, env vars, which yaml keys), plus how to run several
instances on one host (loopback aliases, port separation). Whether `ccm` supports DSE 6.9
(`ccm create … --dse`, `--install-dir`) and any DSE-specific `ccm` flags.

### Q11.03 — In-JVM dtest support in DSE
Does the DSE repository contain an in-JVM distributed test framework compatible with
`org.apache.cassandra.distributed` (a `dtest` jar build target, `Instance`/`Cluster` classes)? If yes:
the build target, the artifact name, and whether it can be consumed by an external test suite as a
"legacy version jar". If no: say so.

### Q11.04 — Python dtests
Does the repository or a sibling repository hold `cassandra-dtest`-style upgrade tests for DSE (e.g.
6.8 → 6.9, DSE → HCD 1.2)? Name the test modules and what scenarios they cover (mixed-mode reads/writes,
paging, LWT, counters, hints, schema changes, rollback).

### Q11.05 — OSS-compatibility tests in DSE
List the tests (names and one-line purpose only) that exercise the OSS-dialect serializers, the
pre-4.0 handshake, gossip with OSS peers, or mixed DSE/OSS clusters. Say which messaging versions
they cover and whether any golden byte fixtures exist (file names).

### Q11.06 — Capturable reference data (optional but very valuable)
If you can run a DSE 6.9 node (or two) in a lab:
1. Capture the internode traffic between two DSE 6.9 nodes for one minute (`tcpdump -i lo port 7000`)
   and between a DSE 6.9 node and an HCD 1.2 node if you have one. Provide the `.pcap` files.
2. Provide hex dumps (`xxd`) of the first 64 bytes of: a commit log segment, a hints file, each sstable
   component of one trie `bb` sstable, and the `system.local` sstable's `Statistics.db`.
3. Provide `nodetool gossipinfo`, `nodetool describecluster`, `nodetool version`, `dsetool status`
   outputs, and the full `system.local` and `system.peers` rows (`SELECT JSON *`).
4. Provide the `system_schema` contents of a fresh node (`SELECT JSON *` from each table).
Place files under `collect/answers/captures/` and list them in the answer.

### Q11.07 — Logging configuration
Log framework and the logger names to set to `DEBUG`/`TRACE` to observe handshake, gossip and schema
decisions on a DSE node (names only), and the log file names.

### Q11.08 — Known issues
Any open or fixed bugs in DSE 6.9's OSS-compatibility path, handshake retries, gossip with older
nodes, or schema agreement that you find in the commit history or issue references inside the tree
(ticket ids and one-line summaries).
