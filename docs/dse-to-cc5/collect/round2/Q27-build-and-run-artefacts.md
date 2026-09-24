# Q27 — Build DSE 6.9.25, run one node, collect lab artefacts

The questionnaires are done. This task produces **data files and facts from a built, running DSE**,
which no source reading can replace. Build instructions come separately from the project owner;
this file says what to report and what to collect once the build exists. Same rules as always:
no code; paths, names, hex dumps, captures and command outputs are fine. Put files under
`docs/dse-to-cc5/collect/answers/captures/dse-<version>/` (the version string of the build product,
e.g. `dse-6.9.26-0c77b67`) and describe them in `A27-….md`.

**Build done (2026-09-24):** `./gradlew artifacts` in `bdp/` produced `bdp/build/dse-6.9.26-0c77b67-bin.tar.gz`
(1.6 GB, ~7.5 min, 205 tasks) plus `cqlsh-6.9.26-0c77b67-bin.tar.gz` and
`dse-db/build/ddac-6.9.26-0c77b67-bin.tar.gz`. It is a snapshot of the 6.9.25 branch, not the exact
tag. Q27.01 needs only the remaining facts (SHA-256, layout, Java version). Do **not** commit the
tarballs; large binaries stay out of git (pcaps and msgpack files are small enough).

### Q27.01 — The build product
Which Gradle task you ran, how long it took, the output file name, size and SHA-256, and the
top-level layout of the extracted tarball (directories and the launcher files under `bin/`; the
configuration directories, e.g. `resources/cassandra/conf`, `resources/dse/conf`; `lib/`). State
whether it is the full DSE distribution or the Cassandra-only (DDAC) one, and the Java version
required to run it.

### Q27.02 — Minimal single-node run (Cassandra workload)
The exact `cassandra.yaml` keys you had to set to start one node on a Linux machine with a custom
data directory and listen address (cluster name, directories, seeds, addresses, `metadata_directory`
if needed), the environment variables and the command line (`bin/dse cassandra -f`), the Java
used, and the first 40 lines of `system.log` after "Node … state jump to NORMAL". Note every startup
warning about missing `dse.yaml` keys or licences.

### Q27.03 — Gossip and version facts from the running node
Outputs of `nodetool gossipinfo`, `nodetool describecluster`, `nodetool version`, `nodetool status`,
`dsetool status` (if the launcher is the full DSE one), and `SELECT JSON * FROM system.local` via
`cqlsh`. Mark the values of `RELEASE_VERSION`, `NET_VERSION`, `SCHEMA_COMPATIBILITY_VERSION`,
`DSE_GOSSIP_STATE` and the port states.

### Q27.04 — Node metadata files
Copy `<metadata_directory>/nodes/local` and `nodes/peers` (binary msgpack) into the captures
directory, plus a JSON rendering if any bundled tool can print them; otherwise a hex dump of the
first 512 bytes of each.

### Q27.05 — Schema dumps
`SELECT JSON * FROM system_schema.<table>` for every table in `system_schema` (one file per table),
after creating one keyspace with RF 1 and one table using: an int partition key, a text clustering
column, a frozen UDT column, a non-frozen UDT column, a tuple column, a list, a map, a counter table
separately, and one SAI index on a text column. Also `DESCRIBE KEYSPACE` of that keyspace.

### Q27.06 — On-disk samples
After `nodetool flush`, for the test table: the full component file list of one sstable (names and
sizes), `sstablemetadata` output, a hex dump of the first 256 bytes of `Statistics.db`, of
`Partitions.db` and of `Rows.db`, and the SAI component file names. Also the first 64 bytes of one
commit log segment and of one hints file if any exists, and the names of both.

### Q27.07 — Two nodes and a capture (optional, valuable)
If two nodes can run on the same machine (two data directories, two loopback addresses), capture
the storage-port traffic of the second node joining and one minute of gossip
(`tcpdump -i lo port 7000 -w dse-dse.pcap`), then write and read a few rows at `QUORUM` while
capturing again (`dse-dse-rw.pcap`). Attach the files and the exact commands used.

### Q27.08 — Reproducibility
A shell script (data, not product code) that reproduces Q27.02–Q27.06 from the tarball, so the
lab can regenerate the artefacts for any 6.9.x build.
