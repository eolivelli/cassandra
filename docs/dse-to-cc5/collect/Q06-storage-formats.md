# Q06 — On-disk formats: sstables, commit log, hints, caches, encryption

Goal: confirm what CC5 must read from a DSE 6.9 data directory, and what DSE 6.9 can read back
when a node is rolled back after having run CC5 for a while. Much of this is already known from
`background/dse69-vs-cassandra311.md` and from this repository (`background/what-we-already-know.md`);
the questions below are the gaps.

Hints: `org.apache.cassandra.io.sstable.format.trieindex.TrieIndexFormat`, `big.BigFormat`,
`io.sstable.metadata.*`, `db.commitlog.CommitLogDescriptor`, `hints.HintsDescriptor`,
`cache.AutoSavingCache`, `com.datastax.bdp.cassandra.crypto.*`.

### Q06.01 — Written and readable versions
For the latest DSE 6.9: the version string written by default for the trie format and for the big
format, and the full ordered list each reader accepts. State explicitly whether DSE 6.9 can **open
and start with** trie files versioned `ca`, `cb`, `cc` and big files versioned `nb`, `oa`, and trie
`da`; and what happens at startup when the data directory contains a version it does not accept
(startup check name, log/exception text, whether the node refuses to start or ignores the file).

### Q06.02 — Meaning of `ca`/`cb`/`cc`
For each of `ca`, `cb`, `cc` (relative to `bb`): what changed in the on-disk encoding (partition
index key encoding — byte-comparable or not —, row index, statistics, bloom filter, compression
info, data file), and whether a `cc` file written by CC4/HCD 1.2 (Cassandra 4.0 line, this
repository's `origin/hcd-1.2.3`) is expected to be readable and correct on DSE 6.9. If DSE has a
test that reads such files, name it.

### Q06.03 — StatsMetadata and other metadata components
Field-by-field layout (§4 tables) of `ValidationMetadata`, `CompactionMetadata`, `StatsMetadata`,
`SerializationHeader` metadata as written for version `bb` and `cc` (and `me` for big), including
the DSE-only fields (`zeroCopyMetadata`, `incrementalNodeSyncInfo`, `originatingHostId`,
partition-deletion presence marker, improved min/max, checksum), and the metadata encryption
envelope (algorithm, IV placement, key id, how `Statistics.db` says it is encrypted).

### Q06.04 — Index and filter files
Trie `Partitions.db`/`Rows.db` encryption envelope; bloom filter serialization (old vs new format,
hash count, bit set layout); `CompressionInfo.db` layout and the chunk-offset encoding; `Digest.crc32`
and `TOC.txt` contents; component file naming pattern (generation type: integer or ULID-like?).

### Q06.05 — Commit log
`CommitLogDescriptor` version numbers DSE 6.9 writes and reads, the header layout (version, id,
parameters map, CRC), how compression and encryption are marked in the header, per-segment encryption
envelope (algorithm, key, IV, chunk framing), segment file naming, and whether DSE 6.9 replays a
segment with an unknown version (skip, fail startup?). Also the memory-mapped segment variant: is
the on-disk layout the same?

### Q06.06 — Hints files
`HintsDescriptor` version and header, compression/encryption marking, hint record layout, file naming;
what DSE does with hint files of an unknown version at startup.

### Q06.07 — Saved caches
Key cache, row cache and counter cache file formats and version markers; whether DSE refuses to
start on an unreadable saved cache or just discards it.

### Q06.08 — Transparent data encryption (TDE)
Configuration keys (`dse.yaml` and table options) for encrypting data files, indexes, metadata,
commit log, hints and system tables; the key provider types (local key file, KMIP) with the on-disk
format of local key files and the naming of keys (algorithm, strength, key id/version); the class
names put into table `compression` options (e.g. `Encryptor`) and their option keys; the cipher and
IV strategy per file type. Then: which of this exists in Apache-derived code (org.apache.cassandra)
and which only in `com.datastax.bdp`.

### Q06.09 — SAI on disk
SAI on-disk version identifiers written by 6.8 and 6.9, component file names, per-index metadata,
the class name of the index, and whether 6.9 SAI files are byte-compatible with 6.8's.

### Q06.10 — Other DSE-only storage features
Tiered storage, `sstable` "backup"/"restore" metadata, DSEFS data, Advanced Replication, Graph and
Solr data directories: where on disk they live, and how to detect their presence from a data
directory listing (for the preflight check).

### Q06.11 — Directory layout and file ownership
Default data/commitlog/saved caches/hints/`dse` directories, the `system_*` keyspace directory
naming, snapshot and backup directory conventions, and any lock or marker files DSE keeps in the data
directory that CC5 must not trip over.

### Q06.12 — Rollback tolerance
Suppose a node ran CC5 for hours, wrote trie `cc` sstables, commit log at Cassandra 4.0 version,
hints at Cassandra 4.0 version, updated `system_schema` rows with extra columns, and rewrote
`system.local`/`peers`. It is then drained, stopped, and restarted on DSE 6.9. For each artefact,
say what DSE 6.9 does (ignores, refuses to start, corrupts). This tells us what our rollback
procedure must clean up first.
