# Q16 — SSTable version flag matrix, byte-comparable encoding, TDE

Round-1 references: A06.01–A06.04, A06.08, A06.09, A05.09.

### Q16.01 — Byte-comparable encoding per version (resolve A06.02)
For trie versions `aa`, `ba`, `bb`, `ca`, `cb`, `cc`: which byte-comparable encoding version the
**reader** uses for `Partitions.db`/`Rows.db` (name of the enum constant and what it changes: e.g.
handling of empty values, of `ReversedType`, of variable-length integers), and whether the reader
selects it from the sstable version (so a `cc` file is read with the CNDB encoding) or from a
global setting. State plainly: can a DSE 6.9 server read every row of a `cc` sstable written by a
converged-Cassandra node correctly, yes or no, and which test proves it.

### Q16.02 — Boolean matrix of `Version` capabilities
Fill for `bb`, `ca`, `cb`, `cc` (and `me` for big) the value DSE's `Version` object returns for
**every** capability method. Ours are named: `hasOldBfFormat`, `hasImprovedMinMax`, `hasLegacyMinMax`,
`hasAccurateLegacyMinMax`, `hasOriginatingHostId`, `hasIsTransient`, `hasTokenSpaceCoverage`,
`hasMisplacedPartitionLevelDeletionsPresenceMarker`, `hasPartitionLevelDeletionsPresenceMarker`,
`hasKeyRange`, `hasUIntDeletionTime`, `hasMaxColumnValueLengths`, `hasZeroCopyMetadata`,
`hasIncrementalNodeSyncMetadata`, `hasImplicitlyFrozenTuples`, `indicesAreEncrypted`,
`metadataAreEncrypted`, `hasCommitLogLowerBound`, `hasCommitLogIntervals`, `hasPendingRepair`,
`hasMaxCompressedLength`, `hasChecksummedMetadata`/`hasMetadataChecksum`, `hasCommitLogPosition`.
Add every method DSE has that is not in this list. For each method also give the **position in
`StatsMetadata`** where its field is written (the order matters more than the flag).

### Q16.03 — `StatsMetadata` order for `cc` as DSE reads it
Give the complete ordered field list DSE's deserializer expects for a `cc` file (one row per field,
with the guarding capability). We will diff it against what our writer produces.

### Q16.04 — Tuples and UDTs in `cc` headers
For `SerializationHeader` in `Statistics.db` and for `system_schema.columns.type`: does DSE 6.9
treat tuple types as implicitly frozen for all versions, or does it honour an explicit
`FrozenType(...)` wrapper for `cc`? What does the DSE 6.9 reader do with a `cc` header containing a
non-frozen tuple/UDT type string? Is the DSE 6.8.35 "frozen UDT/tuple" fix present in 6.9 and what
does it change on disk and in schema?

### Q16.05 — TDE, read from `com.datastax.bdp.cassandra.crypto` (mandatory this time)
1. The exact `class` value(s) stored in `system_schema.tables.compression` for an encrypted table,
   and every option key with allowed values (`cipher_algorithm`, `secret_key_strength`,
   `key_provider`, `secret_key_provider_factory_class`, `system_key_file`, `kmip_host`, …).
2. Local key file: path resolution (`system_key_directory`), file name, content format (one line
   `<cipher>:<strength>:<base64 key>`?), permissions checks.
3. KMIP: config keys and the class names.
4. Which sstable components are encrypted for `bb` (data via the compressor, indices, statistics?),
   with which cipher mode and IV strategy per component, and how the encryptor is found from the
   table options at read time.
5. Commit log and hints encryption: `EncryptionContext` header parameter names and value formats;
   `dse.yaml`/`cassandra.yaml` keys that enable them.
6. Class names that appear in on-disk metadata or schema and would have to exist on CC5 for the
   files to be readable.

### Q16.06 — SAI class names and options
The exact `class_name` in `system_schema.indexes.options` for SAI in 6.8 and in 6.9 (A05.11 says
`com.datastax.bdp.cassandra.index.sai.StorageAttachedIndex`, A06.09 says
`org.apache.cassandra.index.sai.StorageAttachedIndex`: which?), all index option keys, and the
per-index/per-sstable component names for version `ca` with one example file name each.

### Q16.07 — Big format `me` writer
Does any server-side path in DSE 6.9 still write big-format sstables (e.g. `sstable_format: big`
in yaml, compaction of legacy big files, `sstableloader`)? If a cluster has big `me` files, what does
`nodetool upgradesstables` do with them (rewrite as trie `bb`?).

### Q16.08 — Legacy sstable test coverage
What `LegacySSTableTest` asserts for the `ca/` and `cb/` fixtures (read all rows and compare?
only open?), which writer produced those fixtures (CNDB? CC4? which version), and whether there is
any test reading a fixture written by HCD 1.2 (`cc`, numeric generation).
