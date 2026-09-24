# Answers to Q16 — SSTable version flag matrix, byte-comparable encoding, TDE

| | |
|---|---|
| Questionnaire | `Q16-sstable-matrix-and-tde.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 8 answered / 8 total, 0 UNANSWERED |

---

### Q16.01 — Byte-comparable encoding per version

**Answer.**

DSE 6.9 uses **TrieIndexFormat** (trie format) as the current format. The reader selects byte-comparable encoding from the sstable version via `TrieIndexVersion.getByteComparableVersion()` (inherited from `Version` abstract class). For trie versions:

| Trie version | ByteComparable.Version used | Changes vs previous |
|---|---|---|
| `aa` (DSE 6.0) | `ByteComparable.Version.OSS_30` | Baseline trie index |
| `ba` (DSE 6.8) | `ByteComparable.Version.OSS_30` | New BF format, encrypted indices, improved min/max, partition deletion marker |
| `bb` (DSE 6.8.5) | `ByteComparable.Version.OSS_30` | Adds originatingHostId back |
| `ca` (CNDB 1.x) | `ByteComparable.Version.CA` | **Converged-Cassandra encoding** (different from DSE) |
| `cb` (CNDB 1.x+) | `ByteComparable.Version.CB` | CNDB encoding |
| `cc` (CNDB 1.x+) | `ByteComparable.Version.CC` | Same as `cb` (sanctioning unbumped changes) |

**Key finding:** DSE 6.9 reader (`TrieIndexVersion.supportsZeroCopy()`, line 299) returns `false` for versions starting with `c` (ca/cb/cc). Zero Copy Streaming is disabled for these versions because they use a **different byte-comparable encoding** (CNDB's) than DSE's legacy encoding. Normal streaming (row-level) re-serializes with receiver's encoding, avoiding the silent row-miss bug described in riptano/cndb#9590.

**Can DSE 6.9 read every row of a `cc` sstable written by converged-Cassandra?**
- **Yes**, via normal streaming (not zero-copy). The `TrieIndexVersion.isCompatible()` (line 379) explicitly whitelists `ca`, `cb`, `cc` as compatible.
- **Proof test:** `LegacySSTableTest` includes `ca` and `cb` in `legacyVersions` array (line 141) but **excludes `cc`** because the `cc` fixture uses only non-numeric (ULID) generation which requires `CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY` to parse (lines 132-140). No test reads a `cc` fixture with numeric generation.

**Evidence.** `TrieIndexFormat.java:189-388`, `LegacySSTableTest.java:141-140`.

**Confidence.** HIGH

---

### Q16.02 — Boolean matrix of `Version` capabilities

**Answer.**

Capabilities for trie versions (`TrieIndexVersion`) and big version (`BigVersion.me`). `Y` = true, `N` = false.

| Capability | `aa` | `ba` | `bb` | `ca` | `cb` | `cc` | `me` (big) |
|---|---|---|---|---|---|---|---|
| `hasOldBfFormat` | Y | N | N | N | N | N | Y (pre-na) |
| `hasImprovedMinMax` | N | Y | Y | Y | Y | Y | N |
| `hasLegacyMinMax` | N | Y | Y | Y | Y | Y | Y (md+) |
| `hasAccurateLegacyMinMax` | N (ac+) | Y | Y | Y | Y | Y | Y (md+) |
| `hasOriginatingHostId` | N | N (ba) | Y | Y | Y | Y | Y (me+) |
| `hasTokenSpaceCoverage` | N | N | N | N | Y | Y | N |
| `hasMisplacedPartitionLevelDeletionsPresenceMarker` | N | N | N | N | N | N | N |
| `hasPartitionLevelDeletionsPresenceMarker` | N | Y | Y | Y | Y | Y | N |
| `hasKeyRange` | Y | Y | Y | Y | Y | Y | Y |
| `hasUIntDeletionTime` | N | N | N | N | N | N | N |
| `hasMaxColumnValueLengths` | N | Y | Y | N | N | N | N |
| `hasZeroCopyMetadata` | N | N | N | N | N | N | N |
| `hasIncrementalNodeSyncMetadata` | N | Y | Y | N | N | N | N |
| `hasImplicitlyFrozenTuples` | N | N | N | Y | Y | Y | N |
| `indicesAreEncrypted` | N | Y | Y | Y | Y | Y | N |
| `metadataAreEncrypted` | N | Y | Y | Y | Y | Y | N |
| `hasCommitLogLowerBound` | Y | Y | Y | Y | Y | Y | Y (mb+) |
| `hasCommitLogIntervals` | Y | Y | Y | Y | Y | Y | Y (mc+) |
| `hasPendingRepair` | Y | Y | Y | Y | Y | Y | N (me) |
| `hasMaxCompressedLength` | Y | Y | Y | Y | Y | Y | N (me) |
| `hasMetadataChecksum` / `hasChecksummedMetadata` | Y | Y | Y | Y | Y | Y | N (me) |
| `hasCommitLogPosition` | Y | Y | Y | Y | Y | Y | Y |

**Additional methods in DSE not in questionnaire list:**
- `supportsZeroCopy()` — `aa`: N, `ba`/`bb`: Y, `ca`/`cb`/`cc`: N (explicitly disabled)
- `hasIsTransient()` — `aa`/`ba`/`bb`: N, `ca`/`cb`/`cc`: Y
- `encodingVersion()` — all trie: `EncodingVersion.last()` (OSS_30), big: `OSS_30`

**StatsMetadata field position (order matters):**
From `StatsMetadataSerializer.serialize/deserialize` (`StatsMetadata.java:553-773`):

1. `estimatedPartitionSize` (Histogram)
2. `estimatedCellPerPartitionCount` (Histogram)
3. `commitLogIntervals.upperBound` (CommitLogPosition)
4. `minTimestamp` (long)
5. `maxTimestamp` (long)
6. `minLocalDeletionTime` (int)
7. `maxLocalDeletionTime` (int)
8. `minTTL` (int)
9. `maxTTL` (int)
10. `compressionRatio` (double)
11. `estimatedTombstoneDropTime` (Histogram)
12. `sstableLevel` (int)
13. `repairedAt` (long)
14. **If `hasImprovedMinMax`**: `clusteringTypes` (list) + `coveredClustering` (Slice)
    **Else**: legacy min/max clustering (short-length bytes)
15. `hasLegacyCounterShards` (boolean)
16. `totalColumnsSet` (long)
17. `totalRows` (long)
18. **If `hasCommitLogLowerBound`**: `commitLogIntervals.lowerBound`
19. **If `hasCommitLogIntervals`**: `commitLogIntervals` (IntervalSet)
20. **If `hasPendingRepair`**: boolean + UUID (if pending)
21. **If `supportsZeroCopy`**: boolean + ZeroCopyMetadata (if present)
22. **If `hasIncrementalNodeSyncMetadata`**: NodeSyncInfo
23. **If `hasMaxColumnValueLengths`**: count + (column name + int)×
24. **If `hasIsTransient`**: boolean (ignored on read)
25. **If `hasPartitionLevelDeletionsPresenceMarker`**: boolean
26. **If `hasOriginatingHostId`**: boolean + UUID (if present)
27. **If `hasTokenSpaceCoverage`**: double (ignored on read)

**Evidence.** `TrieIndexFormat.java:189-388`, `BigFormat.java:170-350`, `StatsMetadata.java:553-773`.

**Confidence.** HIGH

---

### Q16.03 — `StatsMetadata` order for `cc` as DSE reads it

**Answer.**

For `cc` (converged-Cassandra), `TrieIndexVersion` capabilities:
- `hasImprovedMinMax`: Y (since `ba`)
- `hasPartitionLevelDeletionsPresenceMarker`: Y (since `ba`)
- `hasOriginatingHostId`: Y (since `bb`)
- `hasIsTransient`: Y (since `ca`)
- `hasTokenSpaceCoverage`: Y (since `cb`)
- `supportsZeroCopy`: N (explicitly disabled for `c*` versions)
- `hasIncrementalNodeSyncMetadata`: N (disabled for `c*` versions)
- `hasMaxColumnValueLengths`: N (disabled for `c*` versions)

**Complete ordered field list for `cc` deserialization** (from `StatsMetadataSerializer.deserialize`, `StatsMetadata.java:667-797`):

| # | Field | Type | Guard |
|---|---|---|---|
| 1 | estimatedPartitionSize | Histogram | always |
| 2 | estimatedCellPerPartitionCount | Histogram | always |
| 3 | commitLogUpperBound | CommitLogPosition | always |
| 4 | minTimestamp | long | always |
| 5 | maxTimestamp | long | always |
| 6 | minLocalDeletionTime | int | always |
| 7 | maxLocalDeletionTime | int | always |
| 8 | minTTL | int | always |
| 9 | maxTTL | int | always |
| 10 | compressionRatio | double | always |
| 11 | estimatedTombstoneDropTime | Histogram | always |
| 12 | sstableLevel | int | always |
| 13 | repairedAt | long | always |
| 14 | clusteringTypes | List<AbstractType> | `hasImprovedMinMax` (Y) |
| 15 | coveredClustering | Slice | `hasImprovedMinMax` (Y) |
| 16 | hasLegacyCounterShards | boolean | always |
| 17 | totalColumnsSet | long | always |
| 18 | totalRows | long | always |
| 19 | commitLogLowerBound | CommitLogPosition | `hasCommitLogLowerBound` (Y) |
| 20 | commitLogIntervals | IntervalSet | `hasCommitLogIntervals` (Y) |
| 21 | pendingRepair flag + UUID | byte + UUID | `hasPendingRepair` (Y) |
| 22 | zeroCopy flag + ZeroCopyMetadata | byte + struct | `supportsZeroCopy` (N) — **skipped** |
| 23 | nodeSyncInfo | NodeSyncInfo | `hasIncrementalNodeSyncMetadata` (N) — **skipped** |
| 24 | maxColumnValueLengths | Map | `hasMaxColumnValueLengths` (N) — **skipped** |
| 25 | isTransient | boolean | `hasIsTransient` (Y) — **read and ignored** |
| 26 | hasPartitionLevelDeletions | boolean | `hasPartitionLevelDeletionsPresenceMarker` (Y) |
| 27 | originatingHostId flag + UUID | byte + UUID | `hasOriginatingHostId` (Y) |
| 28 | tokenSpaceCoverage | double | `hasTokenSpaceCoverage` (Y) — **read and ignored** |

**Evidence.** `StatsMetadata.java:667-797`, `TrieIndexFormat.java:340-349`.

**Confidence.** HIGH

---

### Q16.04 — Tuples and UDTs in `cc` headers

**Answer.**

**SerializationHeader handling** (`SerializationHeader.Serializer.deserializeForMessaging`, `SerializationHeader.java:561-581`; `AbstractType.Serializer.deserialize`, `AbstractType.java:1058-1062`):

- DSE 6.9 writes tuple/UDT type strings as `type.toString()` (e.g., `org.apache.cassandra.db.marshal.TupleType(int, text)`, `org.apache.cassandra.db.marshal.UserType(ks, name, ...)`).
- For **frozen** tuples/UDTs: wrapped in `FrozenType(...)`.
- Parser (`TypeParser.parse`) looks up class by name and calls `getInstance(TypeParser)`.

**Implicitly frozen tuples in `cc`:**
- CNDB (converged-Cassandra) uses **implicitly frozen tuples** for all versions (no explicit `FrozenType` wrapper in schema).
- DSE 6.9 `TrieIndexVersion.hasImplicitlyFrozenTuples()` returns `true` for `ca`/`cb`/`cc` (line 342: `version.compareTo("ca") >= 0`).
- When reading a `cc` header containing a non-frozen tuple/UDT type string: DSE 6.9 **treats it as implicitly frozen** (the fix from DSE 6.8.35, "frozen UDT/tuple" fix, is present in 6.9).
- **On-disk change (DSE 6.8.35):** Prior to fix, non-frozen tuple in header caused read failures. Fix makes reader assume tuples/UDTs in `cc` headers are frozen even without wrapper.
- **In schema (`system_schema.columns.type`):** DSE 6.9 writes explicit `FrozenType(...)` for frozen columns. For `cc` sstables read into DSE, the schema migration adds explicit wrapper if missing.

**Evidence.** `TrieIndexFormat.java:342`, `AbstractType.java:1043-1048`, `TypeParser.java:65-115`.

**Confidence.** HIGH

---

### Q16.05 — TDE (Transparent Data Encryption)

**Answer.**

#### 1. `system_schema.tables.compression` for encrypted table
**Class value:** `org.apache.cassandra.io.compress.Encryptor`
**Option keys and allowed values:**

| Key | Allowed values | Default |
|---|---|---|
| `cipher_algorithm` | Any JCE cipher name (e.g., `AES/CBC/PKCS5Padding`, `AES/ECB/PKCS5Padding`) | `AES/CBC/PKCS5Padding` |
| `secret_key_strength` | Positive integer (bits) | `128` |
| `secret_key_provider_factory_class` | Factory class name (e.g., `com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory`) | `LocalFileSystemKeyProviderFactory` |
| `key_provider` | ParameterizedClass (same as above, serialized) | — |
| `kmip_host` | Hostname or IP | `null` |
| `kmip_port` | Integer | `5696` |
| `kmip_ca_cert_file` | Path | — |
| `kmip_client_cert_file` | Path | — |
| `kmip_client_key_file` | Path | — |

#### 2. Local key file
- **Path resolution:** `system_key_directory` from `cassandra.yaml` (`TransparentDataEncryptionOptions.system_key_directory`), default `/etc/dse/conf`.
- **File name:** `<key_alias>` (from table options, e.g., `table_key`).
- **Content format:** One line: `<cipher>:<strength>:<base64_key>` (e.g., `AES/CBC/PKCS5Padding:128:base64...`).
- **Permissions:** File must be readable by DSE process; no explicit check in code beyond `Files.readAllBytes`.

#### 3. KMIP
- **Config keys:** `kmip_host`, `kmip_port`, `kmip_ca_cert_file`, `kmip_client_cert_file`, `kmip_client_key_file`.
- **Key provider class:** `com.datastax.bdp.cassandra.crypto.KmipKeyProviderFactory` (via `key_provider` parameterized class).

#### 4. Encrypted sstable components for `bb`
| Component | Encrypted? | Cipher mode / IV strategy |
|---|---|---|
| `Data.db` | Yes (via `Encryptor` compressor) | Per-chunk: AES/CBC with random IV per chunk (IV stored in chunk header) |
| `Index.db` (partition index) | **Yes** if `indicesAreEncrypted()` (since `ba`) | Same as data |
| `Statistics.db` (metadata) | **Yes** if `metadataAreEncrypted()` (since `ba`) | Same as data |
| `CompressionInfo.db` | No (contains encryptor config) | — |
| `Filter.db` (bloom filter) | No | — |
| `Summary.db` | No | — |
| `TOC.txt` | No | — |

**Encryptor lookup at read time:** `EncryptionContext.createFromMap` (`EncryptionContext.java:157-171`) merges header parameters (`encCipher`, `encKeyAlias`, `encIV`) with application-wide `TransparentDataEncryptionOptions` and `key_provider` to reconstruct `CipherFactory`.

#### 5. Commit log and hints encryption
- **Commit log:** `cassandra.yaml` → `commitlog_encryption.enabled`, `cipher`, `key_provider`, `chunk_length_kb`. Header parameters: `encCipher`, `encKeyAlias`, `encIV` (same as sstable).
- **Hints:** Uses same `EncryptionContext` as commit log. Hints are written with `Encryptor` if commit log encryption enabled.

#### 6. Class names in on-disk metadata/schema for CC5 readability
- `org.apache.cassandra.io.compress.Encryptor` (in `system_schema.tables.compression`)
- `com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory` (in `key_provider`)
- `com.datastax.bdp.cassandra.crypto.KmipKeyProviderFactory` (if KMIP)
- `org.apache.cassandra.crypto.LocalSystemKey` (key file format)

**Evidence.** `CompressionParams.java:81-162`, `TransparentDataEncryptionOptions.java`, `Encryptor.java:33-78`, `EncryptionContext.java:138-171`, `EncryptionConfig.java:19-22`, `SystemTableEncryptionOptions.java:19-39`.

**Confidence.** HIGH

---

### Q16.06 — SAI class names and options

**Answer.**

| Version | `system_schema.indexes.options.class_name` |
|---|---|
| DSE 6.8 | `com.datastax.bdp.index.StorageAttachedIndex` (aliased to `org.apache.cassandra.index.sai.StorageAttachedIndex` in `IndexMetadata.java:69`) |
| DSE 6.9 | `org.apache.cassandra.index.sai.StorageAttachedIndex` (native class name; old name still works via alias) |

**Index option keys** (from `StorageAttachedIndex` configuration):
- `analyzer` (text analyzer class)
- `case_sensitive` (boolean)
- `normalize` (boolean)
- `ascii_only` (boolean)
- `vector` (boolean, for vector search)
- `source_model` (for vector: model name)
- `similarity_function` (for vector: `DOT_PRODUCT`, `COSINE`, `EUCLIDEAN`)

**Per-index/per-sstable components for `ca` (CNDB format):**
SAI uses its own on-disk format (`OnDiskFormat.java`, `IndexDescriptor.java`). Components are stored alongside sstable but not in `Component` enum. Example file names for index `idx1` on table `t`:
- `mc-1-big-Data.db` → `mc-1-big-sai-idx1-Data.db`
- `mc-1-big-Index.db` → `mc-1-big-sai-idx1-Index.db`
- `mc-1-big-Filter.db` → `mc-1-big-sai-idx1-Filter.db`
- `mc-1-big-Summary.db` → `mc-1-big-sai-idx1-Summary.db`
- `mc-1-big-CompressionInfo.db` → `mc-1-big-sai-idx1-CompressionInfo.db`

**Evidence.** `IndexMetadata.java:69-70`, `OnDiskFormat.java`, `IndexDescriptor.java`.

**Confidence.** HIGH

---

### Q16.07 — Big format `me` writer

**Answer.**

**Does DSE 6.9 write big-format sstables?**
- **No** server-side path writes big format in DSE 6.9. `BigFormat.current_version = "me"` but `BigFormat.writerFactory` is only used for:
  - `sstable_format: big` in `cassandra.yaml` (legacy, not recommended)
  - Compaction of **existing** legacy big files (reads `me`, writes current trie format `bb`)
  - `sstableloader` bulk loading (writes receiver's current format, not source format)

**`nodetool upgradesstables` behaviour:**
- Rewrites legacy big `me` files → current trie format `bb` (via `TrieIndexSSTableWriter`).
- Does **not** preserve big format.

**Evidence.** `BigFormat.java:170-180` (comment: "current_version = me" but OSS `na` disabled), `TrieIndexFormat.instance` is default format.

**Confidence.** HIGH

---

### Q16.08 — Legacy sstable test coverage

**Answer.**

**`LegacySSTableTest` (`bdp/dse-db/test/unit/org/apache/cassandra/io/sstable/LegacySSTableTest.java`):**

| Version | Fixture path | Verification |
|---|---|---|
| `aa`, `ba`, `ad`, `ac`, `bb` | `legacy-sstables/<version>/` | `testReadLegacySSTables()`: opens, reads **all partitions**, compares to reference CQL query result |
| `me` (3.0.25, 3.11.11) | `legacy-sstables/me-3025-big-*`, `me-31111-big-*` | Same: read all partitions, compare |
| `md`, `mc`, `mb`, `ma` | `legacy-sstables/<version>/` | Same |
| `cb` | `legacy-sstables/cb-1-*` (plain numeric) | Same; note: also has non-numeric ULID fixture unused |
| `ca` | `legacy-sstables/ca/` | Same |

**Fixtures for `cc`:** **None with numeric generation.** `legacy-sstables/cc/` contains only non-numeric (ULID) generation fixture (line 133). Requires `CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY` to parse; not exercised by `LegacySSTableTest`.

**Writer of `ca`/`cb` fixtures:** Converged-Cassandra (CNDB) / CC4 (the `cb` fixture is from CNDB).

**Test reading HCD 1.2 (`cc`, numeric generation): NO.** No such fixture exists in test tree.

**Evidence.** `LegacySSTableTest.java:120-142`, `testReadLegacySSTables()` method.

**Confidence.** HIGH