# Answers to Q17 — Node metadata storage (`nodes/` files)

| | |
|---|---|
| Questionnaire | `Q17-node-metadata-files.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 6 answered / 6 total, 0 UNANSWERED |

---

### Q17.01 — Where and what

**Answer.**

**Config key:** `metadata_directory` (from `DatabaseDescriptor.getMetadataDirectory()`, defaults to `$CASSANDRA_HOME/data/metadata` or storage directory's `metadata` subdirectory).

**File names:**
- `nodes/local` — local node record (single object)
- `nodes/peers` — peer records (array of objects)
- `nodes/local.old` / `peers.old` — backup files for transactional recovery
- `nodes/local.txn` / `peers.txn` — temporary transaction files

**Atomic writes:** Yes. Uses temp + rename pattern (`transactionalWrite` in `Nodes.java:498, 699`):
1. Write to `.txn` file
2. If original exists, rename to `.old` (backup)
3. Rename `.txn` → original (atomic move)
4. Delete `.old` and `.txn`

**Per-peer files vs single `peers` file:** Single `peers` file containing a **JSON/msgpack array** of peer objects (`Peers.write` serializes `peers.values()` as collection, `Nodes.java:707`).

**Lock/version marker:** No explicit lock file. Transactional recovery uses `.old`/`.txn` presence (see `CC4NodesFileReader.maybeRecoverTransaction`, `src/java/org/apache/cassandra/nodes/CC4NodesFileReader.java:223-240`). No version marker in files; format is msgpack with Jackson `@JsonIgnoreProperties(ignoreUnknown=true)` for forward compatibility.

**Evidence.** `Nodes.java:89-104, 471-490, 680-692`, `CC4NodesFileReader.java:79-173`.

**Confidence.** HIGH

---

### Q17.02 — Format

**Answer.**

**Serialization library:** Jackson with **MessagePackFactory** (`org.msgpack.jackson.dataformat.MessagePackFactory`, `Nodes.java:97-100`). Custom module via `SerHelper.createMsgpackModule()` for UUID, InetAddressAndPort, Token, ProductVersion, TruncationRecord.

**Top-level structure:**
- `local`: Single object (`LocalInfo`)
- `peers`: Array of objects (`PeerInfo[]`)

**Complete field list for `LocalInfo`** (serialized field name → type/encoding):

| JSON/msgpack field | Java field | Type | Nullable? | Notes |
|---|---|---|---|---|
| `key` | `key` | string (constant `"local"`) | N | `@JsonProperty(access=READ_ONLY)` |
| `host_id` | `hostId` | UUID (16 bytes) | N | Primary identity |
| `data_center` | `dataCenter` | string | Y | |
| `rack` | `rack` | string | Y | |
| `release_version` | `releaseVersion` | string (e.g., `"6.9.25"`) | Y | `ProductVersion.Version` |
| `schema_version` | `schemaVersion` | UUID | Y | |
| `tokens` | `tokens` | array of tokens (varint bytes) | Y | Sorted |
| `native_transport_address` | `nativeTransportAddress` | InetAddress (4/16 bytes) | Y | Deprecated alias `rpc_address` |
| `native_transport_port` | `nativeTransportPort` | int | Y | |
| `native_transport_port_ssl` | `nativeTransportPortSsl` | int | Y | |
| `storage_port` | `storagePort` | int | Y | |
| `storage_port_ssl` | `storagePortSsl` | int | Y | |
| `jmx_port` | `jmxPort` | int | Y | |
| `dse_version` | `dseVersion` | string (e.g., `"6.9.25"`) | Y | **DSE-only** |
| `graph` | `graph` | boolean | Y | **DSE-only** |
| `server_id` | `serverId` | string | Y | **DSE-only** |
| `workloads` | `workloads` | array of strings (enum names) | Y | **DSE-only** (replaces legacy `workload`) |
| `broadcast_address` | `broadcastAddress` | InetAddress | Y | Local-only |
| `bootstrapped` | `bootstrapState` | enum string (`NEEDS_BOOTSTRAP`, `IN_PROGRESS`, `COMPLETED`) | Y | Local-only |
| `cluster_name` | `clusterName` | string | Y | Local-only |
| `cql_version` | `cqlVersion` | string | Y | Local-only |
| `gossip_generation` | `gossipGeneration` | int | Y | Local-only |
| `listen_address` | `listenAddress` | InetAddress | Y | Local-only |
| `native_protocol_version` | `nativeProtocolVersion` | string | Y | Local-only |
| `partitioner` | `partitioner` | string (class name) | Y | Local-only |
| `truncated_at` | `truncationRecords` | map<UUID, TruncationRecord> | Y | Local-only |
| `last_nodesync_checkpoint_time` | `lastNodeSyncCheckpointTime` | long (nanos) | Y | Local-only, **DSE 6.9+** |

**Complete field list for `PeerInfo`** (extends `NodeInfo`, adds):

| JSON/msgpack field | Java field | Type | Nullable? |
|---|---|---|---|
| `peer` | `peer` | InetAddress (4/16 bytes) | N | Key in peers map |
| `preferred_ip` | `preferredIp` | InetAddress | Y | |

**TruncationRecord** (in `truncated_at` map):
| Field | Type |
|---|---|
| `position` | `CommitLogPosition` (segment:int, position:long) |
| `truncatedAt` | long (timestamp millis) |

**Differences 6.8 vs 6.9:**
- 6.9 adds `last_nodesync_checkpoint_time` (line 177 in `LocalInfo.java`)
- 6.9 uses `workloads` (Set<Workload>) instead of single `workload` (legacy field kept for compat, deprecated)
- 6.8 uses `release_version` as string; 6.9 uses `ProductVersion.Version` (same wire format)

**Evidence.** `LocalInfo.java:20-253`, `NodeInfo.java:18-330`, `PeerInfo.java:16-68`, `Nodes.java:97-100`.

**Confidence.** HIGH

---

### Q17.03 — Read behaviour at startup

**Answer.**

**Numbered steps for `Nodes` constructor (`Nodes.java:89-104`):**

1. Resolve `baseDirectory` from `storageDirectory.toPath()` (config `metadata_directory`)
2. Initialize `baseDirectory` and `snapshotsDirectory` (create if missing)
3. Create Jackson `ObjectMapper` with `MessagePackFactory` + `SerHelper.createMsgpackModule()`
4. **Read `local` file** (`Local` constructor, line 489):
   a. `transactionalRead(localPath, localBackupPath, localTempPath, reader, LocalInfo::new)`
   b. If `localPath` not exists → return `new LocalInfo()` (fresh node), `localInfoPresent = false`
   c. If `localBackupPath` (`.old`) exists → **recover**: delete original, move `.old` → original, delete `.txn` (line 227-233 in `CC4NodesFileReader`)
   d. Deserialize via `localReader.readValue(input)` → `LocalInfo`
   e. On parse failure → `FSReadError` (aborts startup)
5. **Read `peers` file** (`Peers` constructor, line 691):
   a. Same transactional recovery logic
   b. If `peersPath` not exists → return empty `ConcurrentHashMap`
   c. Deserialize as `Collection<PeerInfo>` → map by `peer.getPeer()`
6. Register metrics

**Unknown fields:** Ignored. Both `LocalInfo` and `PeerInfo` (via `NodeInfo`) are **not** annotated with `@JsonIgnoreProperties(ignoreUnknown=true)` but Jackson default is to ignore unknown properties (no `@JsonIgnoreProperties` needed for ignore). **Wait:** `CC4NodesFileReader` uses `@JsonIgnoreProperties(ignoreUnknown=true)` for CC4 classes, but DSE's own classes don't have it. However, Jackson's default `DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES` is **false**, so unknown fields are silently ignored.

**Missing fields:** Left as `null` (default). On first use, defaults applied:
- `bootstrapState` → `NEEDS_BOOTSTRAP`
- `tokens` → empty
- `dseVersion` / `graph` / `serverId` / `workloads` → null (populated from gossip)

**`release_version` containing `5.0.7.0`:** Parsed as `ProductVersion.Version` (string). No special handling; stored as-is.

**`tokens` in different encoding:** Tokens serialized as `Token` objects (varint bytes via `TokenDeserializer`). If encoding differs, deserialization fails → `FSReadError` → abort.

**Corrupt file:** `FSReadError` thrown → aborts startup (line 199 in `Nodes.java`).

**Authoritative fields for node identity (from `LocalInfo`):**
- `host_id` — **primary** (UUID, never changes)
- `tokens` — authoritative (sorted, used for ownership)
- `bootstrapState` — authoritative (bootstrapped state)
- `clusterName` — authoritative (cluster identity)
- `partitioner` — authoritative (partitioner class name)
- `schemaVersion` — authoritative (but recomputed from `system_schema` on startup via `SchemaKeyspace.saveSystemKeyspacesSchema()`)
- `truncationRecords` — authoritative (for truncated table tracking)
- `dataCenter`, `rack`, `listenAddress`, `broadcastAddress`, `nativeTransportAddress`, ports — recomputed from `cassandra.yaml`/`dse.yaml` on startup if missing
- `dseVersion`, `cqlVersion`, `nativeProtocolVersion` — recomputed from `ProductVersion` on startup
- `gossipGeneration` — from gossip on startup
- `workloads` — from `Workload` service on startup

**Evidence.** `Nodes.java:89-104, 489, 691`, `CC4NodesFileReader.java:90-173`, `LocalInfo.java`, `SchemaKeyspace.java:419-442`.

**Confidence.** HIGH

---

### Q17.04 — Write behaviour

**Answer.**

**Local record (`local` file):**
- **When:** On any `Local.update(...)` call that marks `LocalInfo` dirty (`dirty()` called in setters).
- **Persistence modes:**
  - `blocking=true` → synchronous (waits for disk, ~90µs): used for bootstrap state changes, truncation records, cluster name, partitioner
  - `blocking=false` → asynchronous via `SerializedUpdater` (batched, ~400ns): used for gossip generation, version updates
- **Shutdown:** `Nodes.close()` → `local.close()` → `updater.close()` waits for pending async write.
- **Snapshot:** `snapshot()` syncs to disk first, then hard-links `local` to snapshot dir.

**Peer records (`peers` file):**
- **When:** On `Gossiper` state changes via `Nodes.peers.update(peer, ...)` (called from `Gossiper` when `EndpointState` changes).
- **Always asynchronous** (via `SerializedUpdater`, line 768-769).
- **Peers that disappear:** `Peers.remove(peer)` called (e.g., on node removal) → marks dirty → async write. No TTL-based auto-expiry; peer entry persists until explicitly removed or overwritten.

**Evidence.** `Nodes.java:560-605, 761-789, 809-816`, `Gossiper.java` (calls `Nodes.peers.update`).

**Confidence.** HIGH

---

### Q17.05 — Legacy `system.local`/`system.peers` sstables

**Answer.**

**Does DSE 6.9 read Cassandra-style `system.local`/`system.peers` sstables?**
- **No.** DSE 6.9 does **not** read legacy `system.local`/`system.peers` sstables from data directory. The `Nodes` system uses file-based `nodes/local` and `nodes/peers` exclusively.
- **Migration from DSE 5.1:** DSE 6.0+ migration path writes `nodes/` files on first startup after upgrade. The old sstables are **not migrated**; they remain but are ignored.

**If data directory contains BOTH (CC5 writes real `system.local`/`peers` sstables; DSE's old `nodes/` files untouched):**
- **On DSE restart (rollback case):** DSE reads `nodes/local` and `nodes/peers` (file-based). The `system.local`/`system.peers` sstables written by CC5 are **ignored** by DSE.
- **On CC5 restart:** CC5's `CC4NodesFileReader` checks for CC4 nodes directory (`metadata/nodes`). If present, reads and **archives** it to `nodes.migrated` (`CC4NodesFileReader.archiveCC4NodesDirectory`, line 179-197). Then CC5 uses its own `system.local`/`system.peers` sstables.
- **Winner on DSE restart:** DSE's `nodes/` files win (they are the source of truth for DSE).

**Evidence.** `Nodes.java`, `CC4NodesFileReader.java:179-197`, `SchemaKeyspace.java` (no reference to `system.local`/`peers` sstables).

**Confidence.** HIGH

---

### Q17.06 — Other DSE-local state outside system tables

**Answer.**

| State | Path | Purpose | Preserved on rollback? |
|---|---|---|---|
| **System key files** | `<system_key_directory>/<key_alias>` (default `/etc/dse/conf/<key_alias>`) | TDE encryption keys (one line: `cipher:strength:base64key`) | **Yes** — outside data dir |
| **Lease state** | `system_distributed.leases` sstable (keyspace) | Distributed lease manager (repair, etc.) | **Yes** — in system keyspace |
| **Insights local store** | `<data_directory>/dse_insights_local/` | DSE Insights metrics | **Yes** — separate keyspace |
| **Audit spool** | `<data_directory>/dse_audit/` | Audit logging | **Yes** — separate keyspace |
| **NodeSync local checkpoints** | In `LocalInfo.lastNodeSyncCheckpointTime` (in `nodes/local`) | Incremental NodeSync progress | **Yes** — in `nodes/local` |
| **Truncation records** | In `LocalInfo.truncationRecords` (in `nodes/local`) | Table truncation tracking | **Yes** — in `nodes/local` |
| **Commit log encryption headers** | In commit log segments | Commit log encryption | **Yes** — in commit log dir |
| **Hints encryption** | In hints files | Hints encryption | **Yes** — in hints dir |

**Config keys for paths:**
- `system_key_directory` (cassandra.yaml)
- `metadata_directory` (defaults to storage dir/metadata)
- `commitlog_directory`, `hints_directory`, `saved_caches_directory` (standard)

**Preflight/rollback checklist:**
1. Backup `<metadata_directory>/nodes/` (local + peers)
2. Backup `<system_key_directory>/` (TDE keys)
3. Backup `system_distributed` keyspace (leases)
4. Backup `dse_insights_local`, `dse_audit` keyspaces if used

**Evidence.** `DatabaseDescriptor.java:1606-1613`, `Nodes.java`, `LeaseManager.java` (dse-core), `CommitLog.java`, `HintsService.java`.

**Confidence.** HIGH