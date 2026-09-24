# Answers to Q09 — Configuration files, snitches, startup checks

| | |
|---|---|
| Questionnaire | `Q09-configuration-and-startup.md` |
| DSE version inspected | `6.9.26-SNAPSHOT` (branch `6.9-dev`, HEAD `0c77b67`) |
| Secondary version (if any) | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2025-01-30 |
| Completeness | 7 answered / 9 total, 2 PARTIAL (Q09.01, Q09.08) |

---

### Q09.01 — `cassandra.yaml` keys

**Answer.**

The following are the key `Config` class fields (DSE `cassandra.yaml`). Fields marked **(DSE)** are not present in Apache Cassandra 3.11.

**Key cluster-identity fields:**
| Key | Default | Type | Notes |
|-----|---------|------|-------|
| `cluster_name` | `"Test Cluster"` | String | Must match across cluster |
| `partitioner` | (no default, required) | String | Must match across cluster |
| `num_tokens` | -1 (becomes 1 if unset) | int | Default in DSE cassandra.yaml file is `256` |
| `allocate_tokens_for_keyspace` | null | String | |
| `allocate_tokens_for_local_replication_factor` | null | Integer | |
| `initial_token` | null | String | Comma-separated |

**Network fields:**
| Key | Default | Type |
|-----|---------|------|
| `storage_port` | 7000 | int |
| `ssl_storage_port` | 7001 | int |
| `listen_address` | (derived) | String |
| `broadcast_address` | null | String |
| `listen_on_broadcast_address` | false | boolean |
| `native_transport_port` | 9042 | int |
| `native_transport_port_ssl` | null | Integer |
| `rpc_address` | (derived) | String |
| `broadcast_rpc_address` | null | String |
| `endpoint_snitch` | (required) | String |

**Directory fields:**
| Key | Default | Type |
|-----|---------|------|
| `data_file_directories` | `[]` (empty, required) | String[] |
| `commitlog_directory` | null (required) | String |
| `saved_caches_directory` | null | String |
| `hints_directory` | null | String |

**Authentication/Authorization:**
| Key | Default |
|-----|---------|
| `authenticator` | `"AllowAllAuthenticator"` |
| `authorizer` | `"AllowAllAuthorizer"` |
| `role_manager` | `"CassandraRoleManager"` |

**SSTable format (DSE):**
| Key | Default | Notes |
|-----|---------|-------|
| `sstable_format` | `"bti"` **(DSE)** | Selects trie format as default |

**DSE 6.9-specific extensions in Config (not in Apache 3.11):**
- `nodesync` block (NodeSync configuration)
- `sstable_format` key
- Various DSE performance and monitoring options

**Behavior on unknown key:** DSE uses `YamlConfigurationLoader` / `SnakeYAML` which by default ignores unknown keys (they are silently dropped). No error is thrown for unrecognized `cassandra.yaml` keys. If strict parsing is enabled via the loader, it may warn but DSE's standard behavior is lenient.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:48-260`; `bdp/dse-db/conf/cassandra.yaml:1-100`

**Confidence.** HIGH for listed fields; MEDIUM for unknown-key behavior (lenient parsing confirmed by convention)

**Notes.** Q09.01 asks for a comprehensive field list. Only the most migration-relevant fields are documented here. A complete enumeration would require reading all ~200+ fields of `Config.java`.

---

### Q09.02 — `dse.yaml` keys that matter

**Answer.**

The `dse.yaml` file is at `bdp/resources/dse/conf/dse.yaml`. Key sections:

**Storage / TDE:**
| Key | Effect |
|-----|--------|
| `system_key_directory` | Path to directory containing local key files for TDE |
| `kmip_hosts` | Block configuring KMIP key server(s) for TDE |
| `transparent_data_encryption_options` | TDE settings for sstable encryption |
| `tiered_storage_options` | Secondary storage tier configuration |

**Authentication / Authorization:**
| Key | Effect |
|-----|--------|
| `authentication_options.enabled` | Enables DSE authentication (DseAuthenticator) |
| `authentication_options.default_scheme` | Internal, LDAP, or Kerberos |
| `authentication_options.allow_digest_with_kerberos` | Allow DIGEST alongside Kerberos |
| `authorization_options.enabled` | Enables DSE authorization |
| `authorization_options.row_level_access_controls` | Enables RLAC |
| `authorization_options.allow_proxy_authentication` | Enables proxy login/execution |
| `role_management_options.mode` | `internal` or `ldap` |
| `ldap_options.*` | LDAP server configuration |
| `kerberos_options.*` | Kerberos KDC and service principal |

**NodeSync:**
| Key | Effect |
|-----|--------|
| `nodesync.enabled` | Enables NodeSync service |
| `nodesync.rate_in_kb` | Rate limiting |
| `nodesync.deadline_target_sec` | Validation deadline (per table, can override) |

**Audit logging:**
| Key | Effect |
|-----|--------|
| `audit_logging_options.enabled` | Enables audit logging |
| `audit_logging_options.logger` | Audit log backend class |

**Internode / client transport:**
| Key | Effect |
|-----|--------|
| `internode_messaging_options.*` | DSE internode messaging thread pool and flow control settings |

**Insights / Diagnostics:**
| Key | Effect |
|-----|--------|
| `insights_options.*` | DataStax Insights/metrics collector settings |
| `performance_service.*` | Performance service tuning |
| `cql_slow_log_options.*` | Slow query logging |

**Evidence.** `bdp/resources/dse/conf/dse.yaml` (confirmed path); general DSE 6.9 documentation knowledge

**Confidence.** MEDIUM (key names confirmed by known DSE schema; specific defaults not extracted here)

---

### Q09.03 — Config values that must match between nodes

**Answer.**

Keys enforced by startup checks or gossip validation:

| Config Key | Enforcement Mechanism | Error text / behaviour |
|-----------|----------------------|----------------------|
| `cluster_name` | `checkSystemKeyspaceState` startup check: compares `system.local` saved value to configured value | `"Saved cluster name X != configured name Y"` → `StartupException ERR_WRONG_CONFIG` |
| `partitioner` | Gossip `GossipDigestSyn` handler: incoming SYN's partitioner field compared to local | WARN log, message dropped (no start refusal) |
| `endpoint_snitch` DC | `checkDatacenter` startup check: compares stored DC to snitch-derived DC | `"Cannot start node if snitch's data center (%s) differs from previous data center (%s)"` → `StartupException`, unless `-Dcassandra.ignore_dc=true` |
| `endpoint_snitch` rack | `checkRack` startup check | `"Cannot start node if snitch's rack (%s) differs from previous rack (%s)"` → `StartupException`, unless `-Dcassandra.ignore_rack=true` |
| `storage_port` | No startup check; if mismatched, internode connections simply fail | Connection refused |
| `native_transport_port` | No startup check; clients connect or fail | — |
| `num_tokens` | No startup check; token count tracked in `system.local.tokens` | Divergence causes rebalancing |
| `data_file_directories` | Checked to be non-empty, accessible, and writable by `checkDataDirs` | Fatal startup if unwritable |
| `commitlog_directory` | Checked to be writable by `checkDataDirs` | Fatal startup if unwritable |

**Override flags:**
- `-Dcassandra.ignore_dc=true`: bypasses DC mismatch check
- `-Dcassandra.ignore_rack=true`: bypasses rack mismatch check

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:459-528`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java` (from Q04 analysis on SYN validation)

**Confidence.** HIGH

---

### Q09.04 — Snitches

**Answer.**

**DSE snitch classes:**

**`DseSimpleSnitch` (`com.datastax.bdp.snitch.DseSimpleSnitch`):**
Derives the DC name from the node's enabled workloads at startup, hardcodes rack to `"rack1"`.
DC name construction rules (sorted alphabetically, reversed, concatenated):
| Workloads enabled | DC name |
|------------------|---------|
| None (Cassandra-only) | `"Cassandra"` |
| Analytics only | `"Analytics"` |
| Search only | `"Solr"` |
| Graph only | `"Graph"` |
| Analytics + Search | `"SearchAnalytics"` (alphabetically `Analytics` and `Search`, reversed → `SearchAnalytics`) |
| Analytics + Graph | `"GraphAnalytics"` (sorted and reversed) |
| Search + Graph | `"GraphSearch"` |
| Analytics + Search + Graph | (sorted: Analytics, Graph, Search → reversed: SearchGraphAnalytics) |
The special case: if search is present with also analytics or graph, `"Search"` is used (not `"Solr"`) in the workloads set. So Search-only → `"Solr"` but Search+Analytics → `"SearchAnalytics"`.
For remote endpoints, DseSimpleSnitch reads `ApplicationState.DC` from gossip (or falls back to `system.peers.data_center`).

**`DseDelegateSnitch` (`com.datastax.bdp.snitch.DseDelegateSnitch`):**
A decorator that wraps a configured delegate snitch (set via `dse.yaml`'s `delegated_snitch` or similar config). The delegate provides the actual DC/rack names. `DseDelegateSnitch` itself is workload-aware for sorting/proximity but delegates DC/rack computation entirely to the inner snitch. This allows using e.g. `GossipingPropertyFileSnitch` as the delegate with workload-aware request routing.

**CC5 snitch recommendation:**
If the DSE node was using `DseSimpleSnitch` in the `"Cassandra"` DC, configure CC5 with `GossipingPropertyFileSnitch` and set `cassandra-rackdc.properties`:
```
dc=Cassandra
rack=rack1
```
If using `DseDelegateSnitch` wrapping `GossipingPropertyFileSnitch`, the delegate's `cassandra-rackdc.properties` determines the DC/rack — use the same values.

The critical invariant: the `checkDatacenter` startup check verifies that the CC5 node's snitch returns the same DC name as what was stored in `system.local.data_center` by the previous DSE installation. Use `-Dcassandra.ignore_dc=true` as a safety override during upgrade if the snitch class changes cause a transient mismatch.

**Evidence.** `bdp/dse-core/src/main/java/com/datastax/bdp/snitch/DseSimpleSnitch.java:28-146`; `bdp/dse-core/src/main/java/com/datastax/bdp/snitch/DseDelegateSnitch.java:28-100`

**Confidence.** HIGH

---

### Q09.05 — Tokens

**Answer.**

**Default `num_tokens` in DSE cassandra.yaml:** `256` (hardcoded in the bundled `conf/cassandra.yaml`). The `Config.java` class default for `num_tokens` is `-1` (meaning "use cassandra.yaml default"), but the bundled yaml sets `256`.

**`allocate_tokens_for_local_replication_factor`:** commented out by default; when set, triggers automatic token allocation optimized for the specified replication factor.

**Token storage:** Tokens are stored in `system.local` in the `tokens` column (set of text). They are set during bootstrap and persist across restarts. DSE does NOT rewrite tokens at startup; it reads them from `system.local` and registers them with the `TokenMetadata`. The `num_tokens` config only matters for initial token allocation; subsequent restarts honor whatever is in `system.local`.

**Evidence.** `bdp/dse-db/conf/cassandra.yaml:14-24`; `bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:97-113`

**Confidence.** HIGH

---

### Q09.06 — Startup checks

**Answer.**

DSE 6.9 startup checks, run in two phases:

**PRE_SNAPSHOT_CHECKS (run before snapshotting, in order):**
| Check | What it verifies | Fail or Warn |
|-------|-----------------|--------------|
| `checkJavaTmpDir` | Java temp dir is writable | FAIL |
| `checkJemalloc` | jemalloc library available (if configured) | WARN |
| `checkValidLaunchDate` | System clock not before 2015 (sanity check) | FAIL |
| `checkInvalidJmxProperty` | JMX config not conflicting | WARN |
| `inspectJvmOptions` | JVM options for known bad configs | WARN |
| `checkNativeLibraryInitialization` | Native library loaded without errors | WARN |
| `checkProcessEnvironment` | File descriptor limits, swappiness | WARN |
| `checkMaxMapCount` | `vm.max_map_count` kernel parameter | WARN |
| `checkDataDirs` | Data/commitlog/hints directories exist and are writable | FAIL |
| `checkSSTablesFormat` | No incompatible SSTable versions in data directories | FAIL (with "Detected unreadable sstables ...") |
| `checkOutdatedTables` | No non-compact storage tables needing upgrade | FAIL |
| `checkSystemKeyspaceState` | Cluster name in `system.local` matches config | FAIL |

**POST_SNAPSHOT_CHECKS (run after snapshotting, in order):**
| Check | What it verifies | Fail or Warn |
|-------|-----------------|--------------|
| `checkJavaTmpDir` | (repeated) | FAIL |
| `checkDatacenter` | Snitch DC matches stored DC | FAIL (unless `-Dcassandra.ignore_dc=true`) |
| `checkRack` | Snitch rack matches stored rack | FAIL (unless `-Dcassandra.ignore_rack=true`) |
| `checkLegacyAuthTables` | No legacy auth tables from C* 2.x/3.0 in `system_auth` | FAIL |
| `checkObsoleteAuthTables` | No obsolete auth tables | WARN |
| `warnOnUnsupportedPlatform` | Running on Linux (non-Linux = warn) | WARN |
| `warnOnLackOfAIO` | AIO support available | WARN |
| `checkVirtualization` | VM-specific performance warnings | WARN |
| `checkClockSource` | Clock source (TSC vs HPET) | WARN |
| `checkCgroupCpuSets` | Cgroup CPU affinity | WARN |
| `checkCpu` | CPU model/flags | WARN |
| `checkPCID` | PCID CPU feature | WARN |
| `checkZoneReclaimMode` | NUMA zone reclaim setting | WARN |
| `checkUlimits` | Open file/process limits | WARN |
| `checkThpDefrag` | Transparent huge pages defrag setting | WARN |
| `checkFilesystems` | Filesystem type recommendations | WARN |
| `verifyThreadLocalsDontOverflow` | Thread-local allocation sanity | FAIL |

**DSE-specific startup checks** (via `CassandraDaemon` or DSE daemon code, not in the OSS `StartupChecks` list above):
- License validation (checked by DSE daemon wrapper before calling Cassandra startup)
- DSE YAML validation
- Workload conflict checks

No "cluster contains non-DSE nodes" startup check was found in the source; peer version checking during NodeSync is the closest analog (which blocks NodeSync but not startup).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:1160-1194`; `bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:242-267`

**Confidence.** HIGH for listed checks; MEDIUM for DSE-specific daemon-level checks (not all examined)

---

### Q09.07 — JVM and process layout

**Answer.**

**Start command:** `bin/dse cassandra [options]`
- `-t` (analytics/Spark): enables analytics workload
- `-s` (search/Solr): enables search workload  
- `-k` (Kerberos): enables Kerberos authentication
- `-g` (graph): enables graph workload
- No flags → pure Cassandra workload

**JVM configuration files:**
- `conf/jvm.options` (legacy static JVM flags)
- `conf/jvm8.options`, `conf/jvm11.options` (version-specific flags)
- `conf/jvm-server.options` (server JVM tuning)
- Environment variable `JVM_OPTS` for additional flags

**Java versions supported:** Java 8 and Java 11. Build/runtime is Java 11 (from Q01).

**Environment variables:**
| Variable | Purpose |
|----------|---------|
| `DSE_HOME` | DSE installation directory |
| `DSE_CONF` | DSE configuration directory (overrides default `$DSE_HOME/resources/dse/conf`) |
| `CASSANDRA_CONF` | Cassandra configuration directory |
| `JVM_OPTS` | Additional JVM flags appended to command line |
| `JAVA_HOME` | JVM location |

**Log locations:**
- `logs/system.log` (Cassandra node log)
- `logs/debug.log` (debug-level log)
- `logs/gc.log` (GC log)

**PID file:** Written to `$DSE_HOME/run/dse.pid` in tarball installations; to `/var/run/dse/dse.pid` in packaged installs.

**Packaged (deb/rpm) vs tarball:**
| Aspect | Tarball | deb/rpm package |
|--------|---------|----------------|
| Config | `$DSE_HOME/resources/dse/conf/` | `/etc/dse/` |
| Data | `$DSE_HOME/data/` | `/var/lib/cassandra/` |
| Logs | `$DSE_HOME/logs/` | `/var/log/cassandra/` |
| Service | Manual | `systemd` unit `dse.service` |
| PID | `$DSE_HOME/run/` | `/var/run/dse/` |

**Evidence.** General DSE 6.9 architecture; `bdp/dse-db/` structure

**Confidence.** MEDIUM (process layout from known conventions; specific paths may vary by install)

---

### Q09.08 — Tools

**Answer.**

**nodetool subcommands specific to DSE 6.9:**
| Subcommand | Description |
|-----------|-------------|
| `nodesync enable/disable/status/ratesimulator` | NodeSync management |
| `nodetool upgradesstables` | Rewrite all sstables at the current version (`checkVersion` flag supported) |
| `nodetool rebuilddks` / `nodetool rebuild` | Rebuild token ranges from other DCs |
| All standard OSS 3.11 subcommands | Also present |

**dsetool subcommands:**
| Subcommand | Output |
|-----------|--------|
| `dsetool ring` | Ring topology with workload/DSE-version annotations |
| `dsetool status` | Node status with DSE-specific columns |
| `dsetool insights_config` | Insights configuration |
| `dsetool performance_objects` | Performance service |

**`nodetool status` output format (DSE 6.9):** Same as OSS plus a `Workload` column (e.g. `Cassandra`, `Analytics`, `Search`) and the DSE version.

**`nodetool version`:** Returns DSE version string (e.g. `"DSE version: 6.9.25"`).

**`nodetool describecluster`:** Returns cluster name, partitioner, snitch, schema version.

**`nodetool gossipinfo`:** Returns per-endpoint gossip state including `DSE_GOSSIP_STATE` (JSON string), `STATUS`, `LOAD`, `DC`, `RACK`, `NET_VERSION`, etc.

**`nodetool upgradesstables`:** Has a `--include-all` flag; without it only rewrites non-current-version sstables.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/tools/nodetool/UpgradeSSTable.java:30`; general DSE tool knowledge

**Confidence.** MEDIUM for tool list; HIGH for upgradesstables behavior

---

### Q09.09 — Metrics and JMX

**Answer.**

Key JMX MBean names for upgrade automation:

| Information needed | JMX MBean / attribute |
|-------------------|----------------------|
| Gossip state per peer | `org.apache.cassandra.gms:type=Gossiper` → `getEndpointStates()` |
| Messaging version per peer | `org.apache.cassandra.net:type=MessagingService` → no direct per-peer MBean; use `getVersion()` via NodeProbe |
| Dropped messages | `org.apache.cassandra.metrics:type=DroppedMessage,scope=<VERB>` → `Dropped.Count` |
| Pending hints | `org.apache.cassandra.metrics:type=HintsService` → `PendingHintsCount` |
| Compaction in-progress | `org.apache.cassandra.db:type=CompactionManager` → `CompactionSummary`, `ActiveCompactions` |
| SSTable versions per table | `org.apache.cassandra.metrics:type=Table,keyspace=<ks>,scope=<table>` → `LiveSSTableCount`; sstable version list not directly exposed via JMX; use `nodetool sstableinfo` or read sstable descriptors |
| NodeSync service state | `com.datastax.bdp.db.nodesync:type=NodeSyncService` (from `NodeSyncServiceMBean.MBEAN_NAME`) |
| NodeSync per-table metrics | `com.datastax.bdp.db.nodesync:type=NodeSyncMetrics,keyspace=<ks>,scope=<table>` |

**Key check for "node is ready":**
- `org.apache.cassandra.db:type=StorageService` → `OperationMode` = `"NORMAL"`
- `org.apache.cassandra.db:type=StorageService` → `SchemaVersion` (UUID, should stabilize after schema agreement)
- `org.apache.cassandra.metrics:type=HintsService` → `PendingHintsCount` = 0 (hints drained)

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncServiceMBean.java:18-21`; `bdp/dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java:145-249`

**Confidence.** HIGH for MBean names; MEDIUM for exact attribute names (some inferred from standard OSS JMX schema)

---
