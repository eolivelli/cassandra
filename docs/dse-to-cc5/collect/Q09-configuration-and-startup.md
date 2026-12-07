# Q09 — Configuration files, snitches, startup checks

Goal: generate a CC5 `cassandra.yaml` automatically from a DSE node's `cassandra.yaml` + `dse.yaml`,
and pass every startup check of both products during the upgrade.

Hints: `org.apache.cassandra.config.Config`, `DatabaseDescriptor`, `YamlConfigurationLoader`,
`com.datastax.bdp.config.DseConfig`, `DseConfigYamlLoader`, `com.datastax.bdp.snitch.*`,
`org.apache.cassandra.service.StartupChecks`, `bin/dse`, `resources/cassandra/conf/`.

### Q09.01 — `cassandra.yaml` keys
The full list of keys DSE 6.9 accepts in `cassandra.yaml` (the fields of its `Config` class and any
extra keys handled elsewhere), with type and default. Mark **(DSE)** keys not in Apache 3.11 and mark
keys DSE ignores or rejects. Say what DSE does with an unknown key (error text).

### Q09.02 — `dse.yaml` keys that matter for storage, security or the wire
From `dse.yaml`: every key that affects data on disk (TDE, tiered storage, `system_key_directory`,
`kmip_hosts`), authentication/authorization (`authentication_options`, `authorization_options`,
`role_management_options`, `ldap_options`, `kerberos_options`), internode/client transport
(`internode_messaging_options`, `client_encryption`?), NodeSync (`nodesync_options`), audit logging,
insights, leases, and the `cql_slow_log`/`performance_service` group. Key, type, default, effect.

### Q09.03 — Config values that must match between nodes
Keys whose values must be identical across a cluster or between a node's old and new
installation (cluster name, partitioner, snitch, `num_tokens`, `initial_token`, endpoint snitch DC/rack
names, `storage_port`, `ssl_storage_port`, `listen_address`, `broadcast_address`, `rpc_address`,
`native_transport_port`, auth classes, `commitlog_directory`, `data_file_directories`, …) and the
DSE-specific startup check that enforces each (log text).

### Q09.04 — Snitches
The DSE snitch classes (`DseSimpleSnitch`, `DseDelegateSnitch`, …): how each derives the datacenter
and rack name (from workload? from files?), the exact DC name strings produced for each workload
combination, and what a CC5 node should configure (`GossipingPropertyFileSnitch` with which DC name)
to be placed in the same datacenter as its previous DSE self. Also the `cassandra.ignore_dc`/`ignore_rack`
properties, if any, in DSE.

### Q09.05 — Tokens
Defaults for `num_tokens` and `allocate_tokens_for_local_replication_factor` in a DSE install; how
tokens are stored in `system.local`; whether DSE ever rewrites tokens at startup.

### Q09.06 — Startup checks
List every startup check DSE 6.9 runs (name, what it verifies, whether it fails or warns), including
DSE-only ones (licence, workload conflicts, Java version, `dse.yaml` validation, peer version checks,
sstable version checks, "cluster contains non-DSE nodes"?).

### Q09.07 — JVM and process layout
How DSE 6.9 is started (`bin/dse cassandra` options, `-t`, `-s`, `-k`, `-g`), the JVM options files it
reads, the Java versions supported, the environment variables (`DSE_HOME`, `DSE_CONF`, `CASSANDRA_CONF`,
`JVM_OPTS`), the default log locations, the PID file, and how a packaged (deb/rpm) install differs
from a tarball install in paths and service names.

### Q09.08 — Tools
Which command-line tools exist in the DSE distribution that we would call during an upgrade
(`nodetool` subcommands specific to DSE such as `nodesync`, `sstableupgrade`, `dsetool` subcommands
for status/ring/insights), with the exact subcommand names and the output format of `nodetool status`,
`nodetool version`, `nodetool describecluster`, `nodetool gossipinfo`, `nodetool netstats`,
`nodetool upgradesstables` on 6.9.

### Q09.09 — Metrics and JMX
The JMX MBean names DSE 6.9 exposes for: gossip state, messaging versions per peer, dropped messages,
pending hints, compaction, sstable versions per table. Our automation will read these to decide when
a node is "ready".
