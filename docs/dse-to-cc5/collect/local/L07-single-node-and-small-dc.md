# L07 — DSE 6.9.26 on a development machine: a single node and a small data center upgraded to HCD 2.0 as they are

| | |
|---|---|
| Run by | the upgrade owner's team, on a development machine (not the collector's lab); decision 3bz: what does not need DSE's code runs locally |
| Date | 2026-11-01, 08:31 to 08:58 UTC (DSE logs in local time, UTC+1; HCD 2.0 in UTC; the times below are UTC unless a log line is quoted) |
| DSE | DSE 6.9.26 (`DSE version: 6.9.26 (6.9.26-0c77b67)`), on `OpenJDK 64-Bit Server VM/11.0.32` |
| Build | `dse-to-cc5-integration` at `881d44f4e4` (`ant realclean`, then `ant artifacts -Dno-javadoc=true`, JDK 17.0.19), its tarball `dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`, run on `OpenJDK 64-Bit Server VM/17.0.19`, for every upgraded node and for `tools/bin/dsepreflight` |
| Nodes | section 1: one node, `127.0.0.41`, on DSE's shipped `cassandra.yaml` with only the directories, the addresses, the seed and the cluster name changed (so `DseSimpleSnitch`, data center `Cassandra`, and no `num_tokens`, that is one token). Section 2: three nodes, `127.0.0.41` to `127.0.0.43`, one data center `dc1`, rack `rack1`, `GossipingPropertyFileSnitch`, 8 tokens each, seed `127.0.0.41`. Both: node-local settings (JMX port, DSE's internode messaging port, a 1 GB heap), `enabled: false` under `nodesync:` and `nodetool nodesyncservice disable`. No internode or client TLS |
| Authentication | on every DSE node, DSE's shipped `DseAuthenticator`, `DseAuthorizer` and `DseRoleManager` in `cassandra.yaml`, and in `dse.yaml` `authentication_options` `enabled: true`, `default_scheme: internal`, `role_management_options` `mode: internal`, `authorization_options` `enabled: true`. `system_auth` left on DSE's default, `SimpleStrategy` with one replica, in both sections |
| Upgrade of a node | as `RUNBOOK.md` section 3b describes it (steps 0 to 4): `disablebinary` and 15 s, the hints directory checked (empty), `flush`, `snapshot -t pre-hcd-<UTC timestamp>`, a copy of DSE's `nodes` directory and of the three configuration files, `drain` (exit 0 and `DRAINED`), stop; then HCD 2.0 started on DSE's data, commit log, hints, saved caches and metadata directories with the preflight's "Settings to carry" (among them `PasswordAuthenticator`, `CassandraAuthorizer`, `CassandraRoleManager`, `GossipingPropertyFileSnitch` and its `cassandra-rackdc.properties`), `internode_compatibility_mode: DSE_6`, `storage_compatibility_mode: HCD_1`, `sstable: selected_format: bti`, `uuid_sstable_identifiers_enabled: false`, `paxos_variant: v1`, `-Dcassandra.sai.latest.version=ca` and `-Dcassandra.trie_index_format_version=bb`. Local stand-ins: no systemd units (the processes were started and stopped by hand), the snapshot and the copy taken but not used |
| Answers | the runbook's not-validated item "a single node, or a data center with fewer than three replicas of `system_auth`, upgraded as it is", and the preflight's `SYSTEM_AUTH_REPLICATION` as regraded for small clusters, on a running DSE |

**Verdict.** Both upgrades work as they are. **Single node:** HCD 2.0 started in `DSE_6` on the DSE node's data at the
first try, read `system_auth` at `LOCAL_QUORUM` at its start (`DSE access controls ignored  : 0 (found by a LOCAL_QUORUM
read)`), the role logged in with its password, a wrong password was refused, its grants were enforced as on DSE, and the
data read back. The flag drop of section 5 (F1 to F4) went through, and the same checks passed again in `NONE`. The
preflight was `READY` with no blocking finding, **but it gave a `SYSTEM_AUTH_REPLICATION` warning on the single node,
not the expected silence**: DSE 6.9.26 writes no `nodes/peers` file on a node that never had a peer, and the tool
takes the missing file for "the data centers of the nodes are not all known" (section 1, "The preflight", a deviation
for the owner). **Three nodes at one replica:** every node gave the expected `SYSTEM_AUTH_REPLICATION` warning, the
aggregate was `READY`, and the rolling upgrade of the three nodes, one at a time with the others up, the seed last,
started every node at the first try, with the gate of step 7 passed after each. With one node down, an upgraded node
refused to start after 115 s, as the warning says. With two nodes down, neither could start alone; started together,
both did (section 2).

## Why

The runbook (section 1 item 7, section 0) now says that single-node and small development clusters can be upgraded
as they are, and the preflight's `SYSTEM_AUTH_REPLICATION` was regraded so that they pass: no finding for a single
node on DSE's default `system_auth`, a warning for a data center of three nodes or more with one or two replicas. Both
were tested by unit tests only. An upgraded node reads DSE's access controls from `system_auth` at `LOCAL_QUORUM`
when it starts (section 3b, "Starting an upgraded node while other replicas are down"), so the small sizes needed a
run with authentication on.

## How

Small scripts, one DSE per loopback address with its own configuration, data and log directories, as in L01 to L06.
In each cluster, through DSE as the default superuser: a role `l07app` with a password and `LOGIN = true`; a keyspace
`l07` (section 1: `SimpleStrategy`, factor 1; section 2: `NetworkTopologyStrategy` `dc1: 3`, so that the counts at
`ALL` of the gate have every replica), tables `l07.t (k int PRIMARY KEY, v text)` with 100 rows and `l07.s` (same
columns) with 10 rows; `GRANT SELECT ON KEYSPACE l07 TO l07app` and `GRANT MODIFY ON TABLE l07.t TO l07app` (DSE
6.9.26 warns `The permission MODIFY is deprecated and has been replaced with the UPDATE, TRUNCATE permissions`). The
same check ran as `l07app` on DSE before the upgrade and on HCD 2.0 after it: `count(*)` of both tables, a read of one
row, an insert and a delete in `l07.t` (allowed), an insert into `l07.s` and a `CREATE KEYSPACE` (refused), and a login
with a wrong password (refused). The preflight ran as PREFLIGHT.md section 2 says, from the unpacked tarball, against
the running DSE node, with `--dse-home`, `--cassandra-yaml`, `--dse-yaml`, `--rackdc`, `--nodetool` and `--json`,
after `nodetool flush system_schema` and `nodetool flush system_auth`. Passwords are not recorded here.

## 1. A single node

### The baseline on DSE (08:31 to 08:32)

As `l07app` on DSE: counts 100 and 10, `42 | v42`, the insert and delete in `l07.t` done, and
```
Unauthorized: Error from server: code=2100 [Unauthorized] message="User l07app has no UPDATE permission on <table l07.s> or any of its parents"
Unauthorized: Error from server: code=2100 [Unauthorized] message="User l07app has no CREATE permission on <all keyspaces> or any of its parents"
AuthenticationFailed('Failed to authenticate to 127.0.0.41:9042: Error from server: code=0100 [Bad credentials] message="Failed to login. Please re-try."')
```
`DESCRIBE KEYSPACE system_auth`: `{'class': 'SimpleStrategy', 'replication_factor': '1'}`. `nodetool status`: one node,
`UN`, data center `Cassandra`, rack `rack1`, one token.

### The preflight (08:32)

Exit 0, `Result: READY (0 blocking, 4 warnings, 4 notes)`. Every finding:

| Severity | Code | Text (shortened where marked) |
|---|---|---|
| warning | `AUTH_CONFIG_CHANGE` | `DSE security classes have no counterpart of the same name in HCD 2.0; the roles and grants stored in system_auth are kept: authenticator: PasswordAuthenticator (was com.datastax.bdp.cassandra.auth.DseAuthenticator with the internal scheme), role_manager: CassandraRoleManager (was com.datastax.bdp.cassandra.auth.DseRoleManager in mode internal), authorizer: CassandraAuthorizer (was com.datastax.bdp.cassandra.auth.DseAuthorizer)` |
| warning | `SNITCH` | `DSE's cassandra.yaml uses com.datastax.bdp.snitch.DseSimpleSnitch, which HCD 2.0 does not have`; what to do: `set endpoint_snitch: GossipingPropertyFileSnitch in the cassandra.yaml of HCD 2.0, with dc=Cassandra and rack=rack1 (from nodes/local) in its cassandra-rackdc.properties` |
| warning | `SYSTEM_AUTH_REPLICATION` | quoted in full below |
| warning | `PROXY_GRANT` | `DSE proxy authentication grants (DSE also grants them to the creator of every role): role 'cassandra' on roles/l07app: [PROXY.EXECUTE, PROXY.LOGIN]; HCD 2.0 has no proxy login or proxy execution, …` |
| note | `DSE_RELEASE` | `DSE 6.9 (6.9.26) is accepted; …` |
| note | `AUTH_REPLICA` | `system_auth.role_permissions was read from this node's replica (7 rows): …` |
| note | `SSTABLES_ONLY` | the reminder of the two flushes |
| note | `LIVE_COMMAND_UNKNOWN` | `… nodetool listpendinghints (the hints directory is checked on disk)` |

```
  [SYSTEM_AUTH_REPLICATION] nodes/local or nodes/peers is missing or could not be read, and the data centers of the nodes are not all known, so the replication of system_auth, {'class': 'SimpleStrategy', 'replication_factor': '1'}, was checked against the nodes whose data center is known only
      What to do: check by hand, before the first node of the cluster is upgraded, that system_auth has replicas in every data center of the cluster (nodetool status names them; with several data centers, NetworkTopologyStrategy listing each), no more in a data center than its nodes can make a LOCAL_QUORUM of; 3 replicas, or as many as its nodes if fewer, are recommended: in a data center of 3 nodes or more they let the upgrade go on while a node is down; with several data centers, the other replicated system keyspaces need every data center too, which this tool does not check
```
The upgrade step of the report reads `Replication of system_auth: {'class': 'SimpleStrategy', 'replication_factor':
'1'}, checked against the nodes whose data center is known only (nodes/local or nodes/peers is missing or could not be
read, …)`.

**Why the warning (a deviation).** DSE's metadata directory held `nodes/local` (666 bytes) and `nodes/snapshots/`,
and no `nodes/peers`: DSE 6.9.26 had never had a peer, and did not write the file. The tool sets "both files read"
from the existence of the file (`NodeInspector.java:345`, `peersRead = Files.exists(nodes.resolve("peers"))`, passed
to the check at `NodeInspector.java:246`), and `SchemaInspector.java:636` then words the warning above. PREFLIGHT.md's
`SYSTEM_AUTH_REPLICATION` row says the warning fires when "one of the two files is missing (DSE always writes both)";
on a single node that never had a peer DSE does not write `nodes/peers`. So on DSE's defaults the single node gets a
warning asking for a check by hand, where the regrade meant it to get no finding. It blocks nothing: the node is
`READY`. The check by hand it asks for passes here (one data center, one node, one replica). Not tried: a single node
that had peers once (its `nodes/peers` would exist).

The "Settings to carry" gave `num_tokens: 1 (DSE's cassandra.yaml sets none: the number of tokens of this node in
nodes/local)`, `endpoint_snitch: GossipingPropertyFileSnitch (was com.datastax.bdp.snitch.DseSimpleSnitch)`,
`cassandra-rackdc.properties: dc=Cassandra, rack=rack1`, the three security classes and `SAI on-disk version to pin:
ca`; all were carried.

### The upgrade (drain 08:34:11, HCD 2.0 started 08:34:17)

The node started at the first try (client port open at 08:34:31). WARNs of the start, the machine's own left out
(jemalloc, swap, JMX):
```
WARN  [main] 2026-11-01T08:34:19,468 DatabaseDescriptor.java:1905 - Running in internode_compatibility_mode DSE_6: the node writes trie bb sstables with numeric generations and requires paxos_variant v1; …
WARN  [main] 2026-11-01T08:34:20,015 DatabaseDescriptor.java:1629 - Unable to determine block size for commit log directory: …
WARN  [main] 2026-11-01T08:34:20,712 StartupChecks.java:610 - Found unknown system directory system.nodesync_checkpoints at …
WARN  [main] 2026-11-01T08:34:20,718 StartupChecks.java:610 - Found unknown system directory system.range_xfers at …
WARN  [SSTableBatchOpen:1] 2026-11-01T08:34:21,231 NoSpamLogger.java:153 - Ignoring incremental node sync metadata from … as it is not supported
WARN  [main] 2026-11-01T08:34:21,847 StartupChecks.java:1332 - Guardrails value "" for write_consistency_levels_disallowed does not contain "ANY". …
WARN  [main] 2026-11-01T08:34:22,563 CommitLog.java:354 - Commit log segment …/CommitLog-680-1793521871962.log was written by DataStax Enterprise 6 and read at the start (replayed, or skipped as empty); …
WARN  [main] 2026-11-01T08:34:22,671 CassandraAuthorizer.java:948 - Ignoring the unknown permission 'PROXY.EXECUTE' granted to role 'cassandra' on resource 'roles/l07app' in system_auth.role_permissions: …
WARN  [main] 2026-11-01T08:34:22,671 CassandraAuthorizer.java:948 - Ignoring the unknown permission 'PROXY.LOGIN' granted to role 'cassandra' on resource 'roles/l07app' in system_auth.role_permissions: …
WARN  [main] 2026-11-01T08:34:31,149 DsePeers.java:330 - No DSE peers found, the mode can be dropped (internode_compatibility_mode DSE_6: no peer speaks the pre-4.0 dialect or gossips a DSE messaging version, and none is known or on record as a DSE 6 node): once every node runs this software, delete the DSE 6 upgrade marker …/dse-upgrade-in-progress and restart the node with internode_compatibility_mode NONE
```
No ERROR. The lines of the access controls:
```
INFO  [main] 2026-11-01T08:34:21,666 Dse6SaiVersionPin.java:369 - DSE 6 compatibility mode: SAI on-disk version pinned to ca (cassandra.sai.latest.version), derived from DSE 6.9 (4.0.0.6926 of this node in nodes/local)
INFO  [main] 2026-11-01T08:34:22,669 CassandraAuthorizer.java:1025 - Reading the permissions UPDATE and TRUNCATE granted together to role 'cassandra' on resource 'data/l07' in system_auth.role_permissions as MODIFY: …
INFO  [main] 2026-11-01T08:34:31,205 Dse6AccessControlCheck.java:682 - No grant of UPDATE or TRUNCATE alone found in system_auth.role_permissions (a LOCAL_QUORUM read)
INFO  [main] 2026-11-01T08:34:31,245 PipelineConfigurator.java:148 - Starting listening for CQL clients on /127.0.0.41:9042 (unencrypted)...
```
`nodetool compatstatus`:
```
Internode compatibility mode : DSE_6
Peers with a known version   : 0 (0 speaking the pre-4.0 dialect)
DSE peers                    : 0
DSE 6 peers on record        : 0
SAI version pinned           : ca, derived from DSE 6.9 (4.0.0.6926 of this node in nodes/local)
DSE access controls ignored  : 0 (found by a LOCAL_QUORUM read)
DSE UPDATE/TRUNCATE alone    : 0 dropped, as last read on this node (the startup check (a LOCAL_QUORUM read), then the rows read since)
Requests refused (upgrade)   : 0
```
**As `l07app` on HCD 2.0:** counts 100 and 10, `42 | v42`, the insert and delete in `l07.t` done, and
```
Unauthorized: Error from server: code=2100 [Unauthorized] message="User l07app has no MODIFY permission on <table l07.s> or any of its parents"
Unauthorized: Error from server: code=2100 [Unauthorized] message="User l07app has no CREATE permission on <all keyspaces> or any of its parents"
AuthenticationFailed('Failed to authenticate to 127.0.0.41:9042: Error from server: code=0100 [Bad credentials] message="Provided username l07app and/or password are incorrect"')
```
The same outcome as on DSE; only the wording differs (`MODIFY` for DSE's `UPDATE`, HCD 2.0's text for bad
credentials).

### The flag drop (08:35 to 08:37)

Section 5 as it applies to one node:
* **F1**: no DSE process; `nodetool status` `UN`, one schema version; `compatstatus` with no `(pre-4.0 dialect)`
  line and `DSE 6 peers on record        : 0`; no `dse-peers-seen` file; no `*-v*.hints` file.
* **F2**: `internode_compatibility_mode: NONE`, the SAI pin line commented out, `disablebinary`, 15 s, `drain` (exit 0,
  `DRAINED` at 08:35:30), stop; `dse-upgrade-in-progress` and `commitlog/CommitLog-680-1793521871962.log.replayed`
  deleted (no `dse-peers-seen` or `.tmp` existed); started at 08:35:32, client port at 08:35:45. `compatstatus`:
  `Internode compatibility mode : NONE`; `nodetool status` `UN`; `describecluster` one schema version. The start
  archived DSE's node metadata (`Archived CC4 nodes directory from …/metadata/nodes to …/metadata/nodes.migrated`) and
  logged, besides the machine's and the WARNs of step 4 that come at every start (block size, the two unknown system
  directories, node sync metadata, guardrail), one WARN not listed in section 5:
  `WARN  [main] 2026-11-01T08:35:36,568 CC4UpgradeNodesPersistence.java:216 - No CC4 peer metadata found to migrate, falling back to system tables`
  (no `nodes/peers`, as above; harmless here). No ERROR, no WARN `Found a legacy log record …`.
* **F3**: `nodetool repair -full -pr`, exit 0, one line per keyspace
  `Replication factor is 1. No repair is needed for keyspace '<keyspace>'` (`l07`, `system_auth`, `system_traces`,
  DSE's keyspaces); `nodetool repair -full -pr system_distributed`, exit 0, the same line.
* **F4**: the `COPY` pair as written, at `QUORUM`: `7 rows exported to 1 files`, `7 rows imported from 1 files … (0
  skipped)`, both counts 7.

**Checked again in `NONE`:** the same `l07app` check, the same outcomes (counts 100 and 10, the two refusals, the bad
credentials). Then, as allowed after the flag drop, as the superuser: `GRANT MODIFY ON TABLE l07.s TO l07app` (the
insert into `l07.s` then went through), `CREATE TABLE` and `DROP TABLE` of a scratch table, and `REVOKE` (the insert
was refused again once `permissions_validity`, 2 s, had passed; one insert sent within it went through, the cache's
usual behaviour). `LIST ALL PERMISSIONS OF l07app` gave back the two grants.

**upgradesstables:** section 5 does not ask for it (the sstables are already DSE's `bb` trie format, which HCD 2.0
keeps writing with `storage_compatibility_mode: HCD_1`), so it was not run.

## 2. Three nodes in one data center, `system_auth` at one replica

### The preflight (08:40 to 08:41)

Fresh cluster, the data of "How" written through `127.0.0.41`. On each node, exit 0 and `READY`:

| Node | Result | Warnings | Notes |
|---|---|---|---|
| `127.0.0.41` | `READY (0 blocking, 3 warnings, 4 notes)` | `AUTH_CONFIG_CHANGE`, `SYSTEM_AUTH_REPLICATION`, `PROXY_GRANT` | `DSE_RELEASE`, `AUTH_REPLICA` (5 rows), `SSTABLES_ONLY`, `LIVE_COMMAND_UNKNOWN` |
| `127.0.0.42` | `READY (0 blocking, 2 warnings, 4 notes)` | `AUTH_CONFIG_CHANGE`, `SYSTEM_AUTH_REPLICATION` | `DSE_RELEASE`, `NO_ROLE_PERMISSIONS`, `SSTABLES_ONLY`, `LIVE_COMMAND_UNKNOWN` |
| `127.0.0.43` | `READY (0 blocking, 2 warnings, 4 notes)` | `AUTH_CONFIG_CHANGE`, `SYSTEM_AUTH_REPLICATION` | `DSE_RELEASE`, `AUTH_REPLICA` (2 rows), `SSTABLES_ONLY`, `LIVE_COMMAND_UNKNOWN` |

The `SYSTEM_AUTH_REPLICATION` warning, the same on the three nodes:
```
  [SYSTEM_AUTH_REPLICATION] the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '1'}: dc1 has 1 replica and 3 nodes: an upgraded node there cannot start while another node of dc1 is down; an upgraded node reads DSE's access controls from system_auth at LOCAL_QUORUM (HCD 2.0's default auth_read_consistency_level) when it starts and refuses to start when it cannot; more replicas (3, or up to the nodes of the data center) let the upgrade go on while a node is down
      What to do: optional, before the first node of the cluster is upgraded, with the NodeSync flag off on the tables of system_auth (DSE's repair skips a table whose flag is on), through one DSE node: ALTER KEYSPACE system_auth WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}; (every data center, its exact name as nodetool status shows it; 3 replicas, or as many as its nodes if fewer, are recommended: in a data center of 3 nodes or more they let the upgrade go on while a node is down; a higher replication factor is kept up to the nodes of the data center); DESCRIBE KEYSPACE system_auth then shows the new map and nodetool describecluster one schema version; right after, nodetool repair -full system_auth on every node, one at a time, each exiting 0 and printing no Skipping anti-entropy repair line, a failed one run again, whole, on its node (the ALTER and the repair in a quiet period, without a pause between them); then nodetool flush system_schema on this node and run this tool again
```
The upgrade step reads `Replication of system_auth: see SYSTEM_AUTH_REPLICATION`. `dsepreflight --aggregate` over
the three reports: exit 0, `Result: READY`, `SYSTEM_AUTH_REPLICATION: 127.0.0.41, 127.0.0.42, 127.0.0.43` among the
warnings by code. The remedy was not applied (the point of the run); the schema version written down was
`724c7a45-ab06-314b-9df9-0a3e61728237`.

At P0 of the second and third nodes (in the mixed phase) the warning stayed, with the mixed-phase remedy:
```
      What to do: the upgrade has started (UPGRADED_PEERS), so the replication stays as it is (no schema change and no repair in the mixed phase): keep every node of dc1 up while an upgraded node there starts
```
with `LIVE_SCHEMA` (two schema versions) and `UPGRADED_PEERS` as P0 expects; both `READY`.

Section 1 item 6 was not run as such (a fresh cluster, the tables' NodeSync flags left on): the full repair before the
first node exited 0 on each node with `Skipping anti-entropy repair on tables with NodeSync enabled` lines.

### The rolling upgrade (08:42 to 08:49)

Order: `127.0.0.43`, `127.0.0.42`, then the seed `127.0.0.41`, each with the other two up, at least a minute apart.

| Node | Drain (exit 0, `DRAINED`) | HCD 2.0 started | Client port | Access controls at the start |
|---|---|---|---|---|
| `127.0.0.43` | 08:43:00 | 08:43:02 | 08:43:27 | `No grant of UPDATE or TRUNCATE alone found in system_auth.role_permissions (a LOCAL_QUORUM read)` at 08:43:17 |
| `127.0.0.42` | 08:45:55 | 08:45:57 | 08:46:11 | the same line at 08:46:11 |
| `127.0.0.41` | 08:48:07 | 08:48:09 | 08:48:28 | the same line at 08:48:28 |

Every node started at the first try, with no ERROR and no `Dse6AccessControlCheck` retry. Their WARNs were those of
section 1 (the mode, the DSE commit log segment, the two `PROXY` permissions, the machine's own and the ones every
start gives), plus:
* on `127.0.0.43`, the first, `Timed out after 10000 milliseconds, was waiting for remaining peers to connect:
  {dc1=[127.0.0.41:7000, 127.0.0.42:7000]}` (section 3b step 4, two other nodes on DSE); not on the later nodes;
* on `127.0.0.41`, the last, `No DSE peers found, the mode can be dropped …` (as on the single node) and one
  `FailureDetector.java:340 - Not marking nodes down due to local pause of 8891745170ns > 5000000000ns` (a pause of the
  starting node itself on a shared development machine, seen also on the DSE nodes at their start).

The first node identified its DSE peers as section 3b step 4 says:
```
INFO  [main] 2026-11-01T08:43:07,482 DseDialectVersions.java:127 - DSE 6 compatibility mode: [/127.0.0.41:7000, /127.0.0.42:7000] stored with a DSE 6 release (4.0.0.<build>); connecting to them with the pre-4.0 handshake at version 11
INFO  [Messaging-EventLoop-3-4] 2026-11-01T08:43:08,273 DsePeers.java:150 - Identified /127.0.0.41:7000 as a DSE 6 node (DSE-flagged first handshake message): gossip with it uses DSE's application-state ordinals
INFO  [Messaging-EventLoop-3-5] 2026-11-01T08:43:08,273 DsePeers.java:150 - Identified /127.0.0.42:7000 as a DSE 6 node (DSE-flagged first handshake message): gossip with it uses DSE's application-state ordinals
```
**Gate of step 7, after each node:** every node `UN` in every node's view; `describecluster` two schema versions in the
mixed phase (`724c7a45-…` for the DSE nodes, `cf881ea4-3cd7-31c1-b421-b95879a30080` for the upgraded ones), one
(`cf881ea4-…`, all three) after the last; counts at `ALL` as `l07app` through each node, 100 and 10 every time;
`compatstatus` on each upgraded node with one line `11  (pre-4.0 dialect)` per remaining DSE node and `DSE access
controls ignored  : 0 (found by a LOCAL_QUORUM read)`; no `Unexpected error while negotiating internode protocol
handshake` on the DSE nodes, and their hints directories empty. The `l07app` check through each newly upgraded node
gave the outcomes of section 1. On the DSE nodes the only WARN tied to the upgrade was, once each, `Detected DSE
version downgrade of a node to DSE version 6.8.1 (previous minimum DSE version was 6.9.26)` (09:43:08 and 09:43:09
local time), as step 6b expects; no ERROR. After the last node, `compatstatus` on all three: `Peers with a known
version   : 3 (0 speaking the pre-4.0 dialect)`, `DSE peers                    : 0`, `DSE 6 peers on record        : 0`.

### One node down: an upgraded node refuses to start, as the warning says (08:49 to 08:57)

With the three nodes on HCD 2.0 in `DSE_6`, `127.0.0.43` was drained and stopped, then `127.0.0.42` restarted
(drained, stopped, started at 08:49:36). It retried every 5 s and refused:
```
WARN  [main] 2026-11-01T08:49:50,731 Dse6AccessControlCheck.java:394 - The startup check of the DSE access controls could not read system_auth.role_permissions at LOCAL_QUORUM (attempt 1: Cannot achieve consistency level LOCAL_QUORUM); retrying in 5 s, for up to 120 s (cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds): the replicas of system_auth may not be reachable yet
…
ERROR [main] 2026-11-01T08:51:45,778 CassandraDaemon.java:932 - internode_compatibility_mode DSE_6 refused: unable to read system_auth.role_permissions at LOCAL_QUORUM (Cannot achieve consistency level LOCAL_QUORUM) after 24 attempts in 115 s, so the DSE access controls this software does not enforce cannot be checked across the cluster; make the replicas of system_auth reachable, or start with -Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true to rely on the check of this node's replica alone
```
This confirms the warning ("an upgraded node there cannot start while another node of dc1 is down") and section 3b's
"Starting an upgraded node while other replicas are down", as L05 saw on two nodes. `127.0.0.42` itself held no
sstable of `system_auth.role_permissions` (its report's `NO_ROLE_PERMISSIONS`), yet it was needed too: the check scans
the whole table, so with one replica every node of the data center counts, whichever holds rows.

Then, with two nodes down, `127.0.0.43` was started alone (08:52:17): it refused the same way (`ERROR …
CassandraDaemon.java:932 - internode_compatibility_mode DSE_6 refused: … after 24 attempts in 115 s …` at 08:54:26),
and so did `127.0.0.42` started alone after it (08:54:35, refused at 08:56:44), each waiting for the other. Started
together (08:57:06), both read `system_auth` at the first attempt, with no retry (`No grant of UPDATE or TRUNCATE
alone found in system_auth.role_permissions (a LOCAL_QUORUM read)` at 08:57:21 on both) and every node was `UN`, counts at `ALL` 100 and 10. That is section 3b's "In a whole-cluster restart
start the nodes together"; with one replica it applies as soon as two nodes are down. The flag
`dse_restrictions_local_check_only` was not tried. The flag drop was not run on this cluster.

## For the owner

* **The preflight on a single node (a deviation from the regrade's intent).** On a single DSE 6.9.26 node on its
  defaults, `SYSTEM_AUTH_REPLICATION` is a warning ("nodes/local or nodes/peers is missing or could not be read …",
  section 1), not silence, because DSE writes no `nodes/peers` on a node that never had a peer. It blocks nothing.
  PREFLIGHT.md's "(DSE always writes both)" does not hold for such a node. Evidence: the metadata directory listing and
  `NodeInspector.java:345` of `881d44f4e4`. No code was changed.
* **Not in the runbook's lists of expected WARNs:** `DsePeers.java:330 - No DSE peers found, the mode can be dropped
  …` at the start of a node with no DSE peer left (the single node, and the last node of the small cluster), and
  `CC4UpgradeNodesPersistence.java:216 - No CC4 peer metadata found to migrate, falling back to system tables` at the
  single node's first start in `NONE`. Both harmless here.
* **Section 3b, "Starting an upgraded node while other replicas are down"** says "while a node holding a replica is
  down". With one replica, every node of the data center holds part of `system_auth` and every one is needed, even one
  that holds no row of `role_permissions`; with two nodes down, they must be started together.
* Confirmed as written: the single node upgraded and flag-dropped as it is; a data center of three nodes at one replica
  upgraded node by node with every other node up; the warning's text and its mixed-phase remedy.

## Not covered

* DSE 6.8; several data centers; a data center of two nodes; two replicas of `system_auth` in three nodes.
* `EverywhereStrategy` or `NetworkTopologyStrategy` on a single node; a single node that had peers once.
* The flag drop on the three-node cluster; a rollback; the flag `dse_restrictions_local_check_only`.
* Internode or client TLS; LDAP or Kerberos (out of scope).

## Confidence

HIGH: every outcome comes from the running DSE and HCD 2.0 nodes, their logs, the preflight's reports and logins as
the role, on DSE 6.9.26 only. HIGH for the cause of the single-node warning (the missing file, the code line).
