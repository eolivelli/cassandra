# Overview: the in-place upgrade from DSE 6.8/6.9 to HCD 2.0

This page explains the design in one read, for people who did not follow the project. The operator procedure is
[RUNBOOK.md](RUNBOOK.md), with its reference, the rationale, the edge cases and what was validated, in
[RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md); the security rules are [SECURITY.md](SECURITY.md).

## 1. What it is

A **single-hop, rolling, in-place upgrade** from DataStax Enterprise (DSE) 6.8 or 6.9 to HCD 2.0 (the `main-5.0`
code line). Only DSE core, the Cassandra workload, is in scope. There is no intermediate version: no HCD 1.2 and
nothing else based on Cassandra 4.x in the upgrade path.

One node at a time stops DSE and starts HCD 2.0 on the same data, commit log, hints and metadata directories. The
other nodes keep serving clients. For a while the cluster runs both products: this is the *mixed phase*. When every
node runs HCD 2.0, one last rolling restart turns the compatibility mode off: the *flag drop*. A few settings of the
mode stay after it, and are changed later, one rolling restart each (see "The phases" below).

## 2. Why it needs new code

DSE 6 talks to non-DSE nodes only in the old Cassandra 3.0 internode protocol (the "pre-4.0 dialect"). The
`main-5.0` code line removed that dialect (CASSANDRA-18314). So, out of the box, an HCD 2.0 node and a DSE node
cannot talk, and a rolling upgrade is impossible.

The documented way around it is two hops: DSE to HCD 1.2, then HCD 1.2 to HCD 2.0. That means two full rolling
upgrades. This project instead puts back, behind a configuration setting, what HCD 2.0 needs to live in a cluster
with DSE 6 nodes. The setting is transitional: it exists to be turned off after the upgrade.

## 3. How the compatibility mode works

Every upgraded node runs with two settings in `cassandra.yaml`:

```yaml
internode_compatibility_mode: DSE_6
storage_compatibility_mode: HCD_1
```

A node refuses to start with `DSE_6` unless `storage_compatibility_mode` is `HCD_1`. The default of
`internode_compatibility_mode` is `NONE`. The mode does four things.

**It speaks DSE's language.** An upgraded node recognises a DSE peer by its handshake or by gossip. With DSE nodes
it uses the pre-4.0 handshake and the Cassandra 3.0.14 dialect, messaging version 11. With other HCD 2.0 nodes it
uses the normal 4.0 handshake and framing. It never sends DSE a message type that DSE does not know, and it
translates gossip states into values DSE accepts.

**It writes only what DSE can read.** This is what makes a rollback possible. While in `DSE_6`, an upgraded node:

- writes sstables in the `bti` format at version `bb`, DSE's own trie format;
- writes SAI index files at the version DSE reads, pinned by the operator (`aa` for DSE 6.8, `ca` for DSE 6.9);
- runs Paxos v1 only (`paxos_variant: v1`), as DSE does.

In the other direction, HCD 2.0 reads what DSE left behind. At its first start it replays DSE's commit log, converts
DSE's hints files and delivers those hints.

**It freezes the cluster's shape.** Upgraded nodes refuse schema changes. They also refuse topology and on-disk changes,
such as bootstrap, replace, decommission, removenode, rebuild, repair and sstable import. One exception: a node, DSE or
HCD 2.0, that is gone for good, and that nothing has been heard of for a while, can be removed (the runbook's section 6,
not validated). DSE nodes cannot be changed, so they refuse none of these: the operator must make sure nobody runs them
through a DSE node. Upgraded nodes also refuse to start while some DSE access controls they cannot enforce still exist
(`RESTRICT` and row-level access control). The preflight tool blocks on the others, or the node drops them, which
removes access, never grants it ([SECURITY.md](SECURITY.md)). Upgraded nodes also refuse to start while DSE features
outside DSE core are in use.

**It keeps the way back open, until the flag drop.** Any upgraded node can go back to DSE on its own. The rollback
restores the node's system tables from a snapshot taken at its upgrade, and DSE's node metadata, if HCD 2.0 moved it,
from a copy taken with the snapshot. Its data stays as HCD 2.0 left it, because DSE reads those sstables. The node
should be down for less than the other nodes' hint window (3 hours by default), or it misses writes until a repair. DSE
nodes may already have stopped storing hints for a node that ran HCD 2.0 for more than 3 hours. Rolling back the last
upgraded node returns the cluster to all DSE. The flag drop is the point of no return: from the first node restarted in
`NONE` on, no node goes back to DSE. A node refuses to start in `NONE` while its upgrade marker file is present or it
still has a DSE peer on record; the flag drop deletes both.

The mixed cluster:

```mermaid
flowchart LR
    subgraph DSE["Nodes still on DSE 6.8/6.9"]
        D1["DSE node"]
        D2["DSE node"]
    end
    subgraph HCD["Upgraded nodes: HCD 2.0 in DSE_6 mode"]
        H1["HCD 2.0 node"]
        H2["HCD 2.0 node"]
    end
    D1 <-->|"DSE's own protocol"| D2
    D1 <-->|"pre-4.0 dialect, messaging version 11"| H1
    D2 <-->|"pre-4.0 dialect, messaging version 11"| H2
    D1 <--> H2
    D2 <--> H1
    H1 <-->|"4.0 handshake and framing"| H2
    H2 -.->|"rollback: back to DSE on the same data"| DSE
    HCD ==>|"flag drop, once no DSE node is left: point of no return"| N["Every node on HCD 2.0 in NONE mode"]
```

Every DSE node talks to every upgraded node in the pre-4.0 dialect. The design of the setting is in
[plan/compat-mode-design.md](plan/compat-mode-design.md), and that of the handshake in
[plan/wp2-handshake-design.md](plan/wp2-handshake-design.md).

## 4. The phases

```mermaid
flowchart LR
    P1["1. Prepare the cluster on DSE"] --> P2["2. Preflight on every DSE node"]
    P2 --> P3["3. Upgrade one node at a time"]
    P3 --> P4["4. Flag drop, then a full repair"]
    P3 -.->|"rollback of a node"| P3
```

1. **Prepare the cluster, on DSE** ([RUNBOOK.md](RUNBOOK.md) sections [1](RUNBOOK.md#s1) and [2](RUNBOOK.md#s2)). Bring
   every node to the latest DSE 6.8 or 6.9 patch release. Remove what HCD 2.0 does not support: DSE features outside DSE
   core, and the access controls listed in [SECURITY.md](SECURITY.md). Configure every client driver to use native
   protocol version 4, which both products accept. Turn off the NodeSync flag of every replicated table (the NodeSync
   service itself goes off after the preflight). Choose the SAI version to pin. Give `system_auth` replicas in every
   data center; three (or as many as the nodes) are recommended, so that with three nodes or more an upgraded node can
   start while one node is down (the preflight blocks where an upgraded node could not start at all, a data center with
   no replica for example, and warns below the recommendation in a data center of three nodes or more; single-node and
   small development clusters can be upgraded as they are). With several data centers put the replicated system
   keyspaces in every data center (for those other than `system_auth`, the preflight warns where a data center lacks
   replicas, or, with three nodes or more, has fewer than recommended). Then restart every DSE node once, so the changes
   take effect; with internode TLS on DSE 6.9, turn on DSE's legacy TLS port in that restart (required: the preflight
   blocks without it).
2. **Run the preflight tool on every DSE node** ([section 1, item 0](RUNBOOK.md#s1-item0)). Fix every blocking finding
   and run it again, until every node and the whole cluster report `READY`. Then run a full repair.
3. **Upgrade the nodes one at a time** ([section 3](RUNBOOK.md#s3)). With several data centers, finish one data center
   before the next, with its seeds last. For each node: checks before the node ([section 3a](RUNBOOK.md#s3a)), then the
   node itself ([section 3b](RUNBOOK.md#s3b)): take the clients off, snapshot and copy DSE's node metadata aside, drain,
   stop DSE, start HCD 2.0, check it and pass a gate before the next node. After a failure between the drain and HCD
   2.0's start, DSE is started again (section 3b). If anything else goes wrong, stop and report; a node can be rolled
   back ([section 4](RUNBOOK.md#s4)).
4. **Drop the flag** ([section 5](RUNBOOK.md#s5)). Once every node runs HCD 2.0 and the checks pass, restart each node
   with `internode_compatibility_mode: NONE`. Then run a full repair and rebuild the reverse index of the permissions (a
   copy made with CQL, before any `DROP`). HCD 2.0 has no NodeSync, so schedule regular repairs from then on. Some
   settings of the mode stay after the flag drop: `storage_compatibility_mode: HCD_1`, `paxos_variant: v1` and the `bb`
   sstable version among them. Each is changed later, with its own rolling restart, outside this procedure.

## 5. Limits

The full list is [section 0 of RUNBOOK.md](RUNBOOK.md#s0).

- **Not for production.** The runbook is for review by the team of the upgrade owner, the person who decides
  for the upgrade.
- **DSE core only.** DSE Search, Graph, Analytics, DSEFS/CFS and Advanced Replication are not supported.
- **The latest DSE 6.8 or 6.9 patch release only.** Older releases must first be upgraded with DSE's own procedure.
- **No encrypted (TDE) tables, and no KMIP key provider.** Out of scope of this version. The preflight tool
  blocks on TDE.
- **No schema, role, grant or topology change** from the preflight to the flag drop, and no repair except the full
  repair right before the first node.
- **A deadline.** The whole mixed phase, the flag drop and its repair must finish within the smallest
  `gc_grace_seconds` of the tables that take deletes, counted from the start of the full repair before the first
  node.
- **Serial reads under contention.** A `SERIAL` or `LOCAL_SERIAL` read coordinated by an upgraded node can fail with
  a `WriteTimeout` (write type `CAS`) where DSE answers a `ReadTimeout`. Applications that handle one must handle the
  other the same way.
- **Not validated at scale.** The test clusters have three and six nodes; clusters of tens to hundreds of nodes are
  out of scope of this version.

## 6. Status

- **Runbook version 2.2**, **not for production**: the short operator runbook, version 2.0 (approved by the upgrade
  owner on 2026-10-20) with the corrections the upgrade owner approved on 2026-10-21; version 2.2 names the HCD 2.0
  release required, without a build date, and was approved by the upgrade owner on 2026-10-21 and 2026-10-22, its
  corrections of 2026-10-22 included; its corrections of 2026-10-28 (appendix A.8, a start without the compatibility
  mode, the import marker's file names) were approved the same day, and its copy of DSE's node metadata directory before
  the first start, put back by a rollback that finds it missing, was added that day at the upgrade owner's request (not
  validated); a check at every rollback for files DSE cannot read, and a stop and report at every refusal of a node that
  already ran without the compatibility mode, were approved the same day (not validated), as were the reference's
  correction of how DSE stores `MODIFY`, and how to revoke one granted on an upgraded node despite the ban on grants
  during the upgrade, and the same correction in [SECURITY.md](SECURITY.md); the runbook's correction of 2026-10-29,
  the lines HCD 2.0 now logs when it converts DSE's hints files, was approved the same day, with a check, added at the
  upgrade owner's request, that DSE does not compress its hints files (HCD 2.0 cannot convert them; not validated).
  The additions of 2026-10-30, a procedure for a DSE node lost for good during the upgrade, which follows the code
  change the upgrade owner chose, with the refusal and log texts HCD 2.0 now writes for it and for the access-control
  check, and the advice for a batch that writes to a materialized view, and the corrections of the same day for the
  preflight tool as HCD 2.0 now ships it (its texts cite no runbook section any more, its new checks of DSE's
  compressed hints files and of the age of the reports it aggregates, how long the reads of a rollback hold, and the
  snapshot of each upgrade named `pre-hcd-<timestamp>`), await the upgrade owner's approval (not validated). So do the
  corrections of 2026-10-30, with the code changes the upgrade owner chose: the procedure covers a node lost for good,
  DSE or HCD 2.0, with a silence threshold an operator can set; the advice for a batch that writes to a materialized
  view repairs the view first; HCD 2.0 now replays the view updates DSE stored in its batchlog, hints and commit log;
  an upgraded node no longer retries internode TLS in plain text towards DSE nodes; the setting with which DSE
  encrypts its hints files is named correctly, `system_info_encryption`; and the preflight's findings on encryption
  name what that setting encrypts and the order of the restart and of the rewrite (not validated). The corrections of
  the same day from a test cluster on DSE 6.9.26 and test runs on DSE 6.8.65 and 6.9.26 also await the upgrade owner's
  approval: the procedure
  for a DSE node lost for good, now validated up to its assassination; hints that a DSE node with NodeSync left on
  applies but does not acknowledge; the whole key directory of DSE kept while encrypted data is left, the order of the
  restart and of the rewrite confirmed but for the replay of encrypted commit log segments and the rewrite once every
  node runs with the setting off; the replication of `system_auth` with one data center too (its three replicas a
  recommendation since 2026-10-31); the replay of the view updates DSE stored, now validated. So do the corrections of
  2026-10-31: the preflight now checks the replication of `system_auth`, the code change the upgrade owner chose, which
  needs replicas in every data center and only recommends three, so that single-node and small development clusters can
  be upgraded as they are, and with it the higher replication factor the runbook keeps is bounded by the nodes of the
  data center (not validated); and, from a test run on DSE 6.9.26, the procedure for an HCD 2.0 node lost for good, with
  the silence threshold an operator can set, validated up to its assassination.
  So do the corrections of 2026-11-01: with several data centers the preflight now also checks the replication of the
  other replicated system keyspaces, with a warning only, the code change the upgrade owner chose (not validated); and,
  from a test run on DSE 6.9.26, a single node and a data center of three nodes with one replica of `system_auth`,
  upgraded as they are, now validated (with one replica, every other node of the data center must be up while an
  upgraded node starts), with the fix the upgrade owner asked for: the preflight reads a node with no `nodes/peers` as
  having no peer, and blocks on a `nodes/peers` changed while read or left half written by DSE, or missing or empty
  while `nodetool status` lists other nodes when it runs nodetool; its aggregate blocks on a node report that records no
  peer beside the reports of other nodes, and its rollback mode leaves a `nodes/peers` it cannot trust (changed while
  read, left half written, damaged, attributes unreadable) unused (not validated).
  [RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md) is its reference, with the same section numbers: the full procedure, the
  rationale, the edge cases and what was validated.
- **Validated on DSE 6.9.26**: one data center of three nodes, and two data centers of three nodes each, with
  internode TLS off and with `internode_encryption` set to `dc`, `rack` and `all`. The full rolling upgrade,
  rollbacks and the flag drop all ran. Also, with `system_auth` at DSE's default of one replica, a single node upgraded
  as it is, flag drop included, and a data center of three nodes upgraded node by node.
- **Validated on DSE 6.8.65**, in one data center: without internode TLS the full rolling upgrade, the flag drop and
  rollbacks; with `internode_encryption: all`, the mixed phase with one node upgraded; on a smaller test cluster, the
  replay of the view updates DSE stored and the order of the restart and of the rewrite with `system_info_encryption`
  (as on DSE 6.9.26). In two data centers, development
  runs only.
- **Not validated:** several data centers on DSE 6.8; some rollback cases with internode TLS. The runbook's header
  lists every item, under ["Not validated"](RUNBOOK.md#not-validated).
- **Out of scope of this version:** TDE (and KMIP), upgrade tests with docker images of DSE and HCD 2.0, and
  validation at scale (tens to hundreds of nodes).
- **The build.** The runbook requires the HCD 2.0 release that contains the whole DSE 6 compatibility work, including
  its sync with the `main-5.0` code line. The validated results above were taken with development builds of this work;
  no validation run has used that release yet.

## 7. Tools

- **`dsepreflight`** runs on a DSE node from the unpacked HCD 2.0 tarball, with JDK 17. It reads the node's files and
  asks its `nodetool`, and never changes either. It reports `READY` (exit 0) or blocking findings (exit 1), each with a
  remedy; exit 2 means it could not inspect the node. `dsepreflight --aggregate` checks the reports of every node
  together, each written at most 24 hours before it. `dsepreflight --paxos-rollback` lists the open Paxos rounds of a
  node being rolled back. [PREFLIGHT.md](PREFLIGHT.md) describes every check it makes, and what it leaves to the
  operator.
- **`nodetool compatstatus`** runs against an HCD 2.0 node. It prints the compatibility modes, the sstable format
  written, each peer's messaging version, the DSE peers seen, the SAI version pinned, the DSE access controls not
  enforced and the requests refused during the upgrade, among others.

## 8. Code areas and future pull requests

The product code of this work is one large change on top of `main-5.0`. The groups below cut it into pull requests (or
groups of pull requests) that an HCD 2.0 code reviewer can take one at a time. They follow the natural seams of the
code. The counts come from `git diff --numstat` between the integration branch of this work and its merge base with
`main-5.0`, without the project documentation and tooling (`docs/`, `AGENTS.md` and `.bob/`), as of 2026-10-30, after
the fourth merge of `main-5.0` into this work and the review fixes of the pull requests opened so far. The general
documents are not counted either: `RUNBOOK.md` and `SECURITY.md` go with the integration pull request, and the code-only
view of this work carries `RUNBOOK.md`, `SECURITY.md` and `OVERVIEW.md`, so that its readers have the context. Every
changed file is counted once, in one group. "Main files" are everything outside `test/`; "test files" are everything
under `test/`. Java classes are named by their path under `src/java/org/apache/cassandra/`, for example `net/Message`;
other files by their path from the top of the repository. "Needs" lists the groups whose main code a group uses; the
groups its tests also use are in parentheses. A later code round may still add a few files.

| # | Group | What it does | Main code | Main files | Test files | Needs | Risk for `NONE` mode |
|---|---|---|---|---|---|---|---|
| 1 | Test fixtures | Files from real DSE 6.8.65 and 6.9.26 nodes (sstables, schema, node files, commit log, hints, Paxos and gossip state, handshake bytes), the DSE configuration of the test clusters, and their loader. | `test/data/dse-compat/`, `test/unit/…/dsecompat/DseFixtures` | 0 | 721, +13,960/−0 | – | None: test files only. |
| 2 | The mode and its configuration | The `internode_compatibility_mode` setting and its checks, its system properties, the shared DSE constants, and the counters of refused requests. | `config/InternodeCompatibilityMode`, `config/DatabaseDescriptor`, `config/Config`, `config/CassandraRelevantProperties`, `net/DseCompat`, `net/DseCompatRefusals`, `conf/cassandra.yaml`, `conf/cassandra_latest.yaml`, `conf/jvm-server.options` | 9, +793/−4 | 9, +1,080/−0 | – | The checks act only in `DSE_6`. |
| 3 | Handshake and legacy framing | The pre-4.0 three-message handshake, the unframed and LZ4 frame codecs, the choice of dialect for each peer, the message types DSE knows, the TLS ports DSE uses and the refusal of a plain-text retry towards DSE peers, and the record of the DSE peers seen. | `net/HandshakeProtocol`, `net/InboundConnectionInitiator`, `net/OutboundConnectionInitiator`, `net/FrameDecoderLegacy*`, `net/FrameEncoderLegacy*`, `net/MessagingService`, `net/Verb`, `net/DsePeers`, `net/DseDialectVersions`, `net/DseTlsPorts`, `service/DsePeersRecord` | 24, +3,064/−41 | 9, +5,614/−21 | 2 (1) | Shared path: connection setup, for messages and streams. The pre-4.0 branches and the refusal of the plain-text retry run only in `DSE_6`. |
| 4 | Message codec, serializers and view rows | The pre-4.0 message header and parameters, the version 11 branches of the serializers, and DSE's hidden view columns on the wire, in sstable headers and in the view updates DSE stored. | `net/Message`, `net/ParamType`, `db/ReadResponse`, `db/filter/ColumnFilter`, `db/filter/DataLimits`, `db/view/DseView*`, `db/SerializationHeader`, `db/Columns` | 27, +2,994/−122 | 15, +6,833/−50 | 2, 3 (1, 6, 9) | Shared path: the serializers. The version 11 branches run only for DSE peers. In every mode, the sstable reader resolves and the writer drops DSE's hidden view columns: nothing changes without DSE's view sstables. |
| 5 | DSE node files and features outside DSE core | The import of DSE's node metadata, the traces of DSE workloads and features outside DSE core, and DSE's index classes loaded as no-op indexes. | `nodes/CC4NodesFileReader`, `nodes/CC4UpgradeNodesPersistence`, `nodes/DseNodesFiles`, `service/Dse6NonCoreTraces`, `index/SecondaryIndexManager` | 10, +1,767/−16 | 6, +2,607/−0 | 2 (1, 3) | Shared path: the import of node files, also used by upgrades from HCD 1.x. |
| 6 | Data written by DSE, and logs and statistics DSE reads | Replays DSE's commit log, converts and delivers DSE's hints, replays DSE's batchlog and reads DSE's Paxos state; names and writes the sstable transaction logs as DSE 6 reads them, so that a node rolled back to DSE completes them; writes the cell count histogram of new sstables with DSE 6's bucket count. | `hints/DseHintsConverter`, `hints/HintsDispatcher`, `db/commitlog/CommitLog`, `batchlog/BatchlogManager`, `service/paxos/uncommitted/PaxosRows`, `db/lifecycle/DseTransactionLogs`, `db/lifecycle/LogFile`, `db/lifecycle/LogRecord`, `io/sstable/metadata/MetadataCollector` | 17, +1,772/−36 | 13, +6,814/−0 | 2 (1) | Shared paths: commit log replay, hints, batchlog, the sstable transaction logs and the sstable statistics. The DSE branches run only on DSE's files and records; the transaction logs get DSE 6's file names, and their remove records the stats file's time, and new sstables DSE 6's histogram size, only in `DSE_6` (for the node and for the offline tools). |
| 7 | DSE keyspaces in the schema | Loads DSE's own keyspaces, those with `LocalStrategy` included, and defers the system-table additions DSE lacks. | `schema/DseSystemKeyspaces`, `schema/Schema`, `schema/SchemaConstants`, `schema/SchemaKeyspace`, `db/Keyspace`, `tracing/TraceKeyspace` | 9, +201/−10 | 6, +1,217/−3 | 2 (1, 3, 5) | Shared path: a new list of the keyspaces that own token ranges, used by bootstrap, pending ranges, repair, size estimates and many `StorageService` operations, among them the effective ownership that `nodetool status`, `ring` and `describecluster` show without a keyspace. It is the same list as before when no keyspace uses `LocalStrategy`, and DSE's two such keyspaces are accepted in every mode. |
| 8 | Auth and DSE access controls | Reads DSE's permission names and resources, drops DSE-only grants, and refuses to start on `RESTRICT` and row-level access control. | `auth/CassandraAuthorizer`, `auth/AuthConfig`, `auth/Resources`, `service/Dse6AccessControlCheck` | 4, +1,746/−67 | 6, +2,859/−0 | 2, 7 | Shared path: `CassandraAuthorizer`. In every mode it reads DSE's grants of `UPDATE` and `TRUNCATE` as `MODIFY`; only DSE, and this software in `DSE_6` mode, write them. |
| 9 | Gossip | DSE's gossip states and their numbering, the echo retries to DSE nodes, and the gossip exchange with DSE peers. | `gms/DseGossipStates`, `gms/DseEchoRetries`, `gms/EndpointState`, `gms/Gossiper`, `gms/GossipDigestAck` | 11, +1,175/−144 | 6, +2,607/−212 | 2, 3, 10 (1) | Shared path: the gossip state serializer and the digest handlers. |
| 10 | Operational guards and the schema freeze | Refuses schema changes, topology changes, repair, import and similar operations during the upgrade, and the reads DSE cannot serve. | `service/DseUpgradeGuards`, `service/DseReadGuard`, `service/StorageService`, `service/StorageProxy`, `cql3/statements/schema/AlterSchemaStatement` | 11, +1,231/−24 | 8, +2,321/−1 | 2, 3, 4, 7, 8, 9 | Calls on shared entry points. The guards also act in `NONE` while a DSE peer is known; they are inert in a cluster that never ran DSE. |
| 11 | Startup checks | Refuses `DSE_6` on a node that already ran without it, without the SAI pin, or with a DSE version to gossip that it may not use; warns about EC2 names that differ from DSE's; refuses `NONE` while a DSE peer or the upgrade marker remains. | `service/StartupChecks`, `service/Dse6SaiVersionPin`, `service/DseUpgradeMarker`, `service/CassandraDaemon`, `locator/Ec2Snitch` | 5, +1,101/−74 | 3, +1,542/−0 | 2, 3, 4, 5, 6, 8 (1) | Runs in `NONE` too. Inert on a node that never saw DSE. |
| 12 | The preflight tool | `dsepreflight`: the offline check of a DSE node, the cluster aggregate and the Paxos rollback listing. | the `tools/dsepreflight/*` classes, the `tools/bin/dsepreflight` script | 13, +7,447/−1 | 6, +6,731/−0 | 2, 3, 4, 5, 7, 8, 11 (1) | None: a new offline tool. |
| 13 | `nodetool compatstatus` | The operator's view of the mode, the peers and the refusals, and the JMX attributes behind it. | `tools/nodetool/CompatStatus`, `tools/NodeProbe`, `net/MessagingServiceMBeanImpl` | 5, +543/−1 | 1, +634/−0 | 2, 3, 5, 8, 11 | None: a new command and new read-only attributes. |
| 14 | In-JVM tests and build | Mixed-cluster tests with HCD 1.2 nodes standing in for DSE, their harness, and the build and CI targets that run them. | `test/distributed/…/dsecompat/`, `build.xml`, `.build/run-tests.sh`, `.build/build-rat.xml`, `test/bin/build-hcd12-dtest-jar.sh` | 5, +89/−4 | 38, +7,974/−2 | all | Every in-JVM test node now runs two DSE startup checks and waits for its queued sstable deletions at stop (`Instance`), and the existing `jvm-dtest` split leaves out the new tests that start HCD 1.2 nodes, which get their own target. |
| 15 | Misc | `.gitignore` and `.gitmodules`: the HCD 1.2 jar's build directory, a local working directory and this project's lab submodule. | `.gitignore`, `.gitmodules` | 2, +8/−0 | 0 | – | None. Only `build-hcd12/` belongs in an HCD 2.0 pull request, with group 14. |
| | **Total** | | | **152, +23,931/−544** | **847, +62,793/−289** | | **999 files, +86,724/−833**, as the diff reports. |

The test data holds 442 binary files; `git diff --numstat` counts no lines for them. A few files hold changes of
several groups and would be split by hunk across pull requests: above all `service/StorageService` (guards, the new
keyspace list, gossip and handshake hooks) and `config/CassandraRelevantProperties` (the properties of groups 5, 8,
10 and 11). Their lines are counted in the group the table names, so the per-group sizes of those groups are
approximate.

**Merge order.** The table is in the proposed order. Group 1 adds the test data and its loader, and group 2 the
setting and the constants every other group uses. Groups 3 and 4 let a node exchange messages with DSE; group 9
lets it take part in DSE's gossip. Groups 5 to 8 depend only on group 2 (and 7 for group 8). Groups 10 and 11 need
several of the earlier ones. The two tools, 12 and 13, read what the others record, and group 14 needs everything.
In the main code, one call goes against this order: the gossip code (group 9) refuses `assassinate` through the
guards of group 10. That one line can land with group 10. In the tests, group 4's serialization audit also uses the
message helpers of groups 6 and 9.

**How `NONE` mode stays unchanged.** `NONE` is the default, and every HCD 2.0 cluster that never ran DSE runs in it. The
plan's rule is that every guarded entry point calls one static, `DatabaseDescriptor.isDse6CompatibilityMode()`. Each
pull request runs the existing unit tests of the packages it touches, with the default configuration, and must not
change them. Those that touch `net/` also run the existing in-JVM tests of message forwarding, gossip and mixed native
protocol versions. Some paths run in `NONE` too, by design: the guards and the startup checks while a DSE peer is known
or recorded, the new keyspace list, the reading of DSE's hidden view columns and of DSE's grants, and the bookkeeping of
the DSE peer list in gossip. Without DSE data or DSE peers they change nothing. The "shared path" entries above are
where a reviewer should look hardest.

## 9. Where to read next

| You are | Read |
|---|---|
| A manager | This page, then [section 0 of RUNBOOK.md](RUNBOOK.md#s0) (the limits). |
| An operator | [SECURITY.md](SECURITY.md), then [RUNBOOK.md](RUNBOOK.md) from the top, with the "Details" links of each section to [RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md); [PREFLIGHT.md](PREFLIGHT.md) for the checks of the preflight tool. |
| An engineer | [plan/compat-mode-design.md](plan/compat-mode-design.md), [plan/stages.md](plan/stages.md) and [plan/removal-ticket.md](plan/removal-ticket.md) (the code to remove once DSE 6 support is dropped); section 8 above for the code areas; [PREFLIGHT.md](PREFLIGHT.md) for what the preflight tool checks. |
| Curious about the history | [README.md](README.md) (status) and [plan/stages.md](plan/stages.md) (decisions). |

## 10. Glossary

| Term | Meaning |
|---|---|
| DSE core | DSE's Cassandra workload, without Search, Graph, Analytics, DSEFS/CFS or Advanced Replication. |
| HCD 2.0 | The product built from the `main-5.0` code line (Cassandra 5.0 based). |
| Compatibility mode | `internode_compatibility_mode: DSE_6`: the setting that lets HCD 2.0 live with DSE nodes. |
| Mixed phase | The time when the cluster runs both DSE and HCD 2.0 nodes. |
| Pre-4.0 dialect | The Cassandra 3.0 internode protocol, messaging version 11, that DSE uses with non-DSE nodes. |
| Flag drop | The last rolling restart, with the mode set to `NONE`. The point of no return. |
| Rollback | Taking one upgraded node back to DSE, on the same data. |
| Upgrade marker | The file `dse-upgrade-in-progress` in an upgraded node's metadata directory; the flag drop deletes it. |
| Preflight | The `dsepreflight` check of a DSE node before the upgrade. |
| `bti` / `bb` | The trie-based sstable format, and the version of it that DSE reads and writes. |
| SAI | Storage-attached indexing, the secondary indexes stored next to each sstable. |
| SAI pin | The setting that makes HCD 2.0 write SAI files in DSE's version. |
| Paxos v1 | The lightweight-transaction protocol DSE uses; HCD 2.0 must use it in the mode. |
| Hint window | How long a node stores writes for a peer that is down (3 hours by default). |
| `gc_grace_seconds` | How long deletion markers are kept; repairs must run within it. |
