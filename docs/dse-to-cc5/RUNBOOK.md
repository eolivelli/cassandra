# Runbook (draft): in-place upgrade from DSE 6.8/6.9 to HCD 2.0

Status: **draft**, started 2026-09-28. Stage 12 of `plan/stages.md` turns it into the full runbook. Every
procedure here is written for an operator working by hand on production nodes; the lab playbooks
(`lab/ansible/playbooks/`) only automate the same steps for tests. Each section says what to do, how to
check it worked, and what goes wrong otherwise. Read `SECURITY.md` first: it is the first section of the
final runbook.

Words used below: *DSE node* = a node still running DSE 6.8/6.9; *upgraded node* = a node running HCD 2.0
(`main-5.0`) with `internode_compatibility_mode: DSE_6`; *mixed phase* = from the first node upgraded until
the last node restarts with `internode_compatibility_mode: NONE` (the *flag drop*).

**Stopping a node.** Whenever one node stops or restarts while the others keep serving clients, in this procedure (the
upgrade, a rollback, the flag drop, the restarts of section 1 item 1b, a rolling restart) and at any later restart:
1. `nodetool disablebinary`.
2. Once it has returned, wait 15 s. If you give up the stop here, run `nodetool enablebinary`.
3. `nodetool drain`; check that it succeeded (it exits 0 and `system.log` shows `DRAINED`); stop the node.

Sections 3b and 4 have more steps between the wait and the drain; there the 15 s are also longer than
`hints_flush_period` (10 s). When the whole cluster stops, the clients have no other node to move to and the wait is
useless: drain each node and stop it.

*Why, and what clients see.* On HCD 2.0 (from its source; DSE's behaviour has not been observed), `disablebinary`
closes the client port as a drain does: the requests in flight get up to `native_transport_timeout` (12 s by default)
to finish, which `disablebinary` waits for before it returns, and a request that arrives while the port closes is
answered `Server is shutting down` (Overloaded, code 1001) without being run (A42 section 4, flag drop). Taking the
traffic off first does not avoid that error, it moves it from the drain to `disablebinary`. What the wait gives: for
its length the node no longer coordinates client requests but is still a live replica and gossip member (on HCD 2.0 a
drain closes the client port and stops gossip right after), so the clients' moves to other nodes do not coincide with
the node going down for its peers; this has not been measured in a lab run yet (the next collector round on the flag
drop). At `disablebinary` the peers do not tell the drivers that the node is down (a drain does): the drivers notice
their closed connections. The refused statement was not run, so retrying it on another node is safe even when it is
not idempotent. The Python driver 3.29 (checked; earlier 3.x not checked) with its default `RetryPolicy` retries it on
the next host of the query plan; the Java driver 4.x (checked on 4.17) with its `DefaultRetryPolicy` only for
statements marked idempotent (`basic.request.default-idempotence` is false by default); other drivers (Java driver
3.x, the DSE drivers) were not checked. With no other host in the query plan (one contact point, a whitelist, a
statement sent to that host), the application gets the error.

## 0. Known limitations

* **Encrypted (TDE) tables are not supported yet.** The `main-5.0` code line (HCD 2.0) has known open TDE bugs, so
  the upgrade of a cluster with TDE tables cannot be tested until they are fixed. Until then this procedure applies
  only to clusters without TDE tables; check on a DSE node that no table uses the `Encryptor` compression class
  (`SELECT keyspace_name, table_name, compression FROM system_schema.tables;`).

* **TDE support is a follow-up**, to be added once the TDE work on `main-5.0` is done; until then the preflight tool
  blocks a node with TDE enabled.

* **First version: not for production; one data center.** This first version of the procedure is for review by the
  upgrade owner's team and must not be used on a production cluster (decision 3q). It is validated on one data center
  with three racks, one node each: on DSE 6.8.65 (our lab), and on DSE 6.9.26 once the collector's milestones M2–M5
  are green (Q41, Q42). Several data centers, including `LOCAL_SERIAL` across data centers, are stage 14 of the plan,
  and so is the validation at scale: the labs have three nodes. Stage 14 validates several data centers on DSE 6.9
  only: with DSE 6.8 they stay unvalidated. In one data center `SERIAL` and `LOCAL_SERIAL` use the same quorum.
  Passages that apply only with several data centers are marked *(several data centers: not validated, stage 14)*.

* **Internode TLS and compression.** The labs run `internode_encryption: none`, and `internode_compression: dc` (the
  default of both products; HCD 2.0 compresses nothing inside one data center with it, DSE's rule is being confirmed)
  or `all`. Internode TLS (`server_encryption_options`, any `internode_encryption` mode, DSE's `ssl_storage_port`) is
  not validated, in one data center either, and neither is compression between data centers: stage 14 validates both.

* **Serial reads under contention fail with a write timeout, not a read timeout** (decision 3t). HCD is converging to
  Apache Cassandra 5 and then trunk, so HCD 2.0 keeps the upstream behaviour and does not mimic DSE. Under Paxos v1
  (`paxos_variant: v1`, required in `DSE_6`) contention, a `SERIAL` or `LOCAL_SERIAL` read coordinated by an upgraded
  node can fail with `WriteTimeout` (write type `CAS`) on native protocol V4, or `CAS_WRITE_UNKNOWN` on V5, where a
  DSE coordinator answered `ReadTimeout` in the labs: the read's Paxos round got its proposal accepted by some
  replicas but fewer than a quorum, and the coordinator reports an unknown result (seen once in 180 contended attempts
  at the lab's M3, A41). In every case the client gets an error and no data. The drivers' default retry policies
  rethrow both; an application that handles a `ReadTimeout` of a serial read (by retrying the read, for example) must
  handle this `WriteTimeout` the same way. It stays after the flag drop while `paxos_variant` is `v1`; no change of
  this software converts it.

* **A schema change run through a DSE node during the mixed phase is not prevented, and nothing reports it
  automatically.** Upgraded nodes refuse DDL, but DSE cannot be changed: a schema statement (`CREATE`, `ALTER` or
  `DROP` of a keyspace, table, type, index, view or function) run through a DSE node is applied by the DSE nodes and
  changes DSE's schema version. The nodes already upgraded do not take it (their schema is frozen against DSE); a node
  upgraded, or rolled back and upgraded again, after it starts from DSE's new schema, and the upgraded nodes then
  exchange it among themselves (not tested). Observed for a `CREATE TABLE` with one upgraded node (A39): reads and
  writes of the new table fail through an upgraded coordinator (`table <keyspace>.<table> does not exist`) and,
  through DSE, at `ALL` (`ReadFailure`/`WriteFailure`). Derived, not tested: at `QUORUM` they fail whenever DSE needs
  an upgraded replica; writes that succeed store nothing on upgraded replicas and, by the Apache Cassandra 3.0 rule
  (not checked on DSE), leave no hint for them, so only the repair after the flag drop brings them; a batch that
  writes the new table and other tables of the same keyspace with the same partition key fails on upgraded replicas
  for all of them (from this software's code). The effects of `ALTER` and `DROP` are only partly known and not tested.
  Signs to watch: a `schema push (ignored)` line in `nodetool compatstatus` on an upgraded node (it appears with the
  first ignored push; the count covers only the time since the node's last start), the WARN `… a schema change made on
  a DSE 6 node during the upgrade does not reach this node`, and P9 (section 3a), which compares DSE's schema version
  with the one recorded before the first node (section 1 item 0). The only protection is the rule of section 1 item 5.
  If it happens: upgrade no further node (the next upgrade would spread DSE's new schema to the upgraded nodes;
  expected, not tested) and report it to the upgrade owner. Rolling back every upgraded node (section 4), then a
  repair on DSE, is the known way back to one schema; it has not been tested after a schema change on DSE, and it must
  finish within the smallest `gc_grace_seconds` of the tables that take deletes, counted from the start of the repair
  before the first node (section 1 item 6; repair is refused during the mixed phase). Run that repair on DSE with the
  user tables' NodeSync flags still off (section 1 item 6 says when to put them back); it skips the tables with
  NodeSync enabled, as the one before the first node does, so it does not repair the tables of DSE's keyspaces
  (`system_auth` among them) whose flag was left on: for those the time limit runs from when NodeSync was turned off
  (section 1 item 6). Then start again from section 1 item 0 (new preflight reports, a new recorded schema
  version).

## 1. Before the first node

**Build requirement.** Build `dse-to-cc5-integration` at `c0a51a67db` or later. From `1c3056b3ae` on, HCD 2.0 reads
the Paxos state DSE leaves in `system.paxos` (with an older build, LWTs fail on partitions that took an LWT while any
of their replicas ran DSE, within `gc_grace_seconds`; found at lab M4, 2026-10-03); `c47d5594b0` replays the batches
DSE leaves in `system.batches` (with an older build, one such batch stops the batchlog replay of the node for good,
and the batches ahead of it are re-sent every cycle; found reviewing A39, 2026-10-04); `59cb7a8c3e` has the
`dsepreflight --paxos-rollback` a rollback needs (section 4, step 5; from that build on it reports a `--paxos-dir`
that holds no `system.paxos` sstable as a problem, exit 1; `c0a51a67db` states that problem correctly when there are
several data directories). On a node installed from an older build, take the tool from a tarball of `c0a51a67db` or
later: it only reads files.

0. **Run the preflight inspection on every DSE node** (after any schema change of item 6). Unpack the HCD 2.0 tarball
   anywhere on the node (for example `/tmp/hcd`) without installing it; give it a JDK 17 if the node has none (unpack
   one and set `JAVA_HOME` for the tool only). On a running node, first run `nodetool flush system_schema && nodetool
   flush system_auth` (one keyspace per command: nodetool reads a second argument as a table). Then, as root or as the
   DSE user:
   ```
   JAVA_HOME=<jdk17> /tmp/hcd/tools/bin/dsepreflight --nodetool <dse home>/bin/nodetool --json /tmp/preflight-$(hostname).json
   ```
   Add `--nodetool-arg=-u --nodetool-arg=<user> --nodetool-arg=-pw --nodetool-arg=<password>` if JMX needs credentials.
   Package installations are found under `/etc/dse`, tarball installations under `/opt/dse` or `DSE_HOME`; otherwise
   pass `--conf-dir`, `--dse-yaml`, `--dse-home` or the directory options. The tool only reads the node's files. It
   exits 1 on a blocking finding, 0 when the node can be upgraded (warnings included) and 2 when it could not inspect
   the node. Collect every node's JSON report into one directory and run `dsepreflight --aggregate <directory>` with
   the same build: it exits 1 unless every report is ready and the cluster runs one DSE release, one schema version
   and one tool build (write that schema version down: the `schema_version` of the node reports, or the single version
   `nodetool describecluster` shows; P9 compares against it), with a report for every DSE node listed in any
   `nodes/peers`. Do not start the upgrade while any node or the aggregate reports a blocking finding; resolve each
   with the "What to do" line it prints (items 1 to 5 below are what the tool checks). Read every warning, in
   particular lone UPDATE/TRUNCATE grants, proxy grants (applications must stop using proxy login), pending hints, and
   the snitch and security classes to carry. A table whose sstables lack a `TOC.txt` file is reported as a **warning
   only**: find out why (an interrupted copy or restore) before upgrading that node. Keep each node's report: its
   "Settings to carry" and "SAI on-disk version to pin" are the input to §2 and §3b step 3.
1. **Security checks** (`SECURITY.md` §1): no `RESTRICT`, no row-level access control. Run `UNRESTRICT` for every
   restriction, `UNRESTRICT ROWS ON <ks>.<table>` on every table restricted to rows and `REVOKE` the row-level grants
   before upgrading the first node; an upgraded node refuses to start otherwise. Do not run `GRANT`, `REVOKE`,
   `RESTRICT`, `UNRESTRICT`, `RESTRICT ROWS` or `UNRESTRICT ROWS` on DSE nodes during the upgrade: upgraded nodes do
   not receive DSE DDL.
1b. **Only DSE core is supported: no Search (Solr), Graph, Analytics (Spark, Hive), DSEFS/CFS or Advanced
   Replication, now or later.** Before the upgrade, on DSE: drop every search index (`DROP SEARCH INDEX ON
   <ks>.<table>`) and delete the `solr.data` directories; migrate elsewhere and drop the graph keyspaces (non-null
   `graph_engine`) and `dse_analytics`, `HiveMetaStore`, `dsefs` (or your `dsefs_options.keyspace_name`), `cfs`,
   `cfs_archive`, `dse_advrep`, empty or not; restart every Search, Analytics and Graph node as a plain Cassandra node
   (no `-s`/`-k`/`-g`; `SOLR_ENABLED`, `SPARK_ENABLED`, `GRAPH_ENABLED` set to 0) while every other node is up, so that
   each node's `nodes/peers` records the new workload. Leave `solr_admin` and DSE core's own keyspaces (`dse_system`,
   `dse_security`, `dse_perf`, `dse_leases`, `dse_insights`, `dse_audit` and their `_local` variants): DSE core creates
   them on every node. An upgraded node refuses to start while any trace remains (message prefix
   `internode_compatibility_mode DSE_6 refused: found traces of DSE features…`); the preflight tool reports them first.
   If the only traces listed are `nodes/peers` entries of nodes since restarted as Cassandra-only or removed, start
   with `-Dcassandra.internode_compatibility_mode.ignore_dse_peer_workloads=true` in `conf/jvm-server.options` and keep
   it until the flag drop (this software never rewrites `nodes/peers`); it warns at every start and covers nothing
   else. When the check passes, `system.log` shows `no trace of DSE Search, Graph, Analytics, DSEFS, CFS or Advanced
   Replication found` and `nodetool compatstatus` shows `Non-core DSE traces : none`.
2. **Materialized views**: run `SELECT * FROM system_schema.hidden_columns;` on a DSE node. Views whose hidden
   columns are only the `.v` kind (regular, required for liveness) are handled. Drop any view with another hidden
   kind before the upgrade and recreate it after the flag drop.
3. **NodeSync off on every DSE node, for good**: add `enabled: false` under the `nodesync:` block of the DSE
   `cassandra.yaml` (it keeps the service off across restarts; A34 Q34.10), and run `nodetool nodesyncservice
   disable` so no restart is needed now; `nodetool nodesyncservice status` must say it is not running. Without the
   yaml key DSE turns NodeSync back on at every start. While it runs, DSE closes its own connections to upgraded
   nodes (`Cannot write message READS.NODESYNC ... to legacy node`).
4. **Pin the SAI on-disk version**: decide the value now (section 2). It goes into the configuration of every node
   before its first start on HCD 2.0.
5. **No topology or schema changes** for the whole mixed phase: no node added, replaced, decommissioned, removed or
   moved, no repair, no `upgradesstables`, no `import`, no DDL. Upgraded nodes refuse these; DDL run on a DSE node
   does not reach the upgraded nodes and is not prevented (section 0): make sure no application, tool or person runs
   DDL through any node until the flag drop. Adding a data center is forbidden too: a new HCD 2.0 data center cannot
   be filled from DSE nodes, and a new DSE data center would stream from upgraded nodes as well, which is refused; the
   token allocation of new nodes does not matter since the topology is frozen.
6. **A full repair first, and a time limit.** Read the deadline first: `SELECT keyspace_name, table_name,
   gc_grace_seconds, nodesync FROM system_schema.tables;` and `SELECT keyspace_name, view_name, gc_grace_seconds,
   nodesync FROM system_schema.views;` on a DSE node, with `SELECT keyspace_name, replication FROM
   system_schema.keyspaces;` (tables of `LocalStrategy` keyspaces are never repaired and need no decision). Tables
   with `gc_grace_seconds` 0 or very short need a decision (they take no deletes, or raise the value); a default DSE
   6.9 cluster has some among DSE's own tables (in the lab: `dse_insights.*` at 0, `system_traces.*` at 0,
   `dse_perf.node_slow_log` at 60), all of them tables of DSE's keyspaces, left unchanged below, which no repair
   covers before F3: for those the only decision available now is that they take no deletes; otherwise report it to
   the upgrade owner (an `ALTER` of DSE's own tables is not checked yet, follow-up Q44). If the plan below does not
   fit, raise `gc_grace_seconds` of user tables on DSE before item 0 (a change after item 0 breaks the schema version
   P9 compares with).
   In this item, **DSE's keyspaces** are the replicated `system_*` keyspaces (`system_auth`, `system_distributed`,
   `system_traces`, `system_backups`), the `dse_*` keyspaces and `solr_admin`; **user tables** are the tables of the
   other replicated keyspaces.
   **DSE's repair skips the tables with NodeSync enabled (A42, DSE 6.9.26).** By DSE's source (A34 Q34.10), a table
   created on DSE 6.8 or later has NodeSync enabled in its schema by default (`nodesync = {'enabled': 'true', …}`).
   Observed on 6.9.26 only: on a fresh 6.9.26 cluster every table has it (the one view aside), user tables and the
   tables of DSE's keyspaces alike. Whether DSE 6.8 sets it the same way has not been checked: check the `nodesync`
   column of the first query above. A repair of a keyspace or of every keyspace skips every table with the flag: it
   prints `Skipping anti-entropy repair on tables with NodeSync enabled: [<keyspace>.<table>, …]` (in the `nodetool
   repair` output and in `system.log`), finishes "successfully" and repairs only the other tables; a repair that
   names a flagged table is refused (`Cannot run anti-entropy repair on tables with NodeSync enabled`). By DSE's
   source (A41 Q40.10) this holds whether the NodeSync service runs or not (in the lab it was off). In the lab a full
   repair of every node covered only the one user table whose flag had been turned off and the view `lab.wide_by_v`.
   Therefore, before item 0 (the change must be in the schema version the preflight records):
   - list the flagged tables and views of the replicated keyspaces with more than one replica (a keyspace with one
     replica is never repaired): the `nodesync` column of the two queries above;
   - **user tables:** save every table's `nodesync` map to a file first (`cqlsh -e "SELECT keyspace_name,
     table_name, nodesync FROM system_schema.tables;" > nodesync-before.txt`, kept with the preflight reports), then
     run `ALTER TABLE <keyspace>.<table> WITH nodesync = {'enabled': 'false'};` on each user table (never on a table
     of DSE's keyspaces), through one DSE node (the `ALTER` replaces the whole map).
     Tested on one plain table only (`lab.ttl_tomb`; the next repair covered it): an `ALTER` on the base table of a
     view, on a counter table or on an SAI-indexed table, and the whole procedure (every user table, then the full
     repair) have not been run (follow-up Q44, `plan/stages.md` stage 11);
   - **views:** in the lab the view `lab.wide_by_v` was repaired; its flag was not read. The check after the repair
     (below) covers views too; report to the upgrade owner any view it did not cover;
   - **tables of DSE's keyspaces: do not change them yet.** Whether DSE accepts the change on its own tables and keeps
     it after a restart has not been checked (follow-up Q44). The repair below does not cover them: the first repair
     they get is F3 (section 5), which HCD 2.0 runs whatever the flag. So their time limit runs from when NodeSync was
     turned off (item 3), or from its last full pass over them if it was not keeping up, not from the repair below;
     and their smallest `gc_grace_seconds` among the tables that take deletes bounds the plan too (10 days in the lab:
     `system_distributed.*` and `system_backups.*` at 864000). Write down the date and time of item 3, and do item 3
     as late as the plan allows. If NodeSync was already off, or not keeping up, before item 3, the limit may have
     passed already: report it to the upgrade owner before going on (how to tell whether NodeSync was keeping up is
     not known yet, follow-up Q44). Whether a NodeSync user validation (run before the service is turned off) can
     stand in for a repair of these tables is not checked (follow-up Q44). For `system_auth`: a replica still lacks
     the writes it missed that NodeSync had not repaired when it was turned off (run no `GRANT`, `REVOKE` or role
     change from then on, items 1 and 5), so it may serve stale roles or permissions until F3, and a deleted role or
     permission it missed can come back once the other replicas purge their tombstones (`gc_grace_seconds` 7776000);
   - every `ALTER` is a schema change. If the upgrade is abandoned, in this order, once every node runs DSE again:
     run the repair on DSE (section 0) with the user tables' flags still off, and check it as below; to start again
     from item 0, leave the flags off; only when the upgrade is abandoned for good, set on each altered table exactly
     the map saved in `nodesync-before.txt`, through one DSE node (the maps differ: in the lab most tables had
     `{'enabled': 'true', 'incremental': 'true'}`, the `dse_insights` tables `{'deadline_target_sec': '1200',
     'enabled': 'true'}`), and turn NodeSync back on on every node (the reverse of item 3). Until NodeSync's first
     full pass, the tables of DSE's keyspaces stay under the time limit counted from item 3.
   Then, right before the first node, run on every node in turn `nodetool repair -full -pr`, then `nodetool repair
   -full -pr system_distributed` (a repair without a keyspace skips it; on DSE it repairs only the
   `system_distributed` tables whose flag is off, none by default, and F3 runs it again), and save the output of
   each run (`| tee`). From the start of that repair (the first node's run; for the tables of DSE's keyspaces, see
   above), the whole mixed phase, the flag drop and its repair (section 5, F3, slow on a large cluster) included,
   must finish within the smallest `gc_grace_seconds` of the tables that take deletes: repair is refused during the
   mixed phase, and DSE keeps the hints it holds for upgraded nodes until it is upgraded itself (section 3, "Expected
   load"). Past that limit those hints expire and a delete an upgraded node missed can come back once the other
   replicas purge their tombstones. Plan the order and the pace of the nodes to fit. Reads at `QUORUM` after writes
   at `QUORUM` see the last acknowledged write (except the filtered reads of section 3, "Reads during the mixed
   phase"); whether read repair between a DSE coordinator and an upgraded replica fixes the replica has not been
   tested. Reads at `ONE` or `LOCAL_ONE` served by an upgraded node can miss writes it took no hint for until the DSE
   node holding them is upgraded.
   Right after this repair, check which tables it covered: the `Skipping anti-entropy repair on tables with NodeSync
   enabled` lines of the saved `nodetool repair` outputs (also in each node's `system.log`), and, in `cqlsh` on a DSE
   node, `CONSISTENCY ALL;` (the table below is itself flagged, so never repaired, and Apache Cassandra writes it at
   `ONE`; DSE's code not checked) then
   `SELECT keyspace_name, columnfamily_names, started_at, finished_at FROM system_distributed.parent_repair_history;`,
   keeping only the rows whose `started_at` is after the start of this repair. DSE writes one row per keyspace for
   each node's run, even when every table of the keyspace was skipped: `columnfamily_names` `{''}` then means that no
   table was repaired. A keyspace with one replica gets no row (`Replication factor is 1. No repair is needed`). In
   the `nodetool` output only the keyspaces with a repaired table print `Repair session … finished`. Every user table
   and every view of a keyspace with more than one replica must be in the `columnfamily_names` of its keyspace's row
   for every node's run (in the lab `wide_by_v` was in every run). If a user table was skipped, do not start the
   upgrade: turn its flag off as above, then run item 0 (new preflight reports, a new recorded schema version) and
   this repair again. If a view was skipped, do not start the upgrade: report it to the upgrade owner.

## 2. Pin the SAI on-disk version (every upgraded node, whole mixed phase)

**Why.** An SAI index is stored in files next to each sstable, in a versioned on-disk format. HCD 2.0 writes a
newer format (`ec`) than DSE reads. If an upgraded node flushes or compacts an SAI-indexed table with its default
format and is then rolled back, DSE does not read those index files: at startup it rebuilds the index of every
sstable the upgraded node wrote, and the files in the newer format stay behind. On a real data set that rebuild can
take long, with IO and CPU load on the node that was just rolled back. With the version pinned, DSE reads the
files as they are and no rebuild happens. The pin is therefore mandatory while a rollback is possible.

**Which value.** The format the DSE release writes:

| DSE release (`dse -v`) | SAI version to pin | index file names DSE writes |
|---|---|---|
| 6.8.x | `aa` | `<sstable>-SAI_<index>_<component>.db`, `<sstable>-SAI_<component>.db` |
| 6.9.x | `ca` | `<sstable>-SAI+ca+<index>+<component>.db` |

Check it on one DSE node before the upgrade: `ls <data_dir>/<keyspace>/<table>-*/ | grep SAI` on an SAI-indexed
table shows one of the two name patterns. Every node of the cluster runs the same DSE release before the first
upgrade.

**How.** On each node, while installing HCD 2.0 and before its first start:

1. Add this line to `conf/jvm-server.options` of the HCD 2.0 installation (the property name says "latest" but it
   sets the version written for new index files):
   ```
   -Dcassandra.sai.latest.version=aa
   ```
   (`ca` for DSE 6.9). If the installation passes JVM flags through `JVM_EXTRA_OPTS` instead, add it there.
2. After the start, check the JVM runs with it: `ps -ef | grep -o 'cassandra.sai.latest.version=[a-z]*'` prints
   the pinned value.
3. After the first flush of an SAI-indexed table on that node (`nodetool flush <keyspace> <table>` is fine), the new
   sstable's index files have the DSE name pattern of the table above, not `SAI+ec+`.

**Enforced.** In `internode_compatibility_mode: DSE_6` the node refuses to start when the pin is missing, differs
from the version of the DSE release stored in its `nodes/local` and saved peers, or (no release stored) is anything
other than `aa` or `ca`. It also refuses when `cassandra.sai.version.selector.class` is set, or when the stored
releases belong to more than one DSE version. Every refusal starts with `internode_compatibility_mode DSE_6 refused:`
and names the line to add, for example:
```
internode_compatibility_mode DSE_6 refused: the SAI on-disk version is not pinned (cassandra.sai.latest.version is not set, so this node writes version ec) but the cluster ran DSE 6.8 (4.0.0.6865 of this node in nodes/local, ...), which writes SAI version aa. Add -Dcassandra.sai.latest.version=aa to conf/jvm-server.options (or JVM_EXTRA_OPTS) and restart; ...
```
When the check passes, `system.log` shows `DSE 6 compatibility mode: SAI on-disk version pinned to aa
(cassandra.sai.latest.version), derived from DSE 6.8 (...)` and `nodetool compatstatus` shows the line
`SAI version pinned : aa, derived from DSE 6.8 (...)`. `-Dcassandra.internode_compatibility_mode.ignore_sai_version_pin=true`
lets a node start despite the check, with a warning at every start; use it for one start only (for example a peer
row that still holds the release of a node since upgraded and down since, after checking the pin by hand) and remove
it afterwards.

**How long.** Keep the pin on every upgraded node until the flag drop: after that no node goes back to DSE. Remove
the line during the flag-drop rolling restart (or later, with any rolling restart). Index files written with the pin
stay readable; new files are written in the default format from then on. No index rebuild is needed.

**If a node ran without the pin.** Do not delete index files by hand: DSE lists the leftover `SAI+ec+` files in the
sstable's `TOC.txt`. Before a rollback, expect DSE to rebuild those indexes at startup (the log shows `Submitting
N parallel initial index builds`); SAI queries on that node are incomplete until the build finishes. If the node
stays on HCD 2.0, add the pin and restart it; files already written in `ec` remain readable by HCD 2.0.

**Lab evidence (DSE 6.8.65, 2026-09-28).** With the pin: rows written through the upgraded node and flushed there
(index files `bb-2-bti-SAI_t_v_sai_*`, written at 05:34:07), then the node rolled back: DSE started at 05:34:43,
left the files untouched, and index queries at CONSISTENCY ALL returned the rows. Without it (control, `ec`): DSE
ignored the `SAI+ec+` files, logged `Submitting 1 parallel initial index builds over 1 total sstables`, wrote its
own `aa` files next to them and kept both sets in `TOC.txt`.

## 3. Per node

### 3a. Preflight, before every node (stop on any deviation)

- P0. Run `dsepreflight` on the next node, as in §1 item 0. No blocking finding is allowed; in the mixed phase,
  LIVE_SCHEMA (two schema versions) and UPGRADED_PEERS are expected.
- P1. `nodetool status` on every node: every node `UN`.
- P2. `nodetool describecluster` on every node: one schema version before the first upgrade; in the mixed phase
  exactly two, one listing only DSE nodes and one listing only upgraded nodes.
- P3. `dse -v` gives the same release on every DSE node.
- P4. `nodetool nodesyncservice status` says `The NodeSync service is not running`, and DSE's `cassandra.yaml` has
  `enabled: false` under `nodesync:`.
- P5. `find <data_dir> -name '*-Data.db' -not -path '*/snapshots/*' -not -path '*/backups/*' | grep -- '-big-'`
  prints nothing; otherwise run `nodetool upgradesstables` on DSE first.
- P6. `nodetool compactionstats` shows no Validation or Anticompaction, and `nodetool netstats` says
  `Not sending any streams`.
- P7. `nodetool compatstatus` on every upgraded node: `Internode compatibility mode : DSE_6`, `SAI version pinned : aa`
  (6.8) or `ca` (6.9), one `<ip>:7000  11  (pre-4.0 dialect)` line per DSE node; no `*-v*.hints` file in its hints
  directory.
- P8. Every driver pins native protocol V4.
- P9. The application's monitoring is green: no failed request, no wrong read; the DSE schema version (`nodetool
  describecluster` on a DSE node) is the one written down before the first node (section 1 item 0), and no upgraded
  node shows a `schema push (ignored)` line in `nodetool compatstatus` (section 0).
- A DSE node restarted during the mixed phase sees two schema versions; that is expected.

### 3b. The node itself

**Batches, before step 0.** With cqlsh connected to this node: `SELECT id, toTimestamp(id), version FROM
system.batches;` must show no row older than about two minutes (rows of batches in flight come and go; if older ones
stay, run `nodetool replaybatchlog` if DSE's nodetool has it, otherwise wait, and check again). Rows from other
coordinators can still arrive until the drain; HCD 2.0 replays any it finds (section 1, build requirement; section 6
if one cannot be decoded). Do this before step 1, so that the snapshot holds as few batches as possible (section 4
step 0 says why any left are harmless).

0. `nodetool disablebinary`, then wait 15 s (longer than `hints_flush_period`). List `<hints_dir>/*-v*.hints` and map
   the host id at the start of each name with `nodetool status`: files for DSE nodes — wait until they disappear
   (`Finished hinted handoff of file`); files for a host id not in the ring — stop; files for upgraded nodes — leave
   them for step 3b (DSE keeps them open: `nodetool truncatehints` cannot remove them). If you stop here, run
   `nodetool enablebinary`.

1. `nodetool flush`, then `nodetool snapshot -t pre-cc5-<UTC timestamp>` (the rollback restores `system` and
   `system_schema` from it); copy `cassandra.yaml`, `dse.yaml`, `cassandra-rackdc.properties` aside.
2. DSE's hints for other nodes delivered (no `*-v*.hints` file left in the hints directory), then `nodetool drain`,
   check that it succeeded (it exits 0 and `system.log` shows `DRAINED`), and stop DSE.
3. Make sure DSE cannot start on this node again: `systemctl disable dse`, then create
   `/etc/systemd/system/dse.service.d/hcd-upgraded.conf` containing
   ```
   [Unit]
   RefuseManualStart=yes
   ```
   and run `systemctl daemon-reload`; `systemctl start dse` must now answer `Operation refused`. DSE must never
   start on a node that runs HCD 2.0: it refuses HCD 2.0's commit log (`Unsupported commit log version 7`) and the
   two processes would share the data directories. (`systemctl mask dse` fails when the unit file lives in
   `/etc/systemd/system`, as with tarball installs; the drop-in works for any install.) Install HCD 2.0; carry the node's settings; set `internode_compatibility_mode: DSE_6`, the trie `bb` sstable
   format with numeric sstable generations, the node's data, commit log, hints and metadata directories; keep
   `paxos_variant: v1` (the default; in `DSE_6` the node refuses any other variant, section 6); add the SAI pin (section
   2).
3b. Do not delete DSE's hints files: HCD 2.0 converts them at its first start (step 4) and delivers them, to upgraded
   and DSE nodes alike. Hints for a host id no longer in the ring, for a table that no longer exists or past their
   expiry are dropped and counted.
4. Start it. If it held DSE hints files, expect `DSE 6 compatibility mode: converting N hints file(s) written by
   DataStax Enterprise 6 ...`, one `converted the hints file ...` line per file and a summary ending `0 left in place
   after a failure; H hint(s) converted, D dropped (0 for a host not in the ring, 0 for an unknown table, E expired)`,
   and no WARN or ERROR of `DseHintsConverter` (read `system.log` and any `system.log.*.zip` rotated since the upgrade
   started; HCD 2.0 logs in UTC). No `<host id>-<ts>-v<N>.hints` file may be left (`-Statistics.hints` companions hold
   no hint). An `unable to convert the hints file` WARN keeps that file and retries at the next start (P7 then fails
   until it is resolved). Hints dropped for a host not in the ring or an unknown table are lost writes: repair the
   affected tables. Within about a minute the node logs `Finished hinted handoff of file <host id>-<ts>-2.hints to
   endpoint /<peer>` for each target that is up. Then expect in its `system.log`: `DSE 6 compatibility mode: [...] stored with a DSE 6 release (4.0.0.<build>);
   connecting to them with the pre-4.0 handshake at version 11`, then `Identified /<ip> as a DSE 6 node`. Check
   `nodetool status` (all `UN`) on this node and on a DSE node, and `nodetool compatstatus` (DSE peers at 11). No
   ERROR `Batch <id> of system.batches, … cannot be decoded` may appear (section 6).
5. Expected on DSE nodes, once per reconnection: `WARN ... Seed gossip version is 11; will not connect with that
   version`. Not expected: `ERROR ... Unexpected error while negotiating internode protocol handshake` — report it.
6. After a DSE node restarts, an upgraded node can show it `DN` for a few seconds after it is NORMAL; `system.log`
   then shows `answered the echo request sent again ... marking it up`. A DSE node that stays `DN` on an upgraded
   node while `nodetool gossipinfo` shows it NORMAL with a growing heartbeat is not expected: collect `debug.log` of
   both nodes. Disable NodeSync on the restarted DSE node again (section 1).
6b. On a DSE node: `nodetool gossipinfo` shows the upgraded node with `DSE_GOSSIP_STATE ... "dse_version":"6.8.1"`;
   `system.log` shows one `Detected DSE version downgrade of a node to DSE version 6.8.1` WARN when the first upgraded
   node appears (expected; none while another upgraded node already runs: the lowest DSE version that node sees does
   not change), and `Endpoint grouping range read will be disabled` (expected). Do not wait for the second line: in
   the 6.9.26 labs (A39, A41) it appeared at the first switch on both DSE nodes within half a second of each other,
   minutes after the upgraded node came up; in A41 that was right when the first DSE-coordinated SAI queries started,
   and those queries passed, with no `Cannot write message … to legacy node` line on the DSE nodes. After a rollback
   and a re-upgrade it came within a second of the gossip event. Whether it waits for the first SAI query is left to a
   later collector round. `SELECT peer, dse_version FROM system.peers` shows 6.8.1 for the upgraded node. Drivers
   that read `system.peers` through a DSE node see that node as DSE 6.8.1; keep them pinned to protocol V4. If 6.8.1
   cannot be used, start the upgraded nodes with `-Dcassandra.internode_compatibility_mode.dse_version=none` and every
   DSE node with `-Ddse.disable_endpoint_group_range_reads=true` (rolling restart), otherwise SAI queries coordinated by
   DSE fail.
7. Gate before the next node: P1 and P2 on every node; table counts at ALL; P7 on the new node with one line at 11
   per remaining DSE node; no `Unexpected error while negotiating internode protocol handshake` on any DSE node since
   step 0; monitoring green, with only this node briefly unavailable. Wait at least one minute before the next node.

**Starting an upgraded node while other replicas are down.** It reads DSE's access controls from `system_auth` at the
authorizer's consistency level (`auth_read_consistency_level`, LOCAL_QUORUM by default) and waits up to
`dse_restrictions_check_wait_seconds` (120 s) before refusing to start. In a whole-cluster restart start the nodes
together. A node that must start alone may be started once with
`-Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true`; remove it at the next restart.
*(several data centers: not validated, stage 14)*: with `system_auth` on `SimpleStrategy` its replicas need not be in
the node's data center, so the LOCAL_QUORUM read can be unavailable and the node then refuses to start after the wait;
stage 14 checks it, and whether to require `NetworkTopologyStrategy` for `system_auth` in every data center.

**Seeds** (precaution, not validated). The labs list every node as a seed, so no DSE node has yet started, after a
restart or a rollback, while every seed it lists other than itself runs HCD 2.0; it then gathers the cluster state
from upgraded seeds only (the shadow round), which is not tested. Q42 restarts one DSE node in that state (its own
address still listed as a seed); a rollback in that state and a node that is not a seed itself are left to a later
round. Do not change seed lists during the mixed phase and, where possible, upgrade the seed nodes last, so that a DSE
node that restarts still finds a DSE seed. A DSE node that does not finish starting because it cannot gossip with its
seeds: report it and keep it stopped. *(several data centers: not validated, stage 14)*: a data center whose seeds are
all upgraded while its other nodes run DSE.

**Expected load during the mixed phase.** DSE nodes keep asking upgraded nodes for their schema; upgraded nodes
answer with no schema and count it in `nodetool compatstatus` (`schema pull (answered with no schema)`). DSE 6.9
asks far more often than 6.8 (thousands per hour in the lab: DSE 6.9 schedules a new pull at every gossip event
for a peer with another schema version); each pull is cheap and logged at DEBUG only, but the total grows with the
number of DSE nodes times the number of upgraded nodes. Upgrade large clusters without long pauses between nodes. DSE also keeps the hints it holds
for upgraded nodes (it sends hints only to peers with its own schema version) until that DSE node is itself
upgraded: its first HCD 2.0 start converts and delivers them.

**Hints to DSE nodes.** On each upgraded node, watch `system.log` for `DSE 6 compatibility mode: hints not
acknowledged by DSE 6 node <node>: <n> in file <file>`. Once, after a DSE node restart or overload, it is harmless:
the file is sent again. Repeating for the same file means that DSE node drops a hint in it and the hints behind it
wait until they expire: run `nodetool truncatehints <ip>` on the upgraded node; the repair after the flag drop brings
the writes.

**Map-entry range predicates** (`map_col['key'] > ...`) are refused while DSE replicas remain, although DSE accepts
them; `=` on map entries works.

**Reads during the mixed phase.** A filtered read above CL ONE that involves a DSE replica can miss a row whose
matching values were written to different replicas by separate partial updates, as on DSE itself.

**Serial reads under contention.** An upgraded node can answer a contended `SERIAL` or `LOCAL_SERIAL` read with a
`WriteTimeout` (write type `CAS`) where DSE answered a `ReadTimeout`: a known limitation, see section 0.

## 4. Rolling a node back to DSE

**First drain this node's hints.** The rollback deletes HCD 2.0's hints files, which DSE cannot read; they include
the hints converted from DSE's own files at the upgrade, so any left would be lost.
0. Before closing the client port, with cqlsh connected to this node: `SELECT id, toTimestamp(id), version FROM
   system.batches;` must show no row older than about two minutes (if older ones stay, `nodetool replaybatchlog` and
   check again): the restore below replaces `system.batches` with the snapshot's, so a batch left there is lost to DSE
   (it stays in the `system` directory moved aside), and the snapshot's own batches come back and are replayed again
   by DSE (harmless: same writes, and batches older than `gc_grace_seconds` are skipped). A batch kept because it
   cannot be decoded (section 6): save it and delete it first; its writes return only with a repair (a DSE-written
   batch, version 256 or more, might be inserted back after DSE starts so that DSE replays it: not tested).
1. `nodetool disablebinary`, then wait 15 s for the hint buffers to be flushed.
2. Repeat every 10 s, for up to 10 minutes, until `nodetool listpendinghints` prints `This node does not have any
   pending hints` **and** no `<host id>-<ts>-<n>.hints` file (numeric version, `-2` with `HCD_1`) is left in the hints
   directory. `listpendinghints` does not count the file HCD 2.0 keeps open for a node that is down, so count the files.
3. If files remain: for a target that is down, start it; for a DSE target that is up, look for the WARN `hints not
   acknowledged by DSE 6 node` (`nodetool truncatehints <address>` gives up its hints, a repair of the affected tables
   brings their writes); a dispatch paused with `nodetool pausehandoff` is not shown by nodetool: run `nodetool
   resumehandoff`. To give up every hint left (targets down for good, host ids not in the ring), accept that their
   writes return only with a repair, then continue.
4. Then drain, check the drain succeeded, and stop HCD 2.0. If a hints file appears after the stop, start HCD 2.0
   again and repeat from step 1.

**Then complete the node's open Paxos rounds, before DSE starts** (lab M5, 2026-10-03). The restore below replaces
`system.paxos` with the pre-upgrade snapshot. Two LWT anomalies follow if a round is left open: a value accepted by a
quorum that included this node, but not committed, can be lost; and a proposal accepted before the upgrade by this
node but never by a quorum can come back and overwrite a newer committed value, once a quorum forms from this node and
a replica that missed the later commits. A serial read through another node completes or supersedes such a round. A
serial read before the stop is not enough: it does not cover the snapshot, and new rounds can still reach the node
until it is drained.
5. With HCD 2.0 stopped after a successful drain and DSE not yet started, as root or as the DSE user, run the
   preflight tool of a tarball of `c0a51a67db` or later (section 1) in its rollback mode:
   ```
   JAVA_HOME=<jdk17> <hcd>/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql --json /tmp/paxos-$(hostname).json
   ```
   It finds DSE's files as in section 1 item 0 (package under `/etc/dse`, tarball under `DSE_HOME`, `/opt/dse` or
   `/usr/share/dse`); otherwise pass `--conf-dir`, `--cassandra-yaml`, `--dse-home`, `--dse-yaml`, `--rackdc`,
   `--data-dir` or `--metadata-dir` (`--commitlog-dir`, `--hints-dir` and the `--nodetool` options are refused in this
   mode). It reads, each sstable on its own, the `system.paxos` sstables of the data directories and of the
   `pre-cc5-<timestamp>` snapshot (if there are several, pass `--snapshot pre-cc5-<timestamp>` with the full name of
   the snapshot taken at this node's last upgrade, the newest, which is the one the restore below uses; there are
   always several after an earlier rollback and re-upgrade of the node, because the restore keeps the snapshot), and
   lists the partitions with an open round: `proposal_ballot` set, and `most_recent_commit_at` absent or older
   (compared by time-UUID timestamp), empty proposals included. HCD 2.0's serial reads and LWTs that did not apply
   leave empty proposals that are never committed, so most LWT partitions the node served in the last
   `gc_grace_seconds` are listed; they are read too: one of them may be all that keeps a future quorum from replaying
   a proposal a minority accepted earlier, which would make a never-acknowledged write appear after a serial read
   reported it absent. Run on the lab at M5b (2026-10-04, 6.8.65) with umbrella `c47d5594b0`, before the `--paxos-dir`
   fix, and only on the out-of-order path (after the restore, with `--paxos-dir`): 94 partitions listed, and the reads
   of step 6 through a DSE coordinator completed the rounds a quorum had accepted. Run with `c0a51a67db` on DSE 6.9.26
   at the collector's M5 (A41, 2026-10-05), again on the out-of-order path: `READS_LISTED`, three open rounds, their
   reads through a DSE node succeeded. The path of this step (before the restore) and a `--paxos-dir` naming a parent
   directory, which it now reports as a problem, are still to run.
   Exit 2 is a usage error, no snapshot or several snapshots without `--snapshot`, no readable schema, or an
   inspection failure: fix and run again. Exit 0: go to step 6. Exit 1: read the report, then run the tool again with
   the options it names, until only entries that need a decision are left; each run rewrites both files, so step 6
   uses the files of the last run:
   * *(several data centers: not validated, stage 14)* a keyspace with replicas outside this node's data center gets
     no read until you pass `--serial-consistency <keyspace>=SERIAL` or `--serial-consistency <keyspace>=LOCAL_SERIAL`
     (`*=<level>` for every keyspace not named), the level the application uses; never read at the other level: a
     serial read at the wrong level can itself replay an old proposal over a newer committed value;
   * an unknown data center: pass `--dc <name>`; a keyspace with no replica in this node's data center (or none at
     all) although the node holds its Paxos state means the replication or the data center is wrong: check them;
   * `system` looks restored: if the restore below already ran (out of order), pass `--paxos-dir
     <quarantine>/system/paxos-<id>` (`<quarantine>` is the directory the restore moved a data directory's `system`
     into; pass the table directory itself, holding HCD 2.0's `*-Data.db` files, never `<quarantine>` or
     `<quarantine>/system`) for each data directory whose quarantined `system/paxos-<id>` holds `*-Data.db` files
     (check with `ls`; each flush or compaction of `system.paxos` writes to one data directory, so some may hold
     none); the tool reads only the directories given, reports one with no `system.paxos` sstable as a problem (exit
     1) and, when it finds one, names the `paxos-<id>` directory to pass instead. Make sure the snapshot is still at
     `<data dir>/system/paxos-<id>/snapshots/pre-cc5-<timestamp>` (the tool looks for it only there). If the restore
     did not run (HCD 2.0 wrote no `system.paxos` sstable on this node), pass `--not-restored`. `system` looks partly
     restored: a restore in progress or interrupted (finish it and pass `--paxos-dir`), or snapshot sstables HCD 2.0
     dropped as fully expired without writing any (pass `--not-restored`). Check that every directory passed has its
     own line, with its sstable count, under `system.paxos directories read:` in the report. If no quarantined
     `system/paxos-<id>` holds a `*-Data.db` file (confirm with `ls`), pass each of them: the only problems left must
     be one per data directory, each saying that its `<quarantine>/system/paxos-<id>` holds no system.paxos sstable and that this problem
     needs no other action, and no other problem. The tool's text says the problem "needs no other action when it is
     the only problem in the report" (one data directory), or when the only other problems are "the same problem (an
     empty quarantined system/paxos-<id>) for the other data directory" (or "for each of the other N data
     directories"); if fewer or more empty directories are passed than there are data directories, it adds that
     count. Then the node had no Paxos state at the drain, and the exit 1 is accepted. An empty one passed together
     with a `--paxos-dir` that holds sstables is reported with "drop this --paxos-dir": drop it;
   * a round that cannot be protected (replication factor 1, below) keeps exit 1: accept that its Paxos state is lost
     at the rollback, or do not roll back;
   * a read marked to check (`-- CHECK` in the file): the tool could not apply the replication rules (step 6); apply
     them by hand and keep or drop the read;
   * an sstable the tool cannot read, or a partition to handle by hand (the report says why; a table in no schema was
     dropped and needs no read): use HCD 2.0's `tools/bin/sstabledump` on that sstable. A row is open when
     `proposal_ballot` is set (not deleted) and `most_recent_commit_at` is absent or older, comparing the 60-bit
     timestamps of the time UUIDs (for example Python's `uuid.UUID(<ballot>).time`), never their text; a row with
     neither holds only a promise. `cf_id` is the table (`system_schema.tables.id`) and `row_key` the serialized
     partition key: for a single-column key, the column type's own encoding, usable as is for native types (`WHERE id
     = blobAsInt(0x0000000a)`; frozen collections, tuples and UDTs need a literal); for a composite key, each
     component as a 2-byte length, its bytes, then a 0x00 byte. Put the reads found this way in a separate file per
     serial consistency, chosen as in the first bullet and filtered by the replication rules of step 6, and run them
     in step 6 with the tool's files (each run of the tool rewrites its own files).
6. Run `/tmp/paxos-reads.cql` (the SERIAL reads) through another node, and `/tmp/paxos-reads-local-serial.cql` (the
   LOCAL_SERIAL reads) *(several data centers: not validated, stage 14)* through another node of this node's data
   center, in both cases a DSE node while one exists (the lab validated a DSE coordinator only): `cqlsh <node> -f
   <file>`, as a role with `SELECT` on the tables, with every other replica up. `cqlsh -f` goes on after a failed
   statement: check its output for errors (Unavailable, timeouts, `CasWriteUnknownResult`) and run the failed reads
   again until every read has succeeded; do not start DSE before. A file starting with `-- INCOMPLETE:` (partitions
   left out, reads to check or problems; see the report) or `-- NOTE:` (nothing left out here; the other file or the
   report needs attention) belongs to a run that exited 1: handle the report as in step 5; after an exit 1 accepted in
   step 5, run the files of that run. A read that returns `(0 rows)` has succeeded: partitions without a row (empty
   proposals) are listed too. The replication rules the tool applies: no read is needed where every quorum used on the
   table includes all the other replicas (a total replication factor of 2 for tables written at `SERIAL`, a local one
   of 2 for tables written at `LOCAL_SERIAL`, *(several data centers: not validated, stage 14)*); a total replication
   factor of 1, or a local one of 1 for tables written at `LOCAL_SERIAL`, cannot be protected: the node is the whole
   quorum, so the Paxos state of its upgrade is lost at the rollback and an open snapshot proposal can replay over
   newer data.

Then move HCD 2.0's `system` and `system_schema` directories of each data directory aside, into a directory of their
own per data directory, keeping their names (`<quarantine>/system` and `<quarantine>/system_schema`: the tool of step
5 reads `system.paxos` only from a `<...>/system/paxos-<id>` layout; keep them until DSE runs), and restore them from
the `pre-cc5-<timestamp>` snapshot taken at this node's last upgrade (the newest; the one step 5 read), keeping the
snapshot in the restored table directories (HCD 2.0 writes and compacts DSE's own files there); remove the files HCD
2.0 left (`commitlog/*.log.replayed`, its hints `*-2.hints`, `*-2.crc32`, `*-2-Statistics.hints`, `saved_caches/*`,
`data/system/_paxos_repair_state/`, `metadata/nodes/.imported-by-cc5-*`, `metadata/nodes/.cc5-import-marker.tmp`,
`dse-peers-seen`, `dse-peers-seen.tmp`); keep the `bb` sstables, DSE's own hints, `nodes/local` and `nodes/peers`;
restore DSE's configuration; remove `/etc/systemd/system/dse.service.d/hcd-upgraded.conf`, run `systemctl
daemon-reload && systemctl enable dse` and start DSE. Materialized views: rebuild them on that node (DSE reads view
rows written by HCD 2.0 as dead). SAI: nothing to do if the version was pinned (section 2). Batchlog entries left at
the stop are lost to DSE (step 0 makes sure there are none), and LWT rounds that never reached a quorum are lost.
Restoring `system` also restores `system.paxos`, completely: no row HCD 2.0 wrote survives, and DSE reads the rest
without error; steps 5 and 6 above prevent the two anomalies seen at M5 (not tested: lost promises, an HCD 2.0
coordinator for the reads, states made by real traffic rather than written into `system.paxos`)
*(several data centers: not validated, stage 14)*.
Keep `metadata/dse-upgrade-in-progress` while the cluster is mixed. Expect DSE to deliver the hints it held for the
node as soon as it runs DSE again. Re-apply NodeSync off and internode compression on the rolled-back node: its
restored `cassandra.yaml` is the backup taken before those settings, if they were set later.

## 5. After the last node: the flag drop

- F1. Refuse unless all of these hold: `systemctl is-active dse` is inactive on every node; P1 passes and there is
  one schema version; on every node `compatstatus` answers with no `(pre-4.0 dialect)` line, no `known from gossip
  only` line and `DSE 6 peers on record : 0`; `grep -v '^#' <metadata_dir>/dse-peers-seen` prints nothing (or the
  file is absent); no `*-v*.hints` file anywhere; monitoring green.
- F2. One node at a time: set `internode_compatibility_mode: NONE` in `cassandra.yaml` and remove
  `-Dcassandra.sai.latest.version=...`; `nodetool disablebinary`, then wait 15 s ("Stopping a node" at the top);
  `nodetool drain`, check that it succeeded (it exits 0 and `system.log` shows `DRAINED`), and stop; delete
  `dse-upgrade-in-progress`, `dse-peers-seen`, `dse-peers-seen.tmp` and `commitlog/*.log.replayed`; start.
  `compatstatus` must say `NONE`, every node `UN`, counts right at ALL, monitoring green. If the start fails: restore
  `cassandra.yaml` and the JVM options, recreate the marker and start with `DSE_6`.
- F3. Every node on `NONE`: run `nodetool repair -full -pr` on each node in turn; it skips `system_distributed`
  (CASSANDRA-9621) and keyspaces with one replica, so also run `nodetool repair -full -pr system_distributed` on each
  node. Mandatory: DSE held back its hints
  for upgraded nodes, and hints that DSE nodes dropped, or that
  expired or were truncated before DSE acknowledged them, never reached them. It must finish within the deadline of
  section 1 item 6.
- F4. For every row of `SELECT role, resource FROM system_auth.role_permissions`, run
  `INSERT INTO system_auth.resource_role_permissons_index (resource, role) VALUES (...)` at QUORUM, then check that
  every pair is present.
- Nodes already restarted in NONE show peers still in `DSE_6` with an `X_11_PADDING` JSON in `nodetool gossipinfo`
  until those peers restart; this is harmless.
- Settings that stay after the flag drop (to change later, one rolling restart each, not part of this procedure):
  `-Dcassandra.trie_index_format_version=bb`, `storage_compatibility_mode: HCD_1` (the CIDR and identity tables appear
  only with the 5.0 storage mode), `paxos_variant: v1`, `uuid_sstable_identifiers_enabled: false`; the
  `metadata/nodes.migrated` directory stays.
- `paxos_variant: v1` is pinned: DSE has no Paxos v2, so exactly `v1` is required for the whole mixed phase (in
  `DSE_6` the node refuses to start, and refuses a runtime change, with any other variant, including
  `v1_without_linearizable_reads_or_rejected_writes`, which would make LWTs non-linearizable against DSE), and it
  stays at least until the largest `gc_grace_seconds` (at the time of the upgrade) of the tables that used LWTs has
  passed since the last DSE node was upgraded: DSE's Paxos state in `system.paxos` expires then. Before that, under v2
  a Paxos repair loses a proposal a DSE coordinator got accepted but not committed. After the flag drop nothing
  enforces the pin: it is this procedure's rule (see also section 3b step 3).
- Schema changes and topology operations are allowed again.

## 6. Troubleshooting

### `Cannot decode system.paxos.<column> of table <id>, row_key 0x<key>`

HCD 2.0 reads the Paxos state DSE wrote (messaging versions 256, 512, 768, 1024, 1280 and 1536). A row stored with any
other version of 256 or more fails the LWTs of its partition with this error, and its Paxos repair too when the
round's ballot carries a serial consistency, until the row expires (DSE wrote it with the TTL of the table's
`gc_grace_seconds`). To remove it sooner, as a superuser connected to each replica in turn (`system.paxos` is local to
each node):

1. Read the write times of the row: `SELECT writetime(in_progress_ballot), writetime(in_progress_read_ballot),
   writetime(proposal_ballot), writetime(proposal_version), writetime(most_recent_commit_at) FROM system.paxos WHERE
   row_key = <key> AND cf_id = <table id>;`
2. Delete that one row above the largest of them: `DELETE FROM system.paxos USING TIMESTAMP <largest + 1> WHERE row_key
   = <key> AND cf_id = <table id>;`. One row per statement; never delete a range of `cf_id` (not supported, not
   tested).
3. During the mixed phase repair is refused: the next serial read or LWT of the partition completes the round. After
   the flag drop, run `nodetool repair --paxos-only <keyspace> <table>`.

Each failed load of Paxos state also logs a suppressed `AssertionError` from `PaxosState.close`; it is a known side
effect of the failure (a double close), not a separate problem.

### `internode_compatibility_mode DSE_6 requires paxos_variant v1, found <variant>`

In `DSE_6` the node starts only with exactly `paxos_variant: v1`. The texts are
`internode_compatibility_mode DSE_6 requires paxos_variant v1, found <variant>: DSE 6 has no Paxos v2` for a v2
variant, and `internode_compatibility_mode DSE_6 requires paxos_variant v1, found
v1_without_linearizable_reads_or_rejected_writes: with it SERIAL and LOCAL_SERIAL reads propose nothing, which breaks
the linearizability of LWTs against the DSE nodes`. Set `paxos_variant: v1` (or remove the line: `v1` is the default)
and start again. A change at runtime (JMX) is refused with `changing paxos_variant to <variant> is refused while the
DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6 …)` and counted by `nodetool compatstatus`; in `NONE`
the same refusal applies to a v2 variant while DSE nodes are still in gossip.

### `Batch <id> of system.batches, stored with messaging version <n>, cannot be decoded`

HCD 2.0 replays the batches DSE left in `system.batches` (versions 768, 1024, 1280 and 1536 with DSE's 6.8 layout, 256
and 512 with the 3.0 layout). A batch it cannot decode (an unknown version, or bytes that do not decode) is kept in
the batchlog, never replayed and never deleted, and does not block the other batches: the node logs this ERROR for it
once per start (`… stored without a messaging version, cannot be decoded …` for a row with no version), and every 10
minutes a WARN `<k> batches of system.batches cannot be decoded and are kept in the batchlog, not replayed: …`. The
batch's mutations may be missing on some replicas. To drop it, as a superuser and as the ERROR says: save it (`SELECT
mutations, version FROM system.batches WHERE id = <id>` with cqlsh connected to that node), delete it on that node
(`DELETE FROM system.batches WHERE id = <id>`), and repair the tables it names once the upgrade is finished (repair is
refused during the mixed phase). A batch older than the `gc_grace_seconds` of its tables would not be replayed even if
it could be decoded. Facts: DSE 6.9.26's version 1536 is from DSE's source (A39 Q39.08); the 6.8 value and the layout
are inferred from `system.paxos`; no row has been captured (Q40.04).
