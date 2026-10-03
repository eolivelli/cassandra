# Runbook (draft): in-place upgrade from DSE 6.8/6.9 to HCD 2.0

Status: **draft**, started 2026-09-28. Stage 12 of `plan/stages.md` turns it into the full runbook. Every
procedure here is written for an operator working by hand on production nodes; the lab playbooks
(`lab/ansible/playbooks/`) only automate the same steps for tests. Each section says what to do, how to
check it worked, and what goes wrong otherwise. Read `SECURITY.md` first: it is the first section of the
final runbook.

Words used below: *DSE node* = a node still running DSE 6.8/6.9; *upgraded node* = a node running HCD 2.0
(`main-5.0`) with `internode_compatibility_mode: DSE_6`; *mixed phase* = from the first node upgraded until
the last node restarts with `internode_compatibility_mode: NONE` (the *flag drop*).

## 0. Known limitations

* **Encrypted (TDE) tables are not supported yet.** The `main-5.0` code line (HCD 2.0) has known open TDE bugs, so
  the upgrade of a cluster with TDE tables cannot be tested until they are fixed. Until then this procedure applies
  only to clusters without TDE tables; check on a DSE node that no table uses the `Encryptor` compression class
  (`SELECT keyspace_name, table_name, compression FROM system_schema.tables;`).

* **TDE support is a follow-up**, to be added once the TDE work on `main-5.0` is done; until then the preflight tool
  blocks a node with TDE enabled.

## 1. Before the first node

**Build requirement.** The HCD 2.0 build must read the Paxos state DSE leaves in `system.paxos`: build
`dse-to-cc5-integration` at `1c3056b3ae` or later. With an older build, LWTs fail on partitions that took an LWT while
any of their replicas ran DSE, within `gc_grace_seconds` (found at lab M4, 2026-10-03).

0. **Run the preflight inspection on every DSE node.** Unpack the HCD 2.0 tarball anywhere on the node (for example
   `/tmp/hcd`) without installing it; give it a JDK 17 if the node has none (unpack one and set `JAVA_HOME` for the
   tool only). On a running node, first run `nodetool flush system_schema && nodetool flush system_auth` (one keyspace per command: nodetool reads a
   second argument as a table). Then, as root or as the DSE
   user:
   ```
   JAVA_HOME=<jdk17> /tmp/hcd/tools/bin/dsepreflight --nodetool <dse home>/bin/nodetool --json /tmp/preflight-$(hostname).json
   ```
   Add `--nodetool-arg=-u --nodetool-arg=<user> --nodetool-arg=-pw --nodetool-arg=<password>` if JMX needs credentials.
   Package installations are found under `/etc/dse`, tarball installations under `/opt/dse` or `DSE_HOME`; otherwise
   pass `--conf-dir`, `--dse-yaml`, `--dse-home` or the directory options. The tool only reads the node's files. It
   exits 1 on a blocking finding, 0 when the node can be upgraded (warnings included) and 2 when it could not inspect
   the node. Collect every node's JSON report into one directory and run `dsepreflight --aggregate <directory>` with
   the same build: it exits 1 unless every report is ready and the cluster runs one DSE release, one schema version
   and one tool build, with a report for every DSE node listed in any `nodes/peers`. Do not start the upgrade while
   any node or the aggregate reports a blocking finding; resolve each with the "What to do" line it prints (items 1 to
   5 below are what the tool checks). Read every warning, in particular lone UPDATE/TRUNCATE grants, proxy grants
   (applications must stop using proxy login), pending hints, and the snitch and security classes to carry. A table whose sstables lack a `TOC.txt` file is reported as a **warning only**: find out why (an
   interrupted copy or restore) before upgrading that node. Keep each
   node's report: its "Settings to carry" and "SAI on-disk version to pin" are the input to §2 and §3b step 3.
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
   never reaches upgraded nodes.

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
- P9. The application's monitoring is green: no failed request, no wrong read, the DSE schema version unchanged.
- A DSE node restarted during the mixed phase sees two schema versions; that is expected.

### 3b. The node itself

0. `nodetool disablebinary`, then wait 15 s (longer than `hints_flush_period`). List `<hints_dir>/*-v*.hints` and map
   the host id at the start of each name with `nodetool status`: files for DSE nodes — wait until they disappear
   (`Finished hinted handoff of file`); files for a host id not in the ring — stop; files for upgraded nodes — leave
   them for step 3b (DSE keeps them open: `nodetool truncatehints` cannot remove them). If you stop here, run
   `nodetool enablebinary`.

1. `nodetool flush`, then `nodetool snapshot -t pre-cc5-<UTC timestamp>` (the rollback restores `system` and
   `system_schema` from it); copy `cassandra.yaml`, `dse.yaml`, `cassandra-rackdc.properties` aside.
2. DSE's hints for other nodes delivered (no `*-v*.hints` file left in the hints directory), then `nodetool drain`
   and stop DSE.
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
   `nodetool status` (all `UN`) on this node and on a DSE node, and `nodetool compatstatus` (DSE peers at 11).
5. Expected on DSE nodes, once per reconnection: `WARN ... Seed gossip version is 11; will not connect with that
   version`. Not expected: `ERROR ... Unexpected error while negotiating internode protocol handshake` — report it.
6. After a DSE node restarts, an upgraded node can show it `DN` for a few seconds after it is NORMAL; `system.log`
   then shows `answered the echo request sent again ... marking it up`. A DSE node that stays `DN` on an upgraded
   node while `nodetool gossipinfo` shows it NORMAL with a growing heartbeat is not expected: collect `debug.log` of
   both nodes. Disable NodeSync on the restarted DSE node again (section 1).
6b. On a DSE node: `nodetool gossipinfo` shows the upgraded node with `DSE_GOSSIP_STATE ... "dse_version":"6.8.1"`;
   `system.log` shows `Endpoint grouping range read will be disabled` and one `Detected DSE version downgrade of a node
   to DSE version 6.8.1` WARN (both expected); `SELECT peer, dse_version FROM system.peers` shows 6.8.1 for it. Drivers
   that read `system.peers` through a DSE node see that node as DSE 6.8.1; keep them pinned to protocol V4. If 6.8.1
   cannot be used, start the upgraded nodes with `-Dcassandra.internode_compatibility_mode.dse_version=none` and every
   DSE node with `-Ddse.disable_endpoint_group_range_reads=true` (rolling restart), otherwise SAI queries coordinated by
   DSE fail.
7. Gate before the next node: P1 and P2 on every node; table counts at ALL; P7 on the new node with one line at 11
   per remaining DSE node; no `Unexpected error while negotiating internode protocol handshake` on any DSE node since
   step 0; monitoring green, with only this node briefly unavailable. Wait at least one minute before the next node.

**Starting an upgraded node while other replicas are down.** It reads DSE's access controls from `system_auth` at
LOCAL_QUORUM and waits up to `dse_restrictions_check_wait_seconds` (120 s) before refusing to start. In a
whole-cluster restart start the nodes together. A node that must start alone may be started once with
`-Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true`; remove it at the next restart.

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

## 4. Rolling a node back to DSE

**First drain this node's hints.** The rollback deletes HCD 2.0's hints files, which DSE cannot read; they include
the hints converted from DSE's own files at the upgrade, so any left would be lost.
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
5. With HCD 2.0 stopped after a successful drain and DSE not yet started, run from HCD 2.0's tarball
   `tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql --json /tmp/paxos-$(hostname).json` (add DSE's
   layout options if DSE's `cassandra.yaml` is not in `/etc/dse/cassandra`). It reads, each sstable on its own, the
   `system.paxos` sstables of the data directories and of the `pre-cc5-<timestamp>` snapshot (`--snapshot <tag>` if
   there are several), and lists the partitions with an open round: `proposal_ballot` set and newer than
   `most_recent_commit_at` (compared by time-UUID timestamp), empty proposals included. HCD 2.0's serial reads and
   LWTs that did not apply leave empty proposals that are never committed, so most LWT partitions the node served in
   the last `gc_grace_seconds` are listed; they are read too: one of them may be all that keeps a future quorum from
   replaying a proposal a minority accepted earlier, which would make a never-acknowledged write appear after a serial
   read reported it absent. If `system` was already restored, pass `--paxos-dir <quarantine>/system/paxos-<id>` with
   the directory HCD 2.0's sstables were moved to. If the tool says `system` looks restored but it was not (HCD 2.0
   wrote no `system.paxos` sstable on this node), pass `--not-restored`. Where a keyspace has replicas outside this
   node's data center, the tool lists no read for it until you pass `--serial-consistency <keyspace>=SERIAL` or
   `=LOCAL_SERIAL`, the level the application uses (`*=` for all other keyspaces): never read at the other level, a
   serial read at the wrong level can itself replay an old proposal over a newer committed value. Exit 0: go to step 6
   with the files it wrote. Exit 1: read the report; it lists rounds that cannot be protected, partitions to decide or
   to read by hand, and problems; resolve them before DSE starts.
6. Run `/tmp/paxos-reads.cql` (the SERIAL reads) through another node, a DSE node while one exists (the lab validated
   a DSE coordinator only), and `/tmp/paxos-reads-local-serial.cql` (the LOCAL_SERIAL reads; not tested, the lab
   has one data center) through another node of this node's data center: `cqlsh <node> -f <file>`, as a role with
   `SELECT` on the tables, with every other replica up. Run each file again until no statement fails (Unavailable,
   timeouts, `CasWriteUnknownResult`); do not start DSE before every read has succeeded. A file starting with `--
   INCOMPLETE:` leaves partitions out (see the report); a `-- CHECK` line marks a read whose replication rules could
   not be applied. The tool applies these rules: no read is needed where every quorum used on the table includes all
   the other replicas (a total replication factor of 2 for tables written at `SERIAL`, a local one of 2 for tables
   written at `LOCAL_SERIAL`); a total replication factor of 1, or a local one of 1 for tables written at
   `LOCAL_SERIAL`, cannot be protected: the node is the whole quorum, so the Paxos state of its upgrade is lost at the
   rollback and an open snapshot proposal can replay over newer data.

Then restore `system` and `system_schema` from the `pre-cc5-<timestamp>` snapshot (HCD 2.0 writes and compacts DSE's
own files there); remove the files HCD 2.0 left (`commitlog/*.log.replayed`, its hints `*-2.hints`, `*-2.crc32`,
`*-2-Statistics.hints`, `saved_caches/*`, `data/system/_paxos_repair_state/`, `metadata/nodes/.imported-by-cc5-*`,
`metadata/nodes/.cc5-import-marker.tmp`, `dse-peers-seen`, `dse-peers-seen.tmp`); keep the `bb` sstables, DSE's own
hints, `nodes/local` and `nodes/peers`; restore DSE's configuration; remove
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf`, run `systemctl daemon-reload && systemctl enable dse` and start
DSE. Materialized views: rebuild them on that node (DSE reads view rows written by HCD 2.0 as dead). SAI: nothing to
do if the version was pinned (section 2). Batchlog entries of the run and LWT rounds that never reached a quorum are
lost: drain first. Restoring `system` also restores `system.paxos`, completely: no row HCD 2.0 wrote survives, and DSE
reads the rest without error; steps 5 and 6 above prevent the two anomalies seen at M5 (not tested: lost promises,
several data centers, an HCD 2.0 coordinator for the reads, states made by real traffic rather than written into
`system.paxos`). Keep `metadata/dse-upgrade-in-progress` while the cluster is mixed. Expect DSE to deliver the hints
it held for the node as soon as it runs DSE again. Re-apply NodeSync off and internode compression on the rolled-back
node: its restored `cassandra.yaml` is the backup taken before those settings, if they were set later.

## 5. After the last node: the flag drop

- F1. Refuse unless all of these hold: `systemctl is-active dse` is inactive on every node; P1 passes and there is
  one schema version; on every node `compatstatus` answers with no `(pre-4.0 dialect)` line, no `known from gossip
  only` line and `DSE 6 peers on record : 0`; `grep -v '^#' <metadata_dir>/dse-peers-seen` prints nothing (or the
  file is absent); no `*-v*.hints` file anywhere; monitoring green.
- F2. One node at a time: set `internode_compatibility_mode: NONE` in `cassandra.yaml` and remove
  `-Dcassandra.sai.latest.version=...`; `nodetool drain` and stop; delete `dse-upgrade-in-progress`, `dse-peers-seen`,
  `dse-peers-seen.tmp` and `commitlog/*.log.replayed`; start (check that the drain succeeded: `nodetool drain` exits
  0 and `system.log` shows `DRAINED`, before stopping). `compatstatus` must say `NONE`, every node `UN`, counts
  right at ALL, monitoring green. If the start fails: restore `cassandra.yaml` and the JVM options, recreate the
  marker and start with `DSE_6`.
- F3. Every node on `NONE`: run `nodetool repair -full -pr` on each node in turn; it skips `system_distributed`
  (CASSANDRA-9621) and keyspaces with one replica, so also run `nodetool repair -full -pr system_distributed` on each
  node. Mandatory: DSE held back its hints
  for upgraded nodes, and hints that DSE nodes dropped, or that
  expired or were truncated before DSE acknowledged them, never reached them.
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
