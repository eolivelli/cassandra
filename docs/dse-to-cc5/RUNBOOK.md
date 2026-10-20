# <a id="header"></a>Runbook: in-place upgrade from DSE 6.8/6.9 to HCD 2.0 (version 2.0)

> **Version 2.0: the same procedure as version 1.2 plus the corrections R-a to R-e; not for production.** Pending the
> upgrade owner's approval; the corrections and the approvals of version 1.2 are in the reference's
> [Header history](RUNBOOK-REFERENCE.md#history). This is the
> operator's text: what to do, how to check it, and when to stop. Each section ends with a "Details" link to
> [`RUNBOOK-REFERENCE.md`](RUNBOOK-REFERENCE.md), the full text of version 1.2 (with R-a to R-e) kept as the reference:
> the lab evidence, the rationale, the edge cases, the source of every fact and the history of each change. Section,
> item, step and check numbers are the same in both files, and HCD 2.0's own messages cite them.

| | |
|---|---|
| From | DataStax Enterprise 6.8 or 6.9 at the latest patch release at the time of the upgrade (DSE 6.8.66 or DSE 6.9.26 as of this version; section 1, "Required DSE release"), DSE core only (the Cassandra workload), one DSE release on every node |
| To | HCD 2.0 (the `main-5.0` code line) with the DSE 6 compatibility mode, `internode_compatibility_mode: DSE_6` |
| Build required | An HCD 2.0 tarball of a build that includes the whole DSE 6 compatibility work as of 2026-10-19, after its sync with the `main-5.0` code line, run on JDK 17 (section 1, "Build requirement"). No lab round has run such a build yet: the validated runs below used earlier builds of this work. |
| Scope | One or more data centers (several validated on DSE 6.9.26 only); racks as tested (below). Clusters without encrypted (TDE) tables and without a KMIP key provider. |

<a id="validated"></a>**Validated** (the header's Validated row, as a matrix; labs of three nodes in three racks, or two
data centers of three nodes, each with a rack of two nodes and a rack of one; earlier builds of this work; details:
[reference](RUNBOOK-REFERENCE.md#validated)):

| DSE release, topology | No internode TLS | `internode_encryption: dc` | `rack` | `all` |
|---|---|---|---|---|
| 6.9.26, one data center | full upgrade, flag drop, rollback with the Paxos steps, NodeSync procedure | mixed phase, one node upgraded | mixed phase, one or two nodes upgraded; rollbacks with and without DSE's legacy TLS port | mixed phase, one node upgraded |
| 6.9.26, two data centers | full upgrade, a rollback, flag drop; writes at `EACH_QUORUM` and `ALL` through every node | one data center upgraded; two rollbacks with the Paxos steps, with and without DSE's legacy TLS port | full upgrade and flag drop, no rollback | full upgrade and flag drop, no rollback |
| 6.8.65, one data center | full upgrade, flag drop, rollback with the Paxos steps | not validated | not validated | mixed phase, one node upgraded |
| 6.8.65, two data centers | development runs only | development runs only | not validated | development runs only |

Also validated on DSE 6.9.26: replica placement for replication factor 1 and 2 in one data center; reads and writes at
`ONE`, `QUORUM`, `ALL`, `LOCAL_QUORUM` and `EACH_QUORUM`, paging, views, LWTs (with the serial-read write timeout of
section 0), counters and batches through DSE and upgraded coordinators of two data centers, with one product in each and
with a data center running both; the preflight aggregate `READY` on six nodes in two data centers; clients at
`LOCAL_QUORUM`/`LOCAL_SERIAL`, `QUORUM`/`SERIAL` and `EACH_QUORUM`/`SERIAL` through the upgrades with no failed request
and no wrong read.

<a id="not-validated"></a>**Not validated** (the header's Not validated row; each also marked where it applies; details:
[reference](RUNBOOK-REFERENCE.md#not-validated)):
- More than three nodes in a data center or six in all; clusters of tens to hundreds of nodes ([section 0](#s0)).
- The rack rule (no lab exercised it); replica placement with replication factor 1 or 2 with several data centers
  (in-JVM tests only).
- Internode TLS on DSE 6.8 beyond the mixed phase with `all` in one data center (one node upgraded, no rollback);
  several data centers on DSE 6.8; DSE 6.8 with the required build; DSE 6.8.66 ([section 0](#s0), [section
  1](#s1-release)).
- On DSE 6.8: the NodeSync procedure of item 6, the flag drop with the clients taken off before each drain, and F3 with
  `system_distributed` ([item 6](#s1-item6), [section 5](#s5)).
- A rollback with `all` on DSE 6.9, and with `rack` across data centers ([section 4](#s4-tls)).
- T2 and the restart gate as written ([section 4](#s4-gate)); the restart of every DSE node after the last rollback as a
  routine step, and with several data centers ([section 4](#s4-last)).
- The repair on DSE and NodeSync after the last rollback, with or without internode TLS ([section 4](#s4-last)).
- Section 1 item 7 on a cluster that already holds roles and data ([item 7](#s1-item7)).
- The `LOCAL_SERIAL` reads of section 4 step 6 through an HCD 2.0 coordinator ([step 6](#s4-step6)).
- DSE's deletions of old view entries in the other data centers ([section 1 item 2](#s1-item2)).
- The echo request sent again to every peer ([section 3b step 6c](#s3b-step6c)).
- The preflight's blocking `INTERNODE_TLS` and `MIXED_STORAGE_PORTS` (unit tests only) ([section 1](#s1-tls69),
  [appendix A.11](#a11)); the `-Dcassandra.ssl_storage_port` part of appendix A.11's check by hand (1) ([A.11](#a11)).
- EC2 snitches, `Ec2MultiRegionSnitch` across regions, `prefer_local` ([item 0](#s1-item0), [step 3](#s3b-step3)).
- A DSE node started, or a rollback, while every seed it lists runs HCD 2.0; a data center down during the mixed phase
  ([Seeds](#s3b-seeds), [section 3](#s3-order-dc)).
- An abandoned upgrade ([section 0](#s0)); the way back after a failed drain ([section 3b](#s3b-wayback)).
- The generator of section 1 item 6 (its statements ran typed out) ([item 6](#s1-item6)).
- How long DSE keeps endpoint grouping on ([step 6b](#s3b-step6b)); the bytes of DSE's `internode_compression: dc`
  framing between data centers; the schema-pull counts per DSE node ([Expected load](#s3b-load)).
- TDE and KMIP: out of scope ([section 0](#s0)).

## <a id="brief"></a>The procedure in brief

An overview for a first reading; follow the numbered sections, not this summary, when doing the work.

A rolling, in-place upgrade: one node at a time stops DSE and starts HCD 2.0 on the same data, commit log, hints and
metadata directories while the other nodes serve clients. Until the flag drop the upgraded nodes run with
`internode_compatibility_mode: DSE_6`: they speak DSE's pre-4.0 internode dialect to DSE nodes and keep their files in
formats DSE reads, so any upgraded node can be rolled back on its own (section 4). When every node runs HCD 2.0, a last
rolling restart sets the mode to `NONE`, the *flag drop* (section 5): the point of no return.

1. **Prepare the cluster, on DSE** (section 1, "Security first", appendices B and C): the latest DSE 6.8 or 6.9 patch
   release on every node; remove what HCD 2.0 does not support (DSE features outside DSE core, `RESTRICT`, row-level
   access control, scheme permissions, views with unsupported hidden columns); pin the drivers to native protocol V4;
   turn off the NodeSync flag of every replicated table; decide the SAI pin (section 2); restart every DSE node once
   (step 2b of the order of work), with DSE's legacy TLS port turned on if internode TLS runs on DSE 6.9; with several
   data centers, the replicated system keyspaces on `NetworkTopologyStrategy` and repaired (item 7).
2. **Run the preflight on every DSE node** until every node and the aggregate are `READY`; record the schema version;
   turn the NodeSync service off; run the full repair right before the first node (section 1, items 0, 3 and 6).
3. **Upgrade the nodes one at a time** (section 3), one data center at a time, the seeds last in each: stage JDK 17 and
   HCD 2.0, pass P0 to P9 (3a), then upgrade the node (3b) and pass the gate of step 7. A failure after the drain,
   before HCD 2.0 starts: start DSE again (3b). Anything else: stop and report; a node can be rolled back (section 4).
4. **Drop the flag** (section 5): F1, one more rolling restart in `NONE` (F2), the full repair (F3), the permissions
   index (F4); then regular repairs.

From the preflight until the flag drop: no schema change, no grant, no role change, no topology change and no repair
other than the full repair before the first node. Upgraded nodes refuse schema and topology changes and repair, but not
grants (except `UNMASK` and `SELECT_MASKED`) or role changes; DSE nodes refuse none of these. The mixed phase, the flag
drop and its repair must finish within the smallest `gc_grace_seconds` of the tables that take deletes, counted from the
start of that repair (section 1 item 6). Every planned node stop follows "Stopping a node".

```mermaid
flowchart TD
    A["Prepare the cluster on DSE (sections 1, 2); with several data centers, item 7"]
    A --> B["dsepreflight on every DSE node of every data center (section 1 item 0)"]
    B --> C{"Every node and the aggregate READY?"}
    C -- no --> D["Fix the findings on DSE"]
    D --> B
    C -- yes --> E["Record the schema version, NodeSync service off, full repair (items 0, 3, 6)"]
    E --> F["Next node: staging (section 3), then P0 to P9 (3a); one data center at a time, seeds last"]
    F --> P{"P0 to P9 all pass?"}
    I["Stop and report; if the upgrade owner decides so, roll back (section 4)"]
    P -- no --> I
    P -- yes --> G["Upgrade the node (3b)"]
    G --> H{"Gate of step 7 passed?"}
    H -- no --> I
    H -- yes --> J{"Every node on HCD 2.0?"}
    J -- no --> F
    J -- yes --> K{"F1 passes? (section 5)"}
    K -- no --> I
    K -- yes --> M["Point of no return: F2, rolling restart in NONE"]
    M --> N["F3 repair; F4 permissions index"]
```

| State | Allowed | Not allowed |
|---|---|---|
| All nodes on DSE | the changes of section 1 in its order of work; the full repair right before the first node | after item 0, any schema, access-control, role or topology change |
| Mixed, or all on HCD 2.0 in `DSE_6` | rolling back any upgraded node (section 4; with every seed on HCD 2.0: not validated, [section 3b "Seeds"](#s3b-seeds)) | schema, topology, access-control and role changes, repair; DDL through a DSE node is not prevented: make sure nobody runs it |
| Flag drop started, and after it | schema changes (`DROP` only after F4), topology operations and grants once every node runs `NONE`; F3 within the deadline | going back to DSE |

Details: [reference, "The procedure in brief"](RUNBOOK-REFERENCE.md#brief).

## <a id="use"></a>How to use this runbook

* Every step is done by hand on each node. Each step says what to do, how to check it and what to do otherwise. On any
  deviation that a step does not cover: stop, keep the cluster as it is and report to the upgrade owner.
* Read before planning: "The procedure in brief", "Security first", "Stopping a node", section 0, appendix B (the DSE
  features to remove) and appendix C (drivers). Appendix A lists the error and refusal texts with their remedies.
* Order: section 1 once; for each node, section 3 (staging), 3a and 3b, with section 2 applied in 3b step 3; after the
  last node, section 5. Section 4 rolls one node back at any time before the flag drop. Section 6 is troubleshooting.
* Section numbers, items, steps and P/T/F checks are stable: `dsepreflight` and HCD 2.0's messages cite them ("runbook
  section 1, item 1b", "section 3a, P5", "section 4, step 5"); refusals point to "the rollback procedure of the runbook"
  (section 4) or "the DSE 6 upgrade runbook".
* Commands are for a package install of DSE (`/etc/dse`, `systemctl … dse`) and an HCD 2.0 tarball install; adapt the
  paths for a tarball install of DSE. HCD 2.0 logs in UTC. Keep every output a step asks to save.

Words used: *DSE node* = a node running DSE 6.8/6.9; *upgraded node* = a node running HCD 2.0 with
`internode_compatibility_mode: DSE_6`; *mixed phase* = from the first node upgraded until the last node restarts with
`internode_compatibility_mode: NONE`; *the upgrade owner* = the person who decides for the upgrade and to whom
deviations are reported.

Details: [reference, "How to use this runbook"](RUNBOOK-REFERENCE.md#use).

## <a id="security"></a>Security first: DSE access controls this software does not enforce

The same rules as `SECURITY.md`. Anything that restricts access in DSE and is ignored here would grant access after the
upgrade, so the upgrade fails fast on them:

1. **Refused (remove them on DSE before the first node):**
   * `RESTRICT` entries: run `UNRESTRICT` for each.
   * Row-level access control (tables with the `DSE_RLACA` extension, `rows/…` grants):
     `UNRESTRICT ROWS ON <ks>.<table>` on each such table, `REVOKE` the row-level grants, then set
     `authorization_options.allow_row_level_security: false` in `dse.yaml`.
   * `authentication_options.scheme_permissions: true` in `dse.yaml` (with authentication enabled): give the roles that
     must log in `EXECUTE` on their scheme, make the others unable to log in (`ALTER ROLE … WITH LOGIN = false`), then
     set it to `false`.

   The preflight blocks on all three (`RESTRICT`, `ROW_LEVEL_ACCESS`, `SCHEME_PERMISSIONS`); an upgraded node refuses to
   start on the first two (appendix A.3). A `dse.yaml` change needs a restart of each DSE node (step 2b of the order of
   work). The override `-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true` drops them knowingly (a
   WARN at every start where it drops something); only on the upgrade owner's decision.
2. **Dropped, removing access** (the node starts and warns, the preflight warns): `AUTHORIZE FOR` delegations; `UPDATE`
   or `TRUNCATE` granted alone (the pair is read as `MODIFY`); proxy login and proxy execution (applications must log in
   as the role they need before the upgrade); other DSE-only permissions. In `DSE_6` mode `GRANT ALL` does not write
   `UNMASK` and `SELECT_MASKED`, and an explicit grant of them is refused, until the flag drop.
3. **Authentication:** only DSE's internal scheme. LDAP, Kerberos and `role_management_options.mode: ldap` block the
   upgrade (preflight); the classes become `PasswordAuthenticator`, `CassandraRoleManager` and `CassandraAuthorizer`
   ("Settings to carry").
4. **During the upgrade, run no `GRANT`, `REVOKE`, `RESTRICT`, `UNRESTRICT`, `RESTRICT ROWS` or `UNRESTRICT ROWS` and no
   role change on any node.** Upgraded nodes do not receive DSE's schema changes; their periodic check (every 10
   minutes) logs at ERROR what it finds.
5. While both products run, each node enforces its own rules: a request may be allowed by one coordinator and refused by
   another.

Details: [reference, "Security first"](RUNBOOK-REFERENCE.md#security).

## <a id="stop"></a>Stopping a node

Whenever one node stops or restarts while the others serve clients (the upgrade, a rollback, the flag drop, the restarts
of section 1, any later restart):
1. `nodetool disablebinary`.
2. Once it has returned, wait 15 s. To give up the stop here, run `nodetool enablebinary`.
3. `nodetool drain`; check that it succeeded (exit 0 and `DRAINED` in `system.log`); stop the node.

Sections 3b and 4 add steps between the wait and the drain. When the whole cluster stops, drain each node and stop it. A
request refused at `disablebinary` (`Server is shutting down`) was not run and can be retried on another node; a
timed-out request may have run, so retry it only if it is idempotent (appendix C).

Details: [reference, "Stopping a node"](RUNBOOK-REFERENCE.md#stop).

## <a id="s0"></a>0. Known limitations

* **Not for production; one or more data centers.** For review only; never on a production cluster. What ran in the labs
  is the header's "Validated" matrix; what did not, its "Not validated" list. With several data centers: the replicated
  system keyspaces on `NetworkTopologyStrategy` with replicas in every data center, and repaired, before the preflight
  (section 1 item 7); one data center at a time, the seeds last in each; a data center with a rolled-back node finished
  before any other node is upgraded; no step while a data center is down (section 3, "Order across data centers").
  Validation at scale (tens to hundreds of nodes) is deferred. Passages that apply only with several data centers and
  did not run in a lab are marked *(several data centers: not validated)*.
* **Only DSE core.** No DSE Search, Graph, Analytics, DSEFS/CFS or Advanced Replication: remove them on DSE (appendix
  B).
* **Only the latest DSE 6.8 or 6.9 patch release** (section 1, "Required DSE release"; `dse -v`). Older releases are out
  of scope: before DSE 6.8.65 and 6.9.23 DSE has no persistent hint window and its hints for upgraded nodes grow for the
  whole mixed phase. The preflight does not check the patch release.
* **No encrypted (TDE) tables, no KMIP key provider.** Only clusters without encrypted tables and with
  `transparent_data_encryption_options` disabled; the preflight blocks on both (`TDE_TABLE`, `TDE_COMMITLOG`). Check on
  a DSE node that no table or view uses the `Encryptor` compression class, or any class whose name contains `Encrypt`:
  `SELECT keyspace_name, table_name, compression FROM system_schema.tables;` and
  `SELECT keyspace_name, view_name, compression FROM system_schema.views;`. A cluster that uses a KMIP key provider is
  not supported.
* **Internode TLS and compression.** `internode_compression` `dc` or `all` both ran. With internode TLS (any
  `internode_encryption` but `none`): on HCD 2.0 carry DSE's `server_encryption_options` keys and `ssl_storage_port`,
  and keep `legacy_ssl_storage_port_enabled: false` (section 3b step 3); on DSE 6.9 set
  `enable_legacy_ssl_storage_port: true` on every DSE node before the first upgrade, **required** (section 1, "Internode
  TLS on DSE 6.9"); on DSE 6.8 nothing changes. Every node, DSE and upgraded, must use the same `ssl_storage_port` and
  the same `storage_port`, with or without TLS, and every DSE node the same `internode_encryption`, in every data
  center. The preflight reports `INTERNODE_TLS` (a warning, or blocking on DSE 6.9.7 and later without DSE's legacy TLS
  port). After the flag drop the nodes talk on `storage_port` only. A rollback with TLS on DSE 6.9 without DSE's legacy
  TLS port can leave the rolled-back node `DN` on the other DSE nodes: section 4, "With internode TLS on DSE 6.9", and
  section 6; after the last rollback with internode TLS on DSE 6.9, every DSE node is restarted, with or without DSE's
  legacy TLS port, before any repair or other operation (section 4).
* **Serial reads under contention fail with a write timeout.** A contended `SERIAL` or `LOCAL_SERIAL` read coordinated
  by an upgraded node can fail with `WriteTimeout` (write type `CAS`) on native protocol V4, or `CAS_WRITE_UNKNOWN` on
  V5, where DSE answered `ReadTimeout`. The client gets an error and no data; an application that handles a
  `ReadTimeout` of a serial read must handle this one the same way. It stays after the flag drop while `paxos_variant`
  is `v1`.
* **A schema change run through a DSE node during the mixed phase is not prevented, and nothing reports it
  automatically.** DSE applies it; the upgraded nodes do not, so reads and writes of a new table fail through upgraded
  coordinators and at `ALL`, and the next upgraded node would take DSE's new schema. Watch for a `schema push (ignored)`
  line in `nodetool compatstatus` (counted since the node's last start), the WARN
  `… a schema change made on a DSE 6 node during the upgrade does not reach this node`, and P9. The only protection is
  section 1 item 5. If it happens: upgrade no further node and report to the upgrade owner. The known way back (not
  tested): roll back every upgraded node (section 4; with internode TLS on DSE 6.9, the restart of every DSE node after
  the last rollback comes first), then a repair on DSE with the NodeSync flags still off, within the smallest
  `gc_grace_seconds` of the tables that take deletes, counted from the start of the repair before the first node; then
  start again from section 1 item 0 (new reports, a new schema version). An abandoned upgrade is not validated.

Details: [reference, section 0](RUNBOOK-REFERENCE.md#s0).

## <a id="s1"></a>1. Before the first node

<a id="s1-release"></a>**Required DSE release.** Every node runs the latest DSE 6.8 or 6.9 patch release at the time of
the upgrade: as of this version **DSE 6.8.66 or DSE 6.9.26** (check DataStax's release notes for a newer one). If the
cluster runs an older release, first upgrade DSE with DSE's own procedure and finish it (`dse -v` gives the same release
on every node) before anything below. Leave `hint_window_persistent_enabled` unset or `true` in DSE's `cassandra.yaml`
(if it is `false`, remove the line with the changes of step 2b of the order of work). No tool checks the patch release:
check `dse -v` on every node.

<a id="s1-build"></a>**Build requirement.** Use the HCD 2.0 build of the header's "Build required": every text, check,
override and `nodetool compatstatus` line quoted here comes from it. A quick check of a tarball: in the output of
`tools/bin/dsepreflight --help`, `--paxos-rollback` is listed and `--paxos-dir` says that only the directory given is
read, not its subdirectories (this shows only some of the fixes). On a DSE node with internode encryption, the required
build's `INTERNODE_TLS` text says that internode TLS between DSE and HCD 2.0 "is validated on DSE 6.9.26 with all, rack
and dc, in one data center and between two, and on DSE 6.8.65 with all in one data center only", and its aggregate
starts its listing with a line such as `Reports read: 6, in 2 data centers`. On a node installed from an older build,
take the preflight tool from a tarball of the required build: it only reads files.

<a id="s1-tls69"></a>**Internode TLS on DSE 6.9: DSE's legacy TLS port** (required). With internode TLS (DSE's
`server_encryption_options.internode_encryption` other than `none`) on DSE 6.9, set on every DSE node, in DSE's
`cassandra.yaml`:
```
server_encryption_options:
    # the other keys of the block unchanged
    enable_legacy_ssl_storage_port: true
```
DSE 6.9.26 ships the key set to `false` in that block: change that line, do not add a second one. It takes effect at the
DSE restarts of step 2b of the order of work, before the first upgrade; if internode encryption is turned on after step
2b, before the first upgrade, set it in that same rolling restart. After each restart, and again before each node
(section 3a, P3), check on every DSE node that
`grep -nE '^\s*enable_legacy_ssl_storage_port:' /etc/dse/cassandra/cassandra.yaml` prints exactly one line ending in
`true` (write `true`, not `yes` or `on`), that `ss -tln '( sport = :7000 or sport = :7001 )'` lists both ports (with the
default `storage_port` and `ssl_storage_port`), and that `nodetool status` shows every node `UN`. The preflight blocks
on DSE 6.9.7 and later when the key is not set to a value DSE reads as true (`INTERNODE_TLS`, its remedy starting
`set enable_legacy_ssl_storage_port: true on every DSE node`: do what it says) *(the blocking finding: not validated,
unit tests only)*; it reads the file, not the running DSE, so keep the check by hand. Nothing else changes: HCD 2.0
keeps `legacy_ssl_storage_port_enabled: false`. Without the setting the upgrade works, but a rollback needs the extra
steps T0 to T3 of section 4. DSE 6.8 has no such setting and needs none.

<a id="s1-order"></a>**Order of work.** The items below are numbered as the preflight cites them, not in the order they
are done. Do them in this order:

**Step 0.** The required DSE release, above, on every node.

**Step 1.** Appendix B and items 1, 1b and 2: remove or disable on DSE what this software does not support (schema and
access-control changes, so before item 0).

**Step 2.** Appendix C: driver settings (P8).

<a id="s1-order-2b"></a>**Step 2b.** The `dse.yaml` and `cassandra.yaml` changes of steps 0 and 1
(`allow_row_level_security`, `scheme_permissions`, `transitional_mode`, `transparent_data_encryption_options`,
`dsefs_options`, `advanced_replication_options`, `hint_window_persistent_enabled: false` removed if set, and with
internode TLS on DSE 6.9 `enable_legacy_ssl_storage_port: true`) take effect at DSE's next start (not the NodeSync key:
item 3 adds it with `nodesyncservice disable`): restart every DSE node, one at a time ("Stopping a node"), with every
other node up, and check P1 between nodes.

**Step 3.** Item 6, first part: read the deadlines, decide on the short `gc_grace_seconds`, save the `nodesync` maps and
turn the NodeSync flag off on every table of the replicated keyspaces (schema changes, before item 0).

**Step 3b.** With several data centers: item 7 (schema changes and their repair, before item 0).

**Step 4.** Item 4: decide the SAI pin (section 2).

**Step 4b.** With several data centers: write down the order of the data centers and, in each, the nodes that are not
seeds, then the seeds (section 3, "Order across data centers"); check every node's seed list, and report one that names
only seeds of data centers that come earlier in that order to the upgrade owner before the first upgrade ([section 3b,
"Seeds"](#s3b-seeds)).

**Step 5.** Item 0: the preflight on every DSE node, the aggregate, the schema version written down, and the check by
hand of appendix A.11 on every DSE node.

**Step 6.** Item 3: NodeSync off on every DSE node; write down the date and time.

**Step 7.** Item 5 applies from now on until the flag drop.

**Step 8.** Item 6, second part: the full repair, right before the first node, and the check of what it covered. Then
section 3 for the first node.

<a id="s1-item0"></a>**0. Run the preflight inspection on every DSE node** (after any schema change of items 6 and 7).
Unpack the HCD 2.0 tarball anywhere on the node (for example `/tmp/hcd`) without installing it, with a JDK 17 for the
tool only if the node has none. On a running node first run `nodetool flush system_schema && nodetool flush system_auth`
(one keyspace per command). Then, as root or as the DSE user:
   ```
   JAVA_HOME=<jdk17> /tmp/hcd/tools/bin/dsepreflight --nodetool <dse home>/bin/nodetool --json /tmp/preflight-$(hostname).json
   ```
Add `--nodetool-arg=-u --nodetool-arg=<user> --nodetool-arg=-pw --nodetool-arg=<password>` if JMX needs credentials;
pass `--conf-dir`, `--dse-yaml`, `--dse-home` or the directory options if the tool does not find DSE's files. Exit 1 is
a blocking finding, 0 ready (warnings included), 2 not inspected. Collect every node's report into one directory and run
`dsepreflight --aggregate <directory>` with the same build: it exits 1 unless every report is ready, with one DSE
release, one schema version, one tool build and a report for every DSE node of every `nodes/peers`. Write down that
schema version (the reports' `schema_version`, or the single version `nodetool describecluster` shows; P9 compares
against it). Do not start the upgrade while any node or the aggregate reports a blocking finding: resolve each with the
"What to do" line it prints. Read every warning (lone UPDATE/TRUNCATE grants, proxy grants, pending hints, the snitch
and security classes to carry); a table whose sstables lack a `TOC.txt` file is a warning only: find out why before
upgrading that node. Keep each report: its "Settings to carry" and "SAI on-disk version to pin" feed section 2 and
section 3b step 3. The tool does not check the per-table NodeSync flag, the short `gc_grace_seconds` (item 6) or the
replication of item 7: check them by hand. With several data centers, aggregate the reports of every node of every data
center together: every data center and rack it lists must be the one `nodetool status` shows, and no `TOPOLOGY_MISMATCH`
may be left unexplained (appendix A.11).

   **EC2 snitches** *(not validated)*. If DSE runs `Ec2Snitch` or `Ec2MultiRegionSnitch` (as `endpoint_snitch`, or as
   the `delegated_snitch` of `dse.yaml` behind `DseDelegateSnitch`), whatever names `nodetool status` shows: in HCD
   2.0's `cassandra-rackdc.properties` on every node set `ec2_naming_scheme=legacy`, and carry `dc_suffix` from DSE's
   `cassandra-rackdc.properties` when it sets one (copy the line as it is: trailing spaces are part of the name);
   otherwise the node comes back in another data center and rack and refuses to start. The preflight warns `EC2_NAMING`
   and lists the line in "Settings to carry"; an upgraded node still on the standard names logs a WARN before the
   refusal (appendix A.2). A snitch class of the same name in another package than `org.apache.cassandra.locator` is not
   taken for these snitches: check how it names data centers.

<a id="s1-item1"></a>**1. Security checks** ("Security first", `SECURITY.md` section 1): run `UNRESTRICT` for every
restriction, `UNRESTRICT ROWS ON <ks>.<table>` on every table restricted to rows and `REVOKE` the row-level grants
before the first node; then set `authorization_options.allow_row_level_security: false` in `dse.yaml`. No access-control
statement on any node during the upgrade.

<a id="s1-item1b"></a>**1b. Only DSE core: no Search (Solr), Graph, Analytics (Spark, Hive), DSEFS/CFS or Advanced
Replication.** On DSE: drop every search index (`DROP SEARCH INDEX ON <ks>.<table>`) and delete the `solr.data`
directories; migrate elsewhere and drop the graph keyspaces (non-null `graph_engine`) and `dse_analytics`,
`HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`, `dse_advrep`, empty or not; restart
every Search, Analytics and Graph node as a plain Cassandra node (no `-s`/`-k`/`-g`; `SOLR_ENABLED`, `SPARK_ENABLED`,
`GRAPH_ENABLED` set to 0) while every other node is up. Leave `solr_admin` and DSE core's keyspaces (`dse_system`,
`dse_security`, `dse_perf`, `dse_leases`, `dse_insights`, `dse_audit`, `dse_system_local`, `dse_insights_local`). An
upgraded node refuses to start while a trace remains
(`internode_compatibility_mode DSE_6 refused: found traces of DSE features…`, appendix A.4). If the only traces listed
are `nodes/peers` entries of nodes since restarted as Cassandra-only or removed, start with
`-Dcassandra.internode_compatibility_mode.ignore_dse_peer_workloads=true` in `conf/jvm-server.options` and keep it until
the flag drop (it warns at every start and covers nothing else). When the check passes, `system.log` shows
`no trace of DSE Search, Graph, Analytics, DSEFS, CFS or Advanced Replication found` and `nodetool compatstatus` shows
`Non-core DSE traces          : none`.

<a id="s1-item2"></a>**2. Materialized views**: `SELECT * FROM system_schema.hidden_columns;` on a DSE node. Views whose
hidden columns are only of the `.v` kind are handled; drop any view with another kind before the upgrade and recreate it
after the flag drop (the preflight blocks: `VIEW_HIDDEN_COLUMNS`).

<a id="s1-item3"></a>**3. NodeSync off on every DSE node, for good**: add `enabled: false` under the `nodesync:` block
of DSE's `cassandra.yaml` and run `nodetool nodesyncservice disable`; `nodetool nodesyncservice status` must say it is
not running. Without the yaml key DSE turns NodeSync back on at every start; while it runs, DSE closes its connections
to upgraded nodes (`Cannot write message READS.NODESYNC ... to legacy node`). Write down the date and time (item 6).

<a id="s1-item4"></a>**4. Pin the SAI on-disk version**: decide the value now (section 2); it goes into every node's
configuration before its first start on HCD 2.0.

<a id="s1-item5"></a>**5. No topology or schema changes** for the whole mixed phase: no node added, replaced,
decommissioned, removed or moved, no data center added, no repair, no `upgradesstables`, no `import`, no DDL. Upgraded
nodes refuse these (appendix A.7); DDL run on a DSE node is not prevented (section 0): make sure no application, tool or
person runs DDL through any node until the flag drop.

<a id="s1-item6"></a>**6. A full repair first, and a time limit.** Read the deadline: on a DSE node,
`SELECT keyspace_name, table_name, gc_grace_seconds, nodesync FROM system_schema.tables;`,
`SELECT keyspace_name, view_name, gc_grace_seconds, nodesync FROM system_schema.views;` and
`SELECT keyspace_name, replication FROM system_schema.keyspaces;` (tables of `LocalStrategy` keyspaces are never
repaired). Tables with `gc_grace_seconds` 0 or very short need a decision: they take no deletes, or raise the value on
DSE before item 0 (user tables). DSE's own tables keep their value (a default DSE 6.9 cluster has some at 0 or 60): for
them the only decision is that they take no deletes; otherwise report to the upgrade owner. Here **DSE's keyspaces** are
the replicated `system_*` keyspaces, the `dse_*` keyspaces and `solr_admin`; **user tables** are the tables of the other
replicated keyspaces. DSE's repair skips every table whose NodeSync flag is on
(`Skipping anti-entropy repair on tables with NodeSync enabled`), and HCD 2.0 has no NodeSync: so turn the flag off on
**every table of the replicated keyspaces**, before item 0, on any machine with `cqlsh`, `<node>` being one DSE node
(add `-u <superuser> -p <password>` when authentication is on):
   - save the maps and the replication (the `grep` must print 2 or more; keep the files with the preflight reports):
     ```
     cqlsh <node> -e "SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" > nodesync-before.txt
     cqlsh <node> -e "SELECT keyspace_name, replication FROM system_schema.keyspaces;" > keyspaces.txt
     grep -c LocalStrategy keyspaces.txt
     ```
   - generate one `ALTER TABLE` per table whose map has `'enabled': 'true'`, outside the `LocalStrategy` keyspaces *(the
     generator: not validated)*:
     ```
     nsoff() { awk -F'|' -v q="'" 'FNR == NR { if (index($2, "LocalStrategy")) { k = $1; gsub(/ /, "", k); local[k] = 1 }; next } NF == 3 && index($3, q "enabled" q ": " q "true" q) { k = $1; t = $2; gsub(/ /, "", k); gsub(/ /, "", t); if (!(k in local)) printf "ALTER TABLE \"%s\".\"%s\" WITH nodesync = {%senabled%s: %sfalse%s};\n", k, t, q, q, q, q }' "$@"; }
     nsoff keyspaces.txt nodesync-before.txt > nodesync-off.cql; wc -l < nodesync-off.cql; cat nodesync-off.cql
     ```
     Each line reads `ALTER TABLE "<keyspace>"."<table>" WITH nodesync = {'enabled': 'false'};`; read the list (user
     tables and DSE's; 25 of DSE's on a fresh DSE 6.9.26 cluster);
   - run it and check: the first `grep -c` must print `0`, `nodesync-off-output.txt` must hold nothing but `Warnings :`
     blocks (and, with `-p`, cqlsh's password warning; a `Connection error` means nothing ran); in the check, the next
     number must be `0` and the last at least the line count of `nodesync-off.cql`:
     ```
     cqlsh <node> -f nodesync-off.cql > nodesync-off-output.txt 2>&1; grep -c '^nodesync-off\.cql:[0-9]*:' nodesync-off-output.txt
     cqlsh <node> -e "SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" > nodesync-after.txt
     nsoff keyspaces.txt nodesync-after.txt | wc -l; grep -c "'enabled': 'false'" nodesync-after.txt
     ```
     If DSE refuses a statement or a flag stays on: for a user table, do not start the upgrade and report it; for a
     table of DSE's keyspaces, report it before going on (its first repair is then F3, its time limit running from item
     3, or from NodeSync's last full pass over it if NodeSync was not keeping up);
   - views have no `nodesync` map; the check after the repair covers them;
   - keep the gap short: the `ALTER`s, item 0 and the repair within a few days, well under the smallest
     `gc_grace_seconds` of the tables that take deletes; if NodeSync was not keeping up before the `ALTER`s, report it
     to the upgrade owner before going on;
   - if the upgrade is abandoned, once every node runs DSE again (with internode TLS on DSE 6.9, after the restarts
     section 4 requires after the last rollback): the repair on DSE with the flags still off, checked as below; to start
     again from item 0, leave the flags off; only when the upgrade is abandoned for good, set on each altered table
     exactly the map saved in `nodesync-before.txt`, and turn NodeSync back on on every node *(not validated)*.

Then, right before the first node, on every node in turn (with several data centers, every node of every data center,
one data center after the other): `nodetool repair -full -pr`, then `nodetool repair -full -pr system_distributed`,
saving each output (`| tee`). From the start of that repair, the whole mixed phase, the flag drop and F3 must finish
within the smallest `gc_grace_seconds` of the tables that take deletes: plan the order and pace of the nodes to fit.
Then check what it covered: the `Skipping anti-entropy repair on tables with NodeSync enabled` lines of the outputs,
and, in `cqlsh` on a DSE node, `CONSISTENCY ALL;` then `SELECT keyspace_name, columnfamily_names, started_at,
finished_at FROM system_distributed.parent_repair_history;`, keeping the rows started after this repair: in each
keyspace with more than one replica, every table of `nodesync-off.cql` and every view must be in its keyspace's
`columnfamily_names` for every node's run (`{''}` means nothing was repaired). If a user table was skipped, do not start
the upgrade: turn its flag off, then run item 0 and this repair again. If a view or a table of DSE's keyspaces was
skipped, do not start the upgrade: report it to the upgrade owner.

<a id="s1-item7"></a>**7. Several data centers: the replication of the replicated system keyspaces** (with one data
center, skip this item). At step 3b of the order of work. In `keyspaces.txt`, each of `system_auth`,
`system_distributed`, `system_traces` and DSE's keyspaces replicated per data center (`dse_security`, `dse_leases`,
`dse_perf`, any other `system_*` or `dse_*` keyspace, or `solr_admin`, on `SimpleStrategy` or `NetworkTopologyStrategy`;
leave `EverywhereStrategy` and `LocalStrategy` as they are) must be on `NetworkTopologyStrategy` with every data center
listed, at least three replicas in each (or as many as it has nodes); keep a higher replication factor. If every one
already is, write it down and go on. Otherwise, in this order *(several data centers: not validated on a cluster that
already holds roles and data)*:
   1. the NodeSync flag is off on these keyspaces' tables (item 6's first part, its check printed `0`);
   2. through one DSE node, per keyspace:
      `ALTER KEYSPACE <keyspace> WITH replication = {'class': 'NetworkTopologyStrategy', '<dc1>': 3, '<dc2>': 3};`
      (every data center, its exact name as `nodetool status` shows it); `DESCRIBE KEYSPACE <keyspace>` shows the new
      map, `nodetool describecluster` one schema version;
   3. right after, on every node of every data center, one at a time: `nodetool repair -full <keyspace>` for each
      altered keyspace, `system_auth` first, saving each output. Every command must exit 0 and print no
      `Skipping anti-entropy repair` line; a failed one is run again, whole, on its node, with P1 on every node. Do the
      `ALTER`s and this repair in a quiet period, without a pause between them;
   4. then the order of work goes on (step 4).

Details: [reference, section 1](RUNBOOK-REFERENCE.md#s1).

## <a id="s2"></a>2. Pin the SAI on-disk version (every upgraded node, whole mixed phase)

Mandatory while a rollback is possible: without the pin a rolled-back node rebuilds the index of every sstable HCD 2.0
wrote, at startup. The value is the format the DSE release writes (the preflight report gives it, "SAI on-disk version
to pin"; check on a DSE node with `ls <data_dir>/<keyspace>/<table>-*/ | grep SAI` on an SAI-indexed table):

| DSE release (`dse -v`) | SAI version to pin | index file names DSE writes |
|---|---|---|
| 6.8.x | `aa` | `<sstable>-SAI_<index>_<component>.db`, `<sstable>-SAI_<component>.db` |
| 6.9.x | `ca` | `<sstable>-SAI+ca+<index>+<component>.db` |

On each node, before its first start on HCD 2.0:
1. Add `-Dcassandra.sai.latest.version=aa` (`ca` for DSE 6.9) to `conf/jvm-server.options` of HCD 2.0 (or to
   `JVM_EXTRA_OPTS` if the installation passes JVM flags that way).
2. After the start: `ps -ef | grep -o 'cassandra.sai.latest.version=[a-z]*'` prints the pinned value, and
   `nodetool compatstatus` shows `SAI version pinned           : aa, derived from DSE 6.8 (...)` (or `ca`).
3. After the first flush of an SAI-indexed table on the node (`nodetool flush <keyspace> <table>`), the new sstable's
   index files have DSE's name pattern above, not `SAI+ec+`.

In `DSE_6` the node refuses to start without the right pin
(`internode_compatibility_mode DSE_6 refused: the SAI on-disk version is not pinned…`; every text in appendix A.5).
`-Dcassandra.internode_compatibility_mode.ignore_sai_version_pin=true` lets a node start despite the check, with a
warning at every start: for one start only (for example a stale peer row, after checking the pin by hand), then remove
it. Keep the pin until the flag drop, and remove the line during the flag-drop restart (or later, with any rolling
restart). If a node ran without the pin, do not delete index files by hand: before a rollback, expect DSE to rebuild
those indexes at startup (`Submitting N parallel initial index builds`; SAI queries on that node are incomplete until it
finishes); if the node stays on HCD 2.0, add the pin and restart it.

Details: [reference, section 2](RUNBOOK-REFERENCE.md#s2).

## 3. Per node

**Order across data centers** (decision 3aj; with one data center, skip this paragraph). With several data centers,
upgrade one data center at a time, in the order written down in section 1 (step 4b of the order of work), one node at a
time, the seeds of that data center last. Never upgrade a node of another data center while one is partly upgraded.
After a rollback (section 4), the data center of the rolled-back node is finished first, the node upgraded again or the
data center's other upgraded nodes rolled back, before any node of another data center is upgraded (decision 3ar); this
takes precedence over the previous rule: the re-upgrade of a node rolled back in a data center already finished is
allowed while another data center is partly upgraded, and nothing else is upgraded until it is done *(our reading of
decision 3ar)*. Make no upgrade step while a data center is down or unreachable (its nodes `DN` in `nodetool status`):
wait until every node of every data center is `UN`, then check the hints (below) before going on (decision 3ar; no lab
took a data center down *(several data centers: not validated)*). The checks of 3a and the gate of step 7 cover every
node of every data center. The labs upgraded `dc2`, then `dc1` (A49; A51 upgraded `dc2` only); nothing depends on which
goes first.

**Staging, before 3a** (decision 3bo, revised after its review: decision 3bp). For each node, put JDK 17 and HCD 2.0 on
it while DSE still runs, so that nothing is downloaded or installed between the drain (section 3b step 2) and HCD 2.0's
start (step 4); P0 uses them too. First write down the JDK DSE runs with: `java -version` as DSE's OS user, and DSE's
`JAVA_HOME` if its configuration sets one. Prefer JDK 17 as an unpacked tarball (for example in `/opt/jdk17`), which
changes nothing for DSE. A distribution's OpenJDK 17 package can instead take over the system's `java` alternative (in
auto mode the highest version wins), and DSE would then start on JDK 17 on the way back of section 3b or at a rollback
(section 4); if it did, set DSE's JDK back (`update-alternatives --set java <DSE's java>` on Debian and Ubuntu,
`alternatives --set java <DSE's java>` on RHEL and its derivatives) and DSE's `JAVA_HOME` to the value written down.
Then check `<jdk17>/bin/java -version`, and that `java -version` as DSE's OS user and DSE's `JAVA_HOME` still give the
JDK written down. The HCD 2.0 tarball unpacked, for example into `/opt/hcd`, owned by the OS user DSE runs as
(`cassandra` for a package install): HCD 2.0 runs as that user, which owns the data directories. Neither changes DSE's
files or settings. Keep the tarball file on the node until the node is upgraded: the way back of section 3b may need it.
In the collector's lab a package download that timed out after the drain left a node down, with DSE disabled and nothing
to start (A58, first run).

### 3a. Preflight, before every node (stop on any deviation)

- P0. Run `dsepreflight` on the next node, as in section 1 item 0. No blocking finding is allowed; in the mixed
  phase the `LIVE_SCHEMA` warning (two schema versions) and the `UPGRADED_PEERS` note are expected (the aggregate of
  section 1 item 0 shows `UPGRADED_PEERS` too).
- P1. `nodetool status` on every node of every data center, DSE and upgraded alike: every node `UN` in every node's
  view.
- P2. `nodetool describecluster` on every node of every data center: one schema version before the first upgrade; in the
  mixed phase exactly two, one listing only DSE nodes (of any data center) and one listing only upgraded nodes.
- P3. `dse -v` gives the same release on every DSE node of every data center, the required one (section 1, "Required DSE
  release"). With internode TLS on DSE 6.9: on every DSE node, the check by hand of section 1, "Internode TLS on DSE
  6.9" (DSE's legacy TLS port on, both ports listening). In the mixed phase, this is the only check of the key on the
  DSE nodes other than the next one: P0 checks only the next node, where `INTERNODE_TLS` blocks on DSE 6.9.7 or later
  when the key is not set to a value DSE reads as true (decision 3am, builds with stage 12b's code round of 2026-10-08),
  and the aggregate of section 1 item 0 checked them all before the first upgrade; with an earlier build this check by
  hand is the only one.
- P4. `nodetool nodesyncservice status` says `The NodeSync service is not running`, and DSE's `cassandra.yaml` has
  `enabled: false` under `nodesync:`.
- P5. `find <data_dir> -name '*-Data.db' -not -path '*/snapshots/*' -not -path '*/backups/*' | grep -- '-big-'`
  prints nothing; otherwise run `nodetool upgradesstables` on DSE first.
- P6. `nodetool compactionstats` shows no Validation or Anticompaction, and `nodetool netstats` says
  `Not sending any streams`.
- P7. `nodetool compatstatus` on every upgraded node: `Internode compatibility mode : DSE_6`, `SAI version pinned
  : aa, …` (6.8) or `ca, …` (6.9), and under `Peers with a known version` one line per DSE node of every data center
  with its address, the version 11 and `(pre-4.0 dialect)`; no `*-v*.hints` file in its hints directory.
- P8. Every driver pins native protocol V4 (appendix C).
- P9. The application's monitoring is green: no failed request, no wrong read; the DSE schema version (`nodetool
  describecluster` on a DSE node) is the one written down before the first node (section 1 item 0), and no upgraded
  node shows a `schema push (ignored)` line in `nodetool compatstatus` (section 0).
- A DSE node restarted during the mixed phase sees two schema versions; that is expected.

### 3b. The node itself

**Batches, before step 0.** With cqlsh connected to this node: `SELECT id, toTimestamp(id), version FROM
system.batches;` must show no row older than about two minutes (rows of batches in flight come and go; if older ones
stay, run `nodetool replaybatchlog` if DSE's nodetool has it (DSE 6.9.26 has it, A41), otherwise wait, and check
again). Rows from other coordinators can still arrive until the drain; HCD 2.0 replays any it finds (section 1,
build requirement; section 6 if one cannot be decoded). Do this before step 1, so that the snapshot holds as few
batches as possible (section 4 step 0 says why any left are harmless).

**A failure after the drain, before HCD 2.0 starts** (decision 3bo, revised after its review: decision 3bp; *not
validated*: no lab has run it). If a step fails after the drain (step 2) and HCD 2.0 has not started on this node since
that drain, the node has not run HCD 2.0 on its current files: its commit log, sstables and hints are still DSE's, and
DSE can start again. Tie every check to the drain's UTC time written down at step 2 (`YYYY-MM-DD HH:MM:SS`): on a node
upgraded again after a rollback (section 4), the unit's journal, HCD 2.0's logs and the upgrade marker still show the
earlier upgrade's start, which proves nothing about this one. HCD 2.0's `system.log` (its `logback.xml` writes UTC) and
the marker give UTC times in ISO form, with a `T` between the date and the time instead of a space
(`2026-10-16T10:09:58…`, the marker's with a final `Z`): compare them with the drain time on the same UTC clock. In
this order:

**1.** If DSE still runs after its drain (step 2 failed before stopping it), stop it first (`systemctl stop dse`). Write
nothing onto the node yet. Is HCD 2.0 on the node at all: the directory the staging unpacked it into (`<hcd>`, for
example `/opt/hcd`), whole or in part, or `/etc/systemd/system/hcd.service`? A copy unpacked elsewhere for a preflight
run only (such as section 1 item 0's `/tmp/hcd`) does not count, and an unpacked directory alone is not a start. If
neither is there, HCD 2.0 cannot have started since the drain: go to sub-step 4.

**2.** The evidence, before anything is copied onto the node. HCD 2.0 has not started since the drain when all of these
hold:
- as root, `TZ=UTC journalctl -u hcd --since "<drain time>"` shows no start of the unit: no `Started` line for it
  (`Started HCD 2.0.` or, on recent systemd, `Started hcd.service - HCD 2.0.`, from the unit's `Description` of step 3);
  `-- No entries --` is the expected output, and any other line needs a look. `journalctl` reads `--since` in the local
  time zone unless `TZ` says otherwise, and a user outside the `adm` and `systemd-journal` groups sees no entry of a
  system unit. A journal kept only in memory (no `/var/log/journal`) loses its entries at a reboot: if the node rebooted
  since the drain, rely on the other checks;
- `find <directories> -name 'system.log*' -newermt '<drain time> UTC'` lists no file, the directories being those of
  `CASSANDRA_LOG_DIR` (as step 3 set it) and `<hcd>/logs` (where a start outside systemd logs) that exist: leave out a
  directory that does not exist, and count only the file names `find` prints on its standard output (GNU `find` reads
  that time as a UTC date). Only HCD 2.0 should write these files: a file listed shows a start, unless its last dated
  line (`grep -E '^(ERROR|WARN|INFO|DEBUG|TRACE) ' <file> | tail -n 1`; for a `.zip`,
  `unzip -p <file> | grep -E '^(ERROR|WARN|INFO|DEBUG|TRACE) ' | tail -n 1`, or `gzip -dc` in place of `unzip -p`) is
  older than the drain, as a log rotation or a copy changes a file's modification time but not its lines;
- `<metadata_directory>/dse-upgrade-in-progress` is absent, holds no text, or says `since <timestamp>` with a timestamp
  earlier than the drain. HCD 2.0 writes it at its first start, with the text
  `DSE 6 in-place upgrade in progress on this node since <timestamp> …`, but only when the file does not exist yet: an
  empty one created by hand in step 3 stays empty after HCD 2.0 started, and one left by an earlier upgrade (section 4
  keeps it while the cluster is mixed) keeps its earlier timestamp; so only a marker dated at or after the drain shows
  that HCD 2.0 started, and the other cases prove nothing by themselves.

If one of these shows a start, copy nothing for sub-step 3: go to the paragraph after it.

**3.** The preflight check, on the stopped node: `dsepreflight`, run as in section 1 item 0 but without `--nodetool`
(DSE is down; the tool only reads the node's files), and with `--json /tmp/preflight-wayback-$(hostname).json` (section
1 item 0's report is kept as it is), reports no `NODE_RAN_HCD`, no `COMMITLOG` note
`commit log segments already replayed by HCD 2.0` and no `COMMITLOG_VERSION`. Ignore the other findings, but the check
could not be made, and does not count, when the tool exits 2 (nothing inspected: a usage error, or
`the inspection failed: …`) or reports a `COMMITLOG_VERSION` that says `cannot list the commit log directory`, a
`COMMITLOG` note `no commit log directory at …` (a wrong commit log path), a `NOT_A_DSE_NODE` (a wrong or missing
metadata directory), an `INSPECTION_ERROR` of the commit log or the metadata directory, or an `UNREADABLE_INPUT`: fix
the tool's options (for example `--conf-dir`) or the permissions (run it as root or as DSE's OS user) and run it again;
if it still cannot inspect the node, stop and report. A rollback removes the files behind the three findings (section 4:
HCD 2.0's commit log segments, `commitlog/*.log.replayed`, `dse-peers-seen` and the import markers under
`metadata/nodes/`), so they hold on a node upgraded again too. Run the tool from a scratch directory with room for the
unpacked tarball: the HCD 2.0 tarball file, which the staging keeps on the node, unpacked into, for example,
`/tmp/hcd-check`, with `JAVA_HOME=<jdk17> /tmp/hcd-check/tools/bin/dsepreflight`. If the node lacks the tarball file or
JDK 17, copy them into a scratch directory, JDK 17 as its tarball or its unpacked tree: from the staging host, or from
another node through the jump host, with `scp -rp <staging host>:<path> <scratch directory>` run on this node, pushed
from a jump host, or `tar -c … | ssh <this node> tar -x …` (do not assume `rsync`, or ssh between production nodes).
Never copy another node's `<hcd>`: an upgraded node's `logs/`, its `conf/` with its addresses, data center and rack, and
its `data/` would come along. Never write into `<hcd>` or `CASSANDRA_LOG_DIR`: they hold the evidence of sub-step 2,
kept for the report, and `<hcd>` is the staging.

**If sub-step 2 or 3 shows that HCD 2.0 started since the drain**, DSE must not start on this node (it refuses HCD 2.0's
commit log, step 3): a refusal at startup is handled as step 4 says (its text in appendix A; fix the setting and start
HCD 2.0 again); only if HCD 2.0 cannot be brought up, stop and report: section 4's steps 0 to 4 need a running HCD 2.0,
so the way back is then the upgrade owner's decision.

**4.** Then, as HCD 2.0 has not started since the drain: remove the marker if it holds no text (keep one left by an
earlier upgrade). If `/etc/systemd/system/hcd.service` exists, make sure HCD 2.0 cannot start on this node until it is
upgraded again (with `Conflicts=dse.service`, a `systemctl start hcd` would stop DSE without a drain and start HCD 2.0
on DSE's files): put `/etc/systemd/system/hcd.service.d/rolled-back.conf` in place, containing `[Unit]` and
`RefuseManualStart=yes` on two lines, and run `systemctl disable hcd`, as section 4 step 4 does. Remove
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf` and run `systemctl daemon-reload`;
`systemctl show -p RefuseManualStart dse` must now print `RefuseManualStart=no`, and, if HCD 2.0's unit exists,
`systemctl is-enabled hcd` must answer `disabled` and `systemctl show -p RefuseManualStart hcd` must print
`RefuseManualStart=yes` (check it that way: never by starting it). Remove `/tmp/hcd-check` and any JDK copied for
sub-step 3 (keep the tarball file: the staging needs it). Check that `java -version` as DSE's OS user, and DSE's
`JAVA_HOME`, give the JDK and the value written down at the staging; otherwise set the `java` alternative back as the
staging says and restore DSE's `JAVA_HOME` to the value written down. Then `systemctl enable dse` and
`systemctl start dse`; wait until every node shows this node `UN` (P1) and its client port is open
(`nodetool statusbinary`; `nodetool enablebinary` if it is not running). Then remove the snapshot of step 1
(`nodetool clearsnapshot -t pre-cc5-<UTC timestamp>`), so that this attempt adds no second snapshot of its own (section
4 restores from the newest). The node was down from its drain: if that went past section 4's "Time limit" (the hint
window), say so in the report. Report to the upgrade owner, fix the cause, and upgrade the node again from the staging
(section 3), then 3a.

0. `nodetool disablebinary`, then wait 15 s (longer than `hints_flush_period`). List `<hints_dir>/*-v*.hints` and map
   the host id at the start of each name with `nodetool status`: files for DSE nodes — wait until they disappear
   (`Finished hinted handoff of file`); files for a host id not in the ring — stop; files for upgraded nodes — leave
   them for step 3b (DSE keeps them open: `nodetool truncatehints` cannot remove them). If you stop here, run
   `nodetool enablebinary`.
1. `nodetool flush`, then `nodetool snapshot -t pre-cc5-<UTC timestamp>` (the rollback restores `system` and
   `system_schema` from it); copy `cassandra.yaml`, `dse.yaml`, `cassandra-rackdc.properties` aside.
2. DSE's hints for other nodes delivered (no `*-v*.hints` file left in the hints directory but those of step 0 for
   upgraded nodes), then `nodetool drain`, check that it succeeded (it exits 0 and `system.log` shows `DRAINED`), write
   down its UTC time with `date -u '+%Y-%m-%d %H:%M:%S'` once it returns and keep it with this step's notes ("A failure
   after the drain, before HCD 2.0 starts" above needs it; do not take it from DSE's `DRAINED` line, as DSE's log may
   use local time), and stop DSE.
3. Make sure DSE cannot start on this node again: `systemctl disable dse`, then create
   `/etc/systemd/system/dse.service.d/hcd-upgraded.conf` containing
   ```
   [Unit]
   RefuseManualStart=yes
   ```
   and run `systemctl daemon-reload`; `systemctl show -p RefuseManualStart dse` must now print `RefuseManualStart=yes`
   (check it that way, not by starting DSE). DSE must never start on a node that runs HCD 2.0: it refuses HCD 2.0's
   commit log (`Unsupported commit log version 7`) and the two processes would share the data directories.
   (`systemctl mask dse` fails when the unit file lives in `/etc/systemd/system`, as with tarball installs; the drop-in
   works for any install.) HCD 2.0 is already unpacked, owned by the OS user DSE runs as, and JDK 17 is on the node
   (section 3, "Staging, before 3a"); check again `<jdk17>/bin/java -version`. If either is missing, put it there now
   from the sources the way back's sub-step 3 names (the HCD 2.0 tarball file from another node or the staging host,
   unpacked into `<hcd>` and owned by the OS user DSE runs as, as the staging says; JDK 17 as its tarball or unpacked
   tree, never as a package, which can change DSE's JDK: see the staging); only if that fails, see "A failure after the
   drain, before HCD 2.0 starts" above. Create a systemd unit `/etc/systemd/system/hcd.service` (change `User`, `Group`,
   `JAVA_HOME` and the paths to the node's; `MAX_HEAP_SIZE` and `HEAP_NEWSIZE` as DSE's heap settings, or leave them out
   and HCD 2.0 sizes the heap itself; `system.log` is written to `CASSANDRA_LOG_DIR`, `/opt/hcd/logs` when it is not
   set; create the directory, a directory of its own, not DSE's, owned by that user). If an earlier rollback or the way
   back above left `/etc/systemd/system/hcd.service.d/rolled-back.conf`, remove it first. The unit:
   ```
   [Unit]
   Description=HCD 2.0
   After=network-online.target
   Wants=network-online.target
   Conflicts=dse.service

   [Service]
   Type=simple
   User=cassandra
   Group=cassandra
   Environment=JAVA_HOME=<jdk17>
   Environment=CASSANDRA_LOG_DIR=/var/log/hcd
   Environment=MAX_HEAP_SIZE=<DSE's -Xmx, e.g. 8G>
   Environment=HEAP_NEWSIZE=<DSE's -Xmn, e.g. 2G>
   ExecStart=/opt/hcd/bin/cassandra -f
   SuccessExitStatus=143
   KillMode=mixed
   TimeoutStopSec=600
   LimitNOFILE=100000
   LimitMEMLOCK=infinity

   [Install]
   WantedBy=multi-user.target
   ```
   then `systemctl daemon-reload`. Do not enable the unit yet: a reboot would start HCD 2.0 before its configuration
   below is done. Step 4 enables and starts it (`systemctl enable --now hcd`); it is stopped, after a successful drain,
   with `systemctl stop hcd`. In HCD 2.0's `conf/cassandra.yaml`, carry the node's settings from DSE's (the preflight
   report's "Settings to carry": `cluster_name`, `num_tokens`, the addresses and ports (`storage_port` as DSE's, the
   same on every node, with or without internode TLS: an upgraded node gives every address of a pre-4.0 message, which
   carries no port, its own `storage_port`, the coordinator of a forwarded write included), the seeds, the snitch and
   `cassandra-rackdc.properties` (with an EC2 snitch: `ec2_naming_scheme=legacy` and DSE's `dc_suffix`, section 1 item
   0), the security classes, `internode_compression`, `client_encryption_options`, `cdc_raw_directory`, and with
   internode TLS `server_encryption_options` and `ssl_storage_port`, see "Internode TLS" below) and edit these keys
   (some are already set in the shipped file, `uuid_sstable_identifiers_enabled: true` and `storage_compatibility_mode`
   among them: change them in place, do not add a second copy):
   ```
   internode_compatibility_mode: DSE_6
   storage_compatibility_mode: HCD_1
   sstable:
     selected_format: bti
   uuid_sstable_identifiers_enabled: false
   paxos_variant: v1
   data_file_directories: [<DSE's data directories>]
   commitlog_directory: <DSE's commit log directory>
   hints_directory: <DSE's hints directory>
   saved_caches_directory: <DSE's saved caches directory>
   metadata_directory: <DSE's metadata directory, the one holding nodes/local and nodes/peers>
   ```
   (`paxos_variant: v1` is the default; in `DSE_6` the node refuses any other variant, section 6). Leave
   `flush_compression` unset (commented out in the shipped file, which means `fast`), or set it to `fast` or `table`: in
   `DSE_6` the node refuses `adaptive` and `none`, which flush some tables' sstables with compressors DSE 6 is not known
   to read (appendix A.1). In `conf/jvm-server.options` add the SAI pin (section 2) and
   `-Dcassandra.trie_index_format_version=bb` (the mode sets `bb` itself when the property is absent and refuses any
   other value; the lab sets it explicitly). The node writes `<metadata_directory>/dse-upgrade-in-progress` at its first
   `DSE_6` start (`Wrote the DSE 6 upgrade marker …`); it may also be created by hand before the start (an empty file).
   Do not change the seed list (section 3, "Seeds"). With several data centers: the node keeps the data center and rack
   DSE recorded in its `nodes/local` (`cassandra-rackdc.properties` as DSE had it, `prefer_local` included, with
   `GossipingPropertyFileSnitch`: the snitch the preflight names); with `Ec2Snitch` or `Ec2MultiRegionSnitch`,
   `ec2_naming_scheme=legacy` and DSE's `dc_suffix` (section 1 item 0), and with `Ec2MultiRegionSnitch` the private and
   broadcast addresses as DSE had them *(several data centers: not validated: no lab ran on EC2, and no lab with two
   addresses per node ran `prefer_local`, decision 3aq)*.

   **Internode TLS** (DSE's `server_encryption_options.internode_encryption` other than `none`; validated in one data
   center, and in two with `dc`, `rack` and `all`, section 0; the same settings on every node of every data center):
   carry the keys DSE sets in `server_encryption_options` under the names HCD 2.0 accepts (`internode_encryption`,
   `optional`, `require_client_auth`, `require_endpoint_verification`, `keystore`, `keystore_password`, `truststore`,
   `truststore_password`, `store_type`, `protocol`, `accepted_protocols`, `cipher_suites`, `algorithm`), not the block
   as it is: HCD 2.0 refuses to start on a key it does not have, such as DSE's `keystore_type` and `truststore_type`
   (HCD 2.0 has one `store_type` for both stores: set it to their value; when they differ, or DSE names only one of
   them, make both stores of one type first), and reads DSE's `enable_legacy_ssl_storage_port` as
   `legacy_ssl_storage_port_enabled`, so leave that one out, and leave out the keys DSE's file sets to no value (HCD 2.0
   refuses no value for a setting with a default, such as `keystore` or the booleans; the preflight names them). Give
   the keystore and truststore absolute paths (a relative path is resolved from the directory the process starts in,
   which need not be the same for DSE and HCD 2.0). Carry `ssl_storage_port` with DSE's value (7001 by default in both
   products). Keep `legacy_ssl_storage_port_enabled: false` (the default; `true` also works but is not needed: with it
   the socket on `ssl_storage_port` is opened the upstream way, without the INFO line of step 4, and a DSE node whose
   version is not known is dialled on `ssl_storage_port`). Nothing changes on DSE at the upgrade (on DSE 6.9, section 1
   has set `enable_legacy_ssl_storage_port: true` on every DSE node, a required setting for a rollback, decision 3ad:
   leave it. If a DSE node lacks it, report to the upgrade owner before this upgrade; it can be set in the mixed phase
   too, with a restart of that DSE node as "Stopping a node" says: the lab did so with one node upgraded, A44 c3). The
   preflight finding `INTERNODE_TLS` (a warning here: P0 allows no blocking finding) names the keys HCD 2.0 does not
   have, the empty ones it refuses and the relative paths it found.
3b. Do not delete DSE's hints files: HCD 2.0 converts them at its first start (step 4) and delivers them, to upgraded
   and DSE nodes alike (decision 3l). Hints for a host id no longer in the ring, for a table that no longer exists or
   past their expiry are dropped and counted.
4. Start it and enable it at boot (`systemctl enable --now hcd`). Expected WARNs at this first start: `Running in
   internode_compatibility_mode DSE_6: …` (appendix A.1) and, for each DSE commit log segment, `Commit log segment
   <file> was written by DataStax Enterprise 6 and read at the start …` (appendix A.10). If it held DSE hints files,
   expect `DSE 6 compatibility mode: converting N hints file(s) written by DataStax Enterprise 6 ...`, one `converted
   the hints file ...` line per file and a summary ending `0 left in place after a failure; H hint(s) converted, D
   dropped (0 for a host not in the ring, 0 for an unknown table, E expired)`, and no WARN or ERROR of
   `DseHintsConverter` (read `system.log` and any `system.log.*.zip` rotated since the upgrade started; HCD 2.0 logs in
   UTC). No `<host id>-<ts>-v<N>.hints` file may be left (`-Statistics.hints` companions hold no hint). An `unable to
   convert the hints file` WARN keeps that file and retries at the next start (P7 then fails until it is resolved).
   Hints dropped for a host not in the ring or an unknown table are lost writes: repair the affected tables after the
   flag drop (F3). Within about a minute the node logs `Finished hinted handoff of file <host id>-<ts>-2.hints to
   endpoint /<peer>` for each target that is up. Then expect in its `system.log`: `DSE 6 compatibility mode: [...]
   stored with a DSE 6 release (4.0.0.<build>); connecting to them with the pre-4.0 handshake at version 11`, then
   `Identified /<ip>:<port> as a DSE 6 node (…)`. Check `nodetool status` (all `UN`) on this node and on a DSE node,
   and `nodetool compatstatus` (DSE peers at 11). No ERROR `Batch <id> of system.batches, … cannot be decoded` may
   appear (section 6). With internode TLS (with `legacy_ssl_storage_port_enabled: false` and `ssl_storage_port` other
   than `storage_port`), expect at start the INFO `DSE 6 compatibility mode: also listening for TLS-only internode
   connections on /<address>:<port> (ssl_storage_port) although legacy_ssl_storage_port_enabled is false, because DSE 6
   nodes connect to this node on ssl_storage_port whenever internode_encryption (<mode>) encrypts the connection` (one
   per listening address). With `internode_encryption: rack` or `dc` and `require_client_auth: true` carried from DSE,
   expect the upstream WARN `Setting require_client_auth is incompatible with 'rack' and 'dc' internode_encryption
   values. It is possible for an internode connection to pretend to be in the same rack/dc by spoofing its broadcast
   address in the handshake and bypass authentication. …` (four lines at each start in the lab, A44): the client
   certificate is not checked for a peer that claims this node's rack or data center. It is a warning, not a refusal:
   keep the settings carried from DSE (with `all` it does not appear; DSE's own behaviour here was not read). This node
   may log refused or failed connections to a DSE 6.8 node whose version it does not know yet (no gossip state of it and
   no DSE release stored for it, which is rare: the stored releases come from DSE's `nodes/peers`), for a few seconds,
   until that node's gossip arrives (each attempt chooses the port again). With an EC2 snitch, no WARN `DSE 6
   compatibility mode: <Ec2Snitch or Ec2MultiRegionSnitch> names this node's data center …` may appear (appendix A.2).
   If the node refuses to start, look its text up in appendix A.
5. Expected on DSE nodes, once per reconnection: `WARN ... Seed gossip version is 11; will not connect with that
   version`. Not expected here: `ERROR ... Unexpected error while negotiating internode protocol handshake` — report
   it (a node rolled back to DSE logs it at most once per upgraded node at its DSE start, which is expected there:
   section 4, decision 3al).
6. After a DSE node restarts, an upgraded node can show it `DN` after the DSE node itself reports NORMAL: for a few
   seconds in most restarts, and up to a few minutes for a DSE seed restarted while every other seed it lists ran HCD
   2.0 (A42 §4 step 2: less than about four, not measured; A44: the upgraded nodes showed such a seed `UN` 21 s after it
   showed itself `UN`, 79 s after the restart command, one run); when the node needed to retry, `system.log` shows
   `answered the echo request sent again ... marking it up`. Wait until every upgraded node shows it `UN` before the
   next step of this procedure. A DSE node that stays `DN` on an upgraded node while `nodetool gossipinfo` shows it
   NORMAL with a growing heartbeat is not expected: collect `debug.log` of both nodes and report it. Disable NodeSync on
   the restarted DSE node again if its `cassandra.yaml` lacks `enabled: false` under `nodesync:` (section 1 item 3).
6b. On a DSE node: `nodetool gossipinfo` shows the upgraded node with `DSE_GOSSIP_STATE ... "dse_version":"6.8.1"`;
   `system.log` shows one `Detected DSE version downgrade of a node to DSE version 6.8.1` WARN when the first upgraded
   node appears (expected; none while another upgraded node already runs: the lowest DSE version that node sees does not
   change), and `Endpoint grouping range read will be disabled` (expected). Do not wait for the second line: in the
   6.9.26 labs (A39, A41) it appeared at the first switch on both DSE nodes within half a second of each other, minutes
   after the upgraded node came up; in A41 that was right when the first DSE-coordinated SAI queries started, and those
   queries passed, with no `Cannot write message … to legacy node` line on the DSE nodes. After a rollback and a
   re-upgrade it came within a second of the gossip event. With several data centers, the same on the DSE nodes of every
   data center (A49). Whether it waits for the first SAI query is left to a later collector round. `SELECT peer,
   dse_version FROM system.peers` shows 6.8.1 for the upgraded node. Drivers that read `system.peers` through a DSE node
   see that node as DSE 6.8.1; keep them pinned to protocol V4. If 6.8.1 cannot be used, start the upgraded nodes with
   `-Dcassandra.internode_compatibility_mode.dse_version=none` and every DSE node with
   `-Ddse.disable_endpoint_group_range_reads=true` (rolling restart), otherwise SAI queries coordinated by DSE fail.
   During the mixed phase, `nodetool gossipinfo` on an upgraded node shows DSE's own states under this software's names
   for their ordinals (`X_11_PADDING` for `DSE_GOSSIP_STATE`, `X2` to `X7` for DSE's ports and schema compatibility
   version), and DSE's `system.peers` keeps for an upgraded node the `server_id`, `jmx_port`, `storage_port_ssl` and
   `native_transport_port_ssl` it stored when the node ran DSE (no longer gossiped): both expected (A49).
6c. At any point of the mixed phase (a condition to watch for, not a check of each node), an upgraded node can show
   another upgraded node `DN` for minutes while `nodetool gossipinfo` there shows it NORMAL with a growing heartbeat. In
   builds with stage 14's code change of 2026-10-13 (decision 3be) an unanswered or failed echo request is sent again to
   any peer and such a view is not expected: in A55 an echo answer delayed past its request's expiry, made on purpose
   twice, left the peer `DN` until the node marked it up about 18 s after the delay was removed, without a restart. With
   a build older than 2026-10-13 (without decision 3be's change) such a view can stay until a restart (A54, once, during
   a stall in which the lab host ran out of memory, most likely from such a late answer; A55 made it on purpose on such
   a build). Then: collect `debug.log` of both nodes first. Only while every other node shows every node `UN` (a restart
   while another replica is down can cost a quorum), restart the upgraded node that shows the other `DN`, as in
   "Stopping a node", and wait until every node shows every node `UN`, the restarted node included and shown `UN` by the
   others; while it is down, requests that need it as a replica can fail as for any stopped node. If the view stays
   after the restart, stop and report. Report it with the logs in every case.
7. Gate before the next node: P1 and P2 on every node of every data center; table counts at ALL and, with several data
   centers, at `LOCAL_QUORUM` through a node of each data center (all equal); P7 on the new node with one line at 11 per
   remaining DSE node of every data center; no `Unexpected error while negotiating internode protocol handshake` on any
   DSE node since step 0 (other than the lines section 4 expects on a node rolled back to DSE, at its DSE start);
   monitoring green in every data center, with only this node briefly unavailable; the hints check of "Expected load"
   below on every DSE node of every data center. Wait at least one minute before the next node.

**Starting an upgraded node while other replicas are down.** It reads DSE's access controls from `system_auth` at the
authorizer's consistency level (`auth_read_consistency_level`, LOCAL_QUORUM by default) and waits up to
`dse_restrictions_check_wait_seconds` (120 s) before refusing to start. In a whole-cluster restart start the nodes
together. A node that must start alone may be started once with
`-Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true`; remove it at the next restart. When
the cluster-wide read fails, that flag relies on this node's replica of `system_auth` alone, which can miss a grant held
only on other nodes; with the flag there is no wait: the first failed read falls back to this node's replica. With
several data centers `system_auth` has replicas in every data center (section 1 item 7), so the check reads in the
node's own data center: `nodetool compatstatus` shows `DSE access controls ignored  : 0 (found by a LOCAL_QUORUM read)`
(A49, on every upgraded node). With `system_auth` on `SimpleStrategy` its replicas need not be in the node's data
center, so the `LOCAL_QUORUM` read can be unavailable and the node then refuses to start after the wait: section 1 item
7 rules that out. There, `dse_restrictions_local_check_only` is no remedy: where the `LOCAL_QUORUM` read is unavailable
with every node up, it is so at every start, so the check would always rely on this node's replica alone (an in-JVM test
of stage 14 shows the refusal and the missed grant).

**Seeds** (precaution, partly validated). Do not change seed lists during the mixed phase and, where possible, upgrade
the seed nodes last, so that a DSE node that restarts still finds a DSE seed; with several data centers, the seeds of
each data center go last in it (section 1, step 4b of the order of work). The one-data-center labs list every node as a
seed; the two-data-center lab has one seed per data center, the first node of each. A DSE node that is itself a seed,
listing itself and two seeds that ran HCD 2.0, restarted and rejoined (A42, DSE 6.9.26): its shadow round got an answer
from an upgraded seed. An upgraded node then showed it `DN` for up to a few minutes, longer than the DSE node's own view
(step 6): wait for `UN` in every upgraded node's view before the next node. Not tested: a DSE node that is not itself a
seed restarted while every seed it lists runs HCD 2.0, and a rollback (section 4) in that state. From DSE's code (A45
Q45.9, the Apache Cassandra 3.11 rule), such a node leaves its shadow round on the first answer of any upgraded seed
that is not itself in a shadow round, so only seeds that do not answer at all (down, unreachable) leave it without
gossip: it then aborts its start with `Unable to gossip with any peers` after about 60 s. A DSE node that does not
finish starting because it cannot gossip with its seeds: report it and keep it stopped. With several data centers: A49
rolled back a DSE node that is not a seed while its data center's seed ran HCD 2.0 and the other data center's seed ran
DSE, and it rejoined. A DSE node started while every seed it lists runs HCD 2.0 is not validated, as above: with seeds
of every data center in every node's seed list (the two-data-center lab lists one seed per data center on every node),
the seeds last in each data center and one data center at a time, it can happen only after the last seed's upgrade, for
a node rolled back then; a seed list that names only seeds of data centers that come earlier in the order brings it
sooner, so check every node's seed list when writing down the order (section 1, step 4b of the order of work) and report
such a list to the upgrade owner before the first upgrade.

**Expected load during the mixed phase.** DSE nodes ask upgraded nodes for their schema; upgraded nodes answer with no
schema and count it in `nodetool compatstatus` (`schema pull (answered with no schema)`). The labs counted about two
thousand per hour on DSE 6.9 with builds before a fix of this software's gossip answers (2026-10-02). With a build that
has it, on DSE 6.9.26 (A44): 6 in the minutes after the upgraded node's start and none in the following hour (the DSE
nodes logged no pull request in that hour); the requests come with node starts, restarts and upgrades. With two data
centers (A49, DSE 6.9.26): each upgraded node counted about three pulls per DSE node of either data center at its start
(15 with five DSE peers, down to 3 with one; node 4, `dc2`'s seed, 10 with three), and none afterwards. Each pull is
cheap (the upgraded node logs one INFO line at most every 10 minutes and otherwise only counts them), but the total
grows with the number of DSE nodes times the number of upgraded nodes. Upgrade large clusters without long pauses
between nodes. DSE also keeps the hints it holds for upgraded nodes (it sends hints only to peers with its own schema
version) until that DSE node is itself upgraded: its first HCD 2.0 start converts and delivers them. DSE writes hints
for an upgraded node while it sees the node down (its switch, any later restart or conviction) and, while the node is
up, for each write DSE coordinates that times out on it. With the required DSE releases (section 1, "Required DSE
release": they have the persistent hint window, `hint_window_persistent_enabled`, true by default, read in 6.8.65 and
6.9.26) and DSE's defaults for `hinted_handoff_enabled`, `hinted_handoff_disabled_datacenters` and
`max_hint_window_in_ms`, a DSE node stops writing hints for an upgraded node about three hours after the oldest hint it
holds for it (`max_hint_window_in_ms`, 10800000 by default, counted from the oldest stored hint), even while the node is
up. It holds those hints, never delivers them while the node runs HCD 2.0, and usually wrote the first while the node
was down for its upgrade, so count about three hours from that node's stop. After that, a write through a DSE
coordinator that times out on that node reaches it only through read repair or the repair after the flag drop (F3);
reads at `QUORUM` are not affected; reads at `ONE` or `LOCAL_ONE` served by that node can miss it. DSE has no limit on
the hints it stores per node, so what it holds for an upgraded node is about three hours of the hints it writes for it:
small on a healthy cluster (under the 6.8.65 lab's canary load, about 60 KB per DSE node for each switch, the writes
missed while the node was down), larger if an upgraded node is overloaded, pauses or is slow to reach (older DSE
releases are out of scope for this reason: section 0). On every DSE node, at each gate of step 7 and at the end of a
rollback (section 4), check the hints directory (`hints_directory` in DSE's `cassandra.yaml`) and the free space of its
file system. With several data centers upgraded one at a time, every DSE node of the data centers still on DSE holds
such hints for every node of the data centers already upgraded, until it is upgraded itself (the worst case of decision
3aj; A49: the last DSE node held five files, one per upgraded node, and every DSE node's files held 18 to 22 KB and 187
to 235 hints each, at the lab's load): check the DSE nodes of every data center. The commands:
```
du -sh <hints_dir>
ls -l <hints_dir> | grep -E ' <host id>-[0-9]+-v[0-9]+\.hints$'
df -h <hints_dir>
```
with the host id of each upgraded node from `nodetool status` (DSE 6.9.26's nodetool has no `listpendinghints`, A39);
the `ls` line lists the hints files DSE holds for that node (not their `-Statistics.hints` companions), and prints
nothing when there are none. A size that keeps growing fast between checks means writes keep timing out on an
upgraded node, and a file system short of space puts the DSE node at risk: report either to the upgrade owner.

Do not change `max_hint_window_in_ms` or `hint_window_persistent_enabled` on DSE during the upgrade (a DSE rolling
restart; not validated).

**Hints to DSE nodes.** On each upgraded node, watch `system.log` for `DSE 6 compatibility mode: hints not
acknowledged by DSE 6 node <node>: <n> in file <file>`. Once, after a DSE node restart or overload, it is harmless:
the file is sent again. The WARN comes at most every 10 minutes per node; repeating across 10-minute periods for the
same file means that DSE node drops a hint in it and the hints behind it
wait until they expire: run `nodetool truncatehints <ip>` on the upgraded node; the repair after the flag drop brings
the writes.

**Map-entry range predicates** (`map_col['key'] > ...`) are refused while DSE replicas remain, although DSE accepts
them; `=` on map entries works. So are the other read features the pre-4.0 dialect cannot carry (appendix A,
"Reads").

**Reads during the mixed phase.** A filtered read above CL ONE that involves a DSE replica can miss a row whose
matching values were written to different replicas by separate partial updates, as on DSE itself (decision 3c).

**Serial reads under contention.** An upgraded node can answer a contended `SERIAL` or `LOCAL_SERIAL` read with a
`WriteTimeout` (write type `CAS`) where DSE answered a `ReadTimeout`: a known limitation, see section 0.

## 4. Rolling a node back to DSE

**Time limit.** A node rolled back stays down from its drain (step 4) until DSE starts on it. Keep that time under the
hint window of the other nodes (`max_hint_window: 3h` on HCD 2.0 and `max_hint_window_in_ms: 10800000` on DSE by
default): past it they stop storing hints for the node, and it misses the writes of the rest of its downtime until a
repair. Reads at `QUORUM` are not affected; reads at `ONE` through that node can miss those writes. A DSE node (with the
required releases, which have the persistent window: section 3b, "Expected load") counts the window from the oldest hint
it holds for the node rolled back, and for a node that ran HCD 2.0 that hint usually dates from its upgrade: if the node
ran HCD 2.0 for more than about three hours, the DSE nodes stopped hinting it before this rollback, and the writes they
coordinate during its downtime wait for a repair as well. So the 3 h margin holds for the upgraded nodes' hints only.
During the mixed phase that repair is refused: it comes with F3 (section 5), or, if the upgrade is abandoned and every
node runs DSE again, with the repair on DSE of section 0 (which skips any table whose NodeSync flag is on: section 1
item 6 turns them off). If no node runs HCD 2.0 any more after this rollback (the last rollback), repair on DSE as soon
as P1 holds on every node after DSE starts (with internode TLS on DSE 6.9, only after the restart of every DSE node at
the end of this section): the full repair of section 1 item 6, `nodetool repair -full -pr` and `nodetool repair -full
-pr system_distributed` on every node in turn (with several data centers, every node of every data center, one data
center after the other), with the flags still off. Every command must exit 0: `nodetool repair` stops at the first
keyspace whose repair fails, so a failed command leaves the keyspaces after it unrepaired from that node; deal with the
cause, then, with P1 on every node, run the whole command again on that node (the end of this section says when to
report it). Prepare steps 0 to 6 (the tool, the files, a DSE coordinator for step 6) before step 1: they take minutes.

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
   directory. `listpendinghints` does not count the file HCD 2.0 keeps open for a node that is down, so count the
   files.
3. If files remain: for a target that is down, start it; for a DSE target that is up, look for the WARN `hints not
   acknowledged by DSE 6 node` (`nodetool truncatehints <address>` gives up its hints, a repair of the affected tables
   brings their writes); a dispatch paused with `nodetool pausehandoff` is not shown by nodetool: run `nodetool
   resumehandoff`. To give up every hint left (targets down for good, host ids not in the ring), accept that their
   writes return only with a repair, then continue.
4. Then `nodetool drain`, check that it succeeded (it exits 0 and `system.log` shows `DRAINED`), and stop HCD 2.0
   (`systemctl stop hcd && systemctl disable hcd`). If a hints file appears after the stop, start HCD 2.0 again
   (`systemctl start hcd`) and repeat from step 1. Once none is left, make sure HCD 2.0 cannot start on this node until
   it is upgraded again (with `Conflicts=dse.service`, a `systemctl start hcd` would stop DSE and start HCD 2.0 on DSE's
   files without a new snapshot): create `/etc/systemd/system/hcd.service.d/rolled-back.conf` containing `[Unit]` and
   `RefuseManualStart=yes` on two lines, then `systemctl daemon-reload`; `systemctl show -p RefuseManualStart hcd` must
   print `RefuseManualStart=yes` (check it that way, not by starting HCD 2.0). The time limit above runs from the stop.

**Then complete the node's open Paxos rounds, before DSE starts** (lab M5, 2026-10-03). The restore below replaces
`system.paxos` with the pre-upgrade snapshot. Two LWT anomalies follow if a round is left open: a value accepted by a
quorum that included this node, but not committed, can be lost; and a proposal accepted before the upgrade by this
node but never by a quorum can come back and overwrite a newer committed value, once a quorum forms from this node and
a replica that missed the later commits. A serial read through another node completes or supersedes such a round. A
serial read before the stop is not enough: it does not cover the snapshot, and new rounds can still reach the node
until it is drained.
5. With HCD 2.0 stopped after a successful drain and DSE not yet started, as root or as the DSE user, run the
   preflight tool of a tarball of a build that meets the build requirement of section 1 in its rollback mode:
   ```
   JAVA_HOME=<jdk17> <hcd>/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql --json /tmp/paxos-$(hostname).json
   ```
   It finds DSE's files as in section 1 item 0 (package under `/etc/dse`, tarball under `DSE_HOME`, `/opt/dse` or
   `/usr/share/dse`); otherwise pass `--conf-dir`, `--cassandra-yaml`, `--dse-home`, `--dse-yaml`, `--rackdc`,
   `--data-dir` or `--metadata-dir` (`--commitlog-dir`, `--hints-dir` and the `--nodetool` options are refused in this
   mode). It reads, each sstable on its own, the `system.paxos` sstables of the data directories and of the
   `pre-cc5-<timestamp>` snapshot (if there are several, pass `--snapshot pre-cc5-<timestamp>` with the full name of the
   snapshot taken at this node's last upgrade, the newest, which is the one the restore below uses; there are always
   several after an earlier rollback and re-upgrade of the node, because the restore keeps the snapshot), and lists the
   partitions with an open round: `proposal_ballot` set, and `most_recent_commit_at` absent or older (compared by
   time-UUID timestamp), empty proposals included. HCD 2.0's serial reads and LWTs that did not apply leave empty
   proposals that are never committed, so most LWT partitions the node served in the last `gc_grace_seconds` are listed;
   they are read too: one of them may be all that keeps a future quorum from replaying a proposal a minority accepted
   earlier, which would make a never-acknowledged write appear after a serial read reported it absent. Run on the lab at
   M5b (2026-10-04, 6.8.65) with an earlier build that had `--paxos-rollback` but not the `--paxos-dir` fix, and only on
   the out-of-order path (after the restore, with `--paxos-dir`): 94 partitions listed, and the reads of step 6 through
   a DSE coordinator completed the rounds a quorum had accepted. Run with a build that met the build requirement of
   version 1.0 on DSE 6.9.26 at the collector's M5, twice (A41, 2026-10-05; A42, 2026-10-06), again on the out-of-order
   path: `READS_LISTED`, three open rounds each time, their reads through a DSE node succeeded before DSE started. The
   path of this step, before the restore, ran on two data centers with builds of 2026-10-09 (without decision 3be's
   change and the fix of 2026-10-15; section 1, "Build requirement"): on our DSE 6.8.65 lab (2026-10-09, four rollbacks,
   59 to 90 partitions listed) and on DSE 6.9.26 (A51, two rollbacks: 62 partitions, open rounds made for the test, then
   90, the live workload's), every read of step 6 through a DSE node of the rolled-back node's data center, and 47 of 47
   checks after each (the value a quorum accepted kept, the proposals of the node alone and of its snapshot not back). A
   `--paxos-dir` naming a parent directory, which the tool reports as a problem, is still to run. Exit 2 is a usage
   error, no snapshot or several snapshots without `--snapshot`, no readable schema, or an inspection failure: fix and
   run again. Exit 0: go to step 6. Exit 1: read the report, then run the tool again with the options it names, until
   only entries that need a decision are left; each run rewrites both files, so step 6 uses the files of the last run:
   * a keyspace with replicas outside this node's data center gets no read until you pass `--serial-consistency
     <keyspace>=SERIAL` or `--serial-consistency <keyspace>=LOCAL_SERIAL` (`*=<level>` for every keyspace not named),
     the level the application uses; never read at the other level: a serial read at the wrong level can itself replay
     an old proposal over a newer committed value (A51: one keyspace written at `SERIAL`, one at `LOCAL_SERIAL`, each
     passed with its own level);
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
     be one per data directory, each saying that its `<quarantine>/system/paxos-<id>` holds no system.paxos sstable
     and that this problem needs no other action, and no other problem. The tool's text says the problem "needs no
     other action when it is the only problem in the report" (one data directory), or when the only other problems
     are "the same problem (an empty quarantined system/paxos-<id>) for the other data directory" (or "for each of the
     other N data directories"); if fewer or more empty directories are passed than there are data directories, it
     adds that count. Then the node had no Paxos state at the drain, and the exit 1 is accepted. An empty one passed
     together with a `--paxos-dir` that holds sstables is reported with "drop this --paxos-dir": drop it;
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
   LOCAL_SERIAL reads) through another node of this node's data center, in both cases a DSE node while one exists (the
   labs validated a DSE coordinator only; A51 ran both files through the DSE node of the rolled-back node's data center;
   when no DSE node is left in this node's data center, an upgraded node of it *(several data centers: not validated)*):
   `cqlsh <node> -f <file>`, as a role with `SELECT` on the tables, with every other replica up. `cqlsh -f` goes on
   after a failed statement: check its output for errors (Unavailable, timeouts, `CasWriteUnknownResult`) and run the
   failed reads again until every read has succeeded; do not start DSE before. A file starting with `-- INCOMPLETE:`
   (partitions left out, reads to check or problems; see the report) or `-- NOTE:` (nothing left out here; the other
   file or the report needs attention) belongs to a run that exited 1: handle the report as in step 5; after an exit 1
   accepted in step 5, run the files of that run. A read that returns `(0 rows)` has succeeded: partitions without a row
   (empty proposals) are listed too. The replication rules the tool applies: no read is needed where every quorum used
   on the table includes all the other replicas (a total replication factor of 2 for tables written at `SERIAL`, a local
   one of 2 for tables written at `LOCAL_SERIAL`; with several data centers these rules ran in unit tests, and A51's
   keyspaces had three replicas in each data center); a total replication factor of 1, or a local one of 1 for tables
   written at `LOCAL_SERIAL`, cannot be protected: the node is the whole quorum, so the Paxos state of its upgrade is
   lost at the rollback and an open snapshot proposal can replay over newer data.

**Then restore and start DSE.** Move HCD 2.0's `system` and `system_schema` directories of each data directory aside,
into a directory of their own per data directory, keeping their names (`<quarantine>/system` and
`<quarantine>/system_schema`: the tool of step 5 reads `system.paxos` only from a `<...>/system/paxos-<id>` layout; keep
them until DSE runs), and restore them from the `pre-cc5-<timestamp>` snapshot taken at this node's last upgrade (the
newest; the one step 5 read), keeping the snapshot in the restored table directories (HCD 2.0 writes and compacts DSE's
own files there). Restore only once per rollback: never move a restored directory aside again over an existing
quarantine. Remove the files HCD 2.0 left (its commit log segments `commitlog/CommitLog-7-*.log`, flushed by the
successful drain of step 4: DSE refuses them, `Unsupported commit log version 7`; `commitlog/*.log.replayed`; its hints
`*-2.hints`, `*-2.crc32`, `*-2-Statistics.hints`, `saved_caches/*`, `data/system/_paxos_repair_state/`,
`metadata/nodes/.imported-by-cc5-*`, `metadata/nodes/.cc5-import-marker.tmp`, `dse-peers-seen`, `dse-peers-seen.tmp`);
keep the `bb` sstables, DSE's own hints, `nodes/local` and `nodes/peers` (no DSE segment `CommitLog-680-*` can be in the
commit log directory: DSE cannot have run since the upgrade); restore DSE's configuration; remove
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf`, run `systemctl daemon-reload && systemctl enable dse` and start
DSE. **With internode TLS on DSE 6.9 and without DSE's legacy TLS port** (the setting section 1 requires was not
applied): before starting DSE, step T0 at the end of this section; as soon as DSE has started, T1 to T3; then the rest
of the restore below. **With several data centers**, finish the data center of the rolled-back node before any node of
another data center is upgraded (section 3, "Order across data centers", decision 3ar). **After the last rollback with
internode TLS on DSE 6.9**, with or without that port: every DSE node is restarted before any repair or other operation
(the end of this section).

**What to expect in the logs at DSE's start** (decision 3al). The rolled-back node logs at most one ERROR `Unexpected
error while negotiating internode protocol handshake` (DSE's `InboundHandshakeHandler`) per upgraded node, after DSE
starts (the time was not measured): an upgraded node that dials it before it dials that node uses the 4.0 handshake, as
it did while the node ran HCD 2.0, then reconnects at version 11, DSE's dialect; an upgraded node that the rolled-back
node dials first learns DSE's version from that handshake, and no such line is logged for it (A54: one line with two
upgraded peers, from the peer that dialed first; no round showed more than one per upgraded node). This is expected: in
the two-data-center lab on DSE 6.8.65 the rolled-back node logged one such line per upgraded node and no request failed;
in A48 (DSE 6.9.26, one other node upgraded) it logged one. With two data centers on DSE 6.9.26: two such lines with two
upgraded peers in the node's data center and the other data center on DSE (A49), one with one upgraded peer (A51, where
a capture showed that peer's dial with the 4.0 handshake at the node's DSE start). None is expected when no other node
runs HCD 2.0 (A48, the rollback of the only upgraded node), nor on the other DSE nodes. Report any other ERROR, more
than one of these lines per upgraded node at each DSE start of this node, or these lines on another DSE node.

Materialized views: rebuild them on that node (DSE reads view rows written by HCD 2.0 as dead). SAI: nothing to do if
the version was pinned (section 2). Batchlog entries left at the stop are lost to DSE (step 0 makes sure there are
none), and LWT rounds that never reached a quorum are lost. Restoring `system` also restores `system.paxos`, completely:
no row HCD 2.0 wrote survives, and DSE reads the rest without error; steps 5 and 6 above prevent the two anomalies seen
at M5, on one data center and on two (A51; not tested: lost promises, an HCD 2.0 coordinator for the reads; the open
rounds of real traffic were read in A51's second rollback, the clients' own, and no client read was wrong). Keep
`metadata/dse-upgrade-in-progress` while the cluster is mixed. Expect DSE to deliver the hints it held for the node as
soon as it runs DSE again. Re-apply NodeSync off and internode compression on the rolled-back node: its restored
`cassandra.yaml` is the backup taken before those settings, if they were set later. Then check, with the node on DSE:
P1, P2 and P4 (section 3a), table counts at ALL (with several data centers, also at `LOCAL_QUORUM` through a node of
each data center), serial reads of a few LWT partitions through every node, and no ERROR in its `system.log` since DSE
started other than the handshake lines expected above. Each DSE node then delivers to it the hints it held for the node,
up to about three hours of them (section 3b, "Expected load"); DSE sends them only once the node is `UN` with DSE's
schema version (P2), at its `hinted_handoff_throttle_in_kb` (expected from DSE's rule of sending hints to peers with its
own schema version; not checked in the labs). Before any other node is upgraded or rolled back, run the `ls` line of
section 3b on each DSE node of every data center with the host id of this node until it prints nothing; if a DSE node's
files for it do not shrink between two checks 10 minutes apart, report to the upgrade owner. The node can be upgraded
again later with section 3 (a new snapshot).

**With internode TLS on DSE 6.9** (decision 3ab; the client port kept closed by T0 and T1, confirmed by the upgrade
owner, decision 3ac). Section 1 requires DSE's legacy TLS port on every DSE node (decision 3ad), and with it T0 to T3 do
not apply (the restart of every DSE node after the last rollback, at the end, does); T0 to T3 are the recovery when it
was not applied, for example on a cluster where internode encryption was turned on later without it, or where an
operator skipped the step. They apply when this node's restored DSE `cassandra.yaml` has an `internode_encryption` other
than `none`, the cluster runs DSE 6.9 (6.9.26, the required release), and that file does not set
`enable_legacy_ssl_storage_port: true` under `server_encryption_options` (section 1, "Internode TLS on DSE 6.9"; the
file has it when section 1 set it before this node's upgrade). Then this node listens on `storage_port` only, while the
other DSE nodes dialed it on its `ssl_storage_port` while it ran HCD 2.0 and can go on dialing that port: they then see
this node `DN` until one of them is restarted, and every client request this node coordinates fails (A44, DSE 6.9.26
with `rack`, this node the only upgraded one: for about 90 minutes, until the restarts; A50, the same case again: still
`DN` at the check 7 min 52 s after this node showed itself `UN`; the first DSE node's restart command came at 8 min 24 s
and it showed this node `UN` at 9 min 29 s, and the other DSE node about two minutes after that, without a restart). In
A48, with another node still upgraded, the other DSE node saw this node `UN` 30 s after the end of the lab's rollback
(which ends once this node shows itself `UN` and the schema agrees), without a restart. In A51 (two data centers,
`internode_encryption: dc`, another node still upgraded) every other node showed this node `DN` until it had joined,
and then all but one DSE node, stuck on its `ssl_storage_port`, showed it `UN` by themselves; one restart freed that one
(A52; T2 below). Section 6 has the symptom and the conditions of each run; T2 restarts, one at a time behind the restart
gate below, the DSE nodes that this node shows `DN` and that still show this node `DN` at their turn.

*The restart gate* (decisions 3an, 3av and 3bb), for every DSE restart of T2 and of the restart after the last rollback
(below): restart DSE on one node as "Stopping a node" says (`nodetool disablebinary`, wait 15 s, `nodetool drain`,
`systemctl restart dse`). Then, every 10 s, run `nodetool status` on two nodes: the restarted node, and the rolled-back
node (in the restart after the last rollback, the last rolled-back node; when that node is the one restarted, the
restarted node alone). The gate is met when the restarted node shows every node `UN` (the rolled-back nodes included),
the rolled-back node shows the restarted node `UN`, **and** the restarted node's client port is up: `nodetool
statusbinary` on it prints `running` (DSE's start is complete; `ss -tln` lists its `native_transport_port`, 9042 by
default). For the rest of the cluster, watch the clients' errors with the cluster's usual monitoring from the restart
on: `Unavailable` (`Cannot achieve consistency level …`) and timeouts. They are how the other nodes show that one of
them does not see the restarted node yet (while that coordinator also sees another replica of the same ranges down: in
T2, the rolled-back node). Restart the next node once the gate is met and the clients' errors are back to the cluster's
usual rate. If they go on after the gate is met, restart no other node, run `nodetool status` on the coordinators they
name (when the drivers report them; otherwise go by the error counts), and report to the upgrade owner. Start no repair
until the gate of the last restart is met and those errors are back to the usual rate. *Why two views and not every
node's* (decision 3bb): on a cluster of tens to hundreds of nodes an operator cannot read every node's view at every
restart. The restarted node's own view shows that it hears every node; the rolled-back node's view shows that the pair
this procedure is about can talk; the other nodes are expected to see the restarted node `UN` as after any DSE restart
(not checked node by node), and the clients' errors show it when one does not. What this gives up: the lab's gate reads
every node's view (it still does), and in A50 a repair started about 10 s after a restarted node showed every node `UN`
failed at once with `Endpoint not alive: <that node>`, most likely because the node running it did not show the
restarted node `UN` yet (inferred); and until a DSE node shows the restarted node `UN`, if it still shows the
rolled-back node `DN`, it sees two replicas down, and the requests it coordinates for the ranges both nodes hold fail at
`QUORUM` with replication factor 3 (A50: 927 writes and 928 reads in 52 s, every one `Unavailable` with one alive
replica, ending when that node showed the restarted node `UN`; A44: 446). The gate of two views does not wait that
window out on the other nodes; the clients' errors are what show it, so the next restart waits for them (above). Do T2's
restarts in a quiet period if you can, never while any node other than the rolled-back one is down. *Why the client
port* (decision 3av): on our DSE 6.8.65 lab, a `QUORUM` write through a DSE coordinator timed out 20 s after a restarted
DSE node showed `UN` in every view, while its start was still going on and its client port was not yet open (the one
failed request of that run); the lab's gate waits for it since, and in A51 T2's restart passed it at the first poll. For
the last rolled-back node in the restart after the last rollback, T3 has restored `start_native_transport` before, so
its client port opens at that start too. If the gate is not met within 10 minutes of `systemctl restart dse`, stop:
restart no other node and report to the upgrade owner. The 10 minutes are a safety bound, not a tuning value, chosen far
above what the labs measured (63 to 77 s from the lab's restart command, which includes the drain, until a restarted DSE
node showed every node `UN`, A44 and A50; in A50 the other DSE node held the restarted one up about 15 s after that), so
that a healthy cluster never reaches it. In the restart after the last rollback, when every node runs DSE and the
rolled-back nodes see every node, a restart costs what any restart under "Stopping a node" costs.
- T0. Before starting DSE: if the restored `cassandra.yaml` has a `start_native_transport:` line, set it to `false`,
  so that DSE starts with its client port closed (T3 restores it). If it has no such line, do not add one (its effect on
  DSE 6.9.26 was not checked; T1 checks the client port either way): T1 then closes the port right after the start.
- T1. As soon as `nodetool` answers on this node: `nodetool disablebinary` (needed only without T0's change; harmless
  with it), then `nodetool statusbinary` must print `not running`. The clients stay on the other nodes; this node
  stays a replica. Without T0's change, DSE opens its client port when its start completes, so a few requests may
  reach this node before T1; they fail (`Unavailable`). Check that the case applies: `ss -tln` on this node lists
  `storage_port` but not `ssl_storage_port`. If it lists `ssl_storage_port` too, the case does not apply: skip T2, do
  T3, then section 6 if a DSE node still shows this node `DN` 10 minutes after DSE started.
- T2. *Which DSE nodes to restart, read from this node.* After a DSE start every other node shows this node `DN` until
  it has joined: from its gossip start until its own `system.log` shows `Node /<its address> state jump to NORMAL` (from
  this start), the others hold it down, whatever the port; the nodes that reach it show it `UN` a few seconds after that
  line (A52's two rollbacks: 21 and 26 s from its gossip start to that line, then 1.5 to 3.3 s). So a view read before
  that line tells nothing. If the line does not appear within 10 minutes of DSE's start, stop and report to the upgrade
  owner (a safety bound, not a wait). Once the line is there, run `nodetool status` on this node, once (a check, not a
  wait): the nodes it shows `DN` are T2's list (decisions 3aw and 3ba). The DSE nodes in it are those this node cannot
  exchange messages with, most likely the ones stuck on its `ssl_storage_port` (A50 and A51, inferred from their logs).
  If a node in the list is actually down (stopped or failed: `nodetool` does not answer on it), stop and report to the
  upgrade owner: no step of this procedure is made while another node is down.
  * DSE nodes in the list: first see which of them this node is freeing by itself (decision 3bc). For each, look in
    this node's `debug.log` and its rotated files since this start for `Failed to receive echo reply from /<that
    node>`:
    * no such line at the check: most likely no other node passes that node's state on to this node, and nothing will
      free it (inferred, A44 and A50): it is a restart candidate at once, as before decision 3bc;
    * such lines: this node is checking that node, and after 11 failed echo replies it resets its connections to it and
      connects again, which most likely moves that node to `storage_port` (inferred from DSE's source, A53, and A50's
      logs). Wait for this node's `system.log` to show `Resetting connection pool to /<that node>, too many failed echo
      attempts: <x>`, then run `nodetool status` on this node: if it shows that node `UN`, that node is freed and not
      restarted; if it still shows it `DN`, it is a restart candidate (in A50 the node showed `UN` 1.4 s after the line:
      a node just freed is caught by the re-check at its turn below, where it then shows this node `UN`). If neither
      the line nor `UN` comes within 10 minutes of this node's `NORMAL` line (a safety bound, not a wait), it is a
      restart candidate. Each of this node's echo attempts takes its `request_timeout_in_ms` plus the gossip interval,
      1 s by default (DSE 6.9.26's code, A59 Q59.5), so the reset comes about two minutes after the first failure only
      with the defaults (10000 ms, and `echo_attempts_before_reset` 10); with a much larger `request_timeout_in_ms` it
      can come after that bound, and that node is then restarted though the reset would have freed it: one restart more.
      The resets run at the same time for every such node, so this wait does not add up per node. Without a `debug.log`
      (debug logging off), treat every DSE node of the list as in this second case.

    Then take the restart candidates one at a time (with several data centers, those outside this node's data center
    first, decision 3ax). Just before each one's turn, run `nodetool status` on it: if it shows this node `UN`, do not
    restart it; if it shows this node `DN`, restart it behind the restart gate above, and take the next one only once
    its gate is met.
  * Upgraded nodes in the list: never restart an upgraded node in T2 (upgraded nodes dial DSE 6.9.26 on its
    `storage_port`, section 0). Run `nodetool status` on this node every 10 s until it shows each of them `UN`, within
    10 minutes of the gate of T2's last restart (or of the end of the wait for the echo resets, when T2 restarted no
    node); otherwise stop and report to the upgrade owner.
  * Then T3. If the list held nothing, go to T3 at once.

  T2 reads no other node's view (decision 3ba: on a large cluster that is not practical, and this node's view names the
  nodes that matter). Two cases are left to T3's P1, which reads every view as everywhere else in this runbook: a DSE
  node that this node showed `DN` but that showed this node `UN` at its turn (not restarted), and a DSE node that shows
  this node `DN` while this node shows it `UN` (not in the list; it shows as client errors only while another replica of
  its ranges is down). If P1 at T3 finds the first, stop and report to the upgrade owner; if it finds the second,
  restart that node behind the restart gate, report it, and run P1 again; if P1 fails again, stop and report to the
  upgrade owner. There is no fixed wait before or between the restarts (decision 3an): this node's `NORMAL` line, its
  echo reset, the re-check and the gate are the only conditions. *What the labs saw.* In A51 (DSE 6.9.26, two data
  centers, `dc`, without DSE's legacy port, another node still upgraded) every other node showed this node `DN` at the
  lab's check, which came before or within 1.6 s of its `NORMAL` line (A52). Three DSE nodes and the upgraded node
  showed it `UN` 1.6 to 3.3 s after that line, by themselves. One DSE node of the other data center, the first node this
  node dialed at its start (the first of its seeds), stayed `DN`: its connections stayed on this node's
  `ssl_storage_port`, after a race between this node's first connection to it and its marking this node down (inferred
  from the logs' timing). This node's own log had marked every peer `UP` except that one (its `nodetool status` was not
  captured). The lab took that node out of the clients about 10 s after the `NORMAL` line and restarted it; it showed
  this node `UN` about 64 s after the line, and every node then showed this node `UN`, with no request failed. In A50
  (one data center, the only upgraded node rolled back) this node marked neither DSE node `UP` before the first restart;
  the other DSE node recovered about two minutes after that restart without one, once both sides had reset their
  connections after 11 failed echo attempts (WARN `Resetting connection pool to <address>, too many failed echo
  attempts: 11`). DSE's source (A53, A59) explains both: a DSE node dials a peer's `ssl_storage_port` while the version
  it stored for it is below DSE 6.9.7's, and once the peer has passed its dead state, that version changes only with a
  new handshake (in T2's case, where nothing listens on the peer's `ssl_storage_port`, at the peer's next connection to
  it), as DSE ignored the version the peer gossiped in its dead state and does not receive it again within that
  generation (A59 Q59.4). The echo reset gives that connection, but this node sends echoes to a peer only when another
  node passes that peer's state on to it, and the reset dials the port of the version this node stored for the peer,
  `storage_port` when this node's own first handshake with it stored DSE 6.9.7's (inferred; A50's reset did). In A51
  this node had logged six failed echo replies to the stuck node, 11 s apart, when the lab restarted it; the reset would
  have come about 94 s after the `NORMAL` line (inferred). In A44 and A50, before the first restart, no node could pass
  the stuck nodes' state on, this node sent no echo, and nothing freed them. Waiting for the reset, as written above,
  has not run in a lab (decision 3bc). Each restart can fail requests on another DSE node that does not show the
  restarted node `UN` yet (the restart gate). After the last rollback every DSE node is restarted anyway (below), T2's
  restarts counting.
- T3. Run `nodetool status` on every node, DSE and upgraded, this node included: every node `UN` in every node's view
  (P1; if it fails, see the two cases at the end of T2). Then, on this node, `nodetool enablebinary`, and `nodetool
  statusbinary` must print `running`; if T0 changed `start_native_transport`, restore its previous value in the file (it
  takes effect at the next start). Go on with the checks of the restore above (P1, P2 and P4, table counts, serial
  reads, the hints); after the last rollback, then the restart of every DSE node (below).

In the lab T2's restarts ran in A44 (both DSE nodes, the second 8 s after the first showed every node `UN` in its own
view); T1 (by hand, right after the lab's rollback ended, when DSE had been taking clients for 9 s; without T0) and T3
ran in A48, where T2 found no DSE node to restart, and in A50 (T1 about 8 s after DSE took clients), where only T2's
first restart ran (the other DSE node was then watched, and recovered without a restart). T0, T1 and T3 ran in A49 (two
data centers, without internode TLS, as a rehearsal) and in A51 (two data centers, `dc`: T0 set `start_native_transport`
to `false`). T2 ran in A51's second rollback with its list taken from every node's view at the lab's check and the
re-check at each turn, behind the lab's gate, which reads every node's view and waits for the client port; T2 as written
above, its list from this node's view after its `NORMAL` line and the gate of two views (decisions 3ba and 3bb), has not
run (the lab's procedures stay stricter: its gate reads every view, and its check is to wait for that line and 10 s
more, decision 3az, not yet in the lab's playbooks); T2 in one data center with the re-check at each turn has not run.
With DSE's legacy TLS port on every DSE node none of T0 to T3 applies (A48: every node saw this node `UN` 22 s after the
end of the lab's rollback), nor on DSE 6.8 (expected, not run in a lab): if a DSE node still shows this node `DN` 10
minutes after DSE started, see section 6.

**After the last rollback, with internode TLS on DSE 6.9: restart every DSE node** (decision 3ao, in every case; it
replaced decision 3af, which restarted them only on signs of refusal). *The last rollback* is the one after which no
node runs HCD 2.0 any more: every node runs DSE again (the upgrade abandoned, or stopped to start again from section 1
item 0). A rollback while another node still runs HCD 2.0 is not the last: T0 to T3 where they apply, and no restart of
every DSE node; if the remaining upgraded nodes are rolled back later, this restart follows the rollback that leaves no
node on HCD 2.0. If nodes are upgraded again and then all rolled back again, that rollback is a last rollback too, and
this restart is done again. It applies when the cluster runs DSE 6.9 with an `internode_encryption` other than `none`,
with DSE's legacy TLS port (as section 1 requires) or without it. Once the checks of the restore above pass on the last
rolled-back node (after T3 where T0 to T3 apply; the hints check of the restore may go on meanwhile: a DSE node keeps
its hints files across a restart and sends them after it, expected from the lineage, not checked on DSE), and **before
any repair, before NodeSync is turned back on, and before any other operation** (a schema, role or topology change, a
new start from section 1 item 0): restart every DSE node (with several data centers, of every data center *(several data
centers: not validated: no last rollback ran there)*), the rolled-back nodes included, one at a time, each behind the
restart gate above, the last rolled-back node last (in A50, where it was the only one, it was restarted last; whether
the order matters is not known). Every DSE node must restart once after the last rolled-back node started DSE; a DSE
node that T2 restarted in this rollback has done so and is not restarted again, so when T2 restarted every other DSE
node, only the last rolled-back node itself is left. Then run the repair on DSE ("Time limit" above): every command must
exit 0, and a failed one is run again, whole, on its node, once every node shows every node `UN` (P1). *Why:* after the
last rollback with DSE's legacy TLS port, the DSE nodes and the rolled-back nodes may hold each other at a messaging
version below that of DSE 6.9.7: in A48 they mostly connected to each other on `ssl_storage_port`, the port DSE uses for
such a peer (section 0), and at such a version DSE refuses some of its own messages (DSE's source as the collector read
it, A48). A50 (DSE 6.9.26 with `rack`, the rollback of the only upgraded node, one run) saw it: one DSE node's
connections to the rolled-back node were all on `ssl_storage_port` (`ss -tn`), the pair mostly on it, while the other
DSE node's were mostly on `storage_port`. Between the first pair DSE refused NodeSync once it was turned on (85 lines
`Cannot write message READS.NODESYNC … to legacy node`, below WARN, on that DSE node; two segments with the rolled-back
node in `missing_nodes` in `system_distributed.nodesync_status`), and the repairs that either node of the pair
coordinated failed on one keyspace each with `Did not get replies from all endpoints.` (exit code 2, 10 s after that
keyspace's repair started), while the third node's repairs passed. Role changes were not refused. The texts DSE's source
suggested, `Some nodes involved in repair are on an incompatible major version` and `Group <x> does not support
messaging version <x>`, did not appear, so no reliable sign shows the state before something fails. Restarting every DSE
node ended it: afterwards every connection used `storage_port`, NodeSync validated every segment, and the repairs
passed, except one started too early (the restart gate above), which was not repeated. Without DSE's legacy TLS port the
state was not looked for (no lab ran a repair or NodeSync after such a rollback); the same restart covers it. The scope
is internode TLS on DSE 6.9, the case the owner decided: the refusals depend on the version DSE stores for a peer, and
the port is only their visible sign with TLS, but no lab ran the repair on DSE or NodeSync after the last rollback on
DSE 6.9 without internode TLS (not validated), nor was it looked for on DSE 6.8. *If it comes back, or without internode
TLS:* if a repair on DSE still fails (any exit code other than 0, with `Did not get replies from all endpoints.` or
another reason) after it was run again whole with P1 on every node, or a DSE node logs `Cannot write message <verb> … to
legacy node` or `Group <x> does not support messaging version <x>` after the last rollback, stop and report it to the
upgrade owner (not seen in the labs after these restarts). These lines are logged below WARN (A50), and the same lines
from before the restarts, or from the mixed phase (section 3b step 6b), do not count: on every DSE node, after the
repair, and again once NodeSync has validated since it was turned back on (rows of `system_distributed.nodesync_status`
with a `last_successful_validation` later than that time), count them since the later of the node's last DSE start (its
last `Starting up server gossip` line) and the time DSE started on the last rolled-back node (write that time down, as
that node's `system.log` shows it, and use the same value on every DSE node, whose logs are assumed to use the same time
zone: a DSE node that did not restart after the last rollback, as without internode TLS, would otherwise count lines of
the mixed phase) with the command below, which must print `0`; any other output (a count, `t not set`, `no line at or
after t: check t`) is a stop: fix `t` or report (`t` is that time as `YYYY-MM-DD HH:MM:SS`, in the time zone of the
logs; the path of a package install; if the log rotated since, put the rotated files before `system.log`, oldest first,
uncompressed):
```
awk -v t='<YYYY-MM-DD HH:MM:SS>' 'BEGIN {if (t !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]$/) {print "t not set"; bad = 1; exit 2}} !s && match($0, /[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]/) && substr($0, RSTART, RLENGTH) >= t {s = 1; n = 0} /Starting up server gossip/ {n = 0} /Cannot write message .* to legacy node|does not support messaging version/ {n++} END {if (bad) exit 2; if (!s) {print "no line at or after t: check t"; exit 1} print n + 0; exit (n > 0)}' /var/log/cassandra/system.log
```

## 5. After the last node: the flag drop

- F1. Refuse unless all of these hold: `systemctl is-active dse` is inactive on every node; P1 passes on every node of
  every data center and there is one schema version; on every node `compatstatus` answers with no `(pre-4.0 dialect)`
  line, no `known from gossip only` line and `DSE 6 peers on record        : 0`; `grep -v '^#'
  <metadata_dir>/dse-peers-seen` prints nothing (or the file is absent); no `*-v*.hints` file anywhere; monitoring
  green.
- F2. One node at a time: set `internode_compatibility_mode: NONE` in `cassandra.yaml` and remove
  `-Dcassandra.sai.latest.version=...`; `nodetool disablebinary`, then wait 15 s ("Stopping a node" at the top);
  `nodetool drain`, check that it succeeded (it exits 0 and `system.log` shows `DRAINED`), and `systemctl stop hcd`;
  delete `<metadata_directory>/dse-upgrade-in-progress`, `dse-peers-seen`, `dse-peers-seen.tmp` and
  `commitlog/*.log.replayed`; `systemctl start hcd`. `compatstatus` must say `NONE`, every node `UN`, counts right at
  ALL, monitoring green. With several data centers, the nodes of one data center, then those of the next (A49: `dc1`,
  then `dc2`). At the first start in `NONE` the schema version changes: HCD 2.0 then makes the additions to the
  replicated system keyspaces that `DSE_6` defers, and for a few seconds the nodes can show several schema versions
  (A49's client saw three new ones within a second; our DSE 6.8.65 run one), then one: expected. If the start fails:
  restore `cassandra.yaml` and the JVM options, recreate the marker and start with `DSE_6`; the refusal texts of a start
  in `NONE` are in appendix A. In A42 a request reached node 3's client port while its drain closed it, before this rule
  took the traffic off first, and was refused with `Server is shutting down` ("Stopping a node"); with the rule, the
  flag drop of A44 (DSE 6.9.26) had no refused and no failed request.
- F3. Every node on `NONE`: run `nodetool repair -full -pr` on each node in turn (with several data centers, every node
  of every data center, one data center after the other: A49, 3.9 to 5.8 s per node for the keyspaces at the lab's
  size); it skips `system_distributed` (CASSANDRA-9621) and keyspaces with one replica, so also run `nodetool repair
  -full -pr system_distributed` on each node, in the same order (A49: 2.5 to 4.3 s per node). Mandatory: DSE held back
  its hints for upgraded nodes, and hints that DSE nodes dropped, or that expired or were truncated before DSE
  acknowledged them, never reached them. HCD 2.0 repairs every table whatever its NodeSync flag (no `Skipping` line). It
  must finish within the deadline of section 1 item 6.
- F4. Rebuild the reverse index of the permissions, right after the last node restarted in `NONE` and **before any
  `DROP`** of a table, keyspace, function or role: until then a `DROP` leaves the grants of the dropped resource in
  `role_permissions`, and a resource created again with the same name gets them back (`CassandraAuthorizer`). The
  index created at the first `NONE` start holds none of the grants made before. In `cqlsh` connected to one node, as a
  superuser:
  ```
  CONSISTENCY QUORUM;
  COPY system_auth.role_permissions (resource, role) TO '/tmp/role_permissions.csv';
  COPY system_auth.resource_role_permissons_index (resource, role) FROM '/tmp/role_permissions.csv';
  SELECT count(*) FROM system_auth.role_permissions;
  SELECT count(*) FROM system_auth.resource_role_permissons_index;
  ```
  (`COPY` uses the session's consistency level.) The two counts must be equal (one index row per role and resource),
  and both `COPY` commands must report no error.
- **NodeSync after the upgrade** (decision 3ac). HCD 2.0 has no NodeSync, and nothing in it replaces NodeSync. The
  `nodesync` maps stay in the schema (with the flags off since section 1 item 6); HCD 2.0 keeps and ignores them,
  accepts the `nodesync` option of `CREATE TABLE` with the warning `The unsupported 'nodesync' table option was
  ignored.`, and its repair covers every table whatever the flag. After F3, schedule regular repairs, as on any Apache
  Cassandra cluster: every table that takes deletes, in a keyspace with more than one replica, repaired in full at least
  once within its `gc_grace_seconds` (for example `nodetool repair -full -pr`, then `nodetool repair -full -pr
  system_distributed`, on every node in turn, as F3 does), with a margin for a repair that fails and must run again.
  Choosing a repair tool or schedule is outside this runbook.
- Nodes already restarted in NONE show peers still in `DSE_6` with an `X_11_PADDING` JSON in `nodetool gossipinfo`
  until those peers restart; this is harmless.
- Settings that stay after the flag drop (to change later, one rolling restart each, not part of this procedure):
  `-Dcassandra.trie_index_format_version=bb`, `storage_compatibility_mode: HCD_1` (the CIDR and identity tables appear
  only with the 5.0 storage mode), `paxos_variant: v1`, `uuid_sstable_identifiers_enabled: false`; the
  `metadata/nodes.migrated` directory stays.
- `paxos_variant: v1` is pinned (decision 3o): DSE has no Paxos v2, so exactly `v1` is required for the whole mixed
  phase (in `DSE_6` the node refuses to start, and refuses a runtime change, with any other variant, including
  `v1_without_linearizable_reads_or_rejected_writes`, which would make LWTs non-linearizable against DSE), and it
  stays at least until the largest `gc_grace_seconds` (at the time of the upgrade) of the tables that used LWTs has
  passed since the last DSE node was upgraded: DSE's Paxos state in `system.paxos` expires then. Before that, under v2
  a Paxos repair loses a proposal a DSE coordinator got accepted but not committed. After the flag drop nothing
  enforces the pin: it is this procedure's rule (see also section 3b step 3).
- `GRANT UNMASK` and `GRANT SELECT_MASKED` are allowed again, and so are schema changes (`DROP` only after F4) and
  topology operations.

## 6. Troubleshooting

| Symptom | Where |
|---|---|
| A node refuses to start, or an operation or query is refused | appendix A: look the text up by its first words |
| `Cannot decode system.paxos.<column> …` | below |
| `internode_compatibility_mode DSE_6 requires paxos_variant v1, found <variant>` | below |
| `Batch <id> of system.batches, … cannot be decoded` | below |
| `Server is shutting down` at a client | "Stopping a node"; appendix C |
| A DSE node `DN` on an upgraded node after its restart | section 3b step 6, section 3 "Seeds" |
| An upgraded node `DN` on another upgraded node for minutes, its gossip current | section 3b step 6c |
| After a rollback with internode TLS, other nodes show the rolled-back node `DN` and requests through it fail | below; section 4, "With internode TLS on DSE 6.9" |
| ERROR `Unexpected error while negotiating internode protocol handshake` on a DSE node | expected on a node rolled back to DSE, at most once per upgraded node at its DSE start (section 4, "What to expect in the logs at DSE's start"); anywhere else, report it (section 3b step 5) |
| `hints not acknowledged by DSE 6 node` | section 3, "Hints to DSE nodes" |
| `unable to convert the hints file` | section 3b step 4; appendix A, "Hints" |
| A DSE coordinator fails SAI queries (`Cannot write message … to legacy node`) | section 3b step 6b |
| After the last rollback (no node on HCD 2.0), a repair on DSE fails, or a DSE node logs `Cannot write message <verb> … to legacy node` or `Group <x> does not support messaging version <x>` | section 4, the end of "With internode TLS on DSE 6.9": with internode TLS on DSE 6.9, every DSE node is restarted before any repair, and if it happens after those restarts, report it; without internode TLS on DSE 6.9, report it |
| `WriteTimeout` (write type `CAS`) to a serial read | section 0 |
| `schema push (ignored)` in `compatstatus`, DSE schema version changed | section 0 |

### `Cannot decode system.paxos.<column> of table <id>, row_key 0x<key>`

HCD 2.0 reads the Paxos state DSE wrote (messaging versions 256, 512, 768, 1024, 1280 and 1536). A row stored with any
other version of 256 or more fails the LWTs of its partition with this error, and its Paxos repair too when the
round's ballot carries a serial consistency, until the row expires (DSE wrote it with the TTL of the table's
`gc_grace_seconds`). To remove it sooner, as a superuser connected to each replica in turn (`system.paxos` is local to
each node):

1. Read the write times of the row: `SELECT writetime(in_progress_ballot), writetime(in_progress_read_ballot),
   writetime(proposal_ballot), writetime(proposal_version), writetime(most_recent_commit_at) FROM system.paxos WHERE
   row_key = <key> AND cf_id = <table id>;`
2. Delete that one row above the largest of them: `DELETE FROM system.paxos USING TIMESTAMP <largest + 1> WHERE
   row_key = <key> AND cf_id = <table id>;`. One row per statement; never delete a range of `cf_id` (not supported,
   not tested).
3. During the mixed phase repair is refused: the next serial read or LWT of the partition completes the round. After
   the flag drop, run `nodetool repair --paxos-only <keyspace> <table>`.

Each failed load of Paxos state also logs a suppressed `AssertionError` from `PaxosState.close`; it is a known side
effect of the failure (a double close), not a separate problem.

### `internode_compatibility_mode DSE_6 requires paxos_variant v1, found <variant>`

In `DSE_6` the node starts only with exactly `paxos_variant: v1`. The texts are `internode_compatibility_mode DSE_6
requires paxos_variant v1, found <variant>: DSE 6 has no Paxos v2` for a v2 variant, and `internode_compatibility_mode
DSE_6 requires paxos_variant v1, found v1_without_linearizable_reads_or_rejected_writes: with it SERIAL and
LOCAL_SERIAL reads propose nothing, which breaks the linearizability of LWTs against the DSE nodes`. Set
`paxos_variant: v1` (or remove the line: `v1` is the default) and start again. A change at runtime (JMX) is refused
with `changing paxos_variant to <variant> is refused while the DSE 6 upgrade is in progress
(internode_compatibility_mode: DSE_6 …)` and counted by `nodetool compatstatus`; in `NONE` the same refusal applies to
a v2 variant while DSE nodes are still in gossip.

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

### After a rollback with internode TLS, the other DSE nodes show the rolled-back node `DN`

*Symptom* (A44 and A50, DSE 6.9.26, `internode_encryption: rack`, DSE's `enable_legacy_ssl_storage_port: false`, the
rolled-back node the only upgraded node): after a node is rolled back to DSE (section 4), `nodetool status` on each
other DSE node shows it `DN`, and it stays so (in A44 for about 90 minutes, until those nodes were restarted; in A50
until the first restart, whose command came 8 min 24 s after the node showed itself `UN`); on the rolled-back node,
`nodetool status` shows itself `UN` (and most likely the stuck DSE nodes `DN`: inferred from its log, A52). Every client
request it coordinates fails at once with `Unavailable` (`Cannot achieve consistency level QUORUM`, one alive replica:
itself); requests coordinated by the other nodes succeed. Before any DSE restart, no WARN or ERROR line of the other DSE
nodes names it. To confirm: on the rolled-back node, `ss -tln` lists `storage_port` (7000) but not `ssl_storage_port`
(7001); on each other DSE node, `system.log` repeats the INFO `Creating SSL handler for <rolled-back
node>:<ssl_storage_port>` (once a second or more often in the lab), `ss -tn` shows no connection to the rolled-back node
(in A50 each showed one connection from it, to its own `storage_port`, opened at the rolled-back node's start), and
`nodetool gossipinfo` shows it with `STATUS:<n>:hibernate,true` and `heartbeat:0`.

*When it was seen:* in A44 and A50, where every other node ran DSE at the rollback, and in A51 on one DSE node (two
data centers, another node still upgraded; below). In A48 (the same DSE release, settings, build and lab), with another
node still on HCD 2.0, the other DSE node saw the rolled-back node `UN` 30 s after the end of the lab's rollback,
without a restart, and dialed it on `storage_port`. Expect the symptom at least after the rollback of the only upgraded
node; with another node still upgraded, A48 did not see it and A51 did on one DSE node (below); check for it after any
rollback (section 4, T2).

*Cause:* while the node ran HCD 2.0 the other DSE nodes dialed it on its `ssl_storage_port` (section 0); after the
rollback they go on dialing that port, where DSE 6.9 listens only with `enable_legacy_ssl_storage_port: true`. In A50's
logs: at the rolled-back node's start each other DSE node dialed its `storage_port` once, received its first gossip
state (`hibernate`; DSE announces a dead state from its gossip start until its own `NORMAL`, A52), marked it down and
from then on dialed `ssl_storage_port` only; they applied no later state of the rolled-back node, and it applied none of
theirs. Why the port changes is read in DSE 6.9.26's code (below; A59 Q59.4, Q59.5). A DSE node that reaches the
rolled-back node ends it for the others: an upgraded node, which dials DSE 6.9.26 on `storage_port` (A48), or a DSE node
just restarted (A50). It most likely passes the rolled-back node's state on to the other DSE nodes (inferred); in A50
the other DSE node then showed it `UN` about two minutes later, without a restart, once both sides had reset their
connections after 11 failed echo attempts (WARN `Resetting connection pool to <address>, too many failed echo attempts:
11`) and the rolled-back node had connected to it again. It needs an encrypted pair: the rollbacks without internode TLS
did not show it (A42). A52's logs (A51's run) add how a DSE node gets there or out (inferred from their timing and DSE's
source, A53 and A59): when it marks the rolled-back node down on that dead state, it opens its connections to it again
on `ssl_storage_port`: at the node's generation change DSE stores the messaging version the node gossiped before,
HCD 2.0's 12, over the one an earlier connection from the node gave, and ignores the node's new version while its state
is the dead one (DSE 6.9.26's code, A59 Q59.4, Q59.5); a connection that the rolled-back node opens to it after that
moves it to `storage_port`. At its gossip settle the rolled-back node opens its message connections only to the nodes it
holds alive, so a DSE node it reached before that node marked it down, and could not reach again, stays on
`ssl_storage_port`. With DSE's legacy TLS port on, the same sequence did no harm: DSE listens on `ssl_storage_port` too
(A52, the first rollback).

*With several data centers* (A51, DSE 6.9.26, `internode_encryption: dc`, the legacy port off, another node still
upgraded): every other node showed the rolled-back node `DN` until it had joined (its own `NORMAL` line), whatever its
data center and product; all but one showed it `UN` 1.6 to 3.3 s after that line, by themselves. One DSE node of the
other data center, the first the rolled-back node dialed at its start, stayed `DN`; the rolled-back node's own log had
marked every peer `UP` except that node (its `nodetool status` was not captured; its view most likely showed only that
node `DN`: inferred, A52). It was restarted at its turn and every node then showed the rolled-back node `UN` (section 4,
T2; A52). It would most likely have been freed about 94 s after that line, by the echo reset of the rolled-back node
(DSE's source, A53; inferred).

*Remedy:* section 4, "With internode TLS on DSE 6.9": `nodetool disablebinary` on the rolled-back node (T1); then, once
its `system.log` shows its own `NORMAL` line, `nodetool status` on it: of the DSE nodes it shows `DN`, the restart
candidates are those it sends no echo to, and those still `DN` in its view after its WARN `Resetting connection pool to
/<that node>, too many failed echo attempts: <x>` (or after 10 minutes); restart them one at a time, each only if it
still shows the rolled-back node `DN` at its turn (with several data centers, those outside its data center first), each
behind the restart gate (the restarted node shows every node `UN`, the rolled-back node shows it `UN`, polled every 10 s
on those two nodes, its client port is open, and the clients' errors are watched for the rest; stop and report if that
takes more than 10 minutes), never an upgraded node; then T3 (P1, then `nodetool enablebinary` on it). After the last
rollback, the rolled-back node itself is then restarted the same way before any repair (section 4, the end of "With
internode TLS on DSE 6.9"). *Prevention:* DSE's legacy TLS port on every DSE node before the first upgrade, which
section 1 requires ("Internode TLS on DSE 6.9", decision 3ad). If this happens with that setting, or on DSE 6.8, report
it to the upgrade owner.

## Appendix A. Error and refusal texts

The refusals of stages 1, 2 and 9 and the texts an operator acts on, quoted from the HCD 2.0 source of a build that
meets the build requirement of section 1. `<…>` marks a value the node fills in; `…` marks a part left out here;
square brackets around a `<…>` placeholder alone are printed by the node (a list), other square brackets mark a part
present only in some cases. "Refused at startup" texts end the start: the node logs them at ERROR and exits. Most
texts name their own remedy; the remedies below say what to do in this procedure. Left out: DEBUG and INFO lines that
need no action, the WARNs that confirm an override set on purpose (each override names itself in its WARN), and the
WARNs of rare file-system failures (a file that cannot be moved, deleted or listed: they name the file and what to
do). Override properties go into `conf/jvm-server.options` (or `JVM_EXTRA_OPTS`) as `-D<property>=true` and none is
used without the upgrade owner's decision; each logs a WARN at every start, except `allow_ddl` (no log line),
`ignore_dse_peers` (a WARN only when the marker or the record of DSE peers is present),
`dse_restrictions_local_check_only` (a WARN only when the cluster-wide read fails) and `ignore_dse_restrictions` (a
WARN only when it drops something or a read fails).

### A.1 Configuration of the mode (stage 1), refused at startup

* `internode_compatibility_mode DSE_6 requires storage_compatibility_mode HCD_1, found <mode>: DSE 6 cannot read data
  written in a newer storage format` — set `storage_compatibility_mode: HCD_1` (section 3b step 3).
* `internode_compatibility_mode DSE_6 requires paxos_variant v1, found <variant>: DSE 6 has no Paxos v2`, and, for
  `v1_without_linearizable_reads_or_rejected_writes`, `…: with it SERIAL and LOCAL_SERIAL reads propose nothing, which
  breaks the linearizability of LWTs against the DSE nodes` — set `paxos_variant: v1` (section 6).
* `internode_compatibility_mode DSE_6 requires sstable.selected_format bti, found <format>: DSE 6 only reads its own
  trie format` — set `sstable: selected_format: bti`.
* `internode_compatibility_mode DSE_6 requires the default compression selector, but
  cassandra.sstable.compression.selector.class=<class>: that class chooses the compressor of new tables, flushes and
  compactions, which DSE 6 is not known to read; remove -Dcassandra.sstable.compression.selector.class from the JVM
  options (conf/jvm-server.options or JVM_EXTRA_OPTS for the node, conf/jvm-clients.options or JVM_OPTS for a tool),
  then restart the node or run the tool again` — remove the property where the text says.
* `internode_compatibility_mode DSE_6 requires flush_compression fast or table, found <value>: flushes would write
  sstables compressed with <compressor>, which DSE 6 is not known to read; set flush_compression: fast in
  conf/cassandra.yaml, then restart the node or run the tool again` — set `flush_compression: fast`, or remove the line
  (section 3b step 3); `<compressor>` is `AdaptiveCompressor` for `adaptive` and `NoopCompressor` for `none`.
* `internode_compatibility_mode DSE_6 requires trie index format version bb, but
  cassandra.trie_index_format_version=<value>: DSE 6 cannot read newer trie indexes` — set
  `-Dcassandra.trie_index_format_version=bb`, or remove the property.
* `internode_compatibility_mode DSE_6 requires trie index format version bb, but the format was already initialised
  with <version>; start with -Dcassandra.trie_index_format_version=bb` — add that property and start again.
* `internode_compatibility_mode: unknown value <value>, expected NONE or DSE_6` — the system property
  `cassandra.internode_compatibility_mode` has a wrong value: fix or remove it.
* `cassandra.internode_compatibility_mode.dse_version is '<value>': it must be the DSE version 6.8.0 or 6.8.1, which
  this node gossips to DSE nodes so that they do not send it the range reads of a storage-attached index query with a
  verb only DSE nodes understand, or 'none'` — remove the property (default 6.8.1) or set `none` (section 3b step 6b).

Expected at every start in `DSE_6` (WARN): `Running in internode_compatibility_mode DSE_6: the node writes trie bb
sstables with numeric generations and requires paxos_variant v1; it speaks with DSE 6 peers the pre-4.0 internode
dialect DSE uses with non-DSE peers, until the flag is dropped` (builds before 2026-10-07 end it with `the internode
behaviour of the mode is enabled by the following stages of the upgrade support`, an outdated clause). With
`uuid_sstable_identifiers_enabled: true` (WARN): `internode_compatibility_mode DSE_6 forces
uuid_sstable_identifiers_enabled off: DSE 6 only parses numeric sstable generations` — set it to `false`. With
`dse_version=none` (WARN): `This node gossips no DSE version to DSE nodes
(cassandra.internode_compatibility_mode.dse_version=none): DSE nodes that stored one for it when it ran DSE send it
the range reads of storage-attached index queries with a verb it cannot receive, unless they run with
-Ddse.disable_endpoint_group_range_reads=true` — expected only with the fallback of section 3b step 6b.

### A.2 Startup checks (stage 2), refused at startup

* `cannot enter DSE_6 compatibility mode: the node already ran without it, these files could not be read by DSE 6
  after a rollback: <files>. Restore the node from its pre-upgrade snapshot. Deleting these files instead loses this
  node's copy of their data: do it only if that data is replicated on other nodes, and repair the node once the
  compatibility mode is dropped` — the node ran HCD 2.0 without `DSE_6` (it wrote trie sstables newer than `bb`, big
  sstables newer than `me`, UUID-named sstables or a commit log segment of HCD 2.0's own version). Roll it back
  (section 4, from the snapshot of section 3b step 1) and upgrade it again with the configuration of section 3b
  step 3. No override.
* `internode_compatibility_mode is NONE but <evidence>: DSE 6 peers may still be in the cluster. Set
  internode_compatibility_mode: DSE_6, or <remedy>, or start with
  -Dcassandra.internode_compatibility_mode.ignore_dse_peers=true` — `<evidence>` is `the DSE 6 upgrade marker
  <metadata_directory>/dse-upgrade-in-progress is present` and/or `the record of DSE 6 peers
  <metadata_directory>/dse-peers-seen listing [<peers>] is present` (or `cannot be read (…)`). A node started with
  `NONE` before the flag drop, or a flag drop with a file left. Before the flag drop: set `DSE_6` back. At the flag
  drop: check F1, then delete the files as F2 says; the record empties itself once the node has seen every listed peer
  at messaging version 4.0 or later. The override is for a lost marker only.
* `Unable to read the record of DSE 6 peers <metadata_directory>/dse-peers-seen` — make the file readable by the
  user HCD 2.0 runs as.

Logged (not refusals): INFO `Wrote the DSE 6 upgrade marker <path>` at the first `DSE_6` start; ERROR `Unable to write
the DSE 6 upgrade marker <path>: unless the file exists, a later start with internode_compatibility_mode NONE will not
be refused while DSE 6 peers may remain; create it by hand` — create the empty file by hand. With the override, WARN
`<…> but ignored (cassandra.internode_compatibility_mode.ignore_dse_peers=true); DSE 6 peers, if any, will be
unreachable`. With an EC2 snitch on the standard names, WARN `DSE 6 compatibility mode: <Ec2Snitch or
Ec2MultiRegionSnitch> names this node's data center <dc> and rack <rack> with ec2_naming_scheme=standard, the default;
DSE 6 always used the legacy EC2 names (data center us-east and rack 1a for the zone us-east-1a), so the data center
and rack checks refuse the start of a node that ran DSE, unless cassandra.ignore_dc and cassandra.ignore_rack are set.
Set ec2_naming_scheme=legacy, and DSE's dc_suffix, in cassandra-rackdc.properties (see the DSE 6 upgrade runbook,
section 1 item 0)`, followed by the upstream refusal of the changed data center or rack — set what it says (section 1
item 0) and start again; do not use `ignore_dc` or `ignore_rack`.

### A.3 DSE access controls (stage 9, `SECURITY.md`), refused at startup

* `internode_compatibility_mode DSE_6 refused: DSE access controls that this software does not enforce would grant
  access if ignored (found by <source>): <what>. Roll this node back to DSE (the rollback procedure of the runbook),
  remove them there (<remedies>) and upgrade it again; or start with
  -Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true to drop them knowingly` — `<source>` is
  `this node's replica` (first pass), `a LOCAL_QUORUM read` (second pass, after joining) or `this node's replica
  only: the cluster-wide read failed (…)` (with `dse_restrictions_local_check_only`); `<what>` lists `RESTRICT
  [<entries>]`, `row-level grants [<entries>]` and `row-level restricted tables in the schema [<ks>.<table> (tenant
  column <column>)]`; `<remedies>` are `UNRESTRICT the roles`, `REVOKE the row-level grants` and `UNRESTRICT ROWS ON
  <ks>.<table>` (the first 20 tables named). When the rows come from this node's replica it adds `The replica may also
  hold partitions this node no longer owns: if the rows listed from system_auth.role_permissions are stale, run
  nodetool cleanup system_auth on DSE.` Remedy: section 4, then the statements on DSE, then section 3 again.
* `internode_compatibility_mode DSE_6 refused: unable to read system_auth.role_permissions on this node (<error>), so
  the DSE access controls this software does not enforce cannot be checked` — the node's own `system_auth` cannot be
  read: check its data directories (section 3b step 3).
* `internode_compatibility_mode DSE_6 refused: unable to read system_auth.role_permissions at <level> (<error>)[ after
  <n> attempts in <s> s], so the DSE access controls this software does not enforce cannot be checked across the
  cluster; make the replicas of system_auth reachable, or start with
  -Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true to rely on the check of this node's
  replica alone` — not enough `system_auth` replicas up within the wait (WARN `The startup check of the DSE access
  controls could not read system_auth.role_permissions at <level> (attempt <n>: …); retrying in 5 s, …` before it).
  Start the other nodes, or use the property once (section 3, "Starting an upgraded node while other replicas are
  down").
* `internode_compatibility_mode DSE_6 refused: invalid value '<value>' for
  cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds: a number of seconds is expected` — fix
  the property.

Logged: ERROR every 10 minutes from the periodic check, `The periodic check (<source>) found DSE access controls this
node does not enforce: <what>; <…>do not run GRANT, REVOKE, RESTRICT, UNRESTRICT, RESTRICT ROWS or UNRESTRICT ROWS on
DSE nodes during the upgrade<…>` — someone changed access controls on DSE during the upgrade: report it; the node
refuses its next start. WARN `DSE access controls that this software does not enforce are ignored
(cassandra.internode_compatibility_mode.ignore_dse_restrictions=true) and access opens up accordingly (<source>):
<what>` with the override. WARN `Found <n> grant(s) of UPDATE or TRUNCATE alone in system_auth.role_permissions
(<source>), written by DataStax Enterprise: …` and `DSE AUTHORIZE FOR delegation in system_auth.role_permissions is
not enforced by this software and is dropped …` (`SECURITY.md` section 2).

### A.4 DSE features outside DSE core (stage 9, decision 3j), refused at startup

* `internode_compatibility_mode DSE_6 refused: found traces of DSE features that this software does not support; only
  DSE core (the Cassandra workload) can be upgraded. <feature>: <traces>[; …]. Roll this node back to DSE (the
  rollback procedure of the runbook), remove them there (<remedies>) and upgrade it again (see the DSE 6 upgrade
  runbook)` — `<feature>` is `DSE workloads other than Cassandra`, `DSE Search`, `DSE Graph`, `DSE Analytics, DSEFS
  and CFS` or `DSE Advanced Replication`; the traces are workloads of `this node (nodes/local)` or of a `peer <ip>
  (nodes/peers)`, keyspaces, `index <ks>.<table>.<index> (<class>)` and `directory <path>` (a `solr.data` directory).
  With traces in `nodes/peers` it adds `An entry of nodes/peers is stale when that node has since been restarted as a
  Cassandra-only node or has left the cluster: if every entry listed from nodes/peers is stale, start with
  -Dcassandra.internode_compatibility_mode.ignore_dse_peer_workloads=true instead (…)`. Remedy: section 1 item 1b and
  appendix B, after a rollback (section 4).
* The same prefix with `cannot check for traces of DSE features that this software does not support; …` and `Make
  <nodes/local|nodes/peers|nodes/local and nodes/peers> readable: the files DSE wrote in the metadata directory, left
  in place in DSE_6 mode (restore them from the pre-upgrade snapshot if they are damaged)[;
  -Dcassandra.internode_compatibility_mode.ignore_dse_peer_workloads=true leaves nodes/peers unchecked]` — DSE's node
  files cannot be read: fix their permissions or restore them.
* `internode_compatibility_mode DSE_6 refused: the schema contains the DSE Search index <ks>.<table>.<index>
  (<class>); DSE Search is not supported by this software. Roll this node back to DSE (the rollback procedure of the
  runbook), drop the search index there (DROP SEARCH INDEX ON <ks>.<table>) and upgrade it again` — as above.

Logged when the check passes (INFO): `DSE 6 compatibility mode: no trace of DSE Search, Graph, Analytics, DSEFS, CFS
or Advanced Replication found`. In `NONE` mode (after the flag drop), refused at startup:
`internode_compatibility_mode NONE refused: the schema still contains the DSE-only index <ks>.<table>.<index>
(<class>). DSE Search and the other DSE features outside DSE core are not supported by this software, and a cluster
using them cannot be upgraded: the index must be dropped on DSE before the upgrade (the runbook's preflight and the
DSE_6 startup checks refuse it)` — a search index that escaped the checks: report it.

### A.5 SAI version pin (stage 9, decision 3h), refused at startup

* `internode_compatibility_mode DSE_6 refused: the SAI on-disk version is not pinned (cassandra.sai.latest.version is
  not set, so this node writes version ec) but <the cluster|this node> ran DSE <6.8|6.9> (<releases>), which writes
  SAI version <aa|ca>. Add -Dcassandra.sai.latest.version=<aa|ca> to conf/jvm-server.options (or JVM_EXTRA_OPTS) and
  restart; …` — add the pin (section 2).
* `internode_compatibility_mode DSE_6 refused: cassandra.sai.latest.version is <value> but <the cluster|this node> ran
  DSE <…> (<releases>), which writes SAI version <aa|ca>. Set -Dcassandra.sai.latest.version=<aa|ca> in
  conf/jvm-server.options (or JVM_EXTRA_OPTS) and restart; …` — correct the pin.
* `internode_compatibility_mode DSE_6 refused: <the SAI on-disk version is not pinned (…)|cassandra.sai.latest.version
  is <value> but only aa (DSE 6.8) or ca (DSE 6.9) can be pinned> and the DSE release the cluster ran cannot be
  determined (<reason>). <Add|Set> -Dcassandra.sai.latest.version=aa for DSE 6.8 or -Dcassandra.sai.latest.version=ca
  for DSE 6.9 <to|in> conf/jvm-server.options (or JVM_EXTRA_OPTS), matching the DSE release of the cluster, and
  restart; …` — set the pin of the cluster's release (section 2 table).
* `internode_compatibility_mode DSE_6 refused: cassandra.sai.version.selector.class is <class>: that class, not
  cassandra.sai.latest.version, chooses the SAI on-disk version this node writes, so the version cannot be pinned.
  Remove -Dcassandra.sai.version.selector.class from conf/jvm-server.options (or JVM_EXTRA_OPTS) and restart; …`.
* `internode_compatibility_mode DSE_6 refused: the DSE releases stored for this node and its saved peers are not all
  of one DSE version (<groups>), so the SAI on-disk version to pin cannot be chosen. The upgrade requires one DSE
  release across the cluster: …` — bring every node to one DSE release first (P3). A stale peer row: the text names
  the one-start override `-Dcassandra.internode_compatibility_mode.ignore_sai_version_pin=true`.
* `internode_compatibility_mode DSE_6 refused: the DSE release stored for this node or its saved peers, from which
  the SAI on-disk version to pin is chosen, cannot be read (<error>)…` — DSE's node files cannot be read.

Every SAI text ends with `; -Dcassandra.internode_compatibility_mode.ignore_sai_version_pin=true starts the node
despite this check (with a warning), for a node that will not be rolled back to DSE` (except the mixed-release text,
which explains the override itself). Logged when the check passes (INFO): `DSE 6 compatibility mode: SAI on-disk
version pinned to <aa|ca> (cassandra.sai.latest.version), <derived from DSE <…> (<releases>)|set explicitly; …>`.

### A.6 Security settings that need tables DSE lacks (stage 9), refused at startup

* `internode_compatibility_mode DSE_6 refused: <setting> reads <tables>, which DSE 6 does not have: …; use <class>
  until then[. …]` — `<setting>`
  is `network_authorizer <class>` (use `AllowAllNetworkAuthorizer`), `cidr_authorizer <class>` (use
  `AllowAllCIDRAuthorizer`) or `authenticator <mutual TLS class>` (use `PasswordAuthenticator`): their tables are
  created only after the flag drop (`network_permissions`) or with the 5.0 storage mode (`cidr_permissions`,
  `cidr_groups`, `identity_to_role`). Use the named class during the upgrade.

### A.7 Operations refused during the upgrade (stage 9)

`<operation> is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6[, DSE 6 peers:
[<peers>]]); finish the upgrade of every node and drop the mode first` on an upgraded node, and `<operation> is
refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: NONE, but DSE 6 peers are in the
cluster: [<peers>]); finish upgrading (or remove) the DSE 6 nodes first` on a node in `NONE` that still sees DSE
nodes. The operations: `repair`, `decommission`, `move`, `removenode`, `removenode force`, `rebuild`, `bootstrap
resume`, `upgradesstables`, `recompress_sstables`, `import`, `refresh`, `assassinate`, `resetlocalschema` and
`changing paxos_variant to <variant>`; each refusal is counted under that name in `nodetool compatstatus` (`Requests
refused (upgrade)`). Remedy: wait for the flag drop (section 1 item 5).

At startup, a new or replacing node is refused: `bootstrapping a new node (bootstrap state <state>) is refused while
the DSE 6 upgrade is in progress (…)` or `replacing a node is refused while …` (in `DSE_6`), and `bootstrapping a new
node is refused while the DSE 6 upgrade is in progress (DSE 6 nodes in gossip: [<peers>]); finish upgrading (or
remove) the DSE 6 nodes first` (or `replacing a node …`) for a node without the mode. Remedy: no topology change until
after the flag drop.

Repair messages: `repair is refused during the DSE 6 upgrade: repair messages cannot be exchanged with a peer speaking
the pre-4.0 dialect (DSE 6); run repair after the flag is dropped`.

Schema changes, to the client: `schema changes are frozen during the DSE 6 upgrade; run them after the flag is
dropped (or start the node with -Dcassandra.internode_compatibility_mode.allow_ddl=true)` — run the DDL after the
flag drop; a statement that changes nothing (`CREATE … IF NOT EXISTS` of an existing object) runs. Do not use
`allow_ddl` (section 0).

Grants, to the client: `<permissions> cannot be granted with internode_compatibility_mode DSE_6: DataStax Enterprise,
which reads the same system_auth.role_permissions, does not have <it|them>. Grant <it|them> once the upgrade is
complete (internode_compatibility_mode NONE on every node)` (an explicit `GRANT UNMASK` or `SELECT_MASKED`), and the
client warning `<permissions> not granted to role '<role>' on <resource>: with internode_compatibility_mode DSE_6 only
the permissions DataStax Enterprise also has are written. Grant <it|them> once the upgrade is complete
(internode_compatibility_mode NONE on every node)` (a `GRANT ALL`). Grants are not part of this procedure ("Security
first", rule 4).

Partition denylist: `the partition denylist is unavailable: table system_distributed.partition_denylist is missing in
internode_compatibility_mode DSE_6 (DSE 6 does not have it): the replicated system keyspaces keep DSE 6's definitions
during the upgrade, and this software creates its own tables in them at the first start with
internode_compatibility_mode NONE` — available after the flag drop.

### A.8 Reads (stage 7)

To the client: `DSE 6 compatibility mode: <feature> is not available while the upgrade from DSE 6 is in progress; run
the query once internode_compatibility_mode is NONE on every node`, where `<feature>` is `an index hint`, `a
disjunction (OR) in the WHERE clause`, `a row-filter expression of kind <n>`, `a user-defined row-filter expression`,
`a map entry compared with <operator>`, `the <operator> operator` or `GROUP BY with a selector function`; counted as
`read with <feature>`. These features did not exist on DSE: change the query or wait for the flag drop.

### A.9 Gossip, schema and messaging (stages 7 to 9), logged

* WARN every 10 minutes: `DSE 6 upgrade in progress (internode_compatibility_mode: DSE_6): <n> peer(s) speaking the
  pre-4.0 dialect or on record as DSE 6 peers: [<peers>]; requests refused so far: <n>[ {<reason>=<count>, …}]`;
  once no DSE peer is left: `… no peer speaks the pre-4.0 dialect any more and none is on record; once every node runs
  this software, drop the mode and delete the upgrade marker` — the cue for section 5.
* INFO (at most every 10 minutes): `Answering with no schema the schema pulls of peers that do not speak this node's
  messaging version, DSE 6 nodes in the first place (for example <ip>): in internode_compatibility_mode DSE_6 the
  schema is frozen and this node's schema must not reach the DSE 6 nodes` — expected (section 3, "Expected load").
* WARN (at most every 10 minutes): `Ignoring the schema pushes of peers that do not speak this node's messaging
  version, DSE 6 nodes in the first place (for example <ip>): in internode_compatibility_mode DSE_6 the schema is
  frozen, and a schema change made on a DSE 6 node during the upgrade does not reach this node` — a schema change was
  made on DSE: section 0.
* INFO at start, with internode encryption on, `legacy_ssl_storage_port_enabled: false` and `ssl_storage_port` other
  than `storage_port` (one line per listening address): `DSE 6 compatibility mode: also listening for TLS-only
  internode connections on /<address>:<port> (ssl_storage_port) although legacy_ssl_storage_port_enabled is false,
  because DSE 6 nodes connect to this node on ssl_storage_port whenever internode_encryption (<mode>) encrypts the
  connection` — expected (section 0, section 3b step 4).
* WARN (at most every minute): `DSE 6 compatibility mode: not sending <verb> to <ip>: the verb does not exist in the
  pre-4.0 dialect that peer speaks`, counted as `verb <verb> to a DSE 6 peer` — a request type DSE cannot receive
  (for example Paxos v2 or repair): it fails at once instead of timing out; `<connection> not sending <verb>: the verb
  does not exist in the pre-4.0 dialect this peer speaks (DSE 6 compatibility mode)` for one queued before the peer's
  version was known. Report any that is not explained by an operator action.
* WARN `Cannot find index type <class> of index <index>; running in internode_compatibility_mode DSE_6, so it is
  loaded as a no-op index (drop it before switching internode_compatibility_mode back to NONE; a node in NONE mode
  refuses to load it)` — an index class section 1 (appendix B, `UNLOADABLE_CLASS`) should have removed: report it.
* Materialized views: `materialized view data with a DSE hidden column this software does not reproduce` and `read of
  a materialized view filtering on a DSE hidden column` (counted refusals; the messages from DSE are refused rather
  than return wrong view rows) — a view section 1 item 2 should have dropped: report it.

### A.10 Commit log, hints, Paxos and batchlog (stages 7 and 10)

* WARN, once per DSE commit log segment at the first `DSE_6` start (expected): `Commit log segment <file> was written
  by DataStax Enterprise 6 and read at the start (replayed, or skipped as empty); its mutations of tables unknown to
  this software (DSE-only tables, listed by the "Skipped ... mutations from unknown" lines above), if any, were
  skipped. Renamed to <file>.replayed so that it is not replayed again. …` — nothing to do; the `.replayed` files are
  removed at the rollback (section 4) or the flag drop (F2).
* `Unable to verify commit log segments on disk: cannot list <directory>` (refused at startup, stage 2) — make the
  commit log directory readable by the user HCD 2.0 runs as.

* WARN `DSE 6 compatibility mode: unable to convert the hints file <file> written by DataStax Enterprise 6<…>, left in
  place with its companion files: <reason>. The conversion is tried again at the next start of this node; until then
  its hints are delivered only if this node is rolled back to DSE, and otherwise a repair of the affected tables once
  internode_compatibility_mode is dropped restores them.` — fix the reason (disk space, permissions) and restart the
  node; P7 fails while the file is there.
* WARN `DSE 6 compatibility mode: hints not acknowledged by DSE 6 node <node>: <n> in file <file>; the file stays and
  is sent again from that page. …` — section 3, "Hints to DSE nodes".
* `Cannot decode system.paxos.<column> of table <id>, row_key 0x<key>: it was stored with messaging version <n>, which
  is not a DSE 6 version (256, 512, 768, 1024, 1280 or 1536). Lightweight transactions and Paxos repair of that
  partition fail until the row expires, with the TTL DSE gave it from the table's gc_grace_seconds, or a superuser
  deletes it from system.paxos on each replica` — section 6.
* ERROR `Batch <id> of system.batches, <stored with messaging version <n>|stored without a messaging version>, cannot
  be decoded: <reason>. It is kept in the batchlog and not replayed; the other batches are replayed as usual. …` and
  WARN every 10 minutes `<k> batches of system.batches cannot be decoded and are kept in the batchlog, not replayed:
  <ids>. See the error logged for each when it was first met` — section 6.
* WARN `Skipped batch replay of <id> (stored by DSE 6 with messaging version <n>; its mutations, none of which is
  replayed, write to <tables>, the first table of each mutation) due to <reason>` — a DSE batch for a table this
  software does not have (a DSE-only table): its writes are dropped, as for a dropped table.

### A.11 The preflight tool (`dsepreflight`)

Node mode (section 1 item 0, P0): exit 0 = ready (warnings included), 1 = at least one blocking finding, 2 = the node
could not be inspected. Every finding has a stable code, a message and a remedy; the blocking codes and what they ask
are in appendix B, the security ones in "Security first". In node mode two findings ask for settings in HCD 2.0 (and
`INTERNODE_TLS` on DSE 6.9.7 and later for one DSE setting, section 1): `EC2_NAMING` (a warning:
`ec2_naming_scheme=legacy` and DSE's `dc_suffix`, section 1 item 0) and `INTERNODE_TLS` (DSE encrypts internode traffic:
carry the keys of `server_encryption_options` HCD 2.0 accepts and `ssl_storage_port`, keep
`legacy_ssl_storage_port_enabled: false`, sections 0 and 3b step 3; in builds with stage 15 (a)'s code round of
2026-10-20, newer than the build requirement, the remedy adds after `carry ssl_storage_port: <port>`: `(check DSE's JVM
options for a -Dcassandra.ssl_storage_port, which must be absent or give that same ssl_storage_port (required: DSE
honours it over cassandra.yaml, and this tool reads cassandra.yaml only; check it by hand: runbook appendix A.11))`,
check (1) below (unit tests only); the required build does not ask it, and check (1) covers it either way).
*(2026-10-08, builds with stage 12b's code round of that date, decision 3am; the blocking finding has run in unit tests
only, not in a lab)* `INTERNODE_TLS` blocks on DSE 6.9.7 and later (the release `nodes/local` records) when DSE's
`cassandra.yaml` does not set `server_encryption_options.enable_legacy_ssl_storage_port` to a value DSE reads as true
(`false`, empty, absent, or anything else): its remedy starts `set enable_legacy_ssl_storage_port: true on every DSE
node (required, runbook section 1, "Internode TLS on DSE 6.9")`, then says to change the key's line or add it, and how
the DSE nodes that did not set it to `true` take it (a restart of each, one at a time, as "Stopping a node" says, with
P1 between them and `ss -tln` after each, before the first upgrade: at the restarts of step 2b of the order of work if
they are still to come, otherwise in a rolling restart of its own; once `UPGRADED_PEERS` shows the mixed phase, after
reporting to the upgrade owner, section 3b step 3), then the settings to carry; the node's `runbook_steps` add `Section
1, internode TLS on DSE 6.9: …`. The tool reads the key as DSE does (`true`, `yes` or `on`, in any case, quoted or not;
a quoted value with spaces is not true). With the key set to a value DSE reads as true it is a warning (`keep
enable_legacy_ssl_storage_port: true on every DSE node …`, and check with `ss -tln` that DSE was restarted since). On
DSE 6.8, which does not have the key, a warning that DSE needs no TLS change; on DSE 6.9.0 to 6.9.6 (no key either), a
warning that the release predates the key and the required 6.9 release and that the key is required after DSE's own
upgrade to it (on both, if DSE's file has the key, to remove it: DSE refuses a `cassandra.yaml` key it does not have);
for a release whose ports the tool does not know, a warning naming the requirement on 6.9.7 and later; each with the
settings to carry. An earlier build only warns, calls internode TLS not validated and says to change nothing on DSE:
section 1 overrules it, and its check by hand is then the only check of the key. The node report also lists the runbook
steps that apply (`runbook_steps`). Aggregate mode (`--aggregate <directory>`) exits 1 unless every report is ready
(`NODE_BLOCKED` names each node with a blocking finding and its codes, `INTERNODE_TLS` included), with one DSE release
(`MIXED_RELEASES`), one schema version (`SCHEMA_DISAGREEMENT`), one tool build (`MIXED_TOOL_BUILDS`) and a report for
every DSE node of every `nodes/peers` (`MISSING_REPORT`); `UPGRADED_PEERS` notes the nodes already on HCD 2.0. It warns
`INTERNODE_TLS` when DSE nodes differ in `internode_encryption` or, with encryption, in `ssl_storage_port`: make them
equal on DSE before the upgrade (section
0). Its remedy starts `give every DSE node the same internode_encryption and ssl_storage_port before the upgrade`, then
gives the port each product dials with internode TLS, by DSE release (2026-10-19), and, in builds with stage 15 (a)'s
code round of 2026-10-20, newer than the build requirement, says `read in DSE's code for 6.8.65, 6.9.0 to 6.9.6, the
port choice of 6.9.7, and 6.9.26; the other releases inferred from them` where the required build says `inferred from
DSE's code, read for 6.8.65 and 6.9.26 only`, and ends `and check DSE's JVM options for a -Dcassandra.ssl_storage_port,
which must be absent or give that same ssl_storage_port (required: DSE honours it over cassandra.yaml, and this tool
reads cassandra.yaml only; check it by hand: runbook appendix A.11)` (unit tests only): check (1) below.
*(2026-10-08, builds with stage 14's first code round; seen on real reports in A49 and A51: six nodes in two data
centers, no `TOPOLOGY_MISMATCH`)* The aggregate also lists the nodes by data center, with the rack of each, and warns
`TOPOLOGY_MISMATCH` (it does not block) when the reports record a node with more than one data center or rack, in its
own `nodes/local` and in the `nodes/peers` of the others: check that node's snitch settings and `nodetool status` on the
nodes that record it otherwise, then run the tool again on them; `DUPLICATE_REPORT` (blocking: more than one report of a
node, by host id) now also catches two reports at one broadcast address; a report with an empty entry in its peers,
findings or settings, or a finding without a code or severity, is `UNREADABLE_REPORT` (blocking). *(2026-10-16, builds
with stage 14's code follow-ups of that date, the required build included; unit tests only, not run in a lab)* The
aggregate blocks `MIXED_STORAGE_PORTS` when the DSE nodes differ in `storage_port`: its message starts `the DSE nodes
differ in their storage_port:` and lists each port with its nodes (`storage_port <port> on <nodes>`). A report whose
`cassandra.yaml` sets no `storage_port` counts as 7000, the default of both products, and the message then says so. The
tool reads a port as a typed YAML loader reads an integer setting (HCD 2.0's and DSE's: verified on DSE 6.9.26 and DSE
6.8.65 by L01, runs on a development machine, `collect/local/L01-dse-storage-port.md`): `07000`, quoted or not, is
octal, 3584, and `0x1B62` hexadecimal, 7010; a value that is no integer is shown as written, in double quotes, and
differs from every port. The remedy: make the `cassandra.yaml` of every DSE node set the `storage_port` DSE runs with,
the same on every node, and check DSE's JVM options for a `-Dcassandra.storage_port`, which must be absent or give that
same port (required, not a precaution: DSE listens on that option's port over `storage_port` of `cassandra.yaml`, and
its `Node configuration:` line prints the file's value, verified on DSE 6.9.26 and DSE 6.8.65, L01; the tool reads
`cassandra.yaml` only, so check the JVM options by hand as below), and, with internode encryption, for a
`-Dcassandra.ssl_storage_port`, which must be absent or give the `ssl_storage_port` of the node's `cassandra.yaml`, the
port HCD 2.0 carries (required: DSE honours it over `cassandra.yaml` too, from DSE 6.9.26's and DSE 6.8.65's code, A59
Q59.2; the remedy of builds with stage 15 (a)'s code round of 2026-10-20, newer than the build requirement, says so:
`(required: DSE honours both over cassandra.yaml, and this tool reads cassandra.yaml only; check them by hand: runbook
appendix A.11)`, unit tests only; the required build names `-Dcassandra.storage_port` only); run the tool again on those
nodes; then carry that `storage_port` into HCD 2.0 unchanged (section 3b step 3): DSE's pre-4.0 messages give their
addresses without a port, the coordinator of a forwarded write included, and HCD 2.0 gives each of them its own
`storage_port`. A report whose `upgrade_path` is `null`, or whose `cassandra.yaml` the tool could not read (its blocking
`UNREADABLE_INPUT` already shows in `NODE_BLOCKED`), is compared neither on `storage_port` nor in the `INTERNODE_TLS`
comparison (an earlier build counts a report whose `cassandra.yaml` it could not read as `internode_encryption: none`).
The tool cannot see what DSE runs with, only its `cassandra.yaml`: so, before the first upgrade, check by hand on every
DSE node, while DSE runs on it, (1) that DSE's command line sets no other `storage_port` or `ssl_storage_port`: as root,
take the pid of the process that listens on DSE's client port (`ss -Htlnp 'sport = :<native_transport_port>'`, 9042 if
DSE's `cassandra.yaml` sets none), then `tr '\0' ' ' < /proc/<pid>/cmdline | grep -oE 'cassandra\.(ssl_)?storage_port=[^
]*'` prints nothing, or only values equal to the file's: each `cassandra.storage_port=` value equal to the
`storage_port` its `cassandra.yaml` gives (7000 if it sets none), and, with internode encryption, each
`cassandra.ssl_storage_port=` value equal to its `ssl_storage_port` (7001 if it sets none), the same on every DSE node
(DSE honours both options over `cassandra.yaml`: `-Dcassandra.storage_port` verified by L01,
`-Dcassandra.ssl_storage_port` from DSE 6.9.26's and DSE 6.8.65's code, A59 Q59.2, not run); and (2) that DSE listens on
the `storage_port` the tool compared, the same on every DSE node, read from the INFO line `Starting Messaging Service on
<address>:<port>` that DSE writes at each start: `grep 'Starting Messaging Service on' <DSE's log directory>/system.log`
prints the lines of every start still in that file, the last start's last; if it prints none, read the rotated archives
in order, newest first, `unzip -p <DSE's log directory>/system.log.1.zip | grep 'Starting Messaging Service on'`, then
`system.log.2.zip` and so on, and stop at the first that prints a line (if none does, (1) is the only check). Checks (1)
and (2) ran on DSE 6.9.26 and DSE 6.8.65 as written here, except that check (1) ran as the user who runs DSE rather than
as root and with the pattern `cassandra\.storage_port=` only (before `-Dcassandra.ssl_storage_port` was added to it,
decision 3ci), and the reading of the archives (`system.log.1.zip` the newest) ran on DSE 6.9.26 only (L02, runs on a
development machine, one node, `collect/local/L02-a11-check-by-hand.md`). Without internode TLS, and on DSE 6.9.26 with
internode TLS and DSE's legacy TLS port off, DSE writes one such line per start, `storage_port`'s, with the port in use
whatever set it (L01: DSE 6.9.26 and DSE 6.8.65, whose `Node configuration:` line gives the file's value instead; A52's
captures of `system.log` with TLS; L02); with the legacy TLS port on, DSE 6.9.26 writes two at one start,
`ssl_storage_port`'s and then `storage_port`'s (A52; L02, with `all`, `dc` and `rack`), and so does DSE 6.8 with `dc` or
`rack`, which listens on both ports (L02, DSE 6.8.65). Compare the line whose port is not the `ssl_storage_port` of the
node's `cassandra.yaml`, whatever the number and order of the lines; a line whose port is neither the file's
`storage_port` nor its `ssl_storage_port` means that an option overrides one: apply the remedy above. If internode TLS
is on and every line of the last start gives the file's `ssl_storage_port`, (1) is the only check, as on DSE 6.8 with
`internode_encryption: all`, which listens on `ssl_storage_port` only (A45, from DSE 6.8.65's code; L02, at runtime:
with a `-Dcassandra.storage_port` that (1) found, DSE 6.8.65 still listened on `ssl_storage_port` only and wrote its
line only). If the port differs from that `storage_port`, or (1) finds another value of either option, apply the remedy
above before the upgrade. Rollback mode (`--paxos-rollback`, section 4 steps 5 and 6): exit 0 with the result
`READS_LISTED` (reads to run in step 6), `NOTHING_TO_READ` or `NO_READ_NEEDED`; exit 1 with `NEEDS_ATTENTION` when a
problem or an entry that needs a decision is left (section 4 step 5 lists them); exit 2 for a usage error or an
inspection failure. Its cqlsh files start with `-- INCOMPLETE:` or `-- NOTE:` when the run exited 1, and mark reads to
check with `-- CHECK`.

## Appendix B. DSE features to remove or disable before the upgrade

Everything below is done on DSE, before section 1 item 0 (so that the recorded schema version includes it). "Blocks"
means the preflight tool exits 1 (its finding code in brackets); "refuses" means an upgraded node also refuses to
start.

| Feature or setting | What to do on DSE | Check |
|---|---|---|
| DSE Search (Solr) | `DROP SEARCH INDEX ON <ks>.<table>` for each search index; delete the `solr.data` directories (and `solr_data_dir` of `dse.yaml`); restart Search nodes as plain Cassandra nodes (item 1b). `solr_admin` stays. | blocks [`SEARCH_INDEX`, `SOLR_DATA`], refuses |
| DSE Graph | migrate the data elsewhere; drop the keyspaces with a non-null `graph_engine`; restart Graph nodes as plain Cassandra nodes | blocks [`GRAPH_KEYSPACE`], refuses |
| DSE Analytics (Spark, Hive), DSEFS, CFS | migrate what is needed; drop `dse_analytics`, `HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`, empty or not; set `dsefs_options.enabled: false`; restart Analytics nodes as plain Cassandra nodes | blocks [`NON_CORE_KEYSPACE`, `DSEFS`], refuses |
| DSE Advanced Replication | stop it, set `advanced_replication_options.enabled: false`, migrate what `dse_advrep` holds if needed and drop it, empty or not; delete the Advanced Replication directory | blocks [`ADVANCED_REPLICATION`], refuses |
| Workloads other than Cassandra on any node | restart each such node as a plain Cassandra node (`dse cassandra` without `-s`, `-k`, `-g`; `SOLR_ENABLED`, `SPARK_ENABLED`, `GRAPH_ENABLED` set to 0 in `/etc/default/dse`) while every other node is up | blocks [`NON_CORE_WORKLOAD`], refuses |
| `RESTRICT`, row-level access control, scheme permissions | "Security first" | blocks [`RESTRICT`, `ROW_LEVEL_ACCESS`, `SCHEME_PERMISSIONS`], refuses (the first two) |
| LDAP or Kerberos authentication, LDAP role management, other DSE security classes | move every role to internal authentication (`authentication_options.default_scheme: internal` without `other_schemes`, `role_management_options.mode: internal`) | blocks [`AUTH_SCHEME`] |
| NodeSync | the service off for good (section 1 item 3); the per-table flag off on every table of the replicated keyspaces, user tables and DSE's own (section 1 item 6); after the upgrade, regular repairs in its place (section 5) | warns [`NODESYNC`, `LIVE_NODESYNC`] (the service; the per-table flag is not checked) |
| Encrypted tables, transparent data encryption | decrypt the tables (`ALTER TABLE … WITH compression = {'class': 'LZ4Compressor'}`, then `nodetool upgradesstables -a` on every node); `transparent_data_encryption_options.enabled: false` and a restart of every node (section 0) | blocks [`TDE_TABLE`, `TDE_COMMITLOG`] |
| Tiered storage, DSE-only compaction or compression classes | `ALTER TABLE … WITH compaction = {'class': 'SizeTieredCompactionStrategy'}` (or `LeveledCompactionStrategy`; both products have both, and the preflight's remedies name them); remove `tiered_storage_options` | blocks [`TIERED_STORAGE`, `UNLOADABLE_CLASS`] |
| Indexes of classes HCD 2.0 does not have (other than Search) | `DROP INDEX`; recreate as SAI after the flag drop if needed | blocks [`UNLOADABLE_CLASS`] |
| Materialized views with hidden columns other than `.v` | drop them; recreate after the flag drop (section 1 item 2) | blocks [`VIEW_HIDDEN_COLUMNS`] |
| JavaScript or other non-Java user-defined functions | rewrite in Java or drop them (and the aggregates using them) | blocks [`JAVASCRIPT_UDF`, `UDF_LANGUAGE`] |
| `COMPACT STORAGE` tables | `ALTER TABLE … DROP COMPACT STORAGE` | blocks [`COMPACT_STORAGE`] |
| Legacy authentication tables | check their content is migrated to `roles`, `role_members`, `role_permissions`; drop them | blocks [`LEGACY_AUTH_TABLES`] |
| Keyspaces, types or tables HCD 2.0 cannot load | change them on DSE as the finding says | blocks [`UNLOADABLE_KEYSPACE`, `UNLOADABLE_TYPE`, `UNLOADABLE_TABLE`] |
| sstables in formats DSE 6 did not write or `big` sstables | `nodetool upgradesstables` on DSE (P5) | blocks [`SSTABLE_FORMAT`] |
| Internode TLS on DSE 6.9.7+ without DSE's legacy TLS port (`server_encryption_options.enable_legacy_ssl_storage_port` not set to a value DSE reads as true: `false`, empty, absent or anything else) | set `enable_legacy_ssl_storage_port: true` on every DSE node, with the DSE restarts of step 2b, or a rolling restart of its own after it (section 1, "Internode TLS on DSE 6.9"); in the mixed phase, report to the upgrade owner first (section 3b step 3). Before the first upgrade, also check DSE's JVM options for a `-Dcassandra.ssl_storage_port`, which must be absent or give the `ssl_storage_port` of the node's `cassandra.yaml`, the port HCD 2.0 carries (required: DSE honours it over `cassandra.yaml`; by hand, appendix A.11, check (1); the remedy of builds with stage 15 (a)'s code round of 2026-10-20, newer than the build requirement, asks it, unit tests only; the required build does not) | blocks [`INTERNODE_TLS`] (2026-10-08, builds with stage 12b's code round of that date) |
| A DSE release other than 6.8/6.9, or several releases | bring every node to one DSE 6.8 or 6.9 release (6.9 preferred, decision 3k) | blocks [`DSE_RELEASE`, `MIXED_RELEASES`] |
| DSE nodes that differ in `storage_port` (a node whose `cassandra.yaml` sets none counts as 7000) | make the `cassandra.yaml` of every DSE node set the `storage_port` DSE runs with, the same on every node, and check DSE's JVM options for a `-Dcassandra.storage_port`, which must be absent or give that same port, and, with internode encryption, for a `-Dcassandra.ssl_storage_port`, which must be absent or give the `ssl_storage_port` of the node's `cassandra.yaml` (required: DSE honours both over `cassandra.yaml`; check them, and the port DSE listens on, by hand: appendix A.11; the remedy of builds with stage 15 (a)'s code round of 2026-10-20, newer than the build requirement, names both, unit tests only; the required build names `-Dcassandra.storage_port` only): DSE's pre-4.0 messages give their addresses without a port, and HCD 2.0 gives each of them its own `storage_port` (section 3b step 3, appendix A.11) | blocks [`MIXED_STORAGE_PORTS`] (unit tests only; the JVM options and the port in use by hand: appendix A.11) |
| Proxy login or proxy execution used by applications | make the applications log in as the role they need | warns [`PROXY_GRANT`] |
| `authentication_options.transitional_mode` | make every client log in with valid credentials; set `transitional_mode: disabled` | warns [`TRANSITIONAL_MODE`] |
| DSE audit logging | configure HCD 2.0's `audit_logging_options` | warns [`AUDIT_LOGGING`] |
| Encrypted configuration values (`config_encryption_active`) | carry the decrypted values into HCD 2.0's configuration | warns [`CONFIG_ENCRYPTION`] |
| Triggers | build each trigger class against HCD 2.0 and install its jar before the node starts | warns [`TRIGGER`] |
| DSE snitches (`DseSimpleSnitch`, `DseDelegateSnitch`) | set the snitch the finding names in HCD 2.0 (`GossipingPropertyFileSnitch` with the node's data center and rack); with `Ec2Snitch` or `Ec2MultiRegionSnitch` (as `endpoint_snitch`, or as `delegated_snitch` behind `DseDelegateSnitch`): `ec2_naming_scheme=legacy` and DSE's `dc_suffix` in HCD 2.0, section 1 item 0 | warns [`SNITCH`; `EC2_NAMING` for the EC2 snitches] |
| Continuous paging (DSE drivers) | turn it off in the applications: it needs a DSE protocol version, and the drivers pin V4 (appendix C); it leaves no trace on disk | not checked |

## Appendix C. Driver requirements

* **Pin native protocol V4** on every client for the whole mixed phase (P8). DSE nodes negotiate `DSE_V2` by default
  and HCD 2.0 accepts V3 to V5 only (A08 Q08.01); the drivers negotiate one version per session, so a session opened
  on a DSE node at `DSE_V2` cannot use the upgraded nodes (A08 Q08.03). V4 is accepted by both. For example, Java
  driver 4.x: `advanced.protocol.version = V4`; Python driver: `Cluster(protocol_version=4)`. Keep the pin until the
  flag drop; raising it later is not part of this procedure.
* **DSE-only client features** (continuous paging, DSE Graph, insights reporting) are not available through an
  upgraded coordinator, and continuous paging needs a DSE protocol version: turn them off before the first node. An
  upgraded node appears in DSE's `system.peers` with `dse_version` 6.8.1 (section 3b step 6b), so a DSE driver may
  treat it as a DSE node: the V4 pin keeps it from using DSE protocol features.
* **Retries.** A request refused with `Server is shutting down` (Overloaded, 1001) was not run: the Python driver 3.29
  retries it on the next host by default; the Java driver 4.x only for statements marked idempotent
  (`basic.request.default-idempotence` is false by default); other drivers were not checked ("Stopping a node").
  Applications should list several contact points and not pin statements to one host.
* **Serial reads.** Under contention an upgraded coordinator answers a `SERIAL` or `LOCAL_SERIAL` read with a
  `WriteTimeout` of write type `CAS` on V4 (`CAS_WRITE_UNKNOWN` on V5), where DSE answers `ReadTimeout` (decision 3t,
  section 0): handle both the same way. The drivers' default retry policies rethrow both.
* **Load balancing.** In one data center any policy works; use the drivers' data-center-aware policy with the local data
  center set, as for DSE. With several data centers: the drivers' data-center-aware policy with the local data center
  set, `LOCAL_QUORUM` and `LOCAL_SERIAL` in a data center being upgraded (not `LOCAL_ONE`: a read served by an upgraded
  node can miss the writes it missed while it switched, which the DSE nodes hold as hints until their own upgrade,
  section 3b "Expected load"). The drivers read every node's data center and rack from `system.peers`, which agree
  through the mixed phase on DSE and upgraded nodes (A49). `EACH_QUORUM` and `QUORUM` work: writes at `EACH_QUORUM` and
  `ALL` through every node ran in A49, A51, A57 and A58, and single-row writes and reads at `QUORUM` and `EACH_QUORUM`,
  with conditional updates at `SERIAL`, in A51, A57 and A58; reads beyond single rows at `QUORUM`, `EACH_QUORUM` and
  `LOCAL_QUORUM`, and paging at `QUORUM` and `EACH_QUORUM`, through
  DSE and upgraded coordinators of two data centers with one product in
  each, in A56, and with a data center running both products, in A57.
* **Authentication.** HCD 2.0 announces `org.apache.cassandra.auth.PasswordAuthenticator`; the drivers' plain-text
  authenticator works with both products (A08 Q08.05). Proxy login is not available ("Security first").
