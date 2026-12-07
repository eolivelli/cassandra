# Upgrade automation: requirements

Status: requirements only. Design and code come after milestone M2 of `implementation-plan.md`,
because the lab scripts written for WP0 are the first incarnation of this tool.

## 1. What it must do

One command-line tool (working name `dse-upgrade`) that takes an inventory of a running DSE 6.9
cluster and performs the whole upgrade to CC5, verifying every step, with the ability to stop,
resume and roll back a node. It has two execution modes with the same logic:

* **lab mode**: the nodes are local processes (`ccm`-managed or containers) created by the tool from
  a DSE 6.9 tarball and a CC5 build; used in CI and for rehearsal.
* **real mode**: the nodes are remote hosts reached over SSH (or an equivalent executor the operator
  plugs in); packages/tarballs are already on the hosts or fetched by the tool.

Everything the tool decides is based on observable state (CQL system tables, `nodetool`, JMX,
log lines, the canary), never on assumptions about timing.

## 2. Phases

1. **Discover**: connect to one node, read `system.peers`/`system.local` and `nodetool status` on
   every node, build the inventory (address, DC, rack, tokens, host id, DSE version, workloads,
   sstable versions per table, data/commitlog dirs, config file paths), and refuse to continue if any
   node is not DSE 6.9 latest-patch or not `UN`.
2. **Preflight** (read-only, produces a report; each item is PASS/FAIL/WARN with the fix):
   DSE features in use (Search indexes, Graph, Analytics, DSEFS, Advanced Replication, tiered storage,
   LDAP/Kerberos/proxy auth, RLAC, NodeSync-enabled tables, scripted UDFs, continuous-paging clients),
   `COMPACT STORAGE` tables, sstable formats/versions (all bti `bb` required), pending hints, running
   repairs, schema agreement, cluster/DC/rack/tokens config consistency, TDE keys resolvable by CC5,
   driver protocol versions (from `system_views`/connection logs if available), disk space for
   snapshots, Java 17 available on hosts, ports.
3. **Prepare**: snapshot every node, back up config files, generate the CC5 `cassandra.yaml` and JVM
   options from `cassandra.yaml` + `dse.yaml` (rules from Q09, versioned with the tool; the JVM options always
   carry the SAI pin `-Dcassandra.sai.latest.version=aa` for DSE 6.8 or `ca` for 6.9, without which the node
   refuses to start in `DSE_6`, `RUNBOOK.md` §2), disable
   NodeSync and scheduled repairs, freeze DDL (documented; CC5 nodes enforce it), start the **canary**.
4. **Canary**: a separate long-running client (own process) that continuously reads and writes a
   dedicated keyspace at the consistency levels of interest (ONE, LOCAL_QUORUM, QUORUM, SERIAL for LWT,
   counters, batches), verifies read-your-writes, records per-second success/failure/latency per
   coordinator, and exports a report. Any failure during a node's upgrade window is flagged against
   that node. Protocol v4 pinned.
5. **Per-node upgrade** (repeat, one node at a time, seeds first or as configured):
   wait until cluster is healthy (all `UN`, schema agreed, canary error-free for N seconds, no
   pending compactions above a threshold, hints for this node below a threshold) → batches check
   (`RUNBOOK.md` §3b) → `nodetool disablebinary`, wait 15 s → hints check, flush + snapshot, DSE
   hints delivered (`RUNBOOK.md` §3b steps 0-2) → `nodetool drain` → stop DSE → install CC5 → write
   config with `internode_compatibility_mode: DSE_6` → start → wait for: process up, `UN` on every
   other node, schema agreement everywhere, per-peer messaging versions as expected (`nodetool
   compatstatus`), no `ERROR` in its log, canary green through this node as coordinator → mark node
   done in the state file.
6. **Post-upgrade**: verify all nodes CC5, canary report, `nodetool compatstatus` on every node
   shows zero DSE peers; then rolling restart with `internode_compatibility_mode: NONE` (each node:
   `RUNBOOK.md` §5 F2, with `nodetool disablebinary` and a 15 s wait before the drain); then
   optional storage mode advancement (`UPGRADING` → `NONE`, `upgradesstables`) as separate commands.
7. **Rollback node**: batches check (`RUNBOOK.md` §4 step 0) → `nodetool disablebinary`, wait 15 s →
   pending hints delivered (`RUNBOOK.md` §4 steps 2-3) → drain → stop CC5 → Paxos rollback steps
   (`RUNBOOK.md` §4 steps 5-6) → move aside artefacts DSE refuses (per WP9) → restore config → start
   DSE 6.9 → wait `UN` + schema agreement + canary green. Also **rollback cluster** = rollback node
   for every upgraded node, in reverse order.
8. **Report**: one Markdown/JSON report per run: inventory, preflight results, timeline per node,
   canary statistics per phase, versions before/after, anything skipped, and the exact commands
   executed on each host.

## 3. Non-functional requirements

* Idempotent and resumable: a state file records what was done per node; re-running continues.
* Dry-run mode prints every command it would run.
* Every remote action is a small, logged shell command; no long-lived agents on the hosts.
* Works with Linux hosts, tarball and package installs (paths from Q09.07), sudo where needed.
* Secrets (CQL credentials, JMX, SSH) via environment or files, never on the command line.
* Runs from a laptop or a CI runner; Python 3.11+ (matches `ccm`/`cassandra-dtest` ecosystem), no
  compiled dependencies beyond the Cassandra driver.
* The lab mode must be able to run in CI on one machine with three DSE nodes and one CC5 build,
  within about an hour, from a cached DSE tarball.

## 4. Out of scope (for now)

Multi-DC orchestration policies beyond "one node at a time, DC order configurable", OpsCenter
integration, Kubernetes operators, ZDM-style dual writes.
