# <a id="header"></a>Runbook reference: in-place upgrade from DSE 6.8/6.9 to HCD 2.0 (version 1.2 with R-a to R-e)

> **This is the reference, not the operator runbook.** It is the text of version 1.2 of the runbook (with the changes
> R-a to R-e), kept as the reference: the lab evidence, the rationale, the edge cases and the source of every fact
> (answer ids, lab rounds and milestones, decisions of `plan/stages.md` §5). The operator runbook is
> [`RUNBOOK.md`](RUNBOOK.md), version 2.0: the same procedure as 1.2 plus R-a to R-e, not for production, with only what
> the operator does; each of its sections links to the matching part of this file, and it uses the same anchor ids for
> the parts it keeps. Below, the runbook's text is unchanged, word for word, except for: the title; this banner; the
> anchors; the header's Version and Status rows, moved to [Header history](#history) at the end, reflowed, with a line
> under the header table that points to it and a closing paragraph on the split; appendix A's preamble and the heading
> of A.1, which also name stage 15 (a), whose two refusals are in A.1; and [Appendix R](#r), "Where each step went",
> which gives for every item, step, check and paragraph its place in `RUNBOOK.md`, or the reason it stays here only. A
> reference in the text below to a section, item, step or check, or to "this runbook", is to this file. Later lab
> results are added here first, and to `RUNBOOK.md` only when a step changes.

| | |
|---|---|
| From | DataStax Enterprise 6.8 or 6.9 at the latest patch release at the time of the upgrade (as of this version DSE 6.8.66 or DSE 6.9.26; section 1, "Required DSE release"), DSE core only (the Cassandra workload), one DSE release on every node |
| To | HCD 2.0 (the `main-5.0` code line) with the DSE 6 compatibility mode, `internode_compatibility_mode: DSE_6` |
| Build required | An HCD 2.0 tarball of a build that includes the whole DSE 6 compatibility work as of 2026-10-19, after its sync with the `main-5.0` code line (its last code changes date from 2026-10-19: the sync, merged up to CNDB-18499, the default memtable of `conf/cassandra.yaml` pinned to `TrieMemtableStage2`, and the two refusals in `DSE_6`, of a custom compression selector and of `flush_compression` `adaptive` or `none` (appendix A.1); before them, the same day: the preflight aggregate's `INTERNODE_TLS` remedy giving the port each product dials with internode TLS, by DSE release, and two debug texts of the pre-4.0 handshake naming DSE 6.8.65; 2026-10-16: the preflight aggregate's blocking `MIXED_STORAGE_PORTS` and the node report's `INTERNODE_TLS` text pointing to this header and section 0; 2026-10-15: the pre-4.0 message params read within their declared length, found on the capture of A57; 2026-10-13: the echo request sent again to every peer, decision 3be; 2026-10-08: the forwarding fix needed with several data centers, the preflight's listing by data center, and the preflight's block on a missing DSE legacy TLS port, decision 3am; the lab rounds A49 and A51 ran builds of 2026-10-08 and 2026-10-09, without the changes of 2026-10-13 and later, and A56 and A57 a build with decision 3be's change but not the fix of 2026-10-15, which changes only what a DSE coordinator sees when the failures of a write sent through an upgraded forwarder leave the consistency level unreachable; A58 ran a build with every change up to 2026-10-15, the first lab round to do so, without those of 2026-10-16 and 2026-10-19: the preflight changes, which change only the preflight tool's checks and texts and the wording of two DEBUG lines, nothing else a node does, and the sync with its memtable pin and two refusals, which changes what a node does; no lab round has run a build of 2026-10-19, and the M1 re-run on DSE 6.8.65 is to be the first lab run with the synced build), run on JDK 17 (section 1, "Build requirement") |
| Scope | One or more data centers. Several data centers are validated on DSE 6.9.26 without internode TLS (A49), with `internode_encryption: dc` (A51), with `rack` (A57) and with `all` (A58), the last two each through the second data center's upgrade and the flag drop; on DSE 6.8 several data centers ran only in our development runs on DSE 6.8.65 and are not validated (decision 3k: DSE 6.9 is the target release, our 6.8.65 lab the development lab); the procedure is the same. Racks as tested: three racks of one node each (one data center); two data centers of three nodes, each with a rack of two nodes and a rack of one (with three replicas per data center, so the rack rule itself did not run). Clusters without encrypted (TDE) tables, and without a KMIP key provider. |
| <a id="validated"></a>Validated | DSE 6.8.65 (our lab, three nodes in three racks, earlier builds of this work): milestones M1–M5, the full rolling upgrade and the flag drop (M4, 2026-10-03), a rollback with `dsepreflight --paxos-rollback` (M5b, 2026-10-04). DSE 6.9.26 (the collector's lab, three nodes in three racks): M1 with an earlier build (A34, A35); with a build that met the build requirement of version 1.0 (2026-10-06): M2 and M3 (A41, A42), M5 and M4 with the flag drop, F3 without its `system_distributed` repair, and F4 (A42, 2026-10-06), replica placement identical through DSE and HCD 2.0 for keyspaces with replication factor 1 and 2 (decision 3s). The stage 11 gate on 6.9.26 is met with four documented exceptions, none a fault of HCD 2.0 (`collect/REVIEW-ROUND3.md`, A42). Then, on 6.9.26 with the build of 2026-10-07, which has the TLS fix of section 1's list (A44, 2026-10-07/08): the NodeSync procedure of section 1 item 6 (the flag off on every user table and every table of DSE's keyspaces, kept across a DSE restart, then the full repair, which covered them all; the statements typed out, not generated); the flag drop with the client traffic taken off before each drain (no refused and no failed request) and F3 with its `system_distributed` repair; **internode TLS in one data center**, one node upgraded per cluster: `internode_encryption: all` with the configuration of section 3b step 3, and again with DSE's `enable_legacy_ssl_storage_port` and HCD 2.0's `legacy_ssl_storage_port_enabled` changed on the running nodes (DSE's `false` with HCD 2.0's `true`, then both `true`), `rack` (three racks of one node: every pair encrypted) and `dc` (one data center: nothing encrypted), each with every node `UN` and no failed request; and a rollback with `rack`, in which the other DSE nodes saw the rolled-back node `DN` until each of them was restarted (it was the only upgraded node; section 4, "With internode TLS on DSE 6.9"; decision 3ab). Then, on 6.9.26 with the same build and `rack` (A48, 2026-10-08, one run each): DSE's `enable_legacy_ssl_storage_port: true` set on every DSE node with a rolling restart before the upgrade, with HCD 2.0's `legacy_ssl_storage_port_enabled: false` (section 1, "Internode TLS on DSE 6.9"), through the mixed phase and a rollback: every node saw the rolled-back node `UN` at the first check, 22 s after the end of the lab's rollback (which ends once the node shows itself `UN` and the schema agrees), with no failed request; and, without that setting, two upgraded nodes, then the rollback of one of them while the other stayed upgraded, with T1 and T3 of section 4 run by hand: the upgraded node and the other DSE node both saw the rolled-back node `UN` at the first check, 30 s after the end of the lab's rollback, with no restart (T2 had no node to restart) and no failed request. Then, on 6.9.26 with the same build and `rack` (A50, 2026-10-08, one run each): after the rollback of the only upgraded node with DSE's legacy TLS port, the repair on DSE, NodeSync turned on for one table and role changes through each DSE node: DSE refused NodeSync and repairs failed between one DSE node and the rolled-back node, and the restart of every DSE node (section 4) ended both; and, without that port, A44's rollback again, with T1 and T3: the other DSE nodes saw the rolled-back node `DN` until one of them was restarted, and the other then recovered by itself about two minutes later. DSE 6.8.65 (our lab, 2026-10-07, with the TLS code of the build requirement, one node upgraded): internode TLS with `all` and both settings of `legacy_ssl_storage_port_enabled`, the upgraded node connected to the DSE nodes' `ssl_storage_port` and they to its own. **Several data centers** (stage 14), with builds that met the build requirement before its revision of 2026-10-15 (A49 and A51 lack decision 3be's change and the fix of 2026-10-15, A56 and A57 only the latter; section 1, "Build requirement"), and A58 with a build that met it as of 2026-10-15 (without the preflight changes of 2026-10-16 and 2026-10-19, or the sync of 2026-10-19): on DSE 6.9.26, the collector's lab, two data centers of three nodes (each with a rack of two nodes and a rack of one, one seed per data center, the first node of each), `system_auth`, `system_distributed`, `system_traces`, `dse_security`, `dse_leases` and `dse_perf` on `NetworkTopologyStrategy` with three replicas in each data center (set when the lab created the cluster, before any data: section 1 item 7), `internode_compression: dc`. **A49** (2026-10-09, without internode TLS), end to end: the preflight aggregate `READY`, listed by data center and rack; the full repair; one data center at a time (`dc2`, then `dc1`), one node at a time, the seed last in each; writes at `EACH_QUORUM` and `ALL` and counter increments at `ALL` through every node, DSE ones included, with one data center fully upgraded and the other on DSE, then partly upgraded (the forwarding fix of the build requirement); a rollback of a node that is not a seed, with its data center's seed on HCD 2.0 and the other data center on DSE (section 4 without steps 5 and 6, and T0, T1 and T3 as a rehearsal), then its re-upgrade; the flag drop, F3 data center by data center, F4; a client at `LOCAL_QUORUM` with conditional updates at `LOCAL_SERIAL` in each data center, through a data-center-aware policy: 56353 writes and reads and 13989 conditional updates, no failed request and no wrong read; DSE's `system.peers` and HCD 2.0's `system.peers_v2` agree on every node's data center, rack, host id and tokens through the mixed phase. **A51** (2026-10-09, the same topology, `internode_encryption: dc` with DSE's legacy TLS port): `dc2`'s upgrade with TLS between the data centers (plain inside each); DSE's own forwarder sending forwarded writes to upgraded nodes of its data center (captured); a rollback with steps 5 and 6 of section 4 on two data centers, with the legacy port, another node staying upgraded (the `SERIAL` and `LOCAL_SERIAL` reads through a DSE node of the rolled-back node's data center, on open rounds made for the test, then 47 of 47 checks: the value a quorum accepted kept, the proposals of the node alone and of its snapshot not back); with the legacy port then turned off, a second rollback with steps 5 and 6 on the live workload's open rounds and T0 to T3 (T2 restarted one DSE node of four, of the other data center: section 4); `dc2` finished (with the legacy port still off, not the required setting); three clients, at `LOCAL_QUORUM`/`LOCAL_SERIAL`, `QUORUM`/`SERIAL` and `EACH_QUORUM`/`SERIAL` (single-row writes and reads, and conditional updates): 79737, 42482 and 42412 writes and reads and 19836, 10572 and 10552 conditional updates, no failed request and no wrong read. **A56** (2026-10-14, the same topology, `internode_encryption: dc`, `dc1` on DSE 6.9.26 and `dc2` on HCD 2.0): M2 through the six coordinators at `ONE`, `QUORUM`, `ALL`, `LOCAL_QUORUM` and `EACH_QUORUM`, paging at `QUORUM` and `EACH_QUORUM` included, 1285 checks passed; the views check, 12 passed; M3 (LWT, counters, logged, unlogged and conditional batches through every coordinator) 68 of 69, the failure being decision 3t's write timeout on 4 serial reads; the three clients with no failed request and no wrong read. **A57** (2026-10-14/15, a new cluster of the same topology, `internode_encryption: rack` with DSE's legacy TLS port and HCD 2.0's `legacy_ssl_storage_port_enabled: false`): the preflight aggregate `READY`, `INTERNODE_TLS` a warning on every node; `dc2`'s upgrade, then `dc1`'s two nodes that are not seeds (the second data center's upgrade under TLS, `dse-node-1` the only DSE node left), then `dse-node-1`, the seed, with DSE's legacy TLS port still on (the last node), the DSE nodes connected to the upgraded nodes' `ssl_storage_port` from outside their rack, and also to their `storage_port`, all encrypted by the upgraded nodes' logs read after A57's review (30 connections from DSE nodes across racks and data centers, 10 of them on `storage_port`; plain only within a rack), the upgraded nodes' own connections encrypted except within their rack and to themselves, by their logs; writes at `EACH_QUORUM` and `ALL` through every node after each upgrade phase; with `dc1` running both products, M2 at `ONE`, `QUORUM`, `ALL`, `LOCAL_QUORUM` and `EACH_QUORUM`, 1281 checks passed, the views check 12 passed, M3 69 passed with decision 3t's write timeout on 7 serial reads counted as known; the flag drop and F3 under TLS, every node then listening on `storage_port` only and every outbound connection encrypted except to the node of the same rack and data center and the node's connection to itself (section 0); the three clients with no failed request and no wrong read. **A58** (2026-10-16, the same topology, a build that met the build requirement as of 2026-10-15): without internode TLS, a DSE coordinator's write failing behind upgraded forwarders, with every forwarder of `dc2` on HCD 2.0 and one node of `dc2` refusing large mutations on purpose: writes at `ALL` through the DSE nodes of `dc1` answered `WriteFailure` at once, 12 of 12, the slowest in 77.6 ms against the 2-second write timeout, all through HCD 2.0 forwarders that read DSE's padded `FWD_TO` (the list of targets DSE pads; section 1, "Build requirement"; the fix of 2026-10-15), in 8 of them with the refusing replica a target, so the forwarder also passed DSE's request for a failure answer on; as with every node on DSE; the handshakes of a node's upgrade captured across data centers and within one (HCD 2.0's first message with the compression bit set across data centers and clear within one; DSE opening every connection to it with its own first message, the bit set across data centers); then a new cluster with `internode_encryption: all`, DSE's legacy TLS port on and HCD 2.0's `legacy_ssl_storage_port_enabled: false`: the preflight aggregate `READY`, `INTERNODE_TLS` a warning on every node; `dc2`'s upgrade, `dc1`'s two nodes that are not seeds (the second data center's upgrade under TLS), then the seed `dse-node-1` with DSE's legacy TLS port still on (the last node), and the flag drop with F3; the DSE nodes connected to the upgraded nodes' `ssl_storage_port` and `storage_port`, all encrypted by the upgraded nodes' logs (30 connections from DSE nodes, 9 of them on `storage_port`); writes at `EACH_QUORUM` and `ALL` through every node after each upgrade phase; after the flag drop every node listening on `storage_port` only and every connection encrypted, a node's connection to itself included; the three clients with no failed request and no wrong read. On DSE 6.8.65, our lab, development runs with builds that have the forwarding fix (not the gate, decision 3k): 2026-10-08, without internode TLS, the same steps as A49 (53088 writes and reads and 13170 conditional updates, no failed request); 2026-10-09, with `internode_encryption: dc`, then `all`, one data center partly upgraded and rollbacks with steps 5 and 6 (47 of 47 checks after each), no node showing the rolled-back node `DN` (DSE 6.8 listens on `ssl_storage_port`), and one `QUORUM` write timeout while the lab tested a DSE restart, before its gate waited for the client port (section 4, the restart gate). |
| <a id="not-validated"></a>Not validated | More than three nodes in a data center or six in all, and scale: tens to hundreds of nodes (decision 3ak: deferred until cloud VMs are available; gossip and handshakes with hundreds of peers, the time per node against `gc_grace_seconds`, the hints held per DSE node, A49 measuring 18 to 22 KB per upgraded node at the lab's load); the rack rule (racks of two nodes ran in A49 and A51 with three replicas per data center, so every node held every key) and replica placement on keyspaces of replication factor 1 and 2 with several data centers (the in-JVM tests of stage 14 cover replication factor 2, replication factor 1 in a data center and the rack rule, with HCD 1.2 standing in for DSE); `rack` on DSE 6.8, and `dc` and a rollback with internode TLS on DSE 6.8 beyond our two-data-center development run; a rollback with `all` on DSE 6.9, and with `rack` across data centers (the TLS rollbacks on DSE 6.9 ran with `rack` in one data center and with `dc` across two); T2 and the restart gate as written in version 1.2 (T2's list from the rolled-back node's view after its `NORMAL` line and the wait for its echo reset ran end to end once: A54, two data centers with `dc`, the list held two DSE nodes, the echo reset freed both about 1 minute 50 seconds after their first failed echo, nothing was restarted; the gate of two views with the clients' errors not run as written, the lab's gate reading every node's view; earlier, A51 ran T2 once with every node's view, with `dc` on two data centers: one restart, behind the lab's gate, which also waits for the client port; A52's logs showed the other nodes' `DN` at that check was DSE's start and the restarted node stuck on the rolled-back node's `ssl_storage_port`; most likely freed by the rolled-back node's echo reset about 94 s after its `NORMAL` line (A53, inferred); T2's wait for that reset not yet run then), and T2 in one data center with that rule (A44 restarted every other DSE node with each node's own view as the gate, A50 the first one only); the restart of every DSE node after the last rollback as a routine step (A50 ran it once, as the remedy after refusals, with DSE's legacy TLS port and each node's own view as the gate; never after T2), and with several data centers (no last rollback ran there); the repair on DSE and NodeSync after the last rollback with DSE's legacy TLS port beyond one run, and the cause of the repair failures seen there; the repair on DSE and NodeSync after the last rollback on DSE 6.9 without internode TLS (section 4); section 1 item 7's `ALTER KEYSPACE` and repair on a cluster that already holds roles and data (the labs altered the keyspaces when they created the cluster, with nothing to copy); the `LOCAL_SERIAL` reads of section 4 step 6 through an HCD 2.0 coordinator (a rollback in a data center with no DSE node left, which section 3 allows for a re-upgrade there; the labs read through DSE nodes only); DSE's own deletions of old view entries in the other data centers (unverified; A56 and A57 ran the views check across two data centers, A57 with a data center running both products, and every check passed); the echo request sent again to every peer in `DSE_6` mode (decision 3be: A55, on purpose, between two upgraded nodes in one lab); the preflight's blocking `INTERNODE_TLS` (decision 3am: unit tests only; A49, A51, A57 and A58 ran a build with it, where it did not block: no internode TLS in A49, DSE's legacy TLS port set in A51, A57 and A58); the preflight aggregate's blocking `MIXED_STORAGE_PORTS` (unit tests only; no lab run has seen it block); check (1)'s `-Dcassandra.ssl_storage_port` part of appendix A.11 (DSE's use of the option read in its code, A59 Q59.2; L02 ran the check with the `storage_port` pattern only); EC2 snitches (neither lab runs on EC2; section 1 item 0), and `Ec2MultiRegionSnitch` across regions with its private and broadcast addresses; `prefer_local` reconnection to a private address (decision 3aq: lab only, not yet run; the labs give each node one address); TDE; a rollback while every seed a DSE node lists runs HCD 2.0, and a DSE node that is not itself a seed in that state (the seeds test; A49 rolled back a DSE node that is not a seed while its data center's seed ran HCD 2.0 and the other data center's seed ran DSE: it rejoined); a data center down or unreachable during the mixed phase (section 3 forbids any upgrade step meanwhile); the schema-pull counts per DSE node and per reason (A49 counted them per upgraded node only); an abandoned upgrade (section 0); the return to DSE when a step fails after the drain, before HCD 2.0 starts (section 3b, decisions 3bo and 3bp: A58's first run stopped there, and its cluster was lost to a restart of the lab host before the return was tried); the generator of section 1 item 6 (its statements ran in the lab, typed out); the NodeSync procedure, the flag drop with client traffic taken off before each drain and F3 with `system_distributed` on DSE 6.8; DSE 6.8 with a build that met the build requirement as of 2026-10-15 or later (our two-data-center development run of 2026-10-09 met it before its revision of 2026-10-15; the one of 2026-10-08 and the one-data-center milestones on 6.8.65 ran earlier builds of this work); several data centers on DSE 6.8 (our DSE 6.8.65 development runs only, decision 3k); how long DSE keeps endpoint grouping on after the first upgraded node appears (section 3b step 6b); the bytes of DSE's `internode_compression: dc` framing between data centers (it ran in A49, A51, A57 and A58 with no failed request; A57's logs show DSE asking for LZ4 across data centers and for none within one, on 35 connections; A58 captured DSE's first messages, with the compression bit set across data centers only, but did not check the framing's bytes); DSE 6.8.66, the required 6.8 release (the labs ran 6.8.65 and 6.9.26; no lab run on 6.8.66 is planned: the owner decided that 6.8.65 is enough for the first version). Each is marked where it applies; passages that apply only with several data centers and did not run in a lab are marked *(several data centers: not validated)*. |

The version and status of this text, with the approvals by decision: [Header history](#history).

## <a id="brief"></a>The procedure in brief

This section is a short overview for a first reading. The numbered sections below hold every step, check and remedy;
follow them, not this summary, when doing the work.

**What it is.** A rolling, in-place upgrade: one node at a time stops DSE and starts HCD 2.0 on the same data, commit
log, hints and metadata directories, while the other nodes keep serving clients. Until the flag drop, the upgraded nodes
run with `internode_compatibility_mode: DSE_6`: they talk to the DSE nodes in DSE's own (pre-4.0) internode dialect and
keep their sstables and SAI index files in formats DSE can read. So any upgraded node can be rolled back to DSE on its
own (section 4). When every node runs HCD 2.0, a last rolling restart sets the mode to `NONE`: the *flag drop* (section
5). It is the point of no return: from the first node restarted in `NONE` on, no node goes back to DSE. Read the limits
of section 0 first: this version is not for production, covers one or more data centers (several validated on DSE 6.9
without internode TLS and with `internode_encryption: dc`, `rack` and `all`) and DSE core only, the latest DSE 6.8 or
6.9 patch release only, and only clusters without encrypted (TDE) tables.

**The phases.**
1. **Prepare the cluster, on DSE** (section 1, with "Security first", appendix B and appendix C). First bring every node
   to the latest DSE 6.8 or 6.9 patch release, with DSE's own procedure (section 1, "Required DSE release"; as of this
   version 6.8.66 or 6.9.26). Then remove what HCD 2.0 does not support (DSE features outside DSE core, `RESTRICT`,
   row-level access controls and scheme permissions, materialized views with unsupported hidden columns), pin the
   drivers to native protocol V4, turn off the NodeSync flag of every replicated table (user tables and DSE's own: HCD
   2.0 has no NodeSync and ignores the flag), and decide the SAI on-disk version to pin (section 2). Restart every DSE
   node once, one at a time, so that the configuration changes take effect (section 1, "Order of work", step 2b). With
   internode TLS on DSE 6.9, turn on DSE's legacy TLS port in that restart (required, decision 3ad: without it, a node
   rolled back to DSE can stay unreachable for the other DSE nodes until one of them is restarted; the preflight blocks
   without it, decision 3am; section 1, "Internode TLS on DSE 6.9"). With several data centers, put `system_auth`,
   `system_distributed`, `system_traces` and DSE's replicated keyspaces on `NetworkTopologyStrategy` with replicas in
   every data center and repair them (section 1 item 7, decision 3ai).
2. **Run the preflight tool on every DSE node** (section 1, item 0). `dsepreflight` only reads the node's files and
   reports `READY` (exit 0) or blocking findings (exit 1), each with what to do; exit 2 means it could not inspect the
   node. Fix the findings and run it again until every node and the aggregate of all the reports, of every data center,
   are `READY`. Write down the schema version. Then turn the NodeSync service off on every node, and run a full repair
   right before the first node (section 1, items 3 and 6).
3. **Upgrade the nodes one at a time** (section 3). With several data centers, one data center at a time, the seeds last
   in each; a data center with a rolled-back node is finished before the next, and no step is made while a data center
   is down (section 3, "Order across data centers"). For each node: the checks P0 to P9 (section 3a, the preflight again
   among them), with JDK 17 and the unpacked HCD 2.0 put on the node beforehand (section 3, "Staging, before 3a"), then
   the node itself (section 3b): take the clients off, snapshot, drain and stop DSE, start HCD 2.0 on the same data with
   the settings carried from DSE (the preflight's "Settings to carry", internode TLS and EC2 names included), check it,
   and pass the gate of step 7 before the next node. If a step fails after the drain and HCD 2.0 has not started since,
   DSE is started again (section 3b, "A failure after the drain, before HCD 2.0 starts"). If something goes wrong, stop
   and report to the upgrade owner; a node can be rolled back to DSE (section 4; with internode TLS on DSE 6.9, if DSE's
   legacy TLS port was not turned on as section 1 requires, the rollback may also have to restart the DSE nodes that the
   rolled-back node itself shows `DN` and that its own echo reset does not free, one at a time, the next one only once
   the previous one shows every node `UN`, the rolled-back node shows it `UN` and its client port is open (stop and
   report if that takes more than 10 minutes); and after the last rollback, the one that leaves no node on HCD 2.0, with
   internode TLS on DSE 6.9, every DSE node is restarted that way, with or without that port, before any repair or other
   operation: section 4).
4. **Drop the flag** (section 5) once every node runs HCD 2.0 and the checks of F1 pass: one more rolling restart with
   `internode_compatibility_mode: NONE` (F2), then a full repair (F3, one data center after the other) and the rebuild
   of the reverse index of the permissions (F4). Nothing replaces NodeSync on HCD 2.0: from then on, schedule regular
   repairs (section 5).

From the preflight (section 1 item 0) until the flag drop: no schema change, no grant and no role change; apart from
the full repair right before the first node, no topology change and no repair (section 1 item 5, "Security first"
rule 4). Upgraded nodes refuse schema changes, topology changes and repair, but not grants or role changes; DSE nodes
refuse none of them: a schema change run through a DSE node is not prevented (section 0). The whole mixed phase, the
flag drop and its repair must finish within the smallest `gc_grace_seconds` of the tables that take deletes, counted
from the start of that repair (section 1 item 6). Every planned node stop follows "Stopping a node".

The whole procedure:

```mermaid
flowchart TD
    A["Prepare the cluster on DSE (section 1, section 2); with several data centers, the replicated system keyspaces on NetworkTopologyStrategy and repaired (section 1 item 7)"]
    A --> B["Run dsepreflight on every DSE node of every data center (section 1 item 0)"]
    B --> C{"Every node and the aggregate READY?"}
    C -- no --> D["Fix the findings on DSE"]
    D --> B
    C -- yes --> E["Record the schema version, NodeSync service off, full repair (section 1 items 0, 3, 6)"]
    E --> F["Next node: JDK 17 and HCD 2.0 staged on it (section 3), then checks P0 to P9 (section 3a); with several data centers, the next node of the data center being upgraded, its seeds last, and another data center only once this one is finished (section 3)"]
    F --> P{"P0 to P9 all pass?"}
    I["Stop and report; if the upgrade owner decides so, roll back upgraded nodes (section 4)"]
    P -- "no: do not upgrade this node" --> I
    P -- yes --> G["Upgrade the node (section 3b)"]
    G --> H{"Gate of step 7 passed?"}
    H -- no --> I
    H -- yes --> J{"Every node of every data center on HCD 2.0?"}
    J -- no --> F
    J -- yes --> K{"F1 checks pass? (section 5)"}
    K -- no --> I
    K -- yes --> M["Point of no return: F2, rolling restart in NONE mode, one data center after the other"]
    M --> N["F3 repair, one data center after the other; F4 permissions index"]
    N --> L["Done: every node on HCD 2.0 in NONE mode"]
```

One node (section 3b, simplified):

```mermaid
flowchart TD
    A0["Check system.batches (before step 0)"] --> A["disablebinary, wait 15 s, hints to DSE nodes delivered (step 0)"]
    A --> B["Flush, snapshot, save the DSE configuration (step 1)"]
    B --> C["Remaining hints delivered, drain and stop DSE (step 2)"]
    C --> D1["Block DSE on this node, create the unit of HCD 2.0 (step 3)"]
    D1 --> D2["Configure: DSE_6 mode, SAI pin, DSE's directories, the settings to carry (step 3)"]
    D2 --> E["Start HCD 2.0 (step 4)"]
    C -. "after the drain, HCD 2.0 not started since" .-> W["Start DSE again; upgrade the node again<br/>from the staging (section 3), then 3a;<br/>the way back: section 3b"]
    D1 -. "after the drain, HCD 2.0 not started since" .-> W
    D2 -. "after the drain, HCD 2.0 not started since" .-> W
    E --> E2["Check the logs, nodetool status, compatstatus, here and on DSE nodes (steps 4 to 6b)"]
    E2 --> F{"Gate of step 7 passed?"}
    F -- yes --> G["Wait at least one minute, then the next node"]
    F -- no --> H["Stop and report to the upgrade owner"]
    H --> I["If decided: roll back to DSE from the snapshot (section 4)"]
```

The cluster over time:

```mermaid
flowchart LR
    S1["All nodes on DSE: preparation (section 1)"] --> S2["Mixed: DSE and HCD 2.0 in DSE_6 mode; with several data centers, one data center partly upgraded at a time"]
    S2 --> S3["All nodes on HCD 2.0 in DSE_6 mode"]
    S3 -->|"flag drop (section 5): point of no return"| S4["Flag drop in progress: some nodes in NONE mode"]
    S4 --> S5["All nodes on HCD 2.0 in NONE mode"]
    S2 -.->|"rollback of a node (section 4)"| S2
    S2 -.->|"rollback of the last upgraded node (section 4, section 0)"| S1
    S3 -.->|"rollback of a node (section 4)"| S2
```

| State | Allowed | Not allowed |
|---|---|---|
| All nodes on DSE | the changes of section 1 in its order of work: schema and access-control changes before item 0, the full repair right before the first node | after item 0, any schema, access-control, role or topology change |
| Mixed, or all nodes on HCD 2.0 in `DSE_6` mode | rolling back any upgraded node (section 4; with every seed on HCD 2.0: not validated, section 3 "Seeds") | schema, topology, access-control and role changes, repair; DDL through a DSE node is not prevented, so make sure nobody runs it |
| Flag drop started, and after it | schema changes (`DROP` only after F4), topology operations and grants again once every node runs in `NONE`; F3 within the deadline of section 1 item 6 | going back to DSE |

## <a id="use"></a>How to use this runbook

* Every procedure is written for an operator working by hand on each node (decision 3g: production operators do not
  use the lab playbooks, which only automate the same steps for tests). Each step says what to do, how to check it
  worked, and what to do otherwise. On any deviation that a step does not cover: stop, keep the cluster as it is and
  report to the upgrade owner.
* Read, before planning: "The procedure in brief" (an overview), "Security first", "Stopping a node", section 0
  (known limitations), appendix B (the DSE features to remove) and appendix C (drivers). Appendix A lists every error
  and refusal text with its cause and remedy.
* Order of work: section 1 once, before the first node (its own order is at its top); then, for each node, section 3a
  (preflight) and section 3b (the node), with section 2 (the SAI pin) applied in section 3b step 3; after the last
  node, section 5 (the flag drop). Section 4 rolls one node back to DSE at any time before the flag drop. Section 6 is
  troubleshooting.
* Section numbers, items, steps and P/F checks are stable: the preflight tool (`dsepreflight`) cites them ("runbook
  section 1, item 1b", "section 3a, P5", "section 4, step 5") and `SECURITY.md section 1`; the node's refusals point
  to "the rollback procedure of the runbook" (section 4) or "the DSE 6 upgrade runbook".
* Commands are for a package install of DSE (`/etc/dse`, `systemctl … dse`) and an HCD 2.0 tarball install; adapt the
  paths for a tarball install of DSE. HCD 2.0 logs in UTC. Keep every command output that a step asks to save.
* Facts carry their source (answer ids `Ann`, lab milestones, decisions `3x` of `plan/stages.md` §5) so that a
  reviewer can check them; an operator can skip them.

Words used below: *DSE node* = a node still running DSE 6.8/6.9; *upgraded node* = a node running HCD 2.0 with
`internode_compatibility_mode: DSE_6`; *mixed phase* = from the first node upgraded until the last node restarts with
`internode_compatibility_mode: NONE` (the *flag drop*); *the upgrade owner* = the person who decides for the upgrade
and to whom deviations are reported.

## <a id="security"></a>Security first: DSE access controls this software does not enforce

This is the content of `SECURITY.md`, which holds the same rules with their sources and open items.

DataStax Enterprise stores access controls that HCD 2.0 does not understand. Anything that *restricts* access in DSE
and is silently ignored here would **grant access after the upgrade**, so the upgrade fails fast on them:

1. **Refused (remove them on DSE before the first node):**
   * `RESTRICT` entries (`system_auth.role_permissions.restricted`): run `UNRESTRICT` for each.
   * Row-level access control: tables with the `DSE_RLACA` extension (`RESTRICT ROWS ON <ks>.<table> USING <column>`)
     and `rows/…` grants: run `UNRESTRICT ROWS ON <ks>.<table>` on each such table and `REVOKE` the row-level grants
     (an upgraded node refuses them whether or not `allow_row_level_security` is on), then set
     `authorization_options.allow_row_level_security: false` in `dse.yaml` (the preflight blocks while it is true).
   * `authentication_options.scheme_permissions: true` in `dse.yaml` (with authentication enabled): give the roles
     that must log in `EXECUTE` on their scheme, make the others unable to log in (`ALTER ROLE … WITH LOGIN = false`),
     then set `scheme_permissions: false`.

   The preflight tool blocks on all three (`RESTRICT`, `ROW_LEVEL_ACCESS`, `SCHEME_PERMISSIONS`). An upgraded node
   refuses to start on the first two (it does not read `dse.yaml`; a `dse.yaml` change needs a restart of each DSE
   node, section 1 "Order of work"): appendix A, "DSE access controls". The override
   `-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true` drops them knowingly, logged at WARN at
   every start where it drops something; use it only on the upgrade owner's decision.
2. **Dropped, removing access (fail closed; the node starts and warns, the preflight warns):** `AUTHORIZE FOR`
   delegations; `UPDATE` or `TRUNCATE` granted alone (the pair `UPDATE` + `TRUNCATE`, which is how DSE 6.8 stores
   `GRANT MODIFY`, is read as `MODIFY`; DSE 6.9.26 stores `MODIFY` itself, A37, read as is); proxy login and proxy
   execution (`PROXY.LOGIN`, `PROXY.EXECUTE`: applications that use them must log in as the role they need before the
   upgrade); other DSE-only permissions and resources. In `DSE_6` mode `GRANT ALL` does not write `UNMASK` and
   `SELECT_MASKED`, and an explicit grant of them is refused, until the flag drop.
3. **DSE authentication:** only the internal scheme is supported. LDAP and Kerberos schemes and
   `role_management_options.mode: ldap` block the upgrade; with the internal scheme the classes change to
   `PasswordAuthenticator`, `CassandraRoleManager` and `CassandraAuthorizer` (the preflight's "Settings to carry").
4. **During the upgrade, run no `GRANT`, `REVOKE`, `RESTRICT`, `UNRESTRICT`, `RESTRICT ROWS` or `UNRESTRICT ROWS` and
   no role change on any node.** Upgraded nodes do not receive DSE's schema changes, so a `RESTRICT ROWS` run on DSE
   after a node was upgraded is not seen by that node; the access-control check repeated every 10 minutes on upgraded
   nodes logs at ERROR what it finds in `system_auth.role_permissions`.
5. While DSE and upgraded nodes coexist, each node enforces its own rules: a request may be allowed by one coordinator
   and refused by another (an application that logs in by proxy, for example).

## <a id="stop"></a>Stopping a node

Whenever one node stops or restarts while the others keep serving clients, in this procedure (the upgrade, a rollback,
the flag drop, the restarts of section 1 item 1b, a rolling restart) and at any later restart:
1. `nodetool disablebinary`.
2. Once it has returned, wait 15 s. If you give up the stop here, run `nodetool enablebinary`.
3. `nodetool drain`; check that it succeeded (it exits 0 and `system.log` shows `DRAINED`); stop the node.

Sections 3b and 4 have more steps between the wait and the drain; there the 15 s are also longer than
`hints_flush_period` (10 s). When the whole cluster stops, the clients have no other node to move to and the wait is
useless: drain each node and stop it.

*Why, and what clients see.* On HCD 2.0 (from its source; DSE's code was not read, but A44 restarted a DSE 6.9.26
node this way under the lab's canary with no refused and no failed request), `disablebinary` closes the client port as a
drain does: the requests in flight get up to `native_transport_timeout` (12 s by default) to finish, which
`disablebinary` waits for before it returns, and a request that arrives while the port closes is answered `Server is
shutting down` (Overloaded, code 1001) without being run (A42 section 4, flag drop). Taking the traffic off first does
not avoid that error, it moves it from the drain to `disablebinary`. What the wait gives: for its length the node no
longer coordinates client requests but is still a live replica and gossip member (on HCD 2.0 a drain closes the client
port and stops gossip right after), so the clients' moves to other nodes do not coincide with the node going down for
its peers; at the flag drop of A44 (three HCD 2.0 drains, in a cluster upgraded from DSE 6.9.26, under the lab's canary)
no request was refused and none failed. At `disablebinary` the peers do not tell the drivers that the node is down (a
drain does): the drivers notice their closed connections. The refused statement was not run, so retrying it on another
node is safe even when it is not idempotent. The Python driver 3.29 (checked; earlier 3.x not checked) with its default
`RetryPolicy` retries it on the next host of the query plan; the Java driver 4.x (checked on 4.17) with its
`DefaultRetryPolicy` only for statements marked idempotent (`basic.request.default-idempotence` is false by default);
other drivers (Java driver 3.x, the DSE drivers) were not checked (appendix C). With no other host in the query plan
(one contact point, a whitelist, a statement sent to that host), the application gets the error. In A55 (the HCD 2.0
nodes of a two-data-center cluster drained and restarted this way one at a time, under the lab's canaries) one read was
refused at `disablebinary` as described above, and at one drain one `EACH_QUORUM` read coordinated by another HCD 2.0
node, most likely sent during the drain, timed out just after it (`ReadTimeout`, 3 of the 4 responses; its cause was not
traced). A replica that drains can still let a request already sent to it time out (most likely what happened there). A
timed-out request, unlike a refused one, may have run, so retrying it is safe only for an idempotent statement.

## <a id="s0"></a>0. Known limitations

* **Not for production; one or more data centers** (decision 3q; several data centers since version 1.1, decision 3au).
  This version is for review by the upgrade owner's team and must not be used on a production cluster. It is validated
  on one data center with three racks of one node each, on DSE 6.8.65 and DSE 6.9.26, and on two data centers of three
  nodes, each with a rack of two nodes and a rack of one, on DSE 6.9.26, without internode TLS (A49), with
  `internode_encryption: dc` (A51), the rollback's Paxos steps on two data centers included (section 4 steps 5 and 6),
  and with `rack` (A57) and `all` (A58) through the second data center's upgrade, the last node with DSE's legacy TLS
  port on and the flag drop, with M2 and M3 across the two data centers with one product in each (A56) and with a data
  center running both (A57); our DSE 6.8.65 lab ran the same as development runs (header). Several data centers on DSE
  6.8 stay unvalidated (decision 3k: DSE 6.9 is the target release, our 6.8.65 lab the development lab); the procedure
  is the same. With several data centers: `system_auth`, `system_distributed`, `system_traces` and DSE's replicated
  keyspaces must be on `NetworkTopologyStrategy` with replicas in every data center, and repaired, before the preflight
  (section 1 item 7, decision 3ai); the upgrade goes one data center at a time, the seeds last in each, a data center
  with a rolled-back node is finished before any other node is upgraded, and no upgrade step is made while a data center
  is down (section 3, "Order across data centers", decisions 3aj and 3ar). Not validated with several data centers
  (decision 3au; the header lists every item): a rollback with `rack` or `all` between data centers, section 1 item 7 on
  a cluster that already holds roles and data, replica placement on keyspaces of replication factor 1 and 2, the seeds
  test, `prefer_local`, `Ec2MultiRegionSnitch`, and scale. The validation at scale (the labs have three and six nodes;
  production clusters tens to hundreds) is deferred until cloud VMs are available (decision 3ak); racks of more than one
  node have not exercised the rack rule in a lab (with three racks of one node a rack-aware placement takes the same
  replicas as `SimpleStrategy`, A42 §1; with three replicas in a data center of three nodes every node holds every key,
  A49); the in-JVM tests of stage 14 exercise it, with HCD 1.2 standing in for DSE, on two replicas per data center in
  racks of two nodes and of one, and also cover replication factor 2 on `SimpleStrategy` and replication factor 1 in a
  data center. The preflight tool lists the nodes by data center and warns `TOPOLOGY_MISMATCH` when the reports record a
  node with more than one data center or rack (section 1 item 0, appendix A.11). Passages that apply only with several
  data centers and did not run in a lab are marked *(several data centers: not validated)*.

* **Only DSE core.** DSE Search, Graph, Analytics, DSEFS/CFS and Advanced Replication are not supported by HCD 2.0 and
  never will be (decision 3j): appendix B lists what must be removed or disabled on DSE before the upgrade.

* **Only the latest DSE 6.8 or 6.9 patch release** (decision 3w). The cluster must run the latest DSE 6.8 or 6.9 patch
  release at the time of the upgrade: as of this version DSE 6.8.66 or DSE 6.9.26 (section 1, "Required DSE
  release"). The procedure was validated in the labs on DSE 6.8.65 and 6.9.26 (header). Older releases are out of
  scope. In particular DSE 6.8 before 6.8.65 and 6.9 before 6.9.23 have no persistent hint window (A47): a DSE node
  never stops writing hints for an upgraded node that is up and keeps them all until it is itself upgraded, so its
  hints directory can grow for the whole mixed phase. The preflight tool does not check the patch release; the
  operator does (`dse -v`).

* **Encrypted (TDE) tables are not supported yet** (decision 3i). The `main-5.0` code line (HCD 2.0) this build is
  based on had known open TDE bugs, so the upgrade of a cluster with TDE could not be tested; they are fixed in later
  `main-5.0` code, and TDE in the upgrade is stage 15 of `plan/stages.md`. This procedure applies only to
  clusters without encrypted tables and with `transparent_data_encryption_options` disabled; the preflight tool blocks
  on both (`TDE_TABLE`, `TDE_COMMITLOG`). Check on a DSE node that no table and no materialized view uses the
  `Encryptor` compression class, or any class whose name contains `Encrypt` (`SELECT keyspace_name, table_name,
  compression FROM system_schema.tables;` and `SELECT keyspace_name, view_name, compression FROM
  system_schema.views;`). **In particular, a DSE cluster that uses a KMIP key provider for TDE is not supported in
  this version** (decision 3x): HCD 2.0 has no KMIP key provider yet. KMIP support is expected in later `main-5.0`
  code, which this work takes in with stage 15's sync; until then it stays out of scope even when TDE without KMIP
  becomes supported. The checks above find every encrypted table, whatever its key provider.

* **Internode TLS and compression.** The labs run `internode_compression: dc` (the default of both products; HCD 2.0
  compresses nothing inside one data center with it; DSE's rule, asked in Q43.03, is in A57's logs LZ4 across data
  centers and none within one) or `all` (A42 ran with `all` on every node). Internode TLS (`server_encryption_options`,
  any `internode_encryption` but `none`) is **validated in one data center** with one or
  two nodes upgraded (header): on DSE 6.9.26 with `all`, `rack` and `dc` (A44); with `rack`
  and DSE's `enable_legacy_ssl_storage_port: true` together with HCD 2.0's `legacy_ssl_storage_port_enabled: false` (the
  combination required below), one node upgraded (A48); with `rack` and two upgraded nodes, without DSE's legacy TLS
  port (A48); on DSE 6.8.65 with `all` (our lab). It is **validated between two data centers with `dc`** (A51, DSE
  6.9.26, `dc1` on DSE throughout: `dc2`'s first two nodes upgraded and a rollback with the combination required below;
  then, with DSE's legacy TLS port turned off, a rollback without it, with T0 to T3, and `dc2`'s last node upgraded with
  the port still off, not the required setting), and **with `rack`** (A57, DSE 6.9.26, two racks in each data center,
  with the combination required below: `dc2` upgraded, then two of `dc1`'s three nodes, the second data center's
  upgrade, then its last node with DSE's legacy TLS port still on, then the flag drop; the upgraded nodes' own
  connections across racks and data centers encrypted, by their logs; the DSE nodes' connections to the upgraded nodes
  from another rack encrypted too, on `storage_port` as well as on `ssl_storage_port`, by the upgraded nodes' logs read
  after A57's review), and **with `all`** (A58, DSE 6.9.26, the same topology and upgrade steps as A57, without M2 and
  M3, with the combination required below: every connection across data centers and within them encrypted; the DSE
  nodes' connections to the upgraded nodes on `storage_port` as well as on `ssl_storage_port`, by the upgraded nodes'
  logs: 30 from DSE nodes, 9 of them on `storage_port`). Not validated: a rollback with `rack` or `all` between data
  centers; `rack` on DSE 6.8, and `dc` and a rollback with TLS on DSE 6.8 beyond our two-data-center development run of
  2026-10-09 (`dc` and `all`). The configuration (A45, A46, A44, A48, A51, A57, A58):
  * Every DSE node of the required releases (section 1, "Required DSE release") encrypting a connection to an upgraded
    node dials its `ssl_storage_port`: DSE 6.8 always uses that port for TLS (read in 6.8.65; 6.8.66 inferred from the
    settings its source names, A47; its port code not read), and DSE 6.9.26, like every 6.9 release from 6.9.7, uses it
    for every peer whose stored messaging version is below that of DSE 6.9.7 (once it has stored one, from a handshake
    or from gossip), which an upgraded node always is, whatever DSE's `enable_legacy_ssl_storage_port`. In `DSE_6` mode
    an upgraded node with internode encryption on therefore listens with TLS on `ssl_storage_port` as well as on
    `storage_port`, even with `legacy_ssl_storage_port_enabled: false` (unless the two ports are equal: then
    `storage_port` is the port DSE dials). The labs saw the DSE nodes connected to the upgraded node's
    `ssl_storage_port` (A44).
  * An upgraded node dials each DSE node with TLS on the port its release listens on, as DSE 6.9.7+ does with its own
    peers: `ssl_storage_port` for DSE 6.8, `storage_port` for DSE 6.9.26 (the build decides by release: below 6.9.7 the
    first, from 6.9.7 the second). It reads the DSE version from the node's gossip, or from the release stored for it
    before the first gossip exchange. DSE 6.9.26 accepts TLS on `storage_port` with `all` and `rack` (read for `all`,
    A45; seen in the lab for both, A44); `dc` encrypts nothing in one data center (A44: plain text on `storage_port`
    both ways). With several data centers, `dc` encrypts the connections between data centers only: in A51 the DSE nodes
    of `dc1` connected to the upgraded nodes of `dc2` with TLS on their `ssl_storage_port`, and the DSE node of `dc2`
    connected to them in plain on `storage_port`.
  * So, for both required releases: on HCD 2.0, carry the keys of DSE's `server_encryption_options` and its
    `ssl_storage_port` and keep `legacy_ssl_storage_port_enabled: false` (section 3b step 3). On DSE 6.9, set
    `enable_legacy_ssl_storage_port: true` on every DSE node before the first upgrade: **required** (decision 3ad),
    because of the rollback, although the upgrade itself works without it (section 1, "Internode TLS on DSE 6.9",
    decisions 3ab and 3ad); on DSE 6.8 nothing changes. The lab ran the mixed phase with it and HCD 2.0's
    `legacy_ssl_storage_port_enabled: true` (A44, c3), and with HCD 2.0's `false`, through a rollback (A48). Every node,
    DSE and upgraded, must use the same `ssl_storage_port` (a node that dials a peer's `ssl_storage_port`, as the two
    items above say, dials the port number its own `ssl_storage_port` sets) and the same `storage_port`, with or without
    TLS (section 3b step 3), and every DSE node the same `internode_encryption`, in every data center. The preflight
    reports `INTERNODE_TLS` with these settings: a warning, or a blocking finding on DSE 6.9.7 and later when DSE's
    `enable_legacy_ssl_storage_port` is not set to a value DSE reads as true (section 1, decision 3am; in builds with
    stage 12b's code round of 2026-10-08: an earlier build warns only, and its text still says to change nothing on DSE
    and that internode TLS is not validated, which this section and section 1 overrule). After the flag drop the
    upgraded nodes talk on `storage_port` only (A57, with `rack` across two data centers: every node then listened on
    `storage_port` only, and its log showed every outbound connection encrypted except those to the node of its rack and
    data center and to itself; a message addressed to the node itself goes over a connection to its own address, which
    `rack` leaves plain, as for its own rack, and which never leaves the host; with `all`, A58, every outbound
    connection of every node was encrypted, the one to itself included).
  * **A rollback with TLS on DSE 6.9** without DSE's legacy TLS port (the setting section 1 requires was not applied,
    for example on a cluster where internode encryption was turned on later without it, or where the step was skipped):
    the restored DSE node listens on `storage_port` only, while the other DSE nodes dialed it on `ssl_storage_port`, the
    port it listened on while it ran HCD 2.0. They can go on dialing that port and see it `DN` until one of them is
    restarted (the other then recovered by itself about two minutes later, A50); every request it coordinates fails
    meanwhile. This happened in A44 and again in A50 (DSE 6.9.26 with `rack`), where it was the only upgraded node. In
    A48, with another node still upgraded, the other DSE node saw it `UN` 30 s after the end of the lab's rollback
    (which ends once the node shows itself `UN` and the schema agrees), without a restart (one run; why the two runs
    differ is inferred: section 6). With two data centers and `dc` (A51, without that port, another node still
    upgraded), every other node showed the rolled-back node `DN` until it had joined (its own `NORMAL`), and all but one
    showed it `UN` seconds after that, by themselves; one DSE node of the other data center, the first the rolled-back
    node dialed at its start, stayed `DN` until it was restarted (A52). Section 4 ("With internode TLS on DSE 6.9")
    takes its clients off and restarts, one at a time, the DSE nodes that the rolled-back node itself shows `DN` and
    that still show it `DN` at their turn, each behind a gate of two views and its client port (decisions 3av to 3ax,
    3ba and 3bb); section 6 describes the symptom. With DSE's legacy TLS port, every node saw the rolled-back node `UN`
    22 s after the end of the lab's rollback (A48; 7 s in A50, where DSE then refused NodeSync and repairs failed
    between one DSE node and the rolled-back node until every DSE node was restarted). So after the last rollback (no
    node left on HCD 2.0), with internode TLS on DSE 6.9, section 4 restarts every DSE node, with or without that port,
    before any repair or other operation (decision 3ao; the end of "With internode TLS on DSE 6.9"). DSE 6.8 always
    listens with TLS on `ssl_storage_port`, so a rolled-back DSE 6.8 node is expected to be reachable (not run in a
    lab).

  `internode_compression: dc` between data centers ran without internode TLS (A49; our DSE 6.8.65 run of 2026-10-08) and
  with it (A51 with `internode_encryption: dc`; A57 with `rack`; A58 with `all`; our DSE 6.8.65 run of 2026-10-09 with
  `dc` and `all`), with no failed request; its bytes were not checked (A57's logs show DSE asking for LZ4 across data
  centers and for none within one; A58 captured the first messages, DSE's and HCD 2.0's, with the compression bit set
  across data centers only). Internode TLS between data centers is validated on DSE 6.9.26 with `dc` (A51), `rack` (A57)
  and `all` (A58).

* **Serial reads under contention fail with a write timeout, not a read timeout** (decision 3t). HCD is converging to
  Apache Cassandra 5 and then trunk, so HCD 2.0 keeps the upstream behaviour and does not mimic DSE. Under Paxos v1
  (`paxos_variant: v1`, required in `DSE_6`) contention, a `SERIAL` or `LOCAL_SERIAL` read coordinated by an upgraded
  node can fail with `WriteTimeout` (write type `CAS`) on native protocol V4, or `CAS_WRITE_UNKNOWN` on V5, where a DSE
  coordinator answered `ReadTimeout` in the labs: the read's Paxos round got its proposal accepted by some replicas but
  fewer than a quorum, and the coordinator reports an unknown result (once in the 60 serial reads coordinated by the
  upgraded node in A41's first M3 run, none in its re-run nor in A42's; 4 times in the 180 coordinated by upgraded nodes
  in A56's M3 across two data centers; 7 times in the 300 coordinated by upgraded nodes in A57's M3, with a data center
  running both products). In every case the client gets an error and no data. The drivers' default retry
  policies rethrow both; an application that handles a `ReadTimeout` of a serial read (by retrying the read, for
  example) must handle this `WriteTimeout` the same way. It stays after the flag drop while `paxos_variant` is `v1`; no
  change of this software converts it.

* **A schema change run through a DSE node during the mixed phase is not prevented, and nothing reports it
  automatically** (decision 3p). Upgraded nodes refuse DDL, but DSE cannot be changed: a schema statement (`CREATE`,
  `ALTER` or `DROP` of a keyspace, table, type, index, view or function) run through a DSE node is applied by the DSE
  nodes and changes DSE's schema version. The nodes already upgraded do not take it (their schema is frozen against
  DSE); a node upgraded, or rolled back and upgraded again, after it starts from DSE's new schema, and the upgraded
  nodes then exchange it among themselves (not tested). Observed for a `CREATE TABLE` with one upgraded node (A39):
  reads and writes of the new table fail through an upgraded coordinator (`table <keyspace>.<table> does not exist`)
  and, through DSE, at `ALL` (`ReadFailure`/`WriteFailure`). Derived, not tested: at `QUORUM` they fail whenever DSE
  needs an upgraded replica; writes that succeed store nothing on upgraded replicas and, by the Apache Cassandra 3.0
  rule (not checked on DSE), leave no hint for them, so only the repair after the flag drop brings them; a batch that
  writes the new table and other tables of the same keyspace with the same partition key fails on upgraded replicas
  for all of them (from this software's code). The effects of `ALTER` and `DROP` are only partly known and not tested.
  Signs to watch: a `schema push (ignored)` line in `nodetool compatstatus` on an upgraded node (it appears with the
  first ignored push; the count covers only the time since the node's last start), the WARN `… a schema change made on
  a DSE 6 node during the upgrade does not reach this node`, and P9 (section 3a), which compares DSE's schema version
  with the one recorded before the first node (section 1 item 0). The only protection is the rule of section 1 item 5.
  If it happens: upgrade no further node (the next upgrade would spread DSE's new schema to the upgraded nodes;
  expected, not tested) and report it to the upgrade owner. Rolling back every upgraded node (section 4; with internode
  TLS on DSE 6.9, the restart of every DSE node after the last rollback comes before the repair), then a repair on DSE,
  is the known way back to one schema; it has not been tested after a schema change on DSE, and it must
  finish within the smallest `gc_grace_seconds` of the tables that take deletes, counted from the start of the repair
  before the first node (section 1 item 6; repair is refused during the mixed phase). Run that repair on DSE with the
  NodeSync flags still off (section 1 item 6 says when to put them back): DSE's repair skips every table whose flag is
  on. Then start again from section 1 item 0 (new preflight reports, a new recorded schema version).

## <a id="s1"></a>1. Before the first node

<a id="s1-release"></a>**Required DSE release** (decision 3w). Every node must run the latest DSE 6.8 or 6.9 patch release at the time of the
upgrade: as of this version of the runbook, **DSE 6.8.66 or DSE 6.9.26** (the newest 6.8 and 6.9 release tags in DSE's
source as scanned on 2026-10-07, A47; check DataStax's release notes for a newer patch release). The procedure was
validated in the labs on DSE 6.8.65 and 6.9.26 (header). If the cluster runs an older release, first upgrade DSE to that
release with DSE's own procedure, and finish it (every node on the same release, `dse -v`) before anything below. These
releases have DSE's persistent hint window, which section 3b ("Expected load") and section 4 ("Time limit") rely on;
leave `hint_window_persistent_enabled` unset or `true` in DSE's `cassandra.yaml` (if it is set to `false`, remove the
line with the changes of step 2b of the order of work). No tool checks the patch release: check `dse -v` on every node.

<a id="s1-build"></a>**Build requirement.** Use an HCD 2.0 build that includes the whole DSE 6 compatibility work as of 2026-10-19, after its
sync with the `main-5.0` code line (header, "Build required"; its last code changes date from 2026-10-19: the sync, the
default memtable of `conf/cassandra.yaml` pinned to `TrieMemtableStage2`, and the two refusals of a custom compression
selector and of `flush_compression` `adaptive` or `none` (appendix A.1)): every text, check, override and
`nodetool compatstatus` line that this runbook quotes comes from it. As a minimum, the build must have these fixes,
which earlier builds of this work lack (passages of this runbook that say what "an earlier build" does describe builds
older than the change each passage names, all of them before 2026-10-19; a build that meets it has stage 12b's code
round of 2026-10-08, stage 14's first code round, stage 14's echo change of 2026-10-13 (decision 3be), the fix of
2026-10-15, stage 14's preflight changes of 2026-10-16 and 2026-10-19 below, and the sync of 2026-10-19 with its
memtable pin and two refusals; where this runbook credits a lab run to a build that met the build requirement, a run
before 2026-10-13 lacked decision 3be's change and the fix of 2026-10-15, a run from 2026-10-13 to 2026-10-15 only the
latter: each changes nothing in a run without, respectively, a peer left `DN` by a late echo answer or a failed
forwarded write; and every run, A58's included, lacked the preflight changes of 2026-10-16 and 2026-10-19, which change
only the tool's checks and texts and the wording of two DEBUG lines, nothing else a node does; nor has any run had the
sync of 2026-10-19 (the M1 re-run on DSE 6.8.65 is to be the first)):
- HCD 2.0 reads the Paxos state DSE leaves in `system.paxos` (without it, LWTs fail on partitions that took an LWT
  while any of their replicas ran DSE, within `gc_grace_seconds`; found at lab M4, 2026-10-03);
- HCD 2.0 replays the batches DSE leaves in `system.batches` (without it, one such batch stops the batchlog replay of
  the node for good, and the batches ahead of it are re-sent every cycle; found reviewing A39, 2026-10-04);
- `dsepreflight` has the `--paxos-rollback` mode a rollback needs (section 4, step 5), reports a `--paxos-dir` that
  holds no `system.paxos` sstable as a problem (exit 1), and states that problem correctly when there are several data
  directories;
- with internode encryption on, HCD 2.0 in `DSE_6` mode listens with TLS on `ssl_storage_port` for the DSE nodes and
  dials each DSE node on the port its release listens on (without it, the configuration of section 0 fails in at least
  one direction with any DSE version), and `dsepreflight` warns `EC2_NAMING` and `INTERNODE_TLS` (2026-10-07; since
  2026-10-08 `INTERNODE_TLS` blocks on DSE 6.9.7+ without DSE's legacy TLS port, decision 3am);
- with several data centers, an upgraded node that forwards a DSE coordinator's write into its data center sends each
  target the message id DSE listed for it (stage 14, 2026-10-08; without it, the writes coordinated by DSE that need
  more than one acknowledgement from a data center an upgraded node forwards into time out: `ALL`, `EACH_QUORUM`,
  `QUORUM` where the other data centers cannot make the quorum, counters with a DSE leader at those levels; A49 and A51
  checked it through every node), and `dsepreflight --aggregate` lists the nodes by data center and rack and warns
  `TOPOLOGY_MISMATCH` (2026-10-08; appendix A.11);
- an upgraded node sends an unanswered or failed echo request again, to any peer, so a late echo answer no longer leaves
  the peer `DN` on that node until a restart (2026-10-13, decision 3be; A55 checked it on purpose; section 3b step 6c);
- with several data centers, an upgraded node that forwards a DSE coordinator's write keeps DSE's request for a failure
  answer (`CAL_BAC`, the param DSE writes after its padded list of targets, `FWD_TO`; 2026-10-15; without the fix the
  node took the padding for a further param and never read that request: a write whose failures leave the consistency
  level unreachable then times out at the DSE coordinator instead of failing at once; no data is lost and no answer is
  wrong; unit-tested on the messages captured in A57, and checked in the collector's lab, A58: 12 of 12 such writes
  through HCD 2.0 forwarders that read DSE's padded `FWD_TO` failed at once at the DSE coordinators; in 8 the refusing
  replica was a target, so the forwarder also passed that request on);
- `dsepreflight --aggregate` blocks `MIXED_STORAGE_PORTS` when the DSE nodes differ in `storage_port`, and compares
  neither `storage_port` nor the internode TLS settings of a report whose `cassandra.yaml` it could not read
  (2026-10-16; appendix A.11; without it, the aggregate does not compare `storage_port` and counts such a report as
  `internode_encryption: none`); the node report's `INTERNODE_TLS` points to this runbook's header and section 0
  (2026-10-16), and the aggregate's `INTERNODE_TLS` remedy gives the port each product dials with internode TLS, by DSE
  release (2026-10-19).

A quick check of a tarball: in the output of `tools/bin/dsepreflight --help`, `--paxos-rollback` is listed and the
description of `--paxos-dir` says that only the directory given is read, not its subdirectories. This shows only that
the tool has the rollback mode and the `--paxos-dir` check, not the other fixes. On a node installed from an older
build, take the tool from a tarball of a build that meets this requirement: it only reads files. On a started upgraded
node with internode encryption (with `legacy_ssl_storage_port_enabled: false` and `ssl_storage_port` other than
`storage_port`), its log shows the extra TLS socket:
`DSE 6 compatibility mode: also listening for TLS-only internode connections on …` (section 3b step 4). On a DSE node
with internode encryption, the tool of a build with stage 12b's code round of 2026-10-08 (the one that blocks a missing
DSE legacy TLS port, decision 3am) lists among its `runbook_steps` on DSE 6.9.7 and later a step that starts
`Section 1, internode TLS on DSE 6.9:`, and its `INTERNODE_TLS` text no longer says "not validated in the lab in this
version"; an earlier build still says it. The required build says that internode TLS between DSE and HCD 2.0 "is
validated on DSE 6.9.26 with all, rack and dc, in one data center and between two, and on DSE 6.8.65 with all in one
data center only", and that the runbook's header (its "Validated" and "Not validated" rows) and section 0 give the
details and what is not validated; a build of 2026-10-15 or earlier still says that it is validated in one data center
only: the header and section 0 supersede it (between two data centers with `dc`, A51, `rack`, A57, and `all`, A58). A
build with stage 15 (a)'s code round of 2026-10-20, newer than the build requirement, also asks to check DSE's JVM
options for a `-Dcassandra.ssl_storage_port`, which must be absent or give the `ssl_storage_port` of the node's
`cassandra.yaml`: in the node's and the aggregate's `INTERNODE_TLS` remedies (`required: DSE honours it over
cassandra.yaml, and this tool reads cassandra.yaml only; check it by hand: runbook appendix A.11`), and, with internode
encryption only, in the aggregate's `MIXED_STORAGE_PORTS` remedy (`required: DSE honours both over cassandra.yaml, and
this tool reads cassandra.yaml only; check them by hand: runbook appendix A.11`), each in unit tests only; the required
build does not ask it, and appendix A.11's check by hand (1) covers it with either build. The aggregate of a build with
the forwarding fix lists the nodes by data center, after a line such as `Reports read: 6, in 2
data centers` (A49); an earlier build lists no data center.

<a id="s1-tls69"></a>**Internode TLS on DSE 6.9: DSE's legacy TLS port** (required; decisions 3ab and 3ad). With internode TLS (DSE's
`server_encryption_options.internode_encryption` other than `none`) on DSE 6.9 (6.9.26, the required release, like
every 6.9 release from 6.9.7), set on every DSE node, in DSE's `cassandra.yaml` under `server_encryption_options`:
```
server_encryption_options:
    # the other keys of the block unchanged
    enable_legacy_ssl_storage_port: true
```
DSE 6.9.26 ships the key set to `false` in that block: change that line, do not add a second one. It takes effect at
the DSE restarts of step 2b of the order of work below, before the first upgrade. After each node's restart, check on
it that DSE listens on `ssl_storage_port` as well as on `storage_port` (`ss -tln` lists both ports, 7001 and 7000 by
default) and that `nodetool status` shows every node `UN` (P1). The preflight tool of a build with stage 12b's code
round of 2026-10-08 checks the setting in DSE's `cassandra.yaml` (decision 3am; an earlier build only warns): with
internode encryption on DSE 6.9.7 or later (the release `nodes/local` records), it reports `INTERNODE_TLS` as a
blocking finding when the key is not set to a value DSE reads as true (`false`, empty, absent, or anything else), so
neither the node nor the aggregate of section 1 item 0 is `READY` until it is set (a warning when it is set to a value
DSE reads as true, on DSE 6.8 and 6.9.0 to 6.9.6, which do not have the key, or for a release whose ports the tool does
not know; the blocking finding has run in unit tests only, not in a lab). The tool reads the file, not what the
running DSE uses: keep the check by hand as a cross-check. Before the first upgrade and before each node (section 3a,
P3), check on every DSE node that
`grep -nE '^\s*enable_legacy_ssl_storage_port:' /etc/dse/cassandra/cassandra.yaml` (the path of a package install)
prints exactly one line, ending in `true` (the tool also takes `yes` or `on`, as DSE does: write `true` instead), and
that `ss -tln '( sport = :7000 or sport = :7001 )'` lists both ports (with the default `storage_port` and
`ssl_storage_port`). If internode encryption is turned on after step 2b, before the first upgrade, set this key in that
same rolling restart.
*Why:* each DSE node dials an upgraded node on its `ssl_storage_port` (section 0) and, after that node is rolled back to
DSE, can go on dialing that port. Without this setting a rolled-back node listens on `storage_port` only: the other DSE
nodes can see it `DN` until one of them is restarted, and every client request it coordinates fails meanwhile (section
4, "With internode TLS on DSE 6.9"; A44 and A50, on DSE 6.9.26 with `rack`). With it, the rolled-back node also listens
on `ssl_storage_port`, and the other DSE nodes reconnect to it there: in the lab every node saw it `UN` 22 s after the
end of the lab's rollback (which ends once the node shows itself `UN` and the schema agrees), with no failed request
(A48, DSE 6.9.26 with `rack`, one run; 7 s in A50, where the checks after the last rollback then found refusals until
every DSE node was restarted, which section 4 therefore does after the last rollback in every case, decision 3ao).
*Nothing else changes:* HCD 2.0's configuration stays as section 3b step 3 says (`legacy_ssl_storage_port_enabled:
false`); the DSE nodes still dial the upgraded nodes on their `ssl_storage_port`, and the upgraded nodes still dial DSE
6.9.26 on its `storage_port`. The lab ran the mixed phase with DSE's setting `true` on every DSE node and one upgraded
node, with HCD 2.0's `legacy_ssl_storage_port_enabled: true` (A44, c3) and with HCD 2.0's `false` (A48, A50), with no
failed request, and, with `rack` and `all` across two data centers and HCD 2.0's `false`, through the whole upgrade to
the flag drop (A57, A58). Without the setting, the upgrade itself works (A44, c1; A48, with two upgraded nodes), but a
rollback then needs the steps of section 4, which can cost DSE restarts and failed requests: that is why the setting is
required (decision 3ad). DSE 6.8 has no such setting and needs none: it always listens with TLS on `ssl_storage_port`.

<a id="s1-order"></a>**Order of work.** The items below are numbered as the preflight tool cites them, not in the order they are done. Do
them in this order:
0. The required DSE release, above, on every node.
1. Appendix B and items 1, 1b and 2: remove or disable on DSE what this software does not support. Every removal is a
   schema or access-control change, so it comes before item 0.
2. Appendix C: driver settings (P8).
2b. <a id="s1-order-2b"></a>The `dse.yaml` and `cassandra.yaml` changes of steps 0 and 1 (`allow_row_level_security`, `scheme_permissions`,
   `transitional_mode`, `transparent_data_encryption_options`, `dsefs_options`, `advanced_replication_options`, and
   `hint_window_persistent_enabled: false` if it had to be removed: "Required DSE release" above; with internode TLS on
   DSE 6.9, `enable_legacy_ssl_storage_port: true`, required: "Internode TLS on DSE 6.9" above) take effect at DSE's
   next start (not the NodeSync key: it is added at item 3, step 6 below, together with `nodesyncservice disable`, which
   turns the service off without a restart): restart every DSE node, one at a time ("Stopping a node"), with every other
   node up, and check P1 between nodes.
3. Item 6, first part: read the deadlines, decide on the short `gc_grace_seconds`, save the `nodesync` maps and turn
   the NodeSync flag off on every table of the replicated keyspaces, user tables and DSE's own (schema changes, before
   item 0).
3b. With several data centers: item 7, the replication of the replicated system keyspaces, the `ALTER KEYSPACE`s and
   the repair right after them (schema changes, before item 0).
4. Item 4: decide the SAI pin (section 2).
4b. With several data centers: write down the order of the data centers (the operator's choice) and, in each, the
   nodes that are not seeds, then the seeds (section 3, "Order across data centers"); check every node's seed list,
   and report one that names only seeds of data centers that come earlier in that order to the upgrade owner before
   the first upgrade (section 3, "Seeds").
5. Item 0: the preflight on every DSE node, the aggregate, and the DSE schema version written down.
6. Item 3: NodeSync off on every DSE node; write down the date and time.
7. Item 5 applies from now on until the flag drop.
8. Item 6, second part: the full repair, right before the first node, and the check of what it covered.
Then section 3 for the first node.

0. <a id="s1-item0"></a>**Run the preflight inspection on every DSE node** (after any schema change of items 6 and 7). Unpack the HCD 2.0
   tarball anywhere on the node (for example `/tmp/hcd`) without installing it; give it a JDK 17 if the node has none
   (unpack one and set `JAVA_HOME` for the tool only). On a running node, first run `nodetool flush system_schema &&
   nodetool flush system_auth` (one keyspace per command: nodetool reads a second argument as a table). Then, as root or
   as the DSE user:
   ```
   JAVA_HOME=<jdk17> /tmp/hcd/tools/bin/dsepreflight --nodetool <dse home>/bin/nodetool --json /tmp/preflight-$(hostname).json
   ```
   Add `--nodetool-arg=-u --nodetool-arg=<user> --nodetool-arg=-pw --nodetool-arg=<password>` if JMX needs credentials.
   Package installations are found under `/etc/dse`, tarball installations under `DSE_HOME`, `/opt/dse` or
   `/usr/share/dse`; otherwise pass `--conf-dir`, `--dse-yaml`, `--dse-home` or the directory options. The tool only
   reads the node's files. It exits 1 on a blocking finding, 0 when the node can be upgraded (warnings included) and 2
   when it could not inspect the node. Collect every node's JSON report into one directory and run `dsepreflight
   --aggregate <directory>` with the same build: it exits 1 unless every report is ready and the cluster runs one DSE
   release, one schema version and one tool build (write that schema version down: the `schema_version` of the node
   reports, or the single version `nodetool describecluster` shows; P9 compares against it), with a report for every DSE
   node listed in any `nodes/peers`. Do not start the upgrade while any node or the aggregate reports a blocking
   finding; resolve each with the "What to do" line it prints (items 1 to 5 below and appendix B are what the tool
   checks). Read every warning, in particular lone UPDATE/TRUNCATE grants, proxy grants (applications must stop using
   proxy login), pending hints, and the snitch and security classes to carry. A table whose sstables lack a `TOC.txt`
   file is reported as a **warning only**: find out why (an interrupted copy or restore) before upgrading that node.
   Keep each node's report: its "Settings to carry" and "SAI on-disk version to pin" are the input to section 2 and
   section 3b step 3. Two checks the tool does not make yet (stage 12b follow-ups): the per-table NodeSync flag and the
   short `gc_grace_seconds` of item 6 (do them by hand, item 6); nor does it check the replication of item 7 (do it by
   hand). With several data centers, run the tool on every node of every data center and aggregate all the reports
   together: the aggregate lists the nodes by data center, with the rack of each (`Reports read: <n>, in <m> data
   centers`); every data center and rack must be the one `nodetool status` shows, and no `TOPOLOGY_MISMATCH` may be left
   unexplained (appendix A.11; none in A49 and A51, six nodes in two data centers).

   **EC2 snitches** (not validated: neither lab runs on EC2). If DSE runs `Ec2Snitch` or `Ec2MultiRegionSnitch` (as
   `endpoint_snitch` in `cassandra.yaml`, or as the `delegated_snitch` of `dse.yaml` behind `DseDelegateSnitch`),
   whatever names `nodetool status` shows: DSE has no `ec2_naming_scheme` and always uses the legacy EC2 names (data
   center `us-east` and rack `1a` for the zone `us-east-1a`; A45 Q45.11), while HCD 2.0 defaults to
   `ec2_naming_scheme=standard` (`us-east-1` and `us-east-1a`). In HCD 2.0's `cassandra-rackdc.properties` on every
   node set `ec2_naming_scheme=legacy`, and carry `dc_suffix` with the value of DSE's `cassandra-rackdc.properties`
   when it sets one (copy the line as it is: trailing spaces are part of the data center name); otherwise the node
   comes back in another data center and rack, and refuses to start. The preflight warns `EC2_NAMING` with the value
   it read and lists the line in "Settings to carry"; an upgraded node still on the standard names logs a WARN before
   the refusal (appendix A.2). A snitch class of the same name in another package than `org.apache.cassandra.locator`
   is not taken for these snitches: check how it names data centers.
1. <a id="s1-item1"></a>**Security checks** ("Security first" above, `SECURITY.md` section 1): no `RESTRICT`, no row-level access control.
   Run `UNRESTRICT` for every restriction, `UNRESTRICT ROWS ON <ks>.<table>` on every table restricted to rows and
   `REVOKE` the row-level grants before upgrading the first node; an upgraded node refuses to start otherwise. Then
   set `authorization_options.allow_row_level_security: false` in `dse.yaml` (the preflight blocks on it). Do not run
   `GRANT`, `REVOKE`, `RESTRICT`, `UNRESTRICT`, `RESTRICT ROWS` or `UNRESTRICT ROWS` on DSE nodes during the upgrade:
   upgraded nodes do not receive DSE DDL.
1b. <a id="s1-item1b"></a>**Only DSE core is supported: no Search (Solr), Graph, Analytics (Spark, Hive), DSEFS/CFS or Advanced
   Replication, now or later.** Before the upgrade, on DSE: drop every search index (`DROP SEARCH INDEX ON
   <ks>.<table>`) and delete the `solr.data` directories; migrate elsewhere and drop the graph keyspaces (non-null
   `graph_engine`) and `dse_analytics`, `HiveMetaStore`, `dsefs` (or your `dsefs_options.keyspace_name`), `cfs`,
   `cfs_archive`, `dse_advrep`, empty or not; restart every Search, Analytics and Graph node as a plain Cassandra node
   (no `-s`/`-k`/`-g`; `SOLR_ENABLED`, `SPARK_ENABLED`, `GRAPH_ENABLED` set to 0) while every other node is up, so
   that each node's `nodes/peers` records the new workload. Leave `solr_admin` and DSE core's own keyspaces
   (`dse_system`, `dse_security`, `dse_perf`, `dse_leases`, `dse_insights`, `dse_audit`, `dse_system_local` and
   `dse_insights_local`): DSE core creates them on every node. An upgraded node refuses to start while any trace
   remains (message prefix `internode_compatibility_mode DSE_6 refused: found traces of DSE features…`); the preflight
   tool reports them first. If the only traces listed are `nodes/peers` entries of nodes since restarted as
   Cassandra-only or removed, start with `-Dcassandra.internode_compatibility_mode.ignore_dse_peer_workloads=true` in
   `conf/jvm-server.options` and keep it until the flag drop (this software never rewrites `nodes/peers`); it warns at
   every start and covers nothing else. When the check passes, `system.log` shows `no trace of DSE Search, Graph,
   Analytics, DSEFS, CFS or Advanced Replication found` and `nodetool compatstatus` shows `Non-core DSE traces
   : none`. Appendix B lists the rest of what must go.
2. <a id="s1-item2"></a>**Materialized views**: run `SELECT * FROM system_schema.hidden_columns;` on a DSE node. Views whose hidden
   columns are only the `.v` kind (regular, required for liveness) are handled. Drop any view with another hidden
   kind before the upgrade and recreate it after the flag drop (the preflight blocks on them: `VIEW_HIDDEN_COLUMNS`).
3. <a id="s1-item3"></a>**NodeSync off on every DSE node, for good**: add `enabled: false` under the `nodesync:` block of the DSE
   `cassandra.yaml` (it keeps the service off across restarts; A34 Q34.10), and run `nodetool nodesyncservice
   disable` so no restart is needed now; `nodetool nodesyncservice status` must say it is not running. Without the
   yaml key DSE turns NodeSync back on at every start. While it runs, DSE closes its own connections to upgraded
   nodes (`Cannot write message READS.NODESYNC ... to legacy node`). Write down the date and time (item 6).
4. <a id="s1-item4"></a>**Pin the SAI on-disk version**: decide the value now (section 2). It goes into the configuration of every node
   before its first start on HCD 2.0.
5. <a id="s1-item5"></a>**No topology or schema changes** for the whole mixed phase: no node added, replaced, decommissioned, removed or
   moved, no repair, no `upgradesstables`, no `import`, no DDL. Upgraded nodes refuse these (appendix A, "Operations
   refused during the upgrade"); DDL run on a DSE node does not reach the upgraded nodes and is not prevented
   (section 0): make sure no application, tool or person runs DDL through any node until the flag drop. Adding a data
   center is forbidden too: a new HCD 2.0 data center cannot be filled from DSE nodes, and a new DSE data center would
   stream from upgraded nodes as well, which is refused; the token allocation of new nodes does not matter since the
   topology is frozen.
6. <a id="s1-item6"></a>**A full repair first, and a time limit.** Read the deadline first: `SELECT keyspace_name, table_name,
   gc_grace_seconds, nodesync FROM system_schema.tables;` and `SELECT keyspace_name, view_name, gc_grace_seconds,
   nodesync FROM system_schema.views;` on a DSE node, with `SELECT keyspace_name, replication FROM
   system_schema.keyspaces;` (tables of `LocalStrategy` keyspaces are never repaired and need no decision). Tables
   with `gc_grace_seconds` 0 or very short need a decision (they take no deletes, or raise the value); a default DSE
   6.9 cluster has some among DSE's own tables (on a fresh 6.9.26 cluster: `dse_insights.insights_config` and
   `dse_insights.tokens` at 0, `system_traces.events` and `system_traces.sessions` at 0, `dse_perf.node_slow_log` at
   60), all of them tables of DSE's keyspaces. This version leaves `gc_grace_seconds` of DSE's tables unchanged (DSE
   accepts a `gc_grace_seconds` change on its own tables except on those of `system_traces`, where it refuses it; the
   `nodesync` change below it accepts on all of them, `system_traces` included: A44): with 0 or 60 seconds a repair
   cannot protect a delete, so for those tables the only decision available is that they take no deletes; otherwise
   report it to the upgrade owner. If the plan below does not fit, raise `gc_grace_seconds` of user tables on DSE before
   item 0 (a change after item 0 breaks the schema version P9 compares with).
   In this item, **DSE's keyspaces** are the replicated `system_*` keyspaces (`system_auth`, `system_distributed`,
   `system_traces`, `system_backups`), the `dse_*` keyspaces and `solr_admin`; **user tables** are the tables of the
   other replicated keyspaces.
   **DSE's repair skips the tables with NodeSync enabled (A42, DSE 6.9.26).** By DSE's source (A34 Q34.10), a table
   created on DSE 6.8 or later has NodeSync enabled in its schema by default (`nodesync = {'enabled': 'true', …}`).
   Observed on 6.9.26 only: on a fresh 6.9.26 cluster every table has it (the one view aside), user tables and the
   tables of DSE's keyspaces alike. DSE 6.8 sets it the same way on new tables, by its source (6.8.65, 6.8.66; not on
   views; A44 Q6.1): check the `nodesync` column of the first query above. A repair of a keyspace or of every keyspace
   skips every table with the flag: it prints `Skipping anti-entropy repair on tables with NodeSync enabled:
   [<keyspace>.<table>, …]` (in the `nodetool repair` output and in `system.log`), finishes "successfully" and repairs
   only the other tables; a repair that names a flagged table is refused (`Cannot run anti-entropy repair on tables with
   NodeSync enabled`). By DSE's source (A41 Q40.10, A42 §5.1) the stored flag alone decides: the skip holds whether the
   NodeSync service runs or not (in the labs it was off), and no repair option includes flagged tables. In the lab a
   full repair of every node covered only the one user table whose flag had been turned off and the view
   `lab.wide_by_v`. For the same reason, on a default DSE 6.9 cluster the usual repair after raising a keyspace's
   replication (`ALTER KEYSPACE system_auth …`, then `nodetool repair system_auth`) repairs no table (seen in A41 and
   A42): it does not fill the new replicas while the flag is on (the repair below, with the flags off, does).
   **NodeSync and HCD 2.0** (decision 3ac). HCD 2.0 has no NodeSync service. It tolerates the flag and ignores it: it
   accepts the `nodesync` table option (a `CREATE TABLE` with it succeeds with the warning `The unsupported 'nodesync'
   table option was ignored.`), keeps DSE's `nodesync` maps in its schema without acting on them, reads the NodeSync
   information DSE leaves in its sstables, and repairs every table whatever its flag (F3). During the upgrade the
   NodeSync service stays off on the DSE nodes (item 3: DSE cannot send its NodeSync requests to an upgraded node), so
   from item 3 until F3 the only repair is the full repair below, which on DSE covers a table only when its flag is off.
   So turn the flag off on **every table of the replicated keyspaces, user tables and the tables of DSE's keyspaces
   alike**. After the upgrade nothing replaces NodeSync: schedule regular repairs on HCD 2.0 (section 5, "NodeSync
   after the upgrade").
   Therefore, before item 0 (the change must be in the schema version the preflight records), on any machine with
   `cqlsh`, `<node>` being one DSE node (add `-u <superuser> -p <password>` to each `cqlsh` line when authentication is
   on; every statement goes through that node):
   - save every table's `nodesync` map and every keyspace's replication, kept with the preflight reports (the `ALTER`
     below replaces the whole map, so this file is the only record of the old maps). The `grep` must print 2 or more
     (`system` and `system_schema` are always `LocalStrategy`); otherwise the file is not right and the next step
     would generate nothing:
     ```
     cqlsh <node> -e "SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" > nodesync-before.txt
     cqlsh <node> -e "SELECT keyspace_name, replication FROM system_schema.keyspaces;" > keyspaces.txt
     grep -c LocalStrategy keyspaces.txt
     ```
   - generate one `ALTER TABLE` for each table whose map has `'enabled': 'true'`, except in the `LocalStrategy`
     keyspaces (never repaired). The first line defines the generator as a shell function (`nsoff`, for the shell
     session in which you run these lines), the second writes the statements and prints how many:
     ```
     nsoff() { awk -F'|' -v q="'" 'FNR == NR { if (index($2, "LocalStrategy")) { k = $1; gsub(/ /, "", k); local[k] = 1 }; next } NF == 3 && index($3, q "enabled" q ": " q "true" q) { k = $1; t = $2; gsub(/ /, "", k); gsub(/ /, "", t); if (!(k in local)) printf "ALTER TABLE \"%s\".\"%s\" WITH nodesync = {%senabled%s: %sfalse%s};\n", k, t, q, q, q, q }' "$@"; }
     nsoff keyspaces.txt nodesync-before.txt > nodesync-off.cql; wc -l < nodesync-off.cql; cat nodesync-off.cql
     ```
     Each line reads `ALTER TABLE "<keyspace>"."<table>" WITH nodesync = {'enabled': 'false'};`. Read the list: it
     holds the user tables and the tables of DSE's keyspaces (on a fresh DSE 6.9.26 cluster, 25 of DSE's: 3 in
     `system_auth`, 8 in `system_distributed`, 2 in `system_traces`, 2 in `system_backups`, 1 in `dse_system`, 2 in
     `dse_leases`, 2 in `dse_insights`, 1 in `dse_perf`, 3 in `dse_security`, 1 in `solr_admin`);
   - run it, then check that no flag is left on. `cqlsh -f` goes on after a failed statement and prints its error as a
     line `nodesync-off.cql:<n>:<error>`: the first `grep -c` counts those lines and must print `0`, and
     `nodesync-off-output.txt` must hold nothing but `Warnings :` blocks and, with `-p`, cqlsh's warning that a password
     on the command line can be insecure (a `Connection error` means nothing ran). `Warnings :` blocks are not errors:
     DSE prints one for each base table of a materialized view (`Base table <keyspace>.<table> has materialized views
     but NodeSync is not enabled …`; the full repair below covers the view). In the check, the next number must be `0`
     and the last at least the line count of `nodesync-off.cql`. Keep the files of this item with the preflight reports:
     they record what was altered and checked:
     ```
     cqlsh <node> -f nodesync-off.cql > nodesync-off-output.txt 2>&1; grep -c '^nodesync-off\.cql:[0-9]*:' nodesync-off-output.txt
     cqlsh <node> -e "SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" > nodesync-after.txt
     nsoff keyspaces.txt nodesync-after.txt | wc -l; grep -c "'enabled': 'false'" nodesync-after.txt
     ```
     A44 ran these statements (typed out rather than generated, the generator was not run in a lab) on every user table,
     the base table of a view, a counter table and an SAI-indexed table among them, and on the 25 tables of DSE's
     keyspaces of a fresh DSE 6.9.26 cluster: DSE accepted every one, kept them across a rolling restart, and the full
     repair below then covered every one of those tables and the view. If DSE refuses a statement (the first `grep -c`
     is not `0`), or a flag is left on (the `nsoff … | wc -l` of the check is not `0`; neither seen in the lab): for a
     user table, do not start the upgrade and report it to the upgrade owner; for a table of DSE's keyspaces, report it
     to the upgrade owner before going on: the repair below skips that table, its first repair is then F3, and its time
     limit runs from item 3 (or from NodeSync's last full pass over it, if NodeSync was not keeping up), not from the
     repair below;
   - **views:** DSE sets no `nodesync` map on a view (`null` on 6.9.26; A44 Q6.1), and in the lab the full repair
     covered the view `lab.wide_by_v`. The check after the repair (below) covers views too; report to the upgrade owner
     any view it did not cover;
   - **The gap before the repair.** NodeSync validates only the tables whose flag is on: from these `ALTER`s on, nothing
     repairs those tables until the full repair below (and item 3 then stops the service). The time limit runs from that
     repair, which covers the gap; keep the gap short (the `ALTER`s, item 0 and the repair within a few days at most,
     well under the smallest `gc_grace_seconds` of the tables that take deletes). If NodeSync was not keeping up before
     the `ALTER`s, report it to the upgrade owner before going on (NodeSync records, per table and range, its last
     successful validation in `system_distributed.nodesync_status`, column `last_successful_validation`; DSE has no
     command that shows it per table; A44 Q6.3): the repair below catches up, but deletes older than a table's
     `gc_grace_seconds` that a replica missed may already have come back. A NodeSync user validation repairs what it
     finds whatever the table's flag, but runs only while the NodeSync service runs (A44 Q6.2): it is not part of this
     procedure;
   - every `ALTER` is a schema change. If the upgrade is abandoned, in this order, once every node runs DSE again (with
     internode TLS on DSE 6.9, after the restart of every DSE node that section 4 requires after the last rollback): run
     the repair on DSE (section 0) with the flags still off, and check it as below; to start again from item 0, leave
     the flags off; only when the upgrade is abandoned for good, set on each altered table exactly the map saved in
     `nodesync-before.txt`, through one DSE node (the maps differ: on a fresh 6.9.26 cluster most tables had
     `{'enabled': 'true', 'incremental': 'true'}`, the `dse_insights` tables `{'deadline_target_sec': '1200', 'enabled':
     'true'}`), and turn NodeSync back on on every node (the reverse of item 3). Not tested.
   Then, right before the first node, run on every node in turn (with several data centers, every node of every data
   center, one data center after the other; A49: `dc1`, then `dc2`) `nodetool repair -full -pr`, then `nodetool repair
   -full -pr system_distributed` (a repair without a keyspace skips it; on DSE it repairs only the `system_distributed`
   tables whose flag is off, every one after the step above, and F3 runs it again), and save the output of each run (`|
   tee`). From the start of that repair (the first node's run), the whole mixed phase, the flag drop and its repair
   (section 5, F3, slow on a large cluster) included, must finish within the smallest `gc_grace_seconds` of the tables
   that take deletes: repair is refused during the mixed phase, and DSE keeps the hints it holds for upgraded nodes
   until it is upgraded itself (section 3, "Expected load"). Past that limit those hints expire and a delete an upgraded
   node missed can come back once the other replicas purge their tombstones. Plan the order and the pace of the nodes
   (with several data centers, of every data center, one after the other: decision 3aj) to fit. Reads at `QUORUM` after
   writes at `QUORUM` see the last acknowledged write (except the filtered reads of section 3, "Reads during the mixed
   phase"); whether read repair between a DSE coordinator and an upgraded replica fixes the replica has not been tested.
   Reads at `ONE` or `LOCAL_ONE` served by an upgraded node can miss writes it took no hint for until the DSE node
   holding them is upgraded. Right after this repair, check which tables it covered: the `Skipping anti-entropy repair
   on tables with NodeSync enabled` lines of the saved `nodetool repair` outputs (also in each node's `system.log`),
   and, in `cqlsh` on a DSE node, `CONSISTENCY ALL;` (DSE writes the table below at `ONE`, A44 Q6.4, and the repair
   being checked is the first to cover it) then `SELECT keyspace_name, columnfamily_names, started_at, finished_at FROM
   system_distributed.parent_repair_history;`, keeping only the rows whose `started_at` is after the start of this
   repair. DSE writes one row per keyspace for each node's run, even when every table of the keyspace was skipped:
   `columnfamily_names` `{''}` then means that no table was repaired. A keyspace with one replica gets no row
   (`Replication factor is 1. No repair is needed`). In the `nodetool` output only the keyspaces with a repaired table
   print `Repair session … finished`. In each keyspace with more than one replica, every table of `nodesync-off.cql`
   (user tables and tables of DSE's keyspaces) and every view must be in the `columnfamily_names` of its keyspace's row
   for every node's run (`system_distributed`'s rows come from the `system_distributed` runs; in the lab `wide_by_v` was
   in every run, and every keyspace of DSE whose tables had the flag off had its rows, A44). If a user table was
   skipped, do not start the upgrade: turn its flag off as above, then run item 0 (new preflight reports, a new recorded
   schema version) and this repair again. If a view or a table of DSE's keyspaces was skipped, do not start the upgrade:
   report it to the upgrade owner.
7. <a id="s1-item7"></a>**Several data centers: the replication of the replicated system keyspaces** (decision 3ai; with one data center,
   skip this item). Done at step 3b of the order of work, after item 6's first part and before item 0. In
   `keyspaces.txt` (item 6), each of `system_auth`, `system_distributed`, `system_traces` and DSE's keyspaces replicated
   per data center (`dse_security`, `dse_leases`, `dse_perf`, and any other `system_*` or `dse_*` keyspace, or
   `solr_admin`, on `SimpleStrategy` or `NetworkTopologyStrategy`; leave those on `EverywhereStrategy` or
   `LocalStrategy` as they are) must be on `NetworkTopologyStrategy` with every data center listed, with at least three
   replicas in each, or as many as the data center has nodes if fewer; keep a higher replication factor as it is. If
   every one already is, write it down and go on. Otherwise, as DSE's own guidance for several data centers says, in
   this order:
   1. the NodeSync flag is off on every table of these keyspaces: item 6's first part did it (its check printed `0`):
      DSE's repair skips a table whose flag is on;
   2. through one DSE node, once per keyspace to change: `ALTER KEYSPACE <keyspace> WITH replication = {'class':
      'NetworkTopologyStrategy', '<dc1>': 3, '<dc2>': 3};` (every data center, with its exact name as `nodetool status`
      shows it); then `DESCRIBE KEYSPACE <keyspace>` shows the new map, and `nodetool describecluster` one schema
      version;
   3. right after, on every node of every data center, one node at a time: `nodetool repair -full <keyspace>` for each
      altered keyspace, `system_auth` first, saving each output (`| tee`). Every command must exit 0 and print no
      `Skipping anti-entropy repair on tables with NodeSync enabled` line; a failed command is run again, whole, on its
      node, with P1 on every node. An `ALTER KEYSPACE` moves no data: until this repair, an authentication or permission
      read can land on a new replica that does not hold the role yet and fail, so do the `ALTER`s and this repair in a
      quiet period, without a pause between them;
   4. then the order of work goes on (step 4).
   These are schema changes, so they come before item 0: the recorded schema version includes them, and the full repair
   of item 6 runs on them again. Why: the startup check of an upgraded node reads DSE's access controls from
   `system_auth` at `LOCAL_QUORUM` (section 3, "Starting an upgraded node while other replicas are down"), which with
   `SimpleStrategy` can find too few replicas in the node's data center: the node then refuses to start after the wait;
   and logins and permission checks at the local consistency levels, and F3's repair of `system_distributed`, one data
   center after the other, need replicas in every data center. In A49 (as in the lab's other two-data-center runs) the
   lab set this replication when it created the cluster and ran `nodetool repair -full <keyspace>` on every node right
   after; with no data yet and the NodeSync flags still on, that repair copied nothing *(several data centers: not
   validated on a cluster that already holds roles and data)*.

## <a id="s2"></a>2. Pin the SAI on-disk version (every upgraded node, whole mixed phase)

**Why.** An SAI index is stored in files next to each sstable, in a versioned on-disk format. HCD 2.0 writes a
newer format (`ec`) than DSE reads. If an upgraded node flushes or compacts an SAI-indexed table with its default
format and is then rolled back, DSE does not read those index files: at startup it rebuilds the index of every
sstable the upgraded node wrote, and the files in the newer format stay behind. On a real data set that rebuild can
take long, with IO and CPU load on the node that was just rolled back. With the version pinned, DSE reads the
files as they are and no rebuild happens. The pin is therefore mandatory while a rollback is possible (decision 3h).

**Which value.** The format the DSE release writes:

| DSE release (`dse -v`) | SAI version to pin | index file names DSE writes |
|---|---|---|
| 6.8.x | `aa` | `<sstable>-SAI_<index>_<component>.db`, `<sstable>-SAI_<component>.db` |
| 6.9.x | `ca` | `<sstable>-SAI+ca+<index>+<component>.db` |

Check it on one DSE node before the upgrade: `ls <data_dir>/<keyspace>/<table>-*/ | grep SAI` on an SAI-indexed
table shows one of the two name patterns. Every node of the cluster runs the same DSE release before the first
upgrade. The preflight report gives the value ("SAI on-disk version to pin").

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
`SAI version pinned           : aa, derived from DSE 6.8 (...)`. Appendix A has every text of the check.
`-Dcassandra.internode_compatibility_mode.ignore_sai_version_pin=true` lets a node start despite the check, with a
warning at every start; use it for one start only (for example a peer row that still holds the release of a node
since upgraded and down since, after checking the pin by hand) and remove it afterwards.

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
own `aa` files next to them and kept both sets in `TOC.txt`. On DSE 6.9.26 (A34) a rollback with the pin `ca` needed
no SAI rebuild either.

## <a id="s3"></a>3. Per node

<a id="s3-order-dc"></a>**Order across data centers** (decision 3aj; with one data center, skip this paragraph). With several data centers,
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

<a id="s3-staging"></a>**Staging, before 3a** (decision 3bo, revised after its review: decision 3bp). For each node, put JDK 17 and HCD 2.0 on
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

### <a id="s3a"></a>3a. Preflight, before every node (stop on any deviation)

- <a id="s3a-p0"></a>P0. Run `dsepreflight` on the next node, as in section 1 item 0. No blocking finding is allowed; in the mixed
  phase the `LIVE_SCHEMA` warning (two schema versions) and the `UPGRADED_PEERS` note are expected (the aggregate of
  section 1 item 0 shows `UPGRADED_PEERS` too).
- <a id="s3a-p1"></a>P1. `nodetool status` on every node of every data center, DSE and upgraded alike: every node `UN` in every node's
  view.
- <a id="s3a-p2"></a>P2. `nodetool describecluster` on every node of every data center: one schema version before the first upgrade; in the
  mixed phase exactly two, one listing only DSE nodes (of any data center) and one listing only upgraded nodes.
- <a id="s3a-p3"></a>P3. `dse -v` gives the same release on every DSE node of every data center, the required one (section 1, "Required DSE
  release"). With internode TLS on DSE 6.9: on every DSE node, the check by hand of section 1, "Internode TLS on DSE
  6.9" (DSE's legacy TLS port on, both ports listening). In the mixed phase, this is the only check of the key on the
  DSE nodes other than the next one: P0 checks only the next node, where `INTERNODE_TLS` blocks on DSE 6.9.7 or later
  when the key is not set to a value DSE reads as true (decision 3am, builds with stage 12b's code round of 2026-10-08),
  and the aggregate of section 1 item 0 checked them all before the first upgrade; with an earlier build this check by
  hand is the only one.
- <a id="s3a-p4"></a>P4. `nodetool nodesyncservice status` says `The NodeSync service is not running`, and DSE's `cassandra.yaml` has
  `enabled: false` under `nodesync:`.
- <a id="s3a-p5"></a>P5. `find <data_dir> -name '*-Data.db' -not -path '*/snapshots/*' -not -path '*/backups/*' | grep -- '-big-'`
  prints nothing; otherwise run `nodetool upgradesstables` on DSE first.
- <a id="s3a-p6"></a>P6. `nodetool compactionstats` shows no Validation or Anticompaction, and `nodetool netstats` says
  `Not sending any streams`.
- <a id="s3a-p7"></a>P7. `nodetool compatstatus` on every upgraded node: `Internode compatibility mode : DSE_6`, `SAI version pinned
  : aa, …` (6.8) or `ca, …` (6.9), and under `Peers with a known version` one line per DSE node of every data center
  with its address, the version 11 and `(pre-4.0 dialect)`; no `*-v*.hints` file in its hints directory.
- <a id="s3a-p8"></a>P8. Every driver pins native protocol V4 (appendix C).
- <a id="s3a-p9"></a>P9. The application's monitoring is green: no failed request, no wrong read; the DSE schema version (`nodetool
  describecluster` on a DSE node) is the one written down before the first node (section 1 item 0), and no upgraded
  node shows a `schema push (ignored)` line in `nodetool compatstatus` (section 0).
- A DSE node restarted during the mixed phase sees two schema versions; that is expected.

### <a id="s3b"></a>3b. The node itself

<a id="s3b-batches"></a>**Batches, before step 0.** With cqlsh connected to this node: `SELECT id, toTimestamp(id), version FROM
system.batches;` must show no row older than about two minutes (rows of batches in flight come and go; if older ones
stay, run `nodetool replaybatchlog` if DSE's nodetool has it (DSE 6.9.26 has it, A41), otherwise wait, and check
again). Rows from other coordinators can still arrive until the drain; HCD 2.0 replays any it finds (section 1,
build requirement; section 6 if one cannot be decoded). Do this before step 1, so that the snapshot holds as few
batches as possible (section 4 step 0 says why any left are harmless).

<a id="s3b-wayback"></a>**A failure after the drain, before HCD 2.0 starts** (decision 3bo, revised after its review: decision 3bp; *not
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

0. <a id="s3b-step0"></a>`nodetool disablebinary`, then wait 15 s (longer than `hints_flush_period`). List `<hints_dir>/*-v*.hints` and map
   the host id at the start of each name with `nodetool status`: files for DSE nodes — wait until they disappear
   (`Finished hinted handoff of file`); files for a host id not in the ring — stop; files for upgraded nodes — leave
   them for step 3b (DSE keeps them open: `nodetool truncatehints` cannot remove them). If you stop here, run
   `nodetool enablebinary`.
1. <a id="s3b-step1"></a>`nodetool flush`, then `nodetool snapshot -t pre-cc5-<UTC timestamp>` (the rollback restores `system` and
   `system_schema` from it); copy `cassandra.yaml`, `dse.yaml`, `cassandra-rackdc.properties` aside.
2. <a id="s3b-step2"></a>DSE's hints for other nodes delivered (no `*-v*.hints` file left in the hints directory but those of step 0 for
   upgraded nodes), then `nodetool drain`, check that it succeeded (it exits 0 and `system.log` shows `DRAINED`), write
   down its UTC time with `date -u '+%Y-%m-%d %H:%M:%S'` once it returns and keep it with this step's notes ("A failure
   after the drain, before HCD 2.0 starts" above needs it; do not take it from DSE's `DRAINED` line, as DSE's log may
   use local time), and stop DSE.
3. <a id="s3b-step3"></a>Make sure DSE cannot start on this node again: `systemctl disable dse`, then create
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
3b. <a id="s3b-step3b"></a>Do not delete DSE's hints files: HCD 2.0 converts them at its first start (step 4) and delivers them, to upgraded
   and DSE nodes alike (decision 3l). Hints for a host id no longer in the ring, for a table that no longer exists or
   past their expiry are dropped and counted.
4. <a id="s3b-step4"></a>Start it and enable it at boot (`systemctl enable --now hcd`). Expected WARNs at this first start: `Running in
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
5. <a id="s3b-step5"></a>Expected on DSE nodes, once per reconnection: `WARN ... Seed gossip version is 11; will not connect with that
   version`. Not expected here: `ERROR ... Unexpected error while negotiating internode protocol handshake` — report
   it (a node rolled back to DSE logs it at most once per upgraded node at its DSE start, which is expected there:
   section 4, decision 3al).
6. <a id="s3b-step6"></a>After a DSE node restarts, an upgraded node can show it `DN` after the DSE node itself reports NORMAL: for a few
   seconds in most restarts, and up to a few minutes for a DSE seed restarted while every other seed it lists ran HCD
   2.0 (A42 §4 step 2: less than about four, not measured; A44: the upgraded nodes showed such a seed `UN` 21 s after it
   showed itself `UN`, 79 s after the restart command, one run); when the node needed to retry, `system.log` shows
   `answered the echo request sent again ... marking it up`. Wait until every upgraded node shows it `UN` before the
   next step of this procedure. A DSE node that stays `DN` on an upgraded node while `nodetool gossipinfo` shows it
   NORMAL with a growing heartbeat is not expected: collect `debug.log` of both nodes and report it. Disable NodeSync on
   the restarted DSE node again if its `cassandra.yaml` lacks `enabled: false` under `nodesync:` (section 1 item 3).
6b. <a id="s3b-step6b"></a>On a DSE node: `nodetool gossipinfo` shows the upgraded node with `DSE_GOSSIP_STATE ... "dse_version":"6.8.1"`;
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
6c. <a id="s3b-step6c"></a>At any point of the mixed phase (a condition to watch for, not a check of each node), an upgraded node can show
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
7. <a id="s3b-step7"></a>Gate before the next node: P1 and P2 on every node of every data center; table counts at ALL and, with several data
   centers, at `LOCAL_QUORUM` through a node of each data center (all equal); P7 on the new node with one line at 11 per
   remaining DSE node of every data center; no `Unexpected error while negotiating internode protocol handshake` on any
   DSE node since step 0 (other than the lines section 4 expects on a node rolled back to DSE, at its DSE start);
   monitoring green in every data center, with only this node briefly unavailable; the hints check of "Expected load"
   below on every DSE node of every data center. Wait at least one minute before the next node.

<a id="s3b-auth-start"></a>**Starting an upgraded node while other replicas are down.** It reads DSE's access controls from `system_auth` at the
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

<a id="s3b-seeds"></a>**Seeds** (precaution, partly validated). Do not change seed lists during the mixed phase and, where possible, upgrade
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

<a id="s3b-load"></a>**Expected load during the mixed phase.** DSE nodes ask upgraded nodes for their schema; upgraded nodes answer with no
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

<a id="s3b-hints"></a>**Hints to DSE nodes.** On each upgraded node, watch `system.log` for `DSE 6 compatibility mode: hints not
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

## <a id="s4"></a>4. Rolling a node back to DSE

<a id="s4-time"></a>**Time limit.** A node rolled back stays down from its drain (step 4) until DSE starts on it. Keep that time under the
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

<a id="s4-hints"></a>**First drain this node's hints.** The rollback deletes HCD 2.0's hints files, which DSE cannot read; they include
the hints converted from DSE's own files at the upgrade, so any left would be lost.
0. <a id="s4-step0"></a>Before closing the client port, with cqlsh connected to this node: `SELECT id, toTimestamp(id), version FROM
   system.batches;` must show no row older than about two minutes (if older ones stay, `nodetool replaybatchlog` and
   check again): the restore below replaces `system.batches` with the snapshot's, so a batch left there is lost to DSE
   (it stays in the `system` directory moved aside), and the snapshot's own batches come back and are replayed again
   by DSE (harmless: same writes, and batches older than `gc_grace_seconds` are skipped). A batch kept because it
   cannot be decoded (section 6): save it and delete it first; its writes return only with a repair (a DSE-written
   batch, version 256 or more, might be inserted back after DSE starts so that DSE replays it: not tested).
1. <a id="s4-step1"></a>`nodetool disablebinary`, then wait 15 s for the hint buffers to be flushed.
2. <a id="s4-step2"></a>Repeat every 10 s, for up to 10 minutes, until `nodetool listpendinghints` prints `This node does not have any
   pending hints` **and** no `<host id>-<ts>-<n>.hints` file (numeric version, `-2` with `HCD_1`) is left in the hints
   directory. `listpendinghints` does not count the file HCD 2.0 keeps open for a node that is down, so count the
   files.
3. <a id="s4-step3"></a>If files remain: for a target that is down, start it; for a DSE target that is up, look for the WARN `hints not
   acknowledged by DSE 6 node` (`nodetool truncatehints <address>` gives up its hints, a repair of the affected tables
   brings their writes); a dispatch paused with `nodetool pausehandoff` is not shown by nodetool: run `nodetool
   resumehandoff`. To give up every hint left (targets down for good, host ids not in the ring), accept that their
   writes return only with a repair, then continue.
4. <a id="s4-step4"></a>Then `nodetool drain`, check that it succeeded (it exits 0 and `system.log` shows `DRAINED`), and stop HCD 2.0
   (`systemctl stop hcd && systemctl disable hcd`). If a hints file appears after the stop, start HCD 2.0 again
   (`systemctl start hcd`) and repeat from step 1. Once none is left, make sure HCD 2.0 cannot start on this node until
   it is upgraded again (with `Conflicts=dse.service`, a `systemctl start hcd` would stop DSE and start HCD 2.0 on DSE's
   files without a new snapshot): create `/etc/systemd/system/hcd.service.d/rolled-back.conf` containing `[Unit]` and
   `RefuseManualStart=yes` on two lines, then `systemctl daemon-reload`; `systemctl show -p RefuseManualStart hcd` must
   print `RefuseManualStart=yes` (check it that way, not by starting HCD 2.0). The time limit above runs from the stop.

<a id="s4-paxos"></a>**Then complete the node's open Paxos rounds, before DSE starts** (lab M5, 2026-10-03). The restore below replaces
`system.paxos` with the pre-upgrade snapshot. Two LWT anomalies follow if a round is left open: a value accepted by a
quorum that included this node, but not committed, can be lost; and a proposal accepted before the upgrade by this
node but never by a quorum can come back and overwrite a newer committed value, once a quorum forms from this node and
a replica that missed the later commits. A serial read through another node completes or supersedes such a round. A
serial read before the stop is not enough: it does not cover the snapshot, and new rounds can still reach the node
until it is drained.
5. <a id="s4-step5"></a>With HCD 2.0 stopped after a successful drain and DSE not yet started, as root or as the DSE user, run the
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
6. <a id="s4-step6"></a>Run `/tmp/paxos-reads.cql` (the SERIAL reads) through another node, and `/tmp/paxos-reads-local-serial.cql` (the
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

<a id="s4-restore"></a>**Then restore and start DSE.** Move HCD 2.0's `system` and `system_schema` directories of each data directory aside,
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

<a id="s4-logs"></a>**What to expect in the logs at DSE's start** (decision 3al). The rolled-back node logs at most one ERROR `Unexpected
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

<a id="s4-tls"></a>**With internode TLS on DSE 6.9** (decision 3ab; the client port kept closed by T0 and T1, confirmed by the upgrade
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

<a id="s4-gate"></a>*The restart gate* (decisions 3an, 3av and 3bb), for every DSE restart of T2 and of the restart after the last rollback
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
- <a id="s4-t0"></a>T0. Before starting DSE: if the restored `cassandra.yaml` has a `start_native_transport:` line, set it to `false`,
  so that DSE starts with its client port closed (T3 restores it). If it has no such line, do not add one (its effect on
  DSE 6.9.26 was not checked; T1 checks the client port either way): T1 then closes the port right after the start.
- <a id="s4-t1"></a>T1. As soon as `nodetool` answers on this node: `nodetool disablebinary` (needed only without T0's change; harmless
  with it), then `nodetool statusbinary` must print `not running`. The clients stay on the other nodes; this node
  stays a replica. Without T0's change, DSE opens its client port when its start completes, so a few requests may
  reach this node before T1; they fail (`Unavailable`). Check that the case applies: `ss -tln` on this node lists
  `storage_port` but not `ssl_storage_port`. If it lists `ssl_storage_port` too, the case does not apply: skip T2, do
  T3, then section 6 if a DSE node still shows this node `DN` 10 minutes after DSE started.
- <a id="s4-t2"></a>T2. *Which DSE nodes to restart, read from this node.* After a DSE start every other node shows this node `DN` until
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
- <a id="s4-t3"></a>T3. Run `nodetool status` on every node, DSE and upgraded, this node included: every node `UN` in every node's view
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

<a id="s4-last"></a>**After the last rollback, with internode TLS on DSE 6.9: restart every DSE node** (decision 3ao, in every case; it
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

## <a id="s5"></a>5. After the last node: the flag drop

- <a id="s5-f1"></a>F1. Refuse unless all of these hold: `systemctl is-active dse` is inactive on every node; P1 passes on every node of
  every data center and there is one schema version; on every node `compatstatus` answers with no `(pre-4.0 dialect)`
  line, no `known from gossip only` line and `DSE 6 peers on record        : 0`; `grep -v '^#'
  <metadata_dir>/dse-peers-seen` prints nothing (or the file is absent); no `*-v*.hints` file anywhere; monitoring
  green.
- <a id="s5-f2"></a>F2. One node at a time: set `internode_compatibility_mode: NONE` in `cassandra.yaml` and remove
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
- <a id="s5-f3"></a>F3. Every node on `NONE`: run `nodetool repair -full -pr` on each node in turn (with several data centers, every node
  of every data center, one data center after the other: A49, 3.9 to 5.8 s per node for the keyspaces at the lab's
  size); it skips `system_distributed` (CASSANDRA-9621) and keyspaces with one replica, so also run `nodetool repair
  -full -pr system_distributed` on each node, in the same order (A49: 2.5 to 4.3 s per node). Mandatory: DSE held back
  its hints for upgraded nodes, and hints that DSE nodes dropped, or that expired or were truncated before DSE
  acknowledged them, never reached them. HCD 2.0 repairs every table whatever its NodeSync flag (no `Skipping` line). It
  must finish within the deadline of section 1 item 6.
- <a id="s5-f4"></a>F4. Rebuild the reverse index of the permissions, right after the last node restarted in `NONE` and **before any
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

## <a id="s6"></a>6. Troubleshooting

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

### <a id="s6-paxos"></a>`Cannot decode system.paxos.<column> of table <id>, row_key 0x<key>`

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

### <a id="s6-variant"></a>`internode_compatibility_mode DSE_6 requires paxos_variant v1, found <variant>`

In `DSE_6` the node starts only with exactly `paxos_variant: v1`. The texts are `internode_compatibility_mode DSE_6
requires paxos_variant v1, found <variant>: DSE 6 has no Paxos v2` for a v2 variant, and `internode_compatibility_mode
DSE_6 requires paxos_variant v1, found v1_without_linearizable_reads_or_rejected_writes: with it SERIAL and
LOCAL_SERIAL reads propose nothing, which breaks the linearizability of LWTs against the DSE nodes`. Set
`paxos_variant: v1` (or remove the line: `v1` is the default) and start again. A change at runtime (JMX) is refused
with `changing paxos_variant to <variant> is refused while the DSE 6 upgrade is in progress
(internode_compatibility_mode: DSE_6 …)` and counted by `nodetool compatstatus`; in `NONE` the same refusal applies to
a v2 variant while DSE nodes are still in gossip.

### <a id="s6-batch"></a>`Batch <id> of system.batches, stored with messaging version <n>, cannot be decoded`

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

### <a id="s6-tls-dn"></a>After a rollback with internode TLS, the other DSE nodes show the rolled-back node `DN`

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

## <a id="a"></a>Appendix A. Error and refusal texts

The refusals of stages 1, 2, 9 and 15 (a) and the texts an operator acts on, quoted from the HCD 2.0 source of a build
that meets the build requirement of section 1. `<…>` marks a value the node fills in; `…` marks a part left out here;
square brackets around a `<…>` placeholder alone are printed by the node (a list), other square brackets mark a part
present only in some cases. "Refused at startup" texts end the start: the node logs them at ERROR and exits. Most texts
name their own remedy; the remedies below say what to do in this procedure. Left out: DEBUG and INFO lines that need no
action, the WARNs that confirm an override set on purpose (each override names itself in its WARN), and the WARNs of
rare file-system failures (a file that cannot be moved, deleted or listed: they name the file and what to do). Override
properties go into `conf/jvm-server.options` (or `JVM_EXTRA_OPTS`) as `-D<property>=true` and none is used without the
upgrade owner's decision; each logs a WARN at every start, except `allow_ddl` (no log line), `ignore_dse_peers` (a WARN
only when the marker or the record of DSE peers is present), `dse_restrictions_local_check_only` (a WARN only when the
cluster-wide read fails) and `ignore_dse_restrictions` (a WARN only when it drops something or a read fails).

### <a id="a1"></a>A.1 Configuration of the mode (stages 1 and 15 (a)), refused at startup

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

### <a id="a2"></a>A.2 Startup checks (stage 2), refused at startup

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

### <a id="a3"></a>A.3 DSE access controls (stage 9, `SECURITY.md`), refused at startup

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

### <a id="a4"></a>A.4 DSE features outside DSE core (stage 9, decision 3j), refused at startup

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

### <a id="a5"></a>A.5 SAI version pin (stage 9, decision 3h), refused at startup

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

### <a id="a6"></a>A.6 Security settings that need tables DSE lacks (stage 9), refused at startup

* `internode_compatibility_mode DSE_6 refused: <setting> reads <tables>, which DSE 6 does not have: …; use <class>
  until then[. …]` — `<setting>`
  is `network_authorizer <class>` (use `AllowAllNetworkAuthorizer`), `cidr_authorizer <class>` (use
  `AllowAllCIDRAuthorizer`) or `authenticator <mutual TLS class>` (use `PasswordAuthenticator`): their tables are
  created only after the flag drop (`network_permissions`) or with the 5.0 storage mode (`cidr_permissions`,
  `cidr_groups`, `identity_to_role`). Use the named class during the upgrade.

### <a id="a7"></a>A.7 Operations refused during the upgrade (stage 9)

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

### <a id="a8"></a>A.8 Reads (stage 7)

To the client: `DSE 6 compatibility mode: <feature> is not available while the upgrade from DSE 6 is in progress; run
the query once internode_compatibility_mode is NONE on every node`, where `<feature>` is `an index hint`, `a
disjunction (OR) in the WHERE clause`, `a row-filter expression of kind <n>`, `a user-defined row-filter expression`,
`a map entry compared with <operator>`, `the <operator> operator` or `GROUP BY with a selector function`; counted as
`read with <feature>`. These features did not exist on DSE: change the query or wait for the flag drop.

### <a id="a9"></a>A.9 Gossip, schema and messaging (stages 7 to 9), logged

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

### <a id="a10"></a>A.10 Commit log, hints, Paxos and batchlog (stages 7 and 10)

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

### <a id="a11"></a>A.11 The preflight tool (`dsepreflight`)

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

## <a id="b"></a>Appendix B. DSE features to remove or disable before the upgrade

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

## <a id="c"></a>Appendix C. Driver requirements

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

## <a id="history"></a>Header history

The Version and Status rows of this text's header, word for word, with a paragraph per revision.

**Version.**

1.0, the first version (stage 12 of `plan/stages.md`), 2026-10-06;

revised 2026-10-07 (internode TLS, EC2 names, the hint window, the seeds symptom, the schema-pull counts; then the hint
window by DSE release; then the required DSE release and KMIP; then no lab run on DSE 6.8.66);

revised 2026-10-08 after the approval (internode TLS validated in one data center, DSE's legacy TLS port on DSE 6.9 and
the rollback with internode TLS, decision 3ab; the flag drop, F3 and the user-table NodeSync procedure validated on DSE
6.9.26, with the NodeSync facts of section 1 item 6; the schema-pull counts); then decision 3ac (the NodeSync flag off
on DSE's own tables too, regular repairs after the upgrade, the client port steps of a rollback with internode TLS
confirmed); then a dated note in appendix A.11 on the aggregate of stage 14's build; then the results of the collector's
lab round A48 (a rollback with internode TLS on DSE 6.9.26 with DSE's legacy TLS port, and one without it while another
node stayed upgraded); then decisions 3ad to 3af (DSE's legacy TLS port required with internode TLS on DSE 6.9, T2's
two-minute wait accepted, the DSE restarts after the last rollback only when refusals appear); then decisions 3al and
3am (DSE's handshake ERROR lines at a rollback expected; the preflight blocks internode TLS on DSE 6.9.7+ without DSE's
legacy TLS port, in builds with stage 12b's code round of 2026-10-08);

revised 2026-10-09 with the results of the collector's lab round A50 (after the last rollback with DSE's legacy TLS
port: the signs that call for the DSE restarts corrected, and the repair step made precise; a rollback without it: after
one DSE restart the other DSE node recovered by itself, so T2 waited after the first restart); then decisions 3an and
3ao, the same day (the waits and the signs replaced: T2 a rolling restart of the other DSE nodes behind a health gate
with a 10-minute stop-and-report timeout, without decision 3ae's fixed wait; after the last rollback with internode TLS
on DSE 6.9, every DSE node restarted the same way in every case before any repair or other operation, replacing decision
3af);

**version 1.1, 2026-10-10: one or more data centers** (stage 14 of `plan/stages.md`, the stage 14 audit's section 8
applied: the collector's two-data-center rounds on DSE 6.9.26, A49 without internode TLS and A51 with
`internode_encryption: dc` and the rollback's Paxos steps, and our development runs on DSE 6.8.65; decisions 3ai, 3aj,
3ar and 3at; the upgrade owner's answers of 2026-10-10, decisions 3au to 3ax: the revision applied with the items not
run listed as not validated, the restarted DSE node's client port added to the restart gate, T2 restricted in every
topology to the DSE nodes that still show the rolled-back node `DN` at their turn, and with several data centers a DSE
node of another data center restarted first);

**version 1.2, 2026-10-12: large clusters** (A52, decisions 3az to 3bb): the rollback's T2 and restart gate written for
an operator of a large cluster, T2's list read from the rolled-back node's own view once it has joined, the gate reading
two views and the clients' errors instead of every node's view; then T2's restart only for the DSE nodes the rolled-back
node's echo reset does not free (A53, decision 3bc); then, on 2026-10-13, section 3b step 6c: an upgraded node shown
`DN` by another upgraded node with current gossip, what to collect and the restart that clears it (A54, decision 3be);
then, on 2026-10-14, step 6c with A55's lab round on a build with decision 3be, the rolled-back node's handshake ERROR
lines counted as at most one per upgraded node (A54's window logs), and, in "Stopping a node", a read refused at
`disablebinary`, a read timed out at a replica's drain and a timed-out request told apart from a refused one (A55); then
the same day, the header's Status and "Not validated" rows brought up to date with A54's run of T2 as written, at the
owner's approval of this version (decision 3bh); then the same day, "Starting an upgraded node while other replicas are
down": `dse_restrictions_local_check_only` is no remedy for `system_auth` on `SimpleStrategy` with several data centers,
and can miss a grant this node does not replicate; the rack rule and replication factors 1 and 2 credited to the in-JVM
tests in section 0 and "Not validated" (stage 14's in-JVM tests); then the same day, M2 and M3 across data centers with
one product in each credited to A56 in the header's "Validated" and "Not validated" rows, section 0 and appendix C, and
the frequency of decision 3t's write timeout updated (these changes, made on 2026-10-14 after decision 3bh, approved by
the upgrade owner the same day: decision 3bk);

revised 2026-10-15: the build requirement is the whole work as of 2026-10-15, so it includes decision 3be's echo change
of 2026-10-13 and the reading of the pre-4.0 message params within their declared length, in the header's "Build
required", "Validated", "Not validated" (decision 3be's lab check by A55), "Status" and "Version" rows, section 1's
"Build requirement", the rollback's step on `--paxos-rollback` and the passage on upgraded nodes shown `DN` (approved by
the upgrade owner on 2026-10-15: decision 3bl); then the same day, the collector's lab round A57 credited: internode TLS
`rack` across two data centers on DSE 6.9.26, through the second data center's upgrade, the last node with DSE's legacy
TLS port on and the flag drop, and M2 and M3 with a data center running both products, in the header's "Scope",
"Validated" and "Not validated" rows, "The procedure in brief", section 0 (with a node's connection to itself, plain
under `rack`, and the frequency of decision 3t's write timeout), section 1 (DSE's legacy TLS port, and the preflight's
text on what is validated), section 3b step 3 and appendix C, with the levels of A57's writes and clients, and the DSE
nodes' connections to the upgraded nodes' `storage_port` from another rack credited as encrypted, by the upgraded nodes'
logs read after A57's review; then the same day, section 3b step 3, with a cross-reference in section 0: `storage_port`
kept as DSE's, the same on every node, and the "Not validated" row and section 0 with DSE's compression rule seen in
A57's logs (the changes of 2026-10-15 made after decision 3bl, this clause and the one before it, approved by the
upgrade owner the same day: decision 3bm);

revised 2026-10-16 with the collector's lab round A58: JDK 17 and the unpacked HCD 2.0 put on the node before it is
taken out of service, a way back to DSE after a failure between the drain and HCD 2.0's first start, and A58 credited
(internode TLS `all` across two data centers on DSE 6.9.26 through the second data center's upgrade, the last node with
DSE's legacy TLS port on and the flag drop; the DSE nodes' connections to the upgraded nodes' `storage_port`, and a
node's connection to itself, encrypted under `all`; a DSE coordinator's write failing at once behind an upgraded
forwarder; the first lab round on a build that meets the build requirement) in the header's "Build required", "Scope",
"Validated" and "Not validated" rows, "The procedure in brief", section 0, section 1 (the build requirement, DSE's
legacy TLS port and the paragraph on the preflight's text) and appendix C (these two changes as first proposed approved
by the upgrade owner the same day: decision 3bo); then the same day, after their review, their text revised: the staging
moved to section 3, before 3a, with a rule for DSE's JDK; the way back, retitled "A failure after the drain, before HCD
2.0 starts" and written as four numbered sub-steps, its checks skipped when HCD 2.0 is not on the node, otherwise
judged, before anything is copied onto the node, on the evidence that HCD 2.0 has not started since the drain (the
unit's journal, HCD 2.0's log files and their last dated lines, the upgrade marker's text, three preflight findings,
with the preflight check run from a scratch copy of the tarball, its own report file and its failure to inspect told
apart, a wrong commit log or metadata directory included), DSE stopped before any check if the failure left it running,
each check tied to the drain's UTC time written down at step 2, DSE's JDK and `JAVA_HOME` checked before DSE starts,
ending with HCD 2.0 refused on the node and `hcd` disabled, both checked with `systemctl` without starting it, and DSE's
drop-in gone (`RefuseManualStart=no`), the scratch copy removed, the step 1 snapshot cleared and section 4's "Time
limit" named; the unit of HCD 2.0 enabled in step 4 instead of step 3; section 3b step 3 (nothing installed there unless
it is missing, then from the tarball files only; the DSE drop-in checked with `systemctl show`, not by starting DSE; HCD
2.0's log directory its own; section 4 step 4's check of `rolled-back.conf` the same way; the tarball file kept on the
node until it is upgraded; internode TLS validated in two data centers with `dc`, `rack` and `all`); the diagrams and
"The procedure in brief" with the way back; the wording of A58's credits (approved by the upgrade owner the same day:
decision 3bp); then the same day, after stage 14's code follow-ups: section 3b step 3's `storage_port` rule rests on the
upgraded node alone, which gives every address of a pre-4.0 message its own `storage_port` (the reason that DSE dials
every peer on its own `storage_port` removed: with internode TLS DSE 6.8.65's code dials `ssl_storage_port` on every
connection it encrypts, and DSE 6.9.26's on one it encrypts to a peer below DSE 6.9.7), section 0's internode TLS item
worded to match, section 1's paragraph on the preflight's text with a later build's `INTERNODE_TLS` text, and the
aggregate's blocking `MIXED_STORAGE_PORTS` in appendices A.11 and B (these four corrections approved as proposed by the
upgrade owner the same day, before their review: decision 3bs); with them, the check by hand for the required build,
which does not have `MIXED_STORAGE_PORTS`, A.11's note on `INTERNODE_TLS`, section 0's wording of the TLS ports and
"with or without internode TLS" in section 3b step 3, written beyond the corrections (confirmed by the upgrade owner on
2026-10-19: decision 3bt);

revised 2026-10-19, after stage 14's second code round: the build requirement raised to the whole work as of 2026-10-19,
in this row's "Build required", section 1's "Build requirement" and the credits that name it, so the `INTERNODE_TLS` and
`MIXED_STORAGE_PORTS` texts of section 1 and appendix A.11 come from the required build (decision 3bu); DSE's reading of
`storage_port` and its use of `-Dcassandra.storage_port` verified on DSE 6.9.26 and DSE 6.8.65 (L01, runs on a
development machine) in appendix A.11; the check of DSE's JVM options for `-Dcassandra.storage_port` required in A.11
and appendix B, and A.11's check by hand kept for what the tool cannot see, the JVM options and the port DSE listens on
(`Starting Messaging Service on <address>:<port>`; with DSE 6.8 under `internode_encryption: all`, which listens on
`ssl_storage_port` only, the JVM options alone: written beyond R4's words, as are the reading of the rotated archives
and the comparison of the line whose port is not `ssl_storage_port`, all three confirmed by the upgrade owner on
2026-10-19: decision 3bx); the preflight aggregate's blocking `MIXED_STORAGE_PORTS` in "Not validated" (approved by the
upgrade owner the same day: decision 3bw); then the same day, A.11's check by hand run on DSE 6.9.26 and DSE 6.8.65
(L02, runs on a development machine): checks (1) and (2) (check (1) as the user who runs DSE, not as root), the rotated
archives (DSE 6.9.26) and DSE 6.8 under `internode_encryption: all` credited to L02, and the lines DSE 6.8 writes with
`dc` or `rack` verified, two at one start, `ssl_storage_port`'s then `storage_port`'s (approved by the upgrade owner the
same day: decision 3by);

revised 2026-10-20: the build requirement moved to the whole work as of 2026-10-19, after its sync with the `main-5.0`
code line, with the default memtable pinned to `TrieMemtableStage2` and two new refusals in `DSE_6`, in the header's
"Build required", section 1's "Build requirement" and the credits that name it, no lab round having run it yet (approved
by the upgrade owner on 2026-10-20: decision 3cd); then the same day, the two refusals' texts in appendix A.1 (a custom
compression selector, `flush_compression` `adaptive` or `none`) and section 3b step 3's note that `flush_compression`
must stay unset, `fast` or `table` (approved by the upgrade owner the same day: decision 3ce); then the same day, after
the collector's answer A59 (DSE 6.9.26's code): the cause of the rolled-back node seen `DN` with internode TLS in
section 6 corrected (at the node's generation change DSE stores the version the node gossiped before, HCD 2.0's 12, over
the one an earlier connection from it gave, and ignores its new version while its state is the dead one, so a connection
from the node that came first does not keep DSE on `storage_port`) and read in DSE 6.9.26's code rather than inferred,
section 4's T2 explanation limited to a node past its dead state, and T2's echo reset qualified: about two minutes after
the first failure only with the defaults of the rolled-back node's `request_timeout_in_ms` and
`echo_attempts_before_reset` (approved by the upgrade owner the same day: decision 3ci); then the same day, with stage
15 (a)'s code round: appendix A.11's check by hand (1) for `-Dcassandra.ssl_storage_port` too
(`cassandra\.(ssl_)?storage_port=`, each option absent or its value equal to the file's `storage_port` or, with
internode encryption, `ssl_storage_port`, the same on every node), its check (2) with a port that an option overrides,
and the quotes of the preflight's `MIXED_STORAGE_PORTS` and node and aggregate `INTERNODE_TLS` remedies in section 1 and
appendices A.11 and B brought up to that round's texts, from a build newer than the build requirement (with A58
follow-up 17's text of what was read in DSE's code), and check (1)'s `-Dcassandra.ssl_storage_port` part in "Not
validated" (approved by the upgrade owner the same day: decision 3ci)

**Status.**

First version, approved by the upgrade owner on 2026-10-08, then revised the same day with the results of the
collector's lab rounds A44 and A48 and decisions 3ab to 3af, 3al and 3am, and on 2026-10-09 with A50 and decisions 3an
and 3ao;

version 1.1 (2026-10-10) extends it to several data centers (decision 3au), and version 1.2 (2026-10-12) rewrites the
rollback's T2 and restart gate for large clusters (decisions 3az to 3bc; its T2 ran in a lab once as written, A54, its
gate not); 1.1's multi-data-center sections, 1.2's T2 and gate, the 2026-10-13 addition of section 3b step 6c (decision
3be) and the 2026-10-14 changes (step 6c with A55's lab round, the rolled-back node's handshake ERROR lines as at most
one per upgraded node, the read refused at `disablebinary` and the read timed out at a drain in "Stopping a node")
approved by the upgrade owner on 2026-10-14 (decision 3bh), and the changes made after decision 3bh that day ("Starting
an upgraded node while other replicas are down" in section 3, the credits to the in-JVM tests of stage 14 and to A56,
the frequency of decision 3t's write timeout) approved by the upgrade owner the same day (decision 3bk); the restart of
every DSE node after the last rollback stays for internode TLS on DSE 6.9 only, as section 4 writes it (decision 3bi;
without internode TLS, report any failed repair or refusal line there);

the build requirement revised on 2026-10-15 (the whole work as of that date, decision 3be's echo change and the reading
of the pre-4.0 message params within their declared length included) approved by the upgrade owner the same day
(decision 3bl), and the changes made on 2026-10-15 after decision 3bl (the credits to A57, the DSE nodes' connections to
the upgraded nodes' `storage_port` credited by the upgraded nodes' logs, the `storage_port` rule of section 3b step 3,
DSE's compression rule in "Not validated" and section 0) approved by the upgrade owner the same day (decision 3bm);

the two changes of 2026-10-16 as first proposed (JDK 17 and HCD 2.0 put on the node before the drain, and a way back to
DSE before HCD 2.0's first start; A58's credits) approved by the upgrade owner the same day (decision 3bo), and their
text as revised after review approved by the upgrade owner the same day (decision 3bp); the corrections of 2026-10-16
after stage 14's code follow-ups (the reason for section 3b step 3's `storage_port` rule, with section 0's internode TLS
item worded to match, a later build's `INTERNODE_TLS` text in section 1, `MIXED_STORAGE_PORTS` in appendices A.11 and B)
approved as proposed by the upgrade owner the same day, before their review; the text written beyond them (appendix
A.11's check by hand for the required build and its note on `INTERNODE_TLS`, section 0's wording of the TLS ports, "with
or without internode TLS" in section 3b step 3) confirmed by the upgrade owner on 2026-10-19 (decision 3bt), and the
build requirement raised rather than an exception stated (decision 3bu);

the changes of 2026-10-19 after stage 14's second code round (the build requirement as of 2026-10-19, DSE's reading of
the port verified on DSE 6.9.26 and DSE 6.8.65, the check of DSE's JVM options required, A.11's check of the port DSE
listens on, `MIXED_STORAGE_PORTS` in "Not validated") approved by the upgrade owner the same day (decision 3bw), and the
text of that check written beyond R4's words (the rotated archives, the line whose port is not `ssl_storage_port`, the
JVM options alone on DSE 6.8 under `internode_encryption: all`) confirmed by the upgrade owner on 2026-10-19 (decision
3bx); A.11's check by hand run on a development machine at the owner's request (L02) and credited, with the lines DSE
6.8 writes with `dc` or `rack` verified, approved by the upgrade owner the same day (decision 3by);

the changes of 2026-10-20 (the build requirement moved to the synced build of 2026-10-19, the two refusals of that build
in appendix A.1 and section 3b step 3) approved by the upgrade owner on 2026-10-20 (decisions 3cd and 3ce); the changes
of 2026-10-20 after A59 (the cause in section 6 of the rolled-back node seen `DN` with internode TLS, read in DSE
6.9.26's code; T2's explanation; the time of T2's echo reset) approved by the upgrade owner the same day (decision 3ci);
the change of 2026-10-20 with stage 15 (a)'s code round (appendix A.11's check by hand (1) for
`-Dcassandra.ssl_storage_port`, and the quotes of the preflight's remedy texts in section 1 and appendices A.11 and B)
approved by the upgrade owner the same day (decision 3ci). **Not for production** (decision 3q).

**The split.**

Stage 14b (begun on 2026-10-20, decision 3cj) splits the runbook in two: this file keeps the text above, version 1.2
with R-a to R-e, as the reference, and `RUNBOOK.md` becomes version 2.0, the short operator runbook, "the same procedure
as 1.2 plus R-a to R-e; not for production", approved by the upgrade owner on 2026-10-20 (a decision of
`plan/stages.md`). Changes to this text after the split are logged in `plan/stages.md` and `HISTORY.md`, not in this
header.

## <a id="r"></a>Appendix R. Where each step went

Added by the split of stage 14b (`plan/stages.md`, decision 3cj), from the draft step inventory made for it (removed at
the split). One row per numbered item, step or check of the text above, per bold-titled paragraph that tells the
operator to do something, per section heading, and per paragraph of rationale or lab evidence, so that every part of
the text has a destination; several rows share the anchor of the item, step or paragraph they belong to.

Columns:
- **Anchor**: the id of the explicit anchor (`<a id="…">`) of the row's text in this file; `RUNBOOK.md` uses the same
  id for the parts it keeps.
- **Step**: what the text says, in a few words.
- **In RUNBOOK.md**: the anchor of `RUNBOOK.md` that holds the step, or "reference only: <reason>", the reason being lab
  evidence, rationale, applies only to builds older than the requirement, or an edge case kept here (with the pointer
  `RUNBOOK.md` gives to it).

`tools/check-runbook-split.sh` checks this table: every anchor of this file has a row, and every row names anchors of
`RUNBOOK.md` or a reason.

### Header

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `header` | The title | [header](RUNBOOK.md#header) |
| `history` | Version row: the dated list of revisions | reference only: header history (the short header has a status block instead) |
| `history` | Status row: the approvals, by decision | reference only: header history (no decision ids in the short runbook; its status block says version 2.0) |
| `header` | From: DSE 6.8 or 6.9 at the latest patch release, DSE core, one release | [header](RUNBOOK.md#header) |
| `header` | To: HCD 2.0 with `internode_compatibility_mode: DSE_6` | [header](RUNBOOK.md#header) |
| `header` | Build required: the build, and its dated changes and lab runs | [header](RUNBOOK.md#header); the dated changes and the lab runs stay here |
| `header` | Scope: one or more data centers, the racks tested, no TDE or KMIP | [header](RUNBOOK.md#header); the rack layouts tested stay here |
| `validated` | Validated: the milestones and lab rounds | [validated](RUNBOOK.md#validated) as a matrix; the run-by-run evidence stays here |
| `not-validated` | Not validated | [not-validated](RUNBOOK.md#not-validated) as one-line bullets linking to their steps; the run-by-run detail stays here |

### The procedure in brief

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `brief` | Heading | [brief](RUNBOOK.md#brief) |
| `brief` | What it is: rolling, in place, the flag drop as the point of no return | [brief](RUNBOOK.md#brief) |
| `brief` | Phase 1: prepare the cluster on DSE | [brief](RUNBOOK.md#brief) |
| `brief` | Phase 2: the preflight on every DSE node, NodeSync off, the full repair | [brief](RUNBOOK.md#brief) |
| `brief` | Phase 3: one node at a time; the way back; a rollback | [brief](RUNBOOK.md#brief) |
| `brief` | Phase 4: the flag drop, F1 to F4, regular repairs after it | [brief](RUNBOOK.md#brief) |
| `brief` | The rules from the preflight until the flag drop | [brief](RUNBOOK.md#brief) |
| `brief` | Diagram: the whole procedure | [brief](RUNBOOK.md#brief) |
| `brief` | Diagram: one node | reference only: rationale (the steps of section 3b say the same; [brief](RUNBOOK.md#brief) keeps the diagram of the whole procedure) |
| `brief` | Diagram: the cluster over time | reference only: rationale (the state table of [brief](RUNBOOK.md#brief) says the same) |
| `brief` | Table: what each state of the cluster allows | [brief](RUNBOOK.md#brief) |

### How to use this runbook

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `use` | Heading | [use](RUNBOOK.md#use) |
| `use` | Work by hand; stop and report on any deviation | [use](RUNBOOK.md#use) |
| `use` | What to read before planning | [use](RUNBOOK.md#use) |
| `use` | The order of the sections | [use](RUNBOOK.md#use) |
| `use` | Section, item, step and check numbers are stable; the tool cites them | [use](RUNBOOK.md#use) |
| `use` | Package install of DSE, tarball of HCD 2.0; HCD 2.0 logs in UTC | [use](RUNBOOK.md#use) |
| `use` | Facts carry their source (answer ids, milestones, decisions) | reference only: rationale (the short runbook carries no ids; its "Details" links lead here) |
| `use` | Words used: DSE node, upgraded node, mixed phase, upgrade owner | [use](RUNBOOK.md#use) |

### Security first

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `security` | Heading | [security](RUNBOOK.md#security) |
| `security` | Why the access controls go first | [security](RUNBOOK.md#security) |
| `security` | Rule 1: refused, remove on DSE (`RESTRICT`, row-level access control, scheme permissions) | [security](RUNBOOK.md#security) |
| `security` | Rule 2: dropped, removing access | [security](RUNBOOK.md#security) |
| `security` | Rule 3: internal authentication only | [security](RUNBOOK.md#security) |
| `security` | Rule 4: no grant, restriction or role change during the upgrade | [security](RUNBOOK.md#security) |
| `security` | Rule 5: each node enforces its own rules | [security](RUNBOOK.md#security) |

### Stopping a node

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `stop` | Heading | [stop](RUNBOOK.md#stop) |
| `stop` | When it applies; 1. `nodetool disablebinary` | [stop](RUNBOOK.md#stop) |
| `stop` | 2. Wait 15 s; `enablebinary` to give up | [stop](RUNBOOK.md#stop) |
| `stop` | 3. Drain, check `DRAINED`, stop the node | [stop](RUNBOOK.md#stop) |
| `stop` | More steps in 3b and 4; a whole-cluster stop | [stop](RUNBOOK.md#stop) |
| `stop` | Why, and what clients see | [stop](RUNBOOK.md#stop) for what a client sees (a refused request, a timed-out one), [c](RUNBOOK.md#c) for the retries; the rationale and the lab evidence stay here |

### 0. Known limitations

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `s0` | Heading | [s0](RUNBOOK.md#s0) |
| `s0` | Not for production; one or more data centers; the rules with several | [s0](RUNBOOK.md#s0); the list of lab runs stays here |
| `s0` | Only DSE core | [s0](RUNBOOK.md#s0) |
| `s0` | Only the latest patch release; check `dse -v` | [s0](RUNBOOK.md#s0) |
| `s0` | No TDE and no KMIP; the check for encrypted tables | [s0](RUNBOOK.md#s0) |
| `s0` | Internode TLS and compression: what ran where | reference only: lab evidence (pointer: [validated](RUNBOOK.md#validated)) |
| `s0` | DSE dials an upgraded node's `ssl_storage_port` | reference only: rationale (pointer: [s3b-step3](RUNBOOK.md#s3b-step3)) |
| `s0` | An upgraded node dials each DSE node on its release's port | reference only: rationale (pointer: [s3b-step3](RUNBOOK.md#s3b-step3)) |
| `s0` | The TLS configuration for both releases; the same ports on every node | [s0](RUNBOOK.md#s0) as one rule; the history of the preflight's `INTERNODE_TLS` texts stays here |
| `s0` | A rollback with TLS on DSE 6.9 without DSE's legacy TLS port | [s0](RUNBOOK.md#s0) in one sentence, the steps in [s4-tls](RUNBOOK.md#s4-tls); the lab runs stay here |
| `s0` | Internode compression between data centers | reference only: lab evidence (pointer: [not-validated](RUNBOOK.md#not-validated), the bytes of DSE's framing) |
| `s0` | Serial reads under contention fail with a write timeout | [s0](RUNBOOK.md#s0) |
| `s0` | A schema change through a DSE node: the signs and what to do | [s0](RUNBOOK.md#s0) |

### 1. Before the first node

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `s1` | Heading | [s1](RUNBOOK.md#s1) |
| `s1-release` | Required DSE release; `dse -v` on every node | [s1-release](RUNBOOK.md#s1-release) |
| `s1-build` | Build requirement | [s1-build](RUNBOOK.md#s1-build) |
| `s1-build` | The fixes that earlier builds of this work lack | reference only: applies only to builds older than the requirement |
| `s1-build` | A quick check of a tarball; what older builds print | [s1-build](RUNBOOK.md#s1-build) for the quick check and the required build's `INTERNODE_TLS` text and aggregate line; what older builds print, and what a build newer than the requirement asks, stay here (builds other than the requirement) |
| `s1-tls69` | Set `enable_legacy_ssl_storage_port: true` on DSE 6.9; the check by hand | [s1-tls69](RUNBOOK.md#s1-tls69) |
| `s1-tls69` | Why; nothing else changes | [s1-tls69](RUNBOOK.md#s1-tls69) for "nothing else changes" and what happens without the setting; the rationale and the lab evidence stay here |
| `s1-order` | Order of work: the items are numbered as the tool cites them | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 0. The required release on every node | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 1. Appendix B, items 1, 1b and 2 | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 2. Appendix C (P8) | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order-2b` | Order 2b. The `dse.yaml` and `cassandra.yaml` changes; restart every DSE node | [s1-order-2b](RUNBOOK.md#s1-order-2b) |
| `s1-order` | Order 3. Item 6, first part: the NodeSync flags off | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 3b. Item 7, with several data centers | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 4. Item 4: decide the SAI pin | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 4b. The order of the data centers; the seed lists | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 5. Item 0: the preflight, the aggregate, the schema version | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 6. Item 3: NodeSync off; the date and time | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 7. Item 5 applies from now on | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | Order 8. Item 6, second part: the full repair and its check | [s1-order](RUNBOOK.md#s1-order) |
| `s1-item0` | Item 0. The preflight on every DSE node; the aggregate; the schema version | [s1-item0](RUNBOOK.md#s1-item0) |
| `s1-item0` | Item 0. EC2 snitches: `ec2_naming_scheme=legacy` and DSE's `dc_suffix` | [s1-item0](RUNBOOK.md#s1-item0), marked not validated |
| `s1-item1` | Item 1. Security checks | [s1-item1](RUNBOOK.md#s1-item1) |
| `s1-item1b` | Item 1b. Only DSE core: remove Search, Graph, Analytics, DSEFS/CFS, Advanced Replication | [s1-item1b](RUNBOOK.md#s1-item1b) |
| `s1-item2` | Item 2. Materialized views with other hidden columns dropped | [s1-item2](RUNBOOK.md#s1-item2) |
| `s1-item3` | Item 3. NodeSync off on every DSE node, for good | [s1-item3](RUNBOOK.md#s1-item3) |
| `s1-item4` | Item 4. Decide the SAI pin | [s1-item4](RUNBOOK.md#s1-item4) |
| `s1-item5` | Item 5. No topology or schema change, no repair | [s1-item5](RUNBOOK.md#s1-item5) |
| `s1-item6` | Item 6. Read the deadline; the `gc_grace_seconds` decisions | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. What "DSE's keyspaces" and "user tables" mean | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. DSE's repair skips the tables with NodeSync enabled | reference only: rationale and lab evidence (pointer: [s1-item6](RUNBOOK.md#s1-item6)) |
| `s1-item6` | Item 6. NodeSync and HCD 2.0 | reference only: rationale (pointer: [s1-item6](RUNBOOK.md#s1-item6), [s5](RUNBOOK.md#s5)) |
| `s1-item6` | Item 6. Save the `nodesync` maps and the replication | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. Generate the `ALTER TABLE` statements | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. Run them; check that no flag is left on | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. If DSE refuses a statement or a flag stays on | [s1-item6](RUNBOOK.md#s1-item6); the lab run stays here |
| `s1-item6` | Item 6. Views | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. The gap before the repair; NodeSync not keeping up | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. If the upgrade is abandoned: the maps back, NodeSync on | [s1-item6](RUNBOOK.md#s1-item6), marked not validated |
| `s1-item6` | Item 6. The full repair right before the first node; the time limit | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | Item 6. Check which tables the repair covered | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item7` | Item 7. Several data centers: the replicated system keyspaces on `NetworkTopologyStrategy` | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | Item 7, sub-step 1: the NodeSync flags already off | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | Item 7, sub-step 2: `ALTER KEYSPACE` through one DSE node | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | Item 7, sub-step 3: the repair on every node right after | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | Item 7, sub-step 4: the order of work goes on | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | Item 7. Why; the labs set it when they created the cluster | reference only: rationale and lab evidence (pointer: [s1-item7](RUNBOOK.md#s1-item7)) |

### 2. Pin the SAI on-disk version

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `s2` | Heading | [s2](RUNBOOK.md#s2) |
| `s2` | Why | reference only: rationale (pointer: [s2](RUNBOOK.md#s2)) |
| `s2` | Which value: `aa` for 6.8, `ca` for 6.9; check it on a DSE node | [s2](RUNBOOK.md#s2) |
| `s2` | How: on each node, before its first start; 1. Add `-Dcassandra.sai.latest.version` | [s2](RUNBOOK.md#s2) |
| `s2` | How 2. Check that the JVM runs with it | [s2](RUNBOOK.md#s2) |
| `s2` | How 3. Check the index files of the first flush | [s2](RUNBOOK.md#s2) |
| `s2` | Enforced: the refusals; the one-start override | [s2](RUNBOOK.md#s2); the texts are in [a5](RUNBOOK.md#a5) |
| `s2` | How long: until the flag drop | [s2](RUNBOOK.md#s2) |
| `s2` | If a node ran without the pin | [s2](RUNBOOK.md#s2) |
| `s2` | Lab evidence | reference only: lab evidence |

### 3. Per node

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `s3` | Heading | [s3](RUNBOOK.md#s3) |
| `s3-order-dc` | Order across data centers | [s3-order-dc](RUNBOOK.md#s3-order-dc); the labs' order of the data centers stays here |
| `s3-staging` | Staging, before 3a: JDK 17 and HCD 2.0 on the node while DSE runs | [s3-staging](RUNBOOK.md#s3-staging); the lab run that motivated it stays here |
| `s3a` | Heading: stop on any deviation | [s3a](RUNBOOK.md#s3a) |
| `s3a-p0` | P0. `dsepreflight` on the next node | [s3a-p0](RUNBOOK.md#s3a-p0) |
| `s3a-p1` | P1. Every node `UN` in every view | [s3a-p1](RUNBOOK.md#s3a-p1) |
| `s3a-p2` | P2. One schema version, or exactly two in the mixed phase | [s3a-p2](RUNBOOK.md#s3a-p2) |
| `s3a-p3` | P3. One DSE release; DSE's legacy TLS port on DSE 6.9 | [s3a-p3](RUNBOOK.md#s3a-p3) |
| `s3a-p4` | P4. NodeSync not running, `enabled: false` in the yaml | [s3a-p4](RUNBOOK.md#s3a-p4) |
| `s3a-p5` | P5. No `big` sstable | [s3a-p5](RUNBOOK.md#s3a-p5) |
| `s3a-p6` | P6. No validation, anticompaction or stream | [s3a-p6](RUNBOOK.md#s3a-p6) |
| `s3a-p7` | P7. `nodetool compatstatus` on every upgraded node | [s3a-p7](RUNBOOK.md#s3a-p7) |
| `s3a-p8` | P8. Every driver pins native protocol V4 | [s3a-p8](RUNBOOK.md#s3a-p8) |
| `s3a-p9` | P9. Monitoring green; DSE's schema version unchanged | [s3a-p9](RUNBOOK.md#s3a-p9) |
| `s3a` | A restarted DSE node sees two schema versions: expected | [s3a](RUNBOOK.md#s3a) |
| `s3b` | Heading | [s3b](RUNBOOK.md#s3b) |
| `s3b-batches` | Batches, before step 0 | [s3b-batches](RUNBOOK.md#s3b-batches) |
| `s3b-wayback` | A failure after the drain, before HCD 2.0 starts: when DSE can start again | [s3b-wayback](RUNBOOK.md#s3b-wayback), marked not validated |
| `s3b-wayback` | Way back 1. Stop DSE if it runs; is HCD 2.0 on the node | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | Way back 2. The evidence: the unit's journal, the log files, the marker | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | Way back 3. The preflight check from a scratch copy | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | If HCD 2.0 started since the drain | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | Way back 4. Refuse HCD 2.0, start DSE, remove the snapshot, report | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-step0` | Step 0. `disablebinary`, wait; the hints for DSE nodes delivered | [s3b-step0](RUNBOOK.md#s3b-step0) |
| `s3b-step1` | Step 1. Flush, snapshot, the configuration copied aside | [s3b-step1](RUNBOOK.md#s3b-step1) |
| `s3b-step2` | Step 2. Hints delivered, drain, the drain's UTC time, DSE stopped | [s3b-step2](RUNBOOK.md#s3b-step2) |
| `s3b-step3` | Step 3. DSE refused on the node; JDK 17 and HCD 2.0 there | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | Step 3. The `hcd.service` unit | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | Step 3. The settings carried; the keys of `DSE_6` | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | Step 3. `paxos_variant`, `flush_compression`, JVM options, the marker, seeds, data center and rack | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | Step 3. Internode TLS: the keys to carry | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3b` | Step 3b. DSE's hints files kept | [s3b-step3b](RUNBOOK.md#s3b-step3b) |
| `s3b-step4` | Step 4. Start HCD 2.0; the expected lines; the checks | [s3b-step4](RUNBOOK.md#s3b-step4); the lab's counts of the upstream WARN stay here |
| `s3b-step5` | Step 5. Expected and unexpected lines on the DSE nodes | [s3b-step5](RUNBOOK.md#s3b-step5) |
| `s3b-step6` | Step 6. A restarted DSE node shown `DN` for a while | [s3b-step6](RUNBOOK.md#s3b-step6); the lab timings stay here |
| `s3b-step6b` | Step 6b. DSE sees the node as DSE 6.8.1; endpoint grouping | [s3b-step6b](RUNBOOK.md#s3b-step6b); the lab timings stay here |
| `s3b-step6c` | Step 6c. An upgraded node `DN` on another: collect, then restart | [s3b-step6c](RUNBOOK.md#s3b-step6c); the lab runs, and what builds older than the requirement do, stay here |
| `s3b-step7` | Step 7. The gate before the next node | [s3b-step7](RUNBOOK.md#s3b-step7) |
| `s3b-auth-start` | Starting an upgraded node while other replicas are down | [s3b-auth-start](RUNBOOK.md#s3b-auth-start); the lab result and the in-JVM test stay here |
| `s3b-seeds` | Seeds: no change; seeds last; the seed lists checked | [s3b-seeds](RUNBOOK.md#s3b-seeds); the lab runs stay here |
| `s3b-load` | Expected load: schema pulls; DSE's hints for upgraded nodes | [s3b-load](RUNBOOK.md#s3b-load); the counts stay here |
| `s3b-load` | The hints check: the commands | [s3b-load](RUNBOOK.md#s3b-load) |
| `s3b-load` | No change of DSE's hint window during the upgrade | [s3b-load](RUNBOOK.md#s3b-load) |
| `s3b-hints` | Hints to DSE nodes: `truncatehints` when the WARN repeats | [s3b-hints](RUNBOOK.md#s3b-hints) |
| `s3b` | Map-entry range predicates refused | [s3b](RUNBOOK.md#s3b), one sentence; the texts are in [a8](RUNBOOK.md#a8) |
| `s3b` | Reads during the mixed phase | [s3b](RUNBOOK.md#s3b), one sentence |
| `s3b` | Serial reads under contention | [s3b](RUNBOOK.md#s3b), a pointer to [s0](RUNBOOK.md#s0) |

### 4. Rolling a node back to DSE

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `s4` | Heading | [s4](RUNBOOK.md#s4) |
| `s4-time` | Time limit; the repair after the last rollback; prepare steps 0 to 6 | [s4-time](RUNBOOK.md#s4-time) |
| `s4-hints` | First drain this node's hints | [s4-hints](RUNBOOK.md#s4-hints) |
| `s4-step0` | Step 0. `system.batches` | [s4-step0](RUNBOOK.md#s4-step0) |
| `s4-step1` | Step 1. `disablebinary`, wait 15 s | [s4-step1](RUNBOOK.md#s4-step1) |
| `s4-step2` | Step 2. No pending hint and no hints file | [s4-step2](RUNBOOK.md#s4-step2) |
| `s4-step3` | Step 3. If files remain | [s4-step3](RUNBOOK.md#s4-step3) |
| `s4-step4` | Step 4. Drain, stop, HCD 2.0 refused on the node | [s4-step4](RUNBOOK.md#s4-step4) |
| `s4-paxos` | Then complete the node's open Paxos rounds before DSE starts: why | [s4-paxos](RUNBOOK.md#s4-paxos) as one line; the two anomalies and the lab milestone stay here |
| `s4-step5` | Step 5. `dsepreflight --paxos-rollback` | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | Step 5. Where it ran | reference only: lab evidence |
| `s4-step5` | Step 5. The exit codes | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | Step 5, exit 1: the serial consistency of each keyspace | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | Step 5, exit 1: an unknown data center | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | Step 5, exit 1: `system` looks restored or partly restored (in order, or the restore already ran out of order) | [s4-step5](RUNBOOK.md#s4-step5) for the in-order case (`--not-restored`); the out-of-order and interrupted restores are an edge case kept here (pointer: [s4-step5](RUNBOOK.md#s4-step5)) |
| `s4-step5` | Step 5, exit 1: replication factor 1 | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | Step 5, exit 1: reads marked to check | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | Step 5, exit 1: an sstable read by hand with `sstabledump` | reference only: edge case kept here (pointer: [s4-step5](RUNBOOK.md#s4-step5), which sends the operator here) |
| `s4-step6` | Step 6. The serial reads through a DSE node | [s4-step6](RUNBOOK.md#s4-step6) |
| `s4-restore` | Restore `system` and `system_schema`; remove HCD 2.0's files; start DSE | [s4-restore](RUNBOOK.md#s4-restore) |
| `s4-logs` | The handshake ERROR expected at DSE's start | [s4-logs](RUNBOOK.md#s4-logs); the counts stay here |
| `s4-restore` | After DSE starts: views, NodeSync, the checks, the hints | [s4-restore](RUNBOOK.md#s4-restore) |
| `s4-tls` | With internode TLS on DSE 6.9: when T0 to T3 apply | [s4-tls](RUNBOOK.md#s4-tls); the runs stay here |
| `s4-gate` | The restart gate | [s4-gate](RUNBOOK.md#s4-gate) |
| `s4-gate` | Why two views; why the client port; the 10 minutes | reference only: rationale and lab evidence (pointer: [s4-gate](RUNBOOK.md#s4-gate)) |
| `s4-t0` | T0. `start_native_transport: false` before DSE starts | [s4-t0](RUNBOOK.md#s4-t0) |
| `s4-t1` | T1. `disablebinary`; does the case apply | [s4-t1](RUNBOOK.md#s4-t1) |
| `s4-t2` | T2. The list, from this node's view after its `NORMAL` line | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | T2. DSE nodes in the list: the echo reset | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | T2. The restart candidates, one at a time | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | T2. Upgraded nodes in the list; then T3 | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | T2. The two cases left to T3 | [s4-t3](RUNBOOK.md#s4-t3) |
| `s4-t2` | T2. What the labs saw | reference only: lab evidence |
| `s4-t3` | T3. P1, then `enablebinary` | [s4-t3](RUNBOOK.md#s4-t3) |
| `s4-tls` | Where T0 to T3 ran | reference only: lab evidence (pointer: [s6](RUNBOOK.md#s6)) |
| `s4-last` | After the last rollback with TLS on DSE 6.9: restart every DSE node | [s4-last](RUNBOOK.md#s4-last) |
| `s4-last` | Why | reference only: rationale and lab evidence |
| `s4-last` | If it comes back, or without TLS: the count of the refusal lines | [s4-last](RUNBOOK.md#s4-last) |

### 5. After the last node: the flag drop

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `s5` | Heading | [s5](RUNBOOK.md#s5) |
| `s5-f1` | F1. The conditions of the flag drop | [s5-f1](RUNBOOK.md#s5-f1) |
| `s5-f2` | F2. One node at a time in `NONE` | [s5-f2](RUNBOOK.md#s5-f2); the lab runs stay here |
| `s5-f3` | F3. The full repair, `system_distributed` included | [s5-f3](RUNBOOK.md#s5-f3); why it is mandatory, and the lab timings, stay here |
| `s5-f4` | F4. The reverse index of the permissions | [s5-f4](RUNBOOK.md#s5-f4); why `DROP` waits for it stays here |
| `s5` | NodeSync after the upgrade: regular repairs | [s5](RUNBOOK.md#s5) |
| `s5` | `X_11_PADDING` in `gossipinfo`: harmless | [s5](RUNBOOK.md#s5) |
| `s5` | Settings that stay after the flag drop | [s5](RUNBOOK.md#s5) |
| `s5` | `paxos_variant: v1` stays | [s5](RUNBOOK.md#s5) |
| `s5` | What is allowed again | [s5](RUNBOOK.md#s5) |

### 6. Troubleshooting

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `s6` | Heading; the table of symptoms | [s6](RUNBOOK.md#s6) |
| `s6-paxos` | `Cannot decode system.paxos`: the cause | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-paxos` | 1. Read the write times of the row | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-paxos` | 2. Delete that one row | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-paxos` | 3. The round completes; the Paxos repair after the flag drop | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-variant` | `paxos_variant v1` required | [s6-variant](RUNBOOK.md#s6-variant) |
| `s6-batch` | A batch that cannot be decoded: save it, delete it, repair later | [s6-batch](RUNBOOK.md#s6-batch) |
| `s6-tls-dn` | After a rollback with TLS, the rolled-back node `DN`: the symptom, how to confirm | [s6-tls-dn](RUNBOOK.md#s6-tls-dn) |
| `s6-tls-dn` | When it was seen | reference only: lab evidence |
| `s6-tls-dn` | Cause | reference only: rationale |
| `s6-tls-dn` | With several data centers | reference only: lab evidence |
| `s6-tls-dn` | Remedy and prevention | [s6-tls-dn](RUNBOOK.md#s6-tls-dn) |

### Appendix A. Error and refusal texts

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `a` | Heading | [a](RUNBOOK.md#a) |
| `a` | The conventions of the texts; the overrides | [a](RUNBOOK.md#a) |
| `a1` | A.1 The configuration of the mode | [a1](RUNBOOK.md#a1) |
| `a2` | A.2 The startup checks | [a2](RUNBOOK.md#a2) |
| `a3` | A.3 DSE access controls | [a3](RUNBOOK.md#a3) |
| `a4` | A.4 DSE features outside DSE core | [a4](RUNBOOK.md#a4) |
| `a5` | A.5 The SAI version pin | [a5](RUNBOOK.md#a5) |
| `a6` | A.6 Security settings that need tables DSE lacks | [a6](RUNBOOK.md#a6) |
| `a7` | A.7 Operations refused during the upgrade | [a7](RUNBOOK.md#a7) |
| `a8` | A.8 Reads | [a8](RUNBOOK.md#a8) |
| `a9` | A.9 Gossip, schema and messaging | [a9](RUNBOOK.md#a9) |
| `a10` | A.10 Commit log, hints, Paxos and batchlog | [a10](RUNBOOK.md#a10) |
| `a11` | A.11 Node mode: exit codes, `EC2_NAMING`, `INTERNODE_TLS` (its remedy's check of `-Dcassandra.ssl_storage_port` in a build newer than the requirement) | [a11](RUNBOOK.md#a11); the texts of builds other than the requirement stay here |
| `a11` | A.11 The dated note on `INTERNODE_TLS`; what earlier builds say; what the texts of a build newer than the requirement add | [a11](RUNBOOK.md#a11) for the remedy; what earlier and later builds say stays here (builds other than the requirement) |
| `a11` | A.11 Aggregate mode (the `INTERNODE_TLS` remedy's texts by build) | [a11](RUNBOOK.md#a11); the texts of builds other than the requirement stay here |
| `a11` | A.11 `MIXED_STORAGE_PORTS` and its remedy (the JVM options of both ports) | [a11](RUNBOOK.md#a11) |
| `a11` | A.11 The check by hand: DSE's command line (`cassandra.storage_port` and `cassandra.ssl_storage_port`), the port DSE listens on | [a11](RUNBOOK.md#a11) |
| `a11` | A.11 Where the check by hand ran; the lines each release writes | reference only: lab evidence (pointer: [a11](RUNBOOK.md#a11)) |
| `a11` | A.11 Which line to compare (an overridden port); the remedy when the port differs | [a11](RUNBOOK.md#a11) |
| `a11` | A.11 Rollback mode | [a11](RUNBOOK.md#a11) |

### Appendix B. DSE features to remove or disable

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `b` | Heading | [b](RUNBOOK.md#b) |
| `b` | What "blocks" and "refuses" mean | [b](RUNBOOK.md#b) |
| `b` | The table of features and settings | [b](RUNBOOK.md#b) |

### Appendix C. Driver requirements

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `c` | Heading | [c](RUNBOOK.md#c) |
| `c` | Pin native protocol V4 | [c](RUNBOOK.md#c) |
| `c` | DSE-only client features off | [c](RUNBOOK.md#c) |
| `c` | Retries | [c](RUNBOOK.md#c) |
| `c` | Serial reads | [c](RUNBOOK.md#c) |
| `c` | Load balancing | [c](RUNBOOK.md#c); the runs stay here |
| `c` | Authentication | [c](RUNBOOK.md#c) |

### Added by the split

| Anchor | Step | In RUNBOOK.md |
|---|---|---|
| `header` | The banner, and the line under the header table that points to Header history | reference only: they describe this file |
| `history` | Header history: the Version and Status rows of version 1.2, and the split | reference only: the history of the text kept here (the header of `RUNBOOK.md` has a status block instead) |
| `r` | Appendix R, this table | reference only: the inventory of the split |
