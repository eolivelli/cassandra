# Q43 — Several data centers: source questions (stage 14 collection)

**Status: READY (2026-10-06).** Q42 is wrapped up (review in `collect/REVIEW-ROUND3.md`, section A42). This is the
collection part of stage 14 of `plan/stages.md` (several data centers and large clusters, owner requirement
2026-10-05). It has **source questions only: no lab work and no DDL**, apart from the read-only block of Q43.00.
The two-DC lab comes later, in its own questionnaire. Keep the lab cluster as Q42 left it (three nodes on HCD 2.0 in
`NONE`); do not start, stop or rebuild anything for this round.

**Host memory.** From now on every lab session follows the host memory rule of `AGENTS.md` (section "The lab host"),
added after A42, where the host ran out of memory (the kernel's OOM killer at 06:47:03 UTC killed a 5.8 GB process,
swap full), which froze two lab nodes for about 40 s and caused two of the canary failures. Q43 has no lab work, so
the rule does not apply to it: Q43.00 needs no `free -m`. It applies from your next lab round.

### Q43.00 — The host kernel log, read only (A42 follow-up)
This saves the host's kernel log of 2026-10-05 16:05–16:15 UTC: the window of A42's first accepted write failure
(16:11:07 UTC, about 80 minutes before your manual DSE stop) and of the SSH/sudo timeout of the first upgrade of node
3 (about 16:09). Run it on the host. First go to your clone of this repository (the directory that holds `AGENTS.md`
and `docs/`; not the lab directory) and check it; if it prints `STOP`, stop and report:
```
test -f AGENTS.md -a -d docs/dse-to-cc5/lab && echo OK || echo "STOP: wrong directory"
```
Then run these two lines, then the block below as it is:
```
J=journalctl
F=docs/dse-to-cc5/collect/answers/captures/q43/host-kernel-20261005-1605.txt
```
```
mkdir -p docs/dse-to-cc5/collect/answers/captures/q43
$J _TRANSPORT=kernel --utc --since "2026-10-05 16:05 UTC" --until "2026-10-05 16:15 UTC" --no-pager > $F 2>&1
echo "== memory killer service" >> $F; $J -u systemd-oomd --utc --since "2026-10-05 16:05 UTC" --until "2026-10-05 16:15 UTC" --no-pager >> $F 2>&1
echo "== boots" >> $F; $J --list-boots --utc --no-pager 2>&1 | tail -15 >> $F
echo "== last line before the window" >> $F; $J --utc --no-pager -n 1 --until "2026-10-05 16:05 UTC" >> $F 2>&1
head -20 $F; wc -l $F
sed '/^== boots/,$d' $F | grep -ciE 'oom|out of memory|blocked for more than|hung_task|free swap'
sed '/^== boots/,$d' $F | grep -iE 'oom|out of memory|blocked for more than|hung_task|free swap' | head -10
```
Check the file in this order. First: if it says `insufficient permissions` or `not seeing messages` anywhere, run
`J="sudo journalctl"` in the same terminal, then the block again (all of it). Second: the kernel lines at the top
start with `Oct 05 16:` (UTC times); if they start with `Oct 05 18:`, stop and report.
If the top of the file says `-- No entries --`, write in the answer only "no kernel lines in the window" (do not say
why: the last two sections of the file let us decide). In the answer, under Q43.00, write the number printed by the
first `grep` line and paste the lines printed by the second (or "none"). Do not interpret them. Then commit the
capture alone, before you start the other questions:
```
git add docs/dse-to-cc5/collect/answers/captures/q43 && git commit -m "A43: Q43.00 host kernel log" && git push
```
Nothing else in Q43 touches the lab.

**How to answer.**
* Answer in `collect/answers/A43-multi-dc-collection.md`, starting with the header block of
  `collect/ANSWER-TEMPLATE.md`, one section per question, items numbered as here.
* The rules of `collect/README.md` §1 and of `round2/README.md` apply: read, do not infer; give the DSE file and line
  range you read for every statement; when you cannot find something, write `UNANSWERED` and say where you looked.
* Where a question flags a contradiction between your earlier answers, say which statement was wrong.
* DSE 6.9.26 first; for DSE 6.8.65, give only the differences (or say that you checked and found none).
* Facts, constants and layouts as tables; behaviour as numbered steps. **No DSE code**, not even snippets.
* Before sending, run the final check of `collect/README.md` §6. Then commit only the answer file (the Q43.00 capture
  is already committed): `git add docs/dse-to-cc5/collect/answers/A43-multi-dc-collection.md && git commit -m "A43"
  && git push`.
* The file and line references to this repository are to branch `dse-to-cc5-integration` at `c0a51a67db`; the
  plan, the collection files and the runbook are on branch `dse-to-cc5`.

**Order:** Q43.00 first, then Q43.06 (the preflight's Ec2 warning, stage 12b), then Q43.05 (the runbook's seed
precaution applies to the first version), Q43.03 (a contradiction in A12), Q43.01, Q43.02, Q43.07, Q43.04, Q43.08,
Q43.09, Q43.10, Q43.11, Q43.12.

### Q43.01 — Write forwarding between DSE's dialect and the pre-4.0 dialect
A03 Q03.04 says that DSE's own dialect carries forwarding in the `REQUEST_FORWARDS`/`REQUEST_FORWARDED` flags and the
pre-4.0 (OSS) dialect in the `FWD_TO`/`FWD_FRM` params, and that DSE forwards to OSS peers. This software writes
`FWD_TO` in the Cassandra 3.0 layout below version 4.0 (count and message ids as 4-byte ints, addresses without port:
`ForwardingInfo.java:64-130`), and `MixedModeForwardingTest` checks it against HCD 1.2, not against DSE.
A DSE coordinator writes to a remote data center whose replicas are DSE and upgraded nodes.
1. How does it choose the forwarder in that data center (random among the live replicas, a preference by
   `dse_version`, messaging version or schema version, the dynamic snitch)?
2. Can an upgraded node be the forwarder?
3. Does DSE ever send to each remote replica itself instead of forwarding (for example when the remote replicas speak
   different dialects)?

A DSE forwarder receives the mutation from a DSE coordinator (DSE dialect, flags). Answer items 4 and 5 as a table,
one row per target kind (upgraded, DSE), columns: verb, forwarding information sent (`FWD_FRM` value or flags),
message id, messaging version, who the target answers, file:line.
4. To an upgraded target.
5. To a DSE target (are the flags unchanged?).

A DSE forwarder receives the mutation from an upgraded coordinator (pre-4.0 dialect, `FWD_TO` param). Same table:
6. To a DSE target (is `FWD_TO` converted to DSE's flags?).
7. To an upgraded target (`FWD_FRM`).

A03 Q03.04 gives the layouts of `FWD_TO` and `FWD_FRM` (`OSSMessageSerializer.java:220-244`).
8. Confirm both layouts with file and line.
9. How each parameter is framed in the pre-4.0 message header (name, length, value), as a table.
10. The bytes of an IPv6 address in each.
11. The order of the `FWD_TO` entries.
12. Which message id each target answers with.

### Q43.02 — Batchlog endpoints and the counter leader
1. How DSE chooses the batchlog endpoints of a logged batch. Answer as a table, one row per rule (data center, racks,
   how many, dynamic snitch, exclusion by `dse_version` (upgraded nodes gossip 6.8.1), by messaging version, by schema
   version), columns: applies (yes/no), how, file:line. This software: `ReplicaPlans.java:240-256` (local data center,
   alive, two at most, `filterBatchlogEndpoints`).
2. How DSE chooses the leader replica of a counter write. Same table, rows: local data center first, dynamic
   snitch, `LOCAL_*` with no live local replica. This software: `StorageProxy.java:2092` (`findSuitableReplica`).
3. A07 Q07.08 (`A07-streaming-repair-nodesync.md:183`, MEDIUM, from Q03 analysis only) says DSE forwards counter
   writes to a non-DSE leader with the OSS counter mutation verb. Confirm it with file and line: verb, messaging
   version, what DSE expects back.
4. What a DSE leader does with a counter write forwarded by an upgraded coordinator: which replicas it writes to,
   those of other data centers included.

### Q43.03 — `internode_compression: dc`
Your statements contradict each other: `A12-handshake-exact-bytes.md:148` and `A12-v2-rewrite-unreviewed.md:171` say
that with `dc` DSE does not compress inside a data center; `A12-v3-rewrite-unreviewed.md:199` says that it does. Say
which is wrong. This software compresses with `all`, or with `dc` towards another data center only
(`OutboundConnectionSettings.java:524-528`); `dc` is set by the `cassandra.yaml` it ships (`conf/cassandra.yaml:1747`;
the code default is `none`, `Config.java:451`). Several data centers with `dc` are validated nowhere yet (risk R12,
`plan/implementation-plan.md:379`); the in-JVM tests and the two-DC lab are written from this answer. A DSE-to-DSE
capture with `dc` in one data center (the A31 method) would settle it empirically; it is in the two-DC lab round,
not here.
1. DSE 6.9's rule (the method and lines), for 6.8 too: which side decides, at connection time; how the peer's data
   center is found (snitch, gossip, `nodes/peers`); what happens when it is not known yet.
2. Does each side decide only its outbound connections? Does the inbound side accept a compressed or uncompressed
   stream whatever its own setting (in the pre-4.0 handshake the compression bit is set by the side that connects)?
3. DSE's code default for `internode_compression` (the field and its initial value), which applies when the key is
   absent: the 6.9.26 capture `collect/answers/captures/dse-6.9.26-0c77b67/cassandra.yaml` has no such key. And the
   value in the `cassandra.yaml` DSE ships (A02 cites `conf/cassandra.yaml:1081-1093`), for 6.8 and 6.9.
4. Does any other setting (streaming compression, a `dse.yaml` key, a system property) change whether messaging
   connections are compressed?

### Q43.04 — Internode TLS per data center
This software in `DSE_6`: the encryption requirement of a pre-4.0 first message is evaluated on the peer's IP address
with the default storage port (`InboundConnectionInitiator.java:510-519`), and a peer speaking the pre-4.0 dialect
is reached with TLS on `ssl_storage_port` when `legacy_ssl_storage_port_enabled` is set
(`OutboundConnectionSettings.java:452-459`), otherwise on `storage_port` (`:454-456`). A02
(`A02-internode-handshake.md:208-212`) says that DSE 6.9.7 and later: (a) use a single `storage_port`; (b) accept
plain connections on it when the `optional` flag of `server_encryption_options` is set; (c) open the legacy
`ssl_storage_port` only with `enable_legacy_ssl_storage_port: true`; (d) pick the port of a peer from its gossiped
version (`maybeUpdateConnectionId`).
0. Confirm (a), (b), (c) and (d), each with file and line.
1. With `internode_encryption: dc`, `rack` and `all`: how DSE decides that a peer needs TLS (snitch data center or
   rack of the peer, at connection time).
2. On which port DSE connects with TLS to a peer of this software (which gossips `NET_VERSION` 12, and for which DSE
   stores messaging version 11 after the handshake), with and without `enable_legacy_ssl_storage_port`.
3. Which gossip state, if any, gives DSE that port: `STORAGE_PORT` (17), `STORAGE_PORT_SSL` (18; upgraded nodes never
   send it), or its own configuration?
4. Inbound: with `dc`, does DSE refuse a plain connection from a peer of another data center on `storage_port` when
   `optional` is false?
5. A01 (`A01-build-and-versions.md:248-249`) gives the defaults `enable_legacy_ssl_storage_port: false` and
   `optional: false`: confirm both with file and line.
6. Whether `enable_legacy_ssl_storage_port` and the single-port model exist in 6.8, and their defaults.

### Q43.05 — Seeds and the shadow round
A04 Q04.08 (`A04-gossip-and-membership.md:201-214`) and A14 Q14.10 (`A14-gossip-collisions-and-checks.md:315-333`)
describe a seed that answers a shadow-round SYN with its endpoint states; A14-v3 Q14.10
(`A14-v3-rewrite-unreviewed.md:467-498`) describes a seed that is itself in its shadow round and answers with an empty
ack. Q42 restarts a DSE node in the lab but leaves this source question to a later round: this is it. Answer each item
for one data center too (a DSE node started while every seed it lists other than itself runs HCD 2.0).
1. When does a DSE seed answer a shadow-round SYN with its states, and when with an empty ack? Does it add its own
   `DSE_GOSSIP_STATE` to the answer (A14-v3 cites `GossipVerbs.java:175-179`)?
2. Does DSE treat seeds of its own data center differently from seeds of other data centers (shadow round, gossip
   with seeds, the seed check at startup)?
3. A DSE node of data center A starts while every seed of A runs HCD 2.0 and the seeds of data center B are DSE
   nodes: whose answers complete its shadow round? An upgraded seed answers a shadow-round SYN in one of two ways:
   (a) when it is itself in its shadow round, with an empty ack, no digest and no state
   (`GossipDigestSynVerbHandler.java:69-91`); (b) otherwise with every endpoint state it holds, its own included, at
   DSE's ordinals (`GossipDigestAck.java:66-70`, `DseGossipStates.java:375-383`): a `DSE_GOSSIP_STATE` with
   `dse_version` 6.8.1 (`CassandraRelevantProperties.java:592`) and no server id or health
   (`DseGossipStates.java:313-353`), and `NET_VERSION` 12 (`DseCompat.java:90-93`). What does DSE do with (a), and
   with (b)?
4. After the shadow round, an upgraded node that only presumes the DSE node to be one answers its gossip SYN with an
   ack that has digests and no endpoint state (`DseGossipStates.java:69-72`). Does DSE answer with an ack2 carrying
   the states those digests ask for? Does it log anything?
5. The timeouts of the shadow round, and the messages DSE logs, when no seed answers in a way DSE accepts.

### Q43.06 — Cloud snitches: Ec2 naming and private addresses
This software derives the data center and rack of `Ec2Snitch` and `Ec2MultiRegionSnitch` with
`ec2_naming_scheme` from `cassandra-rackdc.properties`, `standard` by default (`Ec2Snitch.java:50-52`, `:109-112`):
region `us-east-1`, rack `us-east-1a`; `legacy` gives `us-east` and `1a`. A node whose data center name changes
refuses to start (`StartupChecks.java:1041`, `checkDatacenter`), and so does a node whose ring has racks of the
other form, or legacy data-center names under `standard` (`Ec2Snitch.validate`, `Ec2Snitch.java:115-160`, called at
`StorageService.java:947`).
1. Which snitch classes DSE 6.9 and 6.8 ship (`Ec2Snitch`, `Ec2MultiRegionSnitch`, Google, Azure, DSE's own)? Answer
   as a table, one row per class, columns: how it derives the data center name, how it derives the rack name,
   file:line.
2. Does DSE have `ec2_naming_scheme`? Its default, with file and line.
3. A09 Q09.04 (`A09-configuration-startup.md:172-201`) describes `DseSimpleSnitch` and `DseDelegateSnitch`: confirm
   it with file and line.
4. The exact `dse.yaml` key that names the delegate of `DseDelegateSnitch`.
5. Private addresses with `Ec2MultiRegionSnitch`, and with `GossipingPropertyFileSnitch` (`prefer_local` true or
   false). DSE has no `INTERNAL_ADDRESS_AND_PORT`: it gossips `INTERNAL_IP` (ordinal 7) and `STORAGE_PORT` (17) (A14
   Q14.01, `A14-gossip-collisions-and-checks.md:15-36`; A04 Q04.07, `A04-gossip-and-membership.md:178-200`; A14
   Q14.07, `A14-gossip-collisions-and-checks.md:228-245`). This software sends DSE `INTERNAL_IP` at ordinal 7 and the
   port of its `INTERNAL_ADDRESS_AND_PORT` as `STORAGE_PORT` at 17 (`DseGossipStates.java:479-483`); with
   `GossipingPropertyFileSnitch` it gossips them whatever `prefer_local` is
   (`GossipingPropertyFileSnitch.java:140-143`). It builds its own `INTERNAL_ADDRESS_AND_PORT` from DSE's
   `INTERNAL_IP` and `STORAGE_PORT` (`DseGossipStates.java:61-63`). With file and line, for both snitches:
   1. When does DSE publish `INTERNAL_IP` (A04 Q04.07 says: when the internal address differs from the broadcast
      address)?
   2. Does DSE connect to a peer's `INTERNAL_IP` whenever the peer gossips one, whatever DSE's own snitch and
      `prefer_local` (A14 Q14.07, `A14-gossip-collisions-and-checks.md:243-245`)?
   3. When does DSE reconnect to a peer's private address: at join, when the peer's `INTERNAL_IP` changes, when the
      peer comes alive?
   4. Where does DSE store the private address (`preferred_ip` or `internal_ip`), and does it ever clear it? A14
      Q14.07 (`A14-gossip-collisions-and-checks.md:238-245`) says that a peer with no `INTERNAL_IP` keeps a null
      `internal_ip`: confirm it.
6. Any `dse.yaml` or `cassandra-rackdc.properties` property that changes data-center names (this software honours
   `dc_suffix`, `Ec2Snitch.java:104`).

### Q43.07 — `LOCAL_SERIAL` in DSE's Paxos
In one data center `SERIAL` and `LOCAL_SERIAL` use the same quorum (this software's rollback tool relies on it:
`PaxosRollback.java:229`, `:1089-1092`). A10 Q10.05 (`A10-mixed-version-behaviour.md:120-129`) says only that DSE's
consistency handling is "inherited from Apache", with no file and line.
1. How DSE 6.9's Paxos (v1) computes the participants and the quorum for `LOCAL_SERIAL`. Answer as a table, one row
   per phase (prepare, read, propose, commit), columns: participants (pending replicas included?), quorum, replicas
   of other data centers contacted (yes/no), file:line.
2. The consistency of the commit (the statement's consistency, `LOCAL_QUORUM` for `LOCAL_SERIAL`?) and of the read
   that a serial read performs.
3. Any difference from Apache Cassandra 3.0 in these steps (contention back-off, timeouts), and whether DSE's Paxos
   messages carry the serial consistency or any data-center information.

### Q43.08 — DSE 6.9's schema pull scheduling
In the labs DSE 6.9 pulled the schema from upgraded nodes thousands of times per hour (runbook §3, "Expected load").
Your answers contradict each other: A35 Q35.02 (`A35-m1-6926-followup.md:183-237`) says that `PullRequestScheduler`
queues a new pull at every gossip event, in an unbounded queue, with no de-duplication per endpoint; A41 Q40.07
(`A41-milestones-on-6926-fresh.md:708-731`) says that it coalesces requests per endpoint, at most
`MAX_PULL_REQUESTS_CONCURRENCY` at a time, while adding that a new gossip event from the same peer re-queues a pull
(`:726-728`).
1. A pull for peer E is already pending and a new gossip event for E arrives: does DSE add a second pending pull
   (A35) or merge it into the pending one ("coalesces concurrent requests per endpoint", A41)? Say which statement
   is wrong.
2. Which gossip events queue a pull (state, per peer, with which delay)?
3. The value of `MAX_PULL_REQUESTS_CONCURRENCY`, and what it limits.
4. What happens when the answer has no schema.
5. A bound for the number of pulls per hour as a function of the DSE nodes, the upgraded nodes and the data centers.
6. Does DSE pull from peers of other data centers alike?
7. Where 6.8 differs.

### Q43.09 — Dynamic snitch, severity and `system.peers`
A04 says DSE gossips `SEVERITY` (ordinal 10, a decimal double string: `A04-gossip-and-membership.md:32`). This
software adds the gossiped severity to the dynamic snitch's score unless
`cassandra.ignore_dynamic_snitch_severity` is set (`DynamicEndpointSnitch.java:240`, `:321-322`), so upgraded nodes
read DSE's value. Upgraded nodes present themselves to DSE as DSE 6.8.1 nodes with the `Cassandra` workload
(`DseGossipStates.java:313-353`, `CassandraRelevantProperties.java:592`).
1. Does DSE publish `SEVERITY`: which class writes it, when, and what does the value measure?
2. Who reads it? Your answers disagree: `A14-gossip-collisions-and-checks.md:32` says
   `StorageService.applyStateLocally`, `A14-v3-rewrite-unreviewed.md:32` says `Gossiper.applyStateLocally`,
   `A14-v2-rewrite-unreviewed.md:32` says it is not used in DSE. Say which are wrong.
3. How DSE's dynamic snitch scores a peer that gossips no `SEVERITY`.
4. The `system.peers` columns DSE fills for a peer that gossips `dse_version` 6.8.1 and the `Cassandra` workload
   (column names from A04 Q04.11, `A04-gossip-and-membership.md:263`). Answer as a table, one row per column
   (`data_center`, `rack`, `rpc_address`, `native_transport_address`, `native_transport_port`, `dse_version`,
   `workloads`), columns: filled (yes/no), from which gossip state, when, file:line. Drivers' data-center-aware load
   balancing reads `data_center` there.
5. Does DSE have `system.peers_v2`?

### Q43.10 — Hints held for upgraded nodes, in several data centers
DSE dispatches hints only to peers with its own schema version (A33 Q33.03.3: DSE's `HintsDispatchTrigger.java:56-66`,
as A33 cites it at `A33-mixed-phase-followup.md:115-125`; confirmed in `collect/REVIEW-ROUND3.md:31`), so it keeps
the hints it holds for upgraded nodes until it is upgraded itself (runbook §3, "Expected load").
1. DSE's limits on stored hints: any size limit per host or in total, the hints file size, and what DSE does when a
   limit is reached (stops hinting, deletes files?).
2. The TTL of a hint (the smallest `gc_grace_seconds` of the mutation's tables?) and whether DSE drops expired hints
   at dispatch or at write.
3. Does the schema-version condition apply to peers of other data centers alike?
4. While DSE holds back the hints of an upgraded node that is alive, does it still write a new hint when a write to
   that node times out?
5. From when is `max_hint_window_in_ms` measured (the node going down?), and does it stop new hints only, or also
   expire stored ones (A07, `A07-streaming-repair-nodesync.md:139`, says it expires them)?

### Q43.11 — `EACH_QUORUM` and materialized views across data centers
A10 Q10.05 (`A10-mixed-version-behaviour.md:120-129`) gives no file and line for either.
1. Any DSE-specific path for writes and reads at `EACH_QUORUM` (supported for reads? how the coordinator waits per
   data center).
2. Materialized views: how DSE pairs a base replica with its view replica (local data center only?).
3. What DSE does when the paired view replica is in another data center, or missing.
4. Whether view updates then go through the batchlog (local or not).
5. The verb and messaging version of a view update sent to an upgraded paired replica.

### Q43.12 — Read repair across data centers
This software sends each repair mutation as `READ_REPAIR_REQ` to its replica directly, with no forwarding
(`BlockingPartitionRepair.java:146-160`).
1. At `QUORUM`, `LOCAL_QUORUM` and `EACH_QUORUM`: which replicas a read repairs when the responses differ, those of
   other data centers included. Answer as a table, one row per consistency level.
2. The verb and messaging version of a repair mutation sent to an upgraded replica.
3. Is a repair mutation to a remote data center forwarded (as a write is), or sent to each replica?
4. Do `read_repair_chance`, `dclocal_read_repair_chance` or any other background read repair exist in 6.8 and 6.9?
