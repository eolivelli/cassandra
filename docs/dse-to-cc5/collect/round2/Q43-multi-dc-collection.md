# Q43 — Several data centers: source questions (stage 14 collection)

**Status: DRAFT (2026-10-05), not READY: do not start it yet.** It becomes READY after our review; then answer it
alongside Q41 and Q42, which keep priority (Q43 needs no lab). This is the collection part of stage 14 of
`plan/stages.md` (several data centers and large clusters, owner requirement 2026-10-05), worked on in parallel with
stages 11 and 12. It has **source questions only**: the two-DC lab comes later, in its own questionnaire, after stage
12. Replica placement with several racks is asked in Q42, not here.

**Answer** in `collect/answers/A43-multi-dc-collection.md`, one section per question, with the DSE file and line
range you read for every statement (rules of `round2/README.md`: read, do not infer; `UNANSWERED` with where you
looked when you cannot find it). DSE 6.9.26 first; for DSE 6.8.65, say only where it differs (or that you checked it
does not). Facts, constants, layouts as tables and behaviour as numbered steps; **no DSE code**, not even snippets.
The file and line references to this repository below are to `dse-to-cc5-integration` at `c0a51a67db`.

**Order:** Q43.03 and Q43.06 first (they affect the first version), then Q43.01, Q43.02, Q43.07, Q43.05, Q43.04,
Q43.08, Q43.09, Q43.10, Q43.11.

### Q43.01 — Write forwarding between DSE's dialect and the pre-4.0 dialect
A03 Q03.04 says that DSE's own dialect carries forwarding in the `REQUEST_FORWARDS`/`REQUEST_FORWARDED` flags and the
pre-4.0 (OSS) dialect in the `FWD_TO`/`FWD_FRM` params, and that DSE forwards to OSS peers. This software writes
`FWD_TO` in the Cassandra 3.0 layout below version 4.0 (count and message ids as 4-byte ints, addresses without port:
`ForwardingInfo.java:64-130`), and `MixedModeForwardingTest` checks it against HCD 1.2, not against DSE.
1. A DSE coordinator writes to a remote data center whose replicas are DSE and upgraded nodes. How does it choose the
   forwarder (random among the live replicas of that data center, a preference for DSE peers, the dynamic snitch)? Is
   an upgraded node ever chosen as the forwarder? Does DSE ever skip forwarding and send to each remote replica
   itself (for example when the remote replicas speak different dialects)?
2. A DSE forwarder receives the mutation from a DSE coordinator (DSE dialect, flags): to an upgraded target, what does
   it send (verb, `FWD_FRM` value, message id, messaging version), and does the target answer the coordinator
   directly? To a DSE target: unchanged flags?
3. A DSE forwarder receives the mutation from an upgraded coordinator (pre-4.0 dialect, `FWD_TO` param): how does it
   forward to DSE targets (converted to its flags?) and to upgraded targets (`FWD_FRM`)? Where do the replies go?
4. The exact bytes DSE writes for `FWD_TO` and `FWD_FRM` in the pre-4.0 dialect, as a table: A03 Q03.04 gives the
   layout (`OSSMessageSerializer.java:220-244`); confirm it, and add IPv6 and the order of the entries.

### Q43.02 — Batchlog endpoints and the counter leader
1. How DSE chooses the batchlog endpoints of a logged batch (local data center only? other racks first? how many?
   the dynamic snitch?), and whether it excludes peers that are not DSE nodes, are not at its messaging version or
   have another schema version. This software: `ReplicaPlans.java:240-256` (local data center, alive, two at most,
   `filterBatchlogEndpoints`).
2. How DSE chooses the leader replica of a counter write (local data center first? the dynamic snitch? what at
   `LOCAL_*` when no local replica is alive?). This software: `StorageProxy.java:2092` (`findSuitableReplica`).
3. A07 Q07.08 (`A07-streaming-repair-nodesync.md:183`, MEDIUM, from Q03 analysis only) says DSE forwards counter
   writes to a non-DSE leader with the OSS counter mutation verb. Confirm it with file and line: verb, messaging
   version, what DSE expects back; and what a DSE leader does with a counter write forwarded by an upgraded
   coordinator (which replicas it writes to, across data centers included).

### Q43.03 — `internode_compression: dc`
Your statements contradict each other: `A12-handshake-exact-bytes.md:148` and `A12-v2-rewrite-unreviewed.md:171` say
that with `dc` DSE does not compress inside a data center; `A12-v3-rewrite-unreviewed.md:199` says that it does. Say
which is wrong. This software compresses with `all`, or with `dc` towards another data center only
(`OutboundConnectionSettings.java:524-528`); `dc` is its default (`conf/cassandra.yaml:1747`). Risk R12
(`plan/implementation-plan.md:379`) waits on this answer.
1. DSE 6.9's rule (the method and lines), for 6.8 too: which side decides, at connection time, how the peer's data
   center is found (snitch, gossip, `nodes/peers`), and what happens when it is not known yet.
2. Does each side decide only its outbound connections? Does the inbound side accept a compressed or uncompressed
   stream whatever its own setting (in the pre-4.0 handshake the compression bit is set by the side that connects)?
3. Confirm, with file and line, DSE's default `internode_compression` (`dc` per `A01-build-and-versions.md:245` and
   `A02-internode-handshake.md:195`), in the code and in the `cassandra.yaml` it ships (6.8 and 6.9).
4. Is the compression of streaming connections decided the same way? (Streaming with DSE is refused here; we only
   need to know whether it changes anything for the messaging connections.)

### Q43.04 — Internode TLS per data center
This software in `DSE_6`: the encryption requirement of a pre-4.0 first message is evaluated on the peer's IP address
with the default storage port (`InboundConnectionInitiator.java:510-519`), and a peer speaking the pre-4.0 dialect
is reached with TLS on `ssl_storage_port` when `legacy_ssl_storage_port_enabled` is set
(`OutboundConnectionSettings.java:452-459`), otherwise on `storage_port` (`plan/wp2-handshake-design.md:118`). A02
(`A02-internode-handshake.md:208-212`) says: DSE 6.9.7 and later use a single `storage_port` where the `optional`
flag of `server_encryption_options` accepts plain connections, open the legacy `ssl_storage_port` only with
`enable_legacy_ssl_storage_port: true`, and pick the port of a peer from its gossiped version
(`maybeUpdateConnectionId`). Confirm each point with file and line, then:
1. With `internode_encryption: dc`, `rack` and `all`: how DSE decides that a peer needs TLS (snitch data center or
   rack of the peer, at connection time), and on which port it connects to a peer of this software (which gossips
   `NET_VERSION` 12 and is known at 11), with and without `enable_legacy_ssl_storage_port`.
2. Inbound: with `dc`, does DSE refuse a plain connection from a peer of another data center on `storage_port` when
   `optional` is false? What does `optional` default to?
3. Whether `enable_legacy_ssl_storage_port` and the single-port model exist in 6.8, and their defaults.

### Q43.05 — Seeds and the shadow round across data centers
(The lab case in one data center, a DSE node restarted while every other seed it lists runs HCD 2.0, is in Q42,
which asks no source question about it: answer 2 and 3 for one data center too.)
1. Does DSE treat seeds of its own data center differently from seeds of other data centers (shadow round, gossip
   with seeds, the seed check at startup)?
2. A DSE node of data center A starts while every seed of A runs HCD 2.0 and the seeds of data center B are DSE
   nodes: whose answers complete its shadow round, and what does it do when a seed answers in the pre-4.0 dialect
   with states DSE lacks (no `DSE_GOSSIP_STATE`)?
3. Timeouts and messages of the shadow round when no seed answers in a way DSE accepts.

### Q43.06 — Cloud snitches: Ec2 naming and private addresses
This software derives the data center and rack of `Ec2Snitch` and `Ec2MultiRegionSnitch` with
`ec2_naming_scheme` from `cassandra-rackdc.properties`, `standard` by default (`Ec2Snitch.java:50-52`, `:109-112`):
region `us-east-1`, rack `us-east-1a`; `legacy` gives `us-east` and `1a`. A node whose data center name changes
refuses to start (`StartupChecks.java:1041`, `checkDatacenter`), and so does a node whose ring has data centers or
racks of the other form (`Ec2Snitch.validate`, `Ec2Snitch.java:115-160`, called at `StorageService.java:947`).
1. Which snitch classes DSE 6.9 and 6.8 ship (`Ec2Snitch`, `Ec2MultiRegionSnitch`, Google, Azure, DSE's own), and how
   each derives the data center and rack name. Does DSE have `ec2_naming_scheme`? Its default?
2. `Ec2MultiRegionSnitch`, and `GossipingPropertyFileSnitch` with `prefer_local=true`: which gossip state DSE sends
   with its private address (`INTERNAL_IP`, `INTERNAL_ADDRESS_AND_PORT`, both?), whether DSE reconnects to the private
   address of a peer that gossips only one of them, at join, at a change and when the peer comes alive, and where DSE
   stores it (`preferred_ip` in `nodes/peers`?). This software sends both (`Ec2MultiRegionSnitch.java:89-90`); it
   reconnects at join only from `INTERNAL_ADDRESS_AND_PORT` (`ReconnectableSnitchHelper.java:92-96`), at a change
   from either (`:110-119`) and when a peer comes alive only if `INTERNAL_IP` is set (`:125-128`).
3. Any `dse.yaml` or snitch property that changes data center names (suffixes, `dc_suffix`, DSE's delegated snitch).

### Q43.07 — `LOCAL_SERIAL` in DSE's Paxos
In one data center `SERIAL` and `LOCAL_SERIAL` use the same quorum (this software's rollback tool relies on it:
`PaxosRollback.java:229`, `:1089-1092`).
1. How DSE 6.9's Paxos (v1) computes the participants and the quorum for `LOCAL_SERIAL`: local replicas only, pending
   replicas, the replicas of other data centers contacted or not, at each phase (prepare, read, propose, commit).
2. The consistency of the commit (the statement's consistency, `LOCAL_QUORUM` for `LOCAL_SERIAL`?) and of the read
   that a serial read performs.
3. Any DSE-specific difference from Apache Cassandra 3.0 in these steps (contention, timeouts, ballots with the serial
   consistency inside them).

### Q43.08 — DSE 6.9's schema pull scheduling
In the labs DSE 6.9 pulled the schema from upgraded nodes thousands of times per hour (runbook §3, "Expected load");
DSE 6.8.65 asked for a pull at every gossip round while this software sent it every state, before stage 8 stopped
that (`DseGossipStates.java:291-299`); the runbook says 6.9 asks far more often than 6.8.
1. What schedules a pull in DSE 6.9 (which gossip events, per peer, with or without a delay), what limits it (a rate,
   a cap per peer, in-flight pulls), and what happens when the answer has no schema.
2. A formula or bound for the number of pulls per hour as a function of the DSE nodes, the upgraded nodes and the
   data centers; does a pull go to peers of other data centers?
3. Where 6.8 differs.

### Q43.09 — Dynamic snitch, severity and `system.peers`
1. Does DSE gossip `SEVERITY`, and what does its value measure? This software adds the gossiped severity to the
   dynamic snitch's score unless `cassandra.ignore_dynamic_snitch_severity` is set (`DynamicEndpointSnitch.java:240`,
   `:321-322`); upgraded nodes read DSE's value.
2. How DSE's dynamic snitch treats a peer that gossips no severity, or one that is not a DSE node.
3. The columns DSE writes in `system.peers` (and `peers_v2`, if any) for a peer that is not a DSE node: `data_center`,
   `rack`, `native_address`/`rpc_address`, `native_port`, `dse_version`, workloads; from which gossip states, and
   when. Drivers' data-center-aware load balancing reads `data_center` there.

### Q43.10 — Hints held for another data center
Runbook §3 ("Expected load"): DSE sends hints only to peers with its own schema version, so it keeps the hints it
holds for upgraded nodes until it is upgraded itself.
1. DSE's limits on stored hints: the hint window (`max_hint_window_in_ms`) and how it is measured, any size limit per
   host or in total, the hints file size, and what DSE does when a limit is reached (stops hinting, deletes files?).
2. The TTL of a hint (the smallest `gc_grace_seconds` of the mutation's tables?) and whether DSE drops expired hints
   at dispatch or at write.
3. Confirm, with file and line, the schema-version condition of the dispatch, and whether it applies to peers of
   other data centers alike.

### Q43.11 — `EACH_QUORUM` and materialized views across data centers
1. Any DSE-specific path for writes and reads at `EACH_QUORUM` (supported for reads? how the coordinator waits per
   data center).
2. Materialized views: how DSE pairs a base replica with its view replica (local data center only?), what it does
   when the paired view replica is in another data center or missing, and whether view updates go through the
   batchlog (local or not) in that case.
