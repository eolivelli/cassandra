# Stage 14: audit of the data-center-dependent paths of `DSE_6` (code round, 2026-10-08)

Scope: the first code round of stage 14 (`plan/stages.md`, "Stage 14"), the code part only. The base is branch
`dse-to-cc5-integration` at `05d24b6052` (it includes stage 12b); every `file:line` below is on that commit, under
`src/java/org/apache/cassandra/` unless the path says otherwise or "after commit N" is written. The work is on branch
`dse-to-cc5-s14-multidc` (PR #43, one commit per item, merged into `dse-to-cc5-integration` as `8d27131132`); "commit 1"
below is the forwarding fix `9527f65cd4`, commits 2 to 6 are the in-JVM tests, "commit 7" is the preflight aggregate
`c6d0c48cf1`. The sources of the DSE facts are chiefly the collection answers A43 to A47 (A44 is the collector's lab
round; A14, A30 and A42 are cited too), with their reviews (`collect/REVIEW-ROUND3.md`). The runbook gets only a dated
note in appendix A.11 (item 15); its one-data-center limitation, §0, stays until the two-DC lab gate, and section 5
lists what the multi-DC revision has to change.

Verdicts: **OK** (the code does what a multi-DC cluster needs, nothing to do), **fixed** (a bug, fixed in this round
with a regression test), **improved** (no bug, a change made in this round for several data centers), **tested**
(covered by a test of this round), **needs test** (an in-JVM test is possible and not yet written), **needs lab** (HCD
1.2 cannot stand in for DSE there; the two-DC lab of section 6), **runbook** (text for the multi-DC revision, section
5). Risk: what goes wrong for a cluster with several data centers if the area is wrong, **high** (requests fail or a
node does not start), **medium** (writes missed until a repair, an operator surprise), **low** (cosmetic or bounded).

What HCD 1.2 can and cannot stand in for (stage 5 harness, `DseDialectTestBase`): it speaks the pre-4.0 dialect at
messaging version 11 and DSE's on-disk formats, so every message path between the versions is real. It is of the 4.0
line, not DSE: as a coordinator it lists the forwarder's message id for every forwarding target (DSE lists one per
target, item 1; as a forwarder it honours per-target ids, as DSE does); it has none of DSE's gossip (no `SEVERITY`
rules, no shadow-round or schema-pull behaviour of DSE), none of DSE's view code (the deletions of old view entries DSE
sends to every data center, A43 Q43.11, DSE-specific, UNVERIFIED) and none of DSE's TLS port rule. The in-JVM tests of
this round run without gossip and deliver messages in process: no handshake framing, no compression, no TLS, no
failure detection (a stopped node is seen alive, so writes to it time out and are hinted, which is what the hint
tests need). The harness can also run real connections (`Feature.NETWORK`, as `Dse6InternodeTlsPortTest` and
`Dse6GossipTest` do with nodes of this software), but not with HCD 1.2 in the cluster: HCD 1.2 forced to version 11
fails an assertion that expects version 10 when an inbound pre-4.0 connection requests 11 (`origin/hcd-1.2.3`,
`InboundConnectionInitiator.java:352-353`; the in-JVM tests run with assertions on), so
`Dse6GossipTest.hcd12PeerAtTheDialectJoinsDse6Nodes` is `@Ignore`d (items 8 and 9).

## 1. Summary

| # | Area | Risk | Verdict | Action |
|---|---|---|---|---|
| 1 | Write forwarding to remote data centers (`FWD_TO`/`FWD_FRM`) | high | **fixed**, tested (two bugs, section 3) | an upgraded forwarder now sends each target the id a DSE coordinator listed for it, so the targets answer under their own ids (commit 1); every pre-4.0 param read within its declared length, as DSE pads its `FWD_TO` (2026-10-15, golden bytes from A57); golden bytes of DSE's `FWD_FRM` tested (2026-10-15, A57's post-review dumps: `DseForwardFromCaptureTest`); lab: a DSE coordinator's write failing behind upgraded forwarders answered `WriteFailure` at once, 12 of 12, slowest 77.6 ms (A58, 2026-10-16) |
| 2 | Batchlog endpoints | low | OK, tested | none |
| 3 | Counter leader across versions and data centers | medium | OK, tested | none (DSE leader with an upgraded forwarder: fixed by item 1) |
| 4 | `LOCAL_SERIAL`/`SERIAL` Paxos, commit to every data center, dead replica and hint | medium | OK, tested | lab: rollback at `LOCAL_SERIAL` on two data centers |
| 5 | Read repair, additional writes to uncontacted replicas | low | OK, tested | none |
| 6 | `EACH_QUORUM` | medium | OK, tested | lab: `EACH_QUORUM` through DSE coordinators with an upgraded forwarder (item 1) |
| 7 | Materialized views, pairing across versions | medium | OK, tested; DSE's own deletions need lab | lab: DSE's old-entry deletions reaching upgraded replicas of the other data center |
| 8 | `internode_compression: dc` | medium | OK by code and unit tests; lab: the handshakes captured across data centers (A58: the compression bit set across data centers only, both products; the upgraded node's log LZ4 across data centers, none within one) | in-JVM blocked (HCD 1.2 at 11 fails an inbound connection requesting 11, an assertion expecting 10): lab only (decision 3ah, risk R12); the framing's bytes not checked |
| 9 | Internode TLS with `dc`/`rack`/`all` across data centers | high | OK by code; validated in one data center (A44), across two data centers with `dc` (A51, a rollback included), `rack` (A57, through the flag drop; the DSE nodes' cross-rack connections to the upgraded nodes' `storage_port` encrypted too, by the upgraded nodes' logs at A57's post-review) and `all` (A58, through the flag drop; every connection encrypted, the DSE nodes' to the upgraded nodes' `storage_port` and a node's to itself included) | in-JVM blocked (as item 8): lab only (decision 3ah); not run: a rollback with `rack` or `all` across data centers; runbook credited, approved (decisions 3bm, 3bo) |
| 10 | Hints held per upgraded node, a whole data center upgraded first | medium | OK (no code); runbook, lab | runbook text; lab measures the held hints |
| 11 | Seeds and the shadow round across data centers | medium | OK by code; needs lab | lab: DSE non-seed restart with every seed of its data center upgraded |
| 12 | Snitch, data center and rack carry, EC2 names with several regions | high (EC2), low otherwise | OK; needs lab (cloud) for `Ec2MultiRegionSnitch` | runbook; preflight `TOPOLOGY_MISMATCH` added (item 15); lab: `prefer_local` reconnection, the `system.peers` rows |
| 13 | Dynamic snitch severity | low | OK | none (lab check that DSE gossips none) |
| 14 | Schema pulls at scale | low | OK (no code); none in an hour of the mixed phase in one data center (A44) | the two-DC lab per data center |
| 15 | Preflight aggregate across data centers | low | OK (no check assumes one data center); **improved** | listing by data center and rack, `TOPOLOGY_MISMATCH` (commit 7); `MIXED_STORAGE_PORTS`, blocking (2026-10-16, decision 3br) |
| 16 | `system_distributed`, repair history, `system_auth` replication | medium | OK; runbook, owner decision | runbook: repair per data center; decision on `NetworkTopologyStrategy` for `system_auth`; in-JVM test of the stage 9 check (done in code round 2, 2026-10-14) |
| 17 | Gossip and handshakes with hundreds of peers | medium (unmeasured) | OK by design; needs a scale measurement | a synthetic benchmark or a production dry run (owner decision) |
| 18 | A data center outage during the mixed phase | medium | OK (no code); runbook | runbook text; optional lab step |
| 19 | The time per node against `gc_grace_seconds` at scale | high on a large cluster | OK (no code); runbook, owner decision | the lab measures the time per node; the runbook's time limit at scale |

## 2. The areas

### 2.1 Write forwarding to remote data centers

Code. A coordinator sends a write for a remote data center to one replica there with the `FWD_TO` param listing the
others (`service/StorageProxy.java:1929-1960`, `sendMessagesToNonlocalDC`; the forwarder is picked at random among
the replicas with no dynamic-snitch severity, `:1962-1966`); this software lists its own message id for every target
(`:1946-1948`, "starting with 4.0, use the same message id for all replicas") and keys its callbacks by id and peer.
The forwarder (`db/MutationVerbHandler.java:131-146`, `forwardToLocalNodes`) sends the mutation to each target with
`RESPOND_TO` (`FWD_FRM` at the dialect) set to the coordinator; the target answers the coordinator directly. The
pre-4.0 layouts are in `net/ForwardingInfo.java:69-130` (the serializer, javadoc from `:64`: 4-byte count and 4-byte
ids below 4.0) and `net/Message.java:1460-1462` (`FWD_FRM` read as a raw address whose length is the param length);
the aliases in `net/ParamType.java:54-55`. After commit 1: `forwardToLocalNodes` at
`db/MutationVerbHandler.java:132-151`, `ForwardingInfo.useSameMessageID` at `net/ForwardingInfo.java:61-68` (javadoc
from `:55`), the serializer at `:84-145` (javadoc from `:79`).

Expected. DSE picks the first live replica of each remote data center as the forwarder, with no regard to the version
(A43 Q43.01), so an upgraded node forwards DSE's writes whenever it comes first, and a DSE node forwards ours. DSE's
pre-4.0 `FWD_TO` lists a 4-byte message id of its own for each target, and each target answers the coordinator under
that id (A43 Q43.01.8-12).

Finding (**bug, fixed**). `forwardToLocalNodes` sent every target the forwarder's own id: CASSANDRA-18314 removed the
per-target ids (`ForwardingInfo.useSameMessageID`) with the pre-4.0 peers, and the stage 7 port restored the pre-4.0
layout of `FWD_TO` but not the ids. The targets then answered a DSE coordinator under the forwarder's id, never under
the ids DSE registered for them, so DSE's callbacks for the targets never completed, however DSE keys them (by id only,
as Cassandra 3.0, whose dialect DSE speaks, where the forwarder's callback would take one of the answers; or by id and
peer, where none would match). A data center an upgraded node forwards into gave a DSE coordinator one acknowledgement
at most, the forwarder's own, and the writes that need more than one acknowledgement from such a data center would
time out: `ALL`, `EACH_QUORUM` with two or more replicas there, `QUORUM` where the other data centers cannot make the
quorum, a counter whose leader is DSE at those levels; and DSE would hint targets that had the write (A47: DSE hints a
write that times out on a node; in 6.8.65+ and 6.9.23+ it stops hinting a node about three hours after the oldest hint
it holds for it). One data center has no forwarding, so the first version is not affected. The fix (commit 1) restores
HCD 1.2's forwarding in `DSE_6` mode only: each target gets the id listed for it when the ids differ from the
forwarder's; `NONE` builds one message for every target as before. `MixedModeForwardingTest` did not see it: as a
coordinator, HCD 1.2 lists the forwarder's id for every target. The other direction (an upgraded coordinator, a DSE
forwarder) is right: DSE forwards each target the id listed, which is ours for every target, and our callbacks are
keyed by id and peer.

Tests. `MutationVerbHandlerForwardingTest` (unit: per-target ids in `DSE_6`, also when only some ids differ and when
they are negative, as DSE's wrapping ids can be, also over the hop to an upgraded target and the answer to DSE; the
forwarder's id in `DSE_6` for a 4.0+ coordinator, and in `NONE` whatever `FWD_TO` lists);
`ForwardingInfoTest.testUseSameMessageID`; the pre-4.0 layout of `FWD_TO` is stage 7's `V11SerializationAuditTest`, and
since 2026-10-15 `DseForwardToCaptureTest` with DSE's bytes from A57;
`MixedModeForwardingTest.upgradedForwarderKeepsTheIdOfEachTarget` (in-JVM, in the layout of section 4: node 4 of this
software receives a DSE-shaped mutation from node 2, HCD 1.2, injected with `doVerb`, so the decoding of `FWD_TO` at
version 11 is not exercised there, and forwards it to node 5 (upgraded, at the current version) and node 6 (HCD 1.2, at
version 11); each answers node 2 at version 11 under its own id; fails without the fix); the existing
`forwardingAcrossDatacentersInBothDirections`; since 2026-10-15
`MutationVerbHandlerForwardingTest.idPerTargetFromCapturedDseMessage` decodes the header and params of a message
captured from DSE at version 11 and forwards it; since A57's post-review (2026-10-15), with DSE's `FWD_FRM` bytes,
`DseForwardFromCaptureTest` and `MutationVerbHandlerForwardingTest.forwardedCopyOfCapturedDseMessageAtVersion11` and
`.answersTheCoordinatorOfCapturedDseForwardedMessage`.

Finding 2 (2026-10-15): DSE pads its pre-4.0 `FWD_TO` value, and the header reader dropped the param after it
(`CAL_BAC`); fixed, see section 3.

Lab. The two-DC capture of DSE's `FWD_TO` (done: A57 section 1, 2026-10-15) and `FWD_FRM` (done: dumped from A57's
section 1 capture files at its post-review, 2026-10-15), a DSE coordinator's write failing behind an upgraded forwarder
(done: A58 section 2, 2026-10-16, lab `fwd-failure-check.yml`: 12 of 12 `WriteFailure` at once, all through HCD 2.0
forwarders that read DSE's padded `FWD_TO`; in 8 the refusing replica was a target, so the forwarder also passed
`CAL_BAC` on), and `EACH_QUORUM` writes through DSE coordinators while an upgraded node is the first replica of the
other data center (would time out without the fix).

### 2.2 Batchlog endpoints

Code. `locator/ReplicaPlans.java:239-282` (`forBatchlogWrite`): up to two live nodes of the local data center, other
racks preferred (`filterBatchlogEndpoints`, `:284-294`, strategy `batchlog_endpoint_strategy`), no regard to the
version; the batch's writes then go to every data center (forwarded to remote ones), and the replay of a batch sends
each mutation directly to every live replica, hinting the others (`batchlog/BatchlogManager.java:888-928`, no
forwarding).

Expected. DSE does the same (A43 Q43.02.1): a DSE coordinator stores its batchlog on upgraded nodes of its data center
and the reverse; the `BATCH_STORE`/`BATCH_REMOVE` verbs at version 11 are stage 7's (`MixedModeBatchTest`,
`MixedModeDseBatchlogTest`, `DseBatchlogStateTest`).

Verdict: OK. Test: `MixedModeMultiDcBatchlogCounterTest` (the batchlog of every coordinator on exactly the two other
nodes of its data center, at least one of them of the other version for every coordinator; rows on every replica of
both data centers; `system.batches` empty on every node afterwards).

### 2.3 Counter leader across versions

Code. `service/StorageProxy.java:2048-2139`: the coordinator picks a random live replica of its own data center as the
leader (`findSuitableReplica`, `:2092`; only with the dynamic snitch on and
`cassandra.counter_leader.use_dynamic_snitch` set, false by default, the replicas are sorted by the dynamic snitch,
`:2106-2110`, and the slowest local one is left out, `:2134-2138`), or, with none and a level that is not
data-center-local, the closest replica; the leader applies and replicates to every replica of every data center
(`applyCounterMutationOnLeader`, `:2143`, through `sendToHintedReplicas`, `:2173`, with forwarding). The counter
mutation at version 11 is stage 7's (`db/CounterMutation.java`, the pre-4.0 sizes).

Expected. DSE picks its leader the same way as this software with the default (A43 Q43.02.2; DSE has no
dynamic-snitch option for it); a DSE leader replicating through an upgraded forwarder needed the fix of item 1.

Verdict: OK. Test: `MixedModeMultiDcBatchlogCounterTest` (through every node at `LOCAL_QUORUM` and `QUORUM`, at least
one leader of the other version in the coordinator's data center, the same values on every replica of both data
centers; a keyspace replicated in `datacenter2` only, written through `datacenter1`, leads on a `datacenter2` replica of
the other version for both coordinators and is unavailable at `LOCAL_QUORUM`, through both versions).

### 2.4 Paxos at `LOCAL_SERIAL` and `SERIAL`

Code. Participants: `locator/ReplicaPlans.java:624-640` (`forPaxos`: at `LOCAL_SERIAL` the natural and pending replicas
of the local data center). Commit (v1, the only variant in `DSE_6`): `service/StorageProxy.java:1158-1212`
(`defaultCommitPaxos`): every natural and pending replica of every data center (`ReplicaPlans.writeAll`, `:1167`),
waiting per the commit level; a replica seen down gets a hint (`:1202`), one that times out gets a hint through the
handler's `hintOnFailure`.

Expected. DSE's `commitPaxos` also commits to every data center and hints the dead replicas (A45 Q45.7), so a
`LOCAL_SERIAL` LWT coordinated by DSE reaches the upgraded replicas of the other data center and the reverse. Hints:
this software delivers its hints to a DSE node at version 11 (stage 7); DSE keeps the hints it writes for an upgraded
node, never sending them while the schema versions differ (A47), so a commit an upgraded node missed reaches it through
read repair or the repair after the flag drop.

Verdict: OK. Test: `MixedModeMultiDcPaxosTest` (coordinators of both versions in both data centers: the `LOCAL_SERIAL`
prepares and proposes stay local, the `SERIAL` ones reach the other data center, the commit reaches every node of the
other data center; node 1 commits while node 6, HCD 1.2, is down, hints and delivers it once node 6 is back; node 2,
HCD 1.2, commits while node 5, upgraded, is down and writes a hint for it; a read at `ALL` repairs node 5; what HCD
1.2's dispatch does with that hint is not DSE's code and is not checked). Lab: the rollback's Paxos steps at
`LOCAL_SERIAL` (runbook §4 steps 5-6, `dsepreflight --paxos-rollback`, whose two-DC rules are unit-tested in
`PaxosRollbackTest.needsTheSerialConsistencyWhereTheQuorumsDiffer` and `checksTheDataCenter`) on a real two-DC layout.

### 2.5 Read repair across data centers

Code. `service/reads/repair/BlockingPartitionRepair.java:210-250` (`maybeSendAdditionalWrites`): when the repairs are
not acknowledged in time, the merged update goes to the live uncontacted replicas, only local ones for a
data-center-local level (`:215`); the mutation per version starts at the oldest pre-4.0 version in `DSE_6` (`:193-196`,
stage 7).

Expected. DSE also sends the additional writes (A45 Q45.12), so across data centers a DSE coordinator's additional
write reaches upgraded replicas it never read from.

Verdict: OK. Test: `MixedModeMultiDcReadRepairTest` (`QUORUM` reads through both versions in both data centers, a lost
repair to a stale local replica: the additional writes reach both uncontacted replicas, in the other data center, from
HCD 1.2 to an upgraded node and from an upgraded node to HCD 1.2).

### 2.6 `EACH_QUORUM`

Code. Writes: `service/DatacenterSyncWriteResponseHandler.java:39-104` (acknowledgements counted per data center).
Reads and writes: `db/ConsistencyLevel.java:131-154` (`eachQuorumForRead`, `eachQuorumForWrite`), `:181-193`
(`blockFor`).

Expected. DSE counts per data center too (A43 Q43.11.1). Through DSE coordinators, the remote acknowledgements depend
on item 1.

Verdict: OK. Test: `MixedModeMultiDcEachQuorumTest` (writes through every node reach every replica, then read back at
`EACH_QUORUM` through the other version in the other data center; with one acknowledgement lost in `datacenter2` (node
6's) the writes succeed with the acknowledgements of nodes 4 and 5, with two lost they time out through both versions
while `QUORUM` succeeds; an `EACH_QUORUM` read of a row held by one contacted replica of each data center returns it and
repairs the other contacted replica of each).

### 2.7 Materialized views

*Moot since decision 3fv (2026-12-04): materialized views are not supported by the upgrade; they are dropped on DSE
before it, and the view tests and the lab's views check are removed.*

Code. `db/view/ViewUtils.java:60-104` (`getViewNaturalEndpoint`: the paired view replica is taken in the base
replica's own data center), `service/StorageProxy.java:1415-1454` (`mutateMV`). The view data at version 11, DSE's
hidden column, is stage 7's (`DseViewWireFormat`, `DseViewHiddenColumnCatalog`).

Expected. The pairing is the same in DSE (A43 Q43.11.2-5). DSE-specific, UNVERIFIED (A43 review, row Q43.11.2-5): the
deletions of old view entries are sent to every replica of every data center, reaching upgraded nodes of the other data
center; HCD 1.2 does not do that.

Verdict: OK for the pairing; needs lab for DSE's own deletions. Test: `MixedModeMultiDcViewTest` (two replicas of three
in each data center, writers of both versions in both data centers, view rows moved and deleted from the other
version in the other data center; exactly two replicas of each data center hold each live view row, checked before the
reads at `ALL`; some view update goes between the versions).

### 2.8 `internode_compression: dc`

Code. `net/OutboundConnectionSettings.java:511-529` (`isInLocalDC`, `shouldCompressConnection`: with `dc`, compress
when the peer's data center is not the local one; an unknown data center counts as remote); the pre-4.0 LZ4 framing
on both sides (`net/OutboundConnectionInitiator.java:410`, `net/InboundConnectionInitiator.java:683`), the inbound
side following the peer's compression bit.

Expected. DSE does not compress inside a data center with `dc` (A43 Q43.03) and counts an unknown data center as local
(harmless: the receiver follows the bit).

Verdict: OK by code and by the unit tests of the legacy framing (`LegacyLZ4FramingTest`, `DseLegacyLZ4ConnectionTest`);
an in-JVM test with real connections between HCD 1.2 and upgraded nodes is blocked: HCD 1.2 forced to version 11 fails
an inbound pre-4.0 connection requesting 11 (an assertion expecting 10, `InboundConnectionInitiator.java:352-353` of
`origin/hcd-1.2.3`; with assertions off it would answer 10, not 11), so with real connections (`Feature.NETWORK`)
neither the upgraded nodes nor the other HCD 1.2 nodes can connect to it
(`Dse6GossipTest.hcd12PeerAtTheDialectJoinsDse6Nodes` is `@Ignore`d for that reason); it needs an HCD 1.2 stand-in that
accepts version 11 inbound (owner decision, section 7), otherwise compression across data centers stays lab-only; needs
lab: `dc` across data centers with DSE (risk R12) and the DSE-to-DSE capture with `dc` in one data center (the A31
method).

### 2.9 Internode TLS with `dc` and `rack` across data centers

Code. Which pairs are encrypted: `config/EncryptionOptions.java:749-770` (`shouldEncrypt`, by the snitch's data center
and rack of the peer). Inbound requirement of a pre-4.0 first message: `net/InboundConnectionInitiator.java:492`,
`:516` (`pre40EncryptionCheckAddress`, the peer's IP with the default storage port), `:554-557`. Ports (stage 12b):
the TLS-only listener on `ssl_storage_port` in `DSE_6` (`net/InboundSockets.java:221-231`), the outbound port by DSE
release (`net/OutboundConnectionSettings.java:454-461`, `withLegacyPortIfNecessary`, javadoc from `:446`;
`net/DseTlsPorts.java:102-117`).

Expected. With `dc`, only the pairs across data centers are encrypted, on both sides (A43 Q43.04.1); DSE dials an
upgraded node's `ssl_storage_port` (A45 Q45.2), which the stage 12b listener serves; this software dials DSE on the
port its release listens on. The snitch takes a peer's data center from the nodes table the stage 3 import fills from
DSE's `nodes/peers` (`locator/GossipingPropertyFileSnitch.java:91`, `Nodes.getDataCenter`; `system.peers` as a
fallback, `:96-99`), so the first connections already encrypt the right pairs. A peer in no table counts as
`DEFAULT_DC` (`:100`), so as remote: with `dc`, this software requires TLS from it and encrypts towards it, where DSE
counts an unknown data center as local and does not encrypt (A43 Q43.04.1, UNVERIFIED). Harmless in the mixed phase:
the import fills every DSE peer, and no node joins (stage 9 refuses it); a lab item otherwise.

Lab in one data center (A44, `collect/REVIEW-ROUND3.md`, reviewed 2026-10-08, DSE 6.9.26, one node upgraded, the stage
12b build): TLS works with `all` in three configurations, `rack` and `dc` (nothing encrypted in one data center with
`dc`). Its finding: after a rollback with TLS, with DSE's `enable_legacy_ssl_storage_port: false` (its shipped value),
the other DSE nodes kept dialing the rolled-back node's `ssl_storage_port` and saw it down until each was restarted
(decision 3ab: DSE's legacy port recommended before the first upgrade, otherwise the restarts, in the runbook). Q48
runs the remedies, (b) and (c) of decision 3ab, in the lab and asks the version DSE keeps for the rolled-back node and
the NodeSync WARN; the rest of the mechanism stays open. With several data centers and `internode_encryption: dc`,
only the DSE nodes of the other data centers encrypt towards the rolled-back node, so those are the ones to restart.

Verdict: OK by code (stage 12b's unit tests and `Dse6InternodeTlsPortTest`); an in-JVM test with TLS between HCD 1.2
and upgraded nodes is blocked as in item 8 (and HCD 1.2 does not choose its TLS port as DSE does, so it could show only
the encryption decision by data center); needs lab: TLS with `dc` and with `rack` across data centers, a rollback
included. Runbook: the same `ssl_storage_port` and `internode_encryption` on every node of every data center (the
preflight `INTERNODE_TLS` warning already compares them cluster-wide), and decision 3ab's restarts across data centers.

*Update (2026-10-15, A57, `collect/REVIEW-ROUND3.md`):* `rack` across two data centers on DSE 6.9.26, with DSE's legacy
TLS port on and `legacy_ssl_storage_port_enabled: false`, two racks per data center: `dc2` upgraded, then two of `dc1`'s
three nodes (the second data center's upgrade), the last node with the legacy port still on, and the flag drop, with
every node `UN` after each phase and the forwarding check passed after each upgrade phase. The DSE nodes outside an
upgraded node's rack connected to its `ssl_storage_port` (7001), and also held connections to its `storage_port` (7000):
in section 3, for example, `.11` to `.15:7000` and `.16:7000`. Under `rack` this software's `storage_port` also takes
plain connections (the DSE node of the same rack talks in plain there), and A57's TLS evidence held no inbound
connection line; the upgraded nodes' logs, read at A57's post-review (A57 follow-up 2), show them encrypted: of the 35
inbound connections from nodes still on DSE, the 30 across racks or data centers are encrypted, 10 of them on
`storage_port`, and the 5 within a rack plain, as A45 Q45.2 has it (DSE 6.9.26 dials, on `storage_port` and with TLS
where it encrypts the pair, a peer whose messaging version it has not stored; `collect/REVIEW-ROUND3.md` A45 §1). The
upgraded nodes' own outbound connections, read from their logs, were encrypted except to the node of their rack and to
themselves, in the mixed phase and after the flag drop, when every node listened on `storage_port` only (a node's
message addressed to itself goes over a real connection, and `shouldEncrypt` is false for its own rack). A rollback with
`rack` across data centers did not run (A51 ran them with `dc`), nor did `all` across data centers on DSE 6.9.

*Update (2026-10-16, A58, `collect/REVIEW-ROUND3.md`):* `all` across two data centers on DSE 6.9.26, the same topology,
upgrade steps and settings as A57, without M2 and M3: the preflight aggregate `READY`, `dc2` upgraded, then two of
`dc1`'s nodes, the last node with the legacy port still on, and the flag drop, the forwarding check passed after each
upgrade phase. The DSE nodes connected to the upgraded nodes' `ssl_storage_port` and also to their `storage_port`; the
upgraded nodes' logs show every connection encrypted: the 30 inbound connections from DSE senders (9 on `storage_port`,
21 on `ssl_storage_port`), and after the flag drop every node listening on `storage_port` only, with every outbound
connection encrypted, a node's connection to itself included. A rollback with `rack` or `all` across data centers did
not run.

*Update (2026-10-16, stage 14's code follow-ups, fork PR #56):* the node report's `INTERNODE_TLS` no longer says that
internode TLS is validated in one data center only: it says that it "is validated on DSE 6.9.26 with all, rack and dc,
in one data center and between two, and on DSE 6.8.65 with all in one data center only", and points to the runbook's
header and section 0 (A57 follow-up 4). The runbook's same-port rule (section 3b step 3) now rests on this software's
port completion alone: it gives every address of a pre-4.0 message, which carries no port, its own `storage_port`. DSE
dials its own `storage_port` without TLS, and DSE 6.9.26 with TLS towards a peer at 6.9.7 or later or of unknown
version; towards a peer below DSE 6.9.7, the upgraded nodes included, DSE 6.9.26's code dials `ssl_storage_port` (A45
Q45.2, A53 Q53.2), and DSE 6.8.65's towards every peer it encrypts to (A45 Q45.1 item 5, checked on the 6.8.65 jar in
A46's review), so a DSE cluster below 6.9.7 with internode TLS could run with several `storage_port` values on its
encrypted pairs, and DSE's dialling is no longer given as the rule's reason (decision 3bs). The preflight's aggregate
checks it (`MIXED_STORAGE_PORTS`, section 2.15).

### 2.10 Hints held per upgraded node; a whole data center upgraded first

Code. This software: `service/StorageProxy.java:2916-2960` (`shouldHint`, the persistent window); hints to DSE nodes
wait for DSE's acknowledgement (`hints/HintsDispatcher.java:141-160`, each page's callbacks awaited; the DSE 6 WARN
on what was not acknowledged, called at `:162-163`, the method at `:186-198`, javadoc from `:173`); no schema-version
gate on dispatch (`HintsEndpointProvider.isSameSchemaVersion`, `hints/HintsEndpointProvider.java:92`, has no caller).

Expected. DSE writes hints for an upgraded node while it sees it down and for writes that time out on it, never sends
them while the schema versions differ, and, in the required releases, stops hinting a node about three hours after
the oldest hint it holds for it (A45 §2, A47 §1, decision 3w). With several data centers nothing changes per node, but
the worst case grows: if a whole data center is upgraded first, every DSE node of the other data centers holds hints
for every node of it (mostly the writes of each node's own downtime, about three hours' worth at most per node), and
writes those nodes miss after the window wait for read repair or the repair after the flag drop. DSE has no per-node
count or size limit on the hints it holds, only the rollover of a file at `max_hints_file_size_in_mb` (128 MB), and a
hint's TTL is the smallest `gc_grace_seconds` of its tables, checked at dispatch (A43 Q43.10.1-2): held hints that
expire before the flag drop are never applied, and their writes reach the node through F3's repair.

Verdict: OK (no code). Runbook: the order of the upgrade across data centers and the disk to watch on the DSE nodes of
the other data centers; applications at `LOCAL_QUORUM` (not `LOCAL_ONE`) in a data center being upgraded. Lab: the
held hints per DSE node in the two-DC run, with the order chosen (section 6).

### 2.11 Seeds and the shadow round across data centers

Code. `gms/GossipDigestSynVerbHandler.java:69-91`, `:104-106`, `:125-130` (an upgraded node answers a shadow-round
SYN with every state it holds, `GossipDigestAck.shadowRoundAnswer`), `gms/Gossiper.java:2281-2357`.

Expected. DSE's seed list is flat, with no data-center filter (A43 Q43.05.2-3); a DSE node leaves its shadow round on
the first answer of any seed, of any data center, that is not itself in a shadow round, and only seeds that do not
answer at all leave a non-seed DSE node without gossip ("Unable to gossip with any peers" after about 60 s; A45
Q45.9, the 60 s from A43 Q43.05.5 and section 3 of the A45 review).

Verdict: OK by code; needs lab (HCD 1.2 is not a stand-in for DSE's gossip): a DSE non-seed node restarted while every
seed of its data center is upgraded, and while every seed of the cluster is. Runbook: seeds per data center, upgraded
last in each data center where possible.

### 2.12 Snitch, data center and rack carry, EC2 names with several regions

Code. The stage 3 import of DSE's `nodes/local` and `nodes/peers` (data center and rack of every node,
`nodes/CC4NodesFileReader.java:409-410`, `:481-482`); the startup checks of the data center and rack
(`service/StartupChecks.java:1075-1147`) and the EC2 WARN of stage 12b (`:1046-1073`); `locator/Ec2Snitch.java:121-175`
(`validate`); the private address and its reconnection (`locator/Ec2MultiRegionSnitch.java:89-91`,
`locator/GossipingPropertyFileSnitch.java:140-152`, `locator/ReconnectableSnitchHelper.java:88-128`,
`gms/DseGossipStates.java:473-483`, `:581`).

Expected. Every node keeps the data center and rack DSE gave it; DSE always uses the legacy EC2 names, so every
upgraded node of an `Ec2Snitch` or `Ec2MultiRegionSnitch` cluster needs `ec2_naming_scheme=legacy` (stage 12b warns,
`EC2_NAMING`); `Ec2MultiRegionSnitch` gossips the private address and reconnects to peers of its own region on it, and
DSE reaches an upgraded node's private address only where it reached the DSE node's before (A45 Q45.4).

`system.peers`: the data center and rack of DSE peers in an upgraded node's `system.peers` come from the import and then
gossip (`DC`, `RACK` keep their ordinals in DSE's gossip, `gms/DseGossipStates.java:47-51`); DSE fills its own
`system.peers` rows of upgraded nodes from gossip (A43 Q43.09.4, plausible, not checked), and the drivers'
data-center-aware load balancing reads them.

Verdict: OK; needs lab: `Ec2MultiRegionSnitch` across regions (cloud only; neither lab runs it), `prefer_local`
reconnection with `GossipingPropertyFileSnitch`, and the `system.peers` rows on both sides with two data centers. The
preflight now warns when the reports record a node with more than one data center or rack (item 15). *2026-10-09
(A49): the `system.peers` rows checked on both sides with two data centers (DSE 6.9.26): every node's data center,
rack, host id and tokens agree; DSE fills its rows of upgraded nodes from gossip and keeps the columns they no longer
gossip (`collect/REVIEW-ROUND3.md`, A49 §3). `Ec2MultiRegionSnitch` and `prefer_local` stay open.*

### 2.13 Dynamic snitch severity

Code. `locator/DynamicEndpointSnitch.java:240`, `:321-322` (the severity added to a peer's score; absent: 0); the
forwarder choice prefers replicas of severity 0 (`service/StorageProxy.java:1962-1966`).

Expected. DSE writes `SEVERITY` only through JMX and reads it only when scoring (A43 Q43.09), so DSE peers gossip
none and count 0 here; the earlier answers to the contrary (A14) were wrong.

Verdict: OK. Lab: `nodetool gossipinfo` on an upgraded node shows no `SEVERITY` for DSE peers (a check, not a test).
*2026-10-09 (A49): checked on DSE 6.9.26 with two data centers, before and after the switch, through both products:
no `SEVERITY` (`collect/REVIEW-ROUND3.md`, A49 §3). Closed.*

### 2.14 Schema pulls at scale

Code. `schema/MigrationCoordinator.java:777-801` (`exchangesSchemaWith`, `shouldPushSchemaTo`: no schema exchange
with DSE nodes; their pulls answered with no schema, counted in `nodetool compatstatus`).

Expected. DSE queues a pull only on a peer's `SCHEMA` change, join or alive event (A45 Q45.8, A46 §3); the rate seen
before stage 8's gossip fix (`8b35773dbc`) is taken to be ours, so in steady state the pulls are few, and their number
grows with the restarts: each upgraded node's restart makes every DSE node of every data center pull from it once or
a few times. No data-center filter.

Lab in one data center (A44): no schema pull in an hour of the mixed phase with a build that has stage 8's gossip fix
(contradiction A43-7 closed).

Verdict: OK (no code). Lab: the pulls counted per DSE node and per data center in the two-DC lab, around the restarts.
Runbook: the "Expected load" passage per data center once counted.

### 2.15 The preflight aggregate across data centers

Code. `tools/dsepreflight/ClusterAggregate.java:173` (the node lines), `:205-268` (the cluster-wide checks); after
commit 7, the listing at `:188-242`, `DUPLICATE_REPORT` and `TOPOLOGY_MISMATCH` at `:273-294`, `topologyMismatches` at
`:371-501` (javadoc from `:346`), the text in `tools/dsepreflight/DsePreflight.java` (`printAggregate`).

Finding. None of the cluster-wide checks assumes one data center: the DSE releases, the schema versions, the cluster
names, the duplicate and the missing reports (every DSE peer any report lists, whatever its data center) and the
internode TLS settings are compared across every report. Two gaps for several data centers and hundreds of nodes: the
listing gave no data center or rack, and nothing compared the topology the nodes record for each other, which the
upgraded node imports from DSE's `nodes/peers` (stage 3) and, with `GossipingPropertyFileSnitch`, uses before its
first gossip exchange (item 9).

Verdict: improved (commit 7): each node line carries its data center and rack, the JSON has a `data_centers` map, the
text lists the nodes by data center, and a new warning `TOPOLOGY_MISMATCH` names a node the reports record with more
than one data center or rack (in its own `nodes/local` and in the `nodes/peers` of the others, a node without a report
included; the largest group of nodes recording one data center and rack is counted when it has more than ten nodes,
any other group names ten nodes at most, a node lists ten data centers and racks at most, its own first and the
largest group second, and the message a hundred nodes, so that a large cluster's message names the few that differ and
stays bounded; a node whose only reports were left out as duplicates is named so). A warning, not a refusal: a stale
record lasts only until gossip, and DSE itself runs with it. A second report of a node (one host id or one broadcast
address) is left out of the comparison, and a report with neither (its `nodes/local` unreadable) is a node of its own,
listed under "(unknown)" by host name. `DUPLICATE_REPORT` now also catches two reports at one broadcast address, with
different host ids or without one, and names the files; a report with an empty entry in its peers, findings or
settings, or a finding without a code or severity, is `UNREADABLE_REPORT` instead of failing the aggregate.
`MISSING_REPORT` keeps its rule (a record with a host id is matched by host id only), so a stale record of a node
replaced at the same address shows in both findings. Runbook appendix A.11 has a dated note on these. Tests:
`ClusterAggregateTest` (`nodesAreListedByDataCenterAndTheChecksSpanDataCenters`,
`theReportsReadLineCountsTheDataCenters`, `aNodeRecordedWithAnotherDataCenterOrRackWarns`,
`topologyMismatchOfADuplicateReportAndOfAPeerMatchedByAddress`, `aLargeGroupOfRecordersIsCounted`,
`aGroupOfNamedRecordersSizeIsNamed`, `aNodeIsOneNodeWhateverItsRecordsNameItBy`,
`reportsWithoutAHostIdAreToldApartByAddress`, `aRecordIsComparedOnWhatItHas`, `threeHundredReports`,
`reportsWithoutHostIdOrAddress`, `twoHostIdsAtOneAddressAreADuplicate`, `reportsWithEmptyEntriesCannotBeUsed`,
`aTieGoesToTheNodesOwnDataCenterAndRack`, `theDataCentersAndRacksOfANodeAreBounded`).

*Update (2026-10-16, stage 14's code follow-ups, fork PR #56; A57 follow-up 9):* the aggregate gains
`MIXED_STORAGE_PORTS`, blocking (decision 3br), when the DSE nodes differ in `storage_port`, across every report
whatever its data center: a report without the key counts as 7000; a value is read as a typed YAML loader reads a port
(`07000`, quoted or not, is octal, 3584; a value that is no integer is shown as written and differs from every port; HCD
2.0's loader reads it so, DSE's is not verified (*verified on 2026-10-19 on DSE 6.9.26 and 6.8.65,
`collect/local/L01-dse-storage-port.md`*)); a report whose `upgrade_path` is null, or whose `cassandra.yaml` the tool
could not read, is compared neither on `storage_port` nor on the internode TLS settings (before, the second counted as
`internode_encryption: none`). The remedy: the same `storage_port` in the `cassandra.yaml` of every DSE node, DSE's JVM
options checked for `-Dcassandra.storage_port` (the tool reads `cassandra.yaml` only; whether DSE honours that property
is not verified (*verified on 2026-10-19: DSE 6.9.26 and 6.8.65 honour it over the file, L01*)),
carried into HCD 2.0 unchanged. Tests: `ClusterAggregateTest.storagePortsMustAgree`. Runbook appendices A.11 and B list
it (decision 3bs).

### 2.16 `system_distributed`, repair history, `system_auth`

Code. Repair is refused during the mixed phase (`service/DseUpgradeGuards.java:49`, `:79-80`), so no repair history is
written; the replicated system keyspaces keep DSE's definitions (`Dse6SystemKeyspacesTest`). The stage 9 check of
DSE's access controls reads `system_auth` at `auth_read_consistency_level`, `LOCAL_QUORUM` by default
(`service/Dse6AccessControlCheck.java:256-263`, `:320-330`); with `SimpleStrategy`, `LOCAL_QUORUM` takes a quorum of
the whole replication factor (`db/ConsistencyLevel.java:119-124`) and counts only the live replicas of the local data
center (`locator/ReplicaPlans.java:106-108`, `:152-164`), so it can be unavailable where `system_auth` has no replica in
the node's data center.

Verdict: OK for `system_distributed` (written again only after the flag drop: F3's repair per data center). Runbook and
owner decision: whether to require `NetworkTopologyStrategy` with replicas in every data center for `system_auth` before
the upgrade (DSE's own guidance for several data centers); needs test: the stage 9 check with `system_auth` on
`SimpleStrategy` and on `NetworkTopologyStrategy` in two data centers, left out of this round's scope (the wait of a
failing check can be shortened with `cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds`); done
in code round 2 (`MixedModeMultiDcAccessControlTest`).

### 2.17 Gossip and handshakes with hundreds of peers

Code. Each upgraded node keeps the connections of every DSE peer at the dialect (stage 6) and translates every gossip
state map it exchanges with them (`gms/DseGossipStates.java`, stage 8; since `8b35773dbc` it answers a DSE node with
only the states asked for).

Expected. The costs grow with the number of peers per node, as for DSE itself: a handshake per connection type and
peer, a translation per gossip message; nothing depends on the data center. The labs have three to six nodes.

Verdict: OK by design; needs a scale measurement (CPU, memory and gossip convergence with hundreds of DSE peers), which
a six-node lab cannot give: a synthetic benchmark (many peers simulated) or a dry run on a production-like cluster
(owner decision, section 7).

### 2.18 A data center outage during the mixed phase

Expected. The data-center-local levels go on in the other data centers; `QUORUM`, `EACH_QUORUM` and `ALL` fail as
their rules say. Upgraded nodes hint the DSE nodes of the down data center and deliver at version 11 when they return
(stage 7); DSE nodes hint the upgraded nodes of the down data center but never deliver those hints in the mixed phase
and stop writing them about three hours after the oldest (item 10), so those writes wait for read repair or the repair
after the flag drop. The runbook's gates at `ALL` (§3b step 7) fail while a data center is down.

Verdict: OK (no code); runbook: no upgrade step while a data center is down, the gates per data center, the hints to
watch when it returns. Lab: optional, a short outage of one data center in the two-DC run.

### 2.19 The time per node against `gc_grace_seconds` at scale

Expected. Runbook §1 item 6: from the full repair before the first node to the repair after the flag drop, the mixed
phase must end within the smallest `gc_grace_seconds` of the tables that take deletes; the duration is the number of
nodes times the minutes per node, plus the repairs. One node at a time on hundreds of nodes may not fit the default of
ten days.

Verdict: OK (no code); runbook: the time limit at scale, with the minutes per node the lab measures; owner decision:
how many nodes may be upgraded at once (section 7).

## 3. The bugs found

Two, both in item 1. The first: the forwarder's message ids (commit 1, `MutationVerbHandler.forwardToLocalNodes`, gated
by `DseCompat.enabled()`). It affects only clusters with several data centers, so not the first version. No other
data-center-dependent bug was found in the paths above by this round's audit.

*Update (2026-10-15):* the second bug in item 1, found by the golden-bytes test of A57's capture (Q57 section 1). A DSE
6.9.26 coordinator writes its pre-4.0 `FWD_TO` value as 128 bytes, of which the targets use only the first 22 (count,
then address and id per target); the rest are zeros (with two targets, the only case captured). HCD 2.0 (before the
fix), Cassandra 4.0 and HCD 1.2 read a pre-4.0 param value with its serializer and no regard for the declared length, so
the reader took the first 6 zero bytes of the padding (an empty name, a zero length) for a further, nameless param,
which used up the param count: the `CAL_BAC` param after `FWD_TO` was never read. An upgraded forwarder therefore
dropped `CALL_BACK_ON_FAILURE` from DSE's forwarded writes, so neither it nor its targets answered the DSE coordinator
with a failure: a write whose failures left the consistency level unreachable timed out at the DSE coordinator instead
of failing at once (no data loss, no wrong answer). The message size and the payload start were right, as those paths
skip a param by its declared length; the lab missed it because every write succeeded, and the in-JVM tests because their
HCD 1.2 stand-in writes `FWD_TO` at its exact length. HCD 1.2's own reader has the same flaw, out of scope here: HCD 1.2
is not an upgrade target of DSE in this work. Fixed in `DSE_6` only (`Message.Serializer.deserializeParams`): every
pre-4.0 param is read within its declared length and what its serializer leaves unread is skipped; a serializer reading
past the declared length, a value cut short and a negative length fail the message with an error naming the param; the
skip and size readers read the name length unsigned. The 4.0 path is unchanged. The `FWD_TO` value and the params HCD
2.0 writes to a DSE forwarder (a 22-byte value, every target with the message's id) matched the capture byte for byte
and needed no change. Lab check, done with the build of Q58 (A58, 2026-10-16): a DSE coordinator's write failing behind
HCD 2.0 forwarders, one replica of the forwarder's data center refusing the write by its maximum mutation size, at
`ALL`: the DSE coordinators answered `WriteFailure` at once, 12 of 12, slowest 77.6 ms, as with every node on DSE. All
12 went through HCD 2.0 forwarders that read DSE's padded `FWD_TO`, so all depended on this fix (a refusing node answers
only when it has read `CAL_BAC`, `InboundSink.fail`); in 8 the refusing replica was a target, so the forwarder also
passed `CAL_BAC` on. DSE's `FWD_FRM`: dumped at A57's post-review and tested (2026-10-15, `DseForwardFromCaptureTest`).

## 4. Tests added in this round, and the stage 14 test list

| Test | What it proves | Result |
|---|---|---|
| `MutationVerbHandlerForwardingTest` (unit), `ForwardingInfoTest.testUseSameMessageID` | per-target ids of a pre-4.0 coordinator kept in `DSE_6`; `NONE` unchanged | pass |
| `MixedModeForwardingTest.upgradedForwarderKeepsTheIdOfEachTarget` | the regression of item 1, in-JVM: forwarded to an upgraded target at the current version and to an HCD 1.2 target at version 11, each answering the HCD 1.2 coordinator at version 11 | pass; fails without the fix |
| `MixedModeMultiDcPaxosTest` | item 4 | pass |
| `MixedModeMultiDcReadRepairTest` | item 5 | pass |
| `MixedModeMultiDcEachQuorumTest` | item 6 | pass |
| `MixedModeMultiDcBatchlogCounterTest` | items 2 and 3 | pass |
| `MixedModeMultiDcViewTest` | item 7 (pairing) | pass |
| `ClusterAggregateTest` (fifteen new tests) | item 15 | pass |
| `MixedModeMultiDcAccessControlTest` (code round 2) | item 16: the stage 9 check on `NetworkTopologyStrategy` and `SimpleStrategy` | pass |
| `MixedModeMultiDcPlacementTest` (code round 2) | replica placement across data centers and racks | pass |
| `CC4NodesFileReaderDseTest` (three new tests), `DseFixturesTest` (code round 2) | A49's two-DC nodes files: reader and import | pass |
| `DseForwardToCaptureTest` (14 tests), `MutationVerbHandlerForwardingTest.idPerTargetFromCapturedDseMessage` (2026-10-15) | A57's `FWD_TO` bytes in both directions, DSE's padding, a value shorter or longer than its declared length, a value cut short, a negative length; the captured DSE message forwarded with its per-target ids and `CALL_BACK_ON_FAILURE` | pass; ten of them fail without the fix of section 3 |
| `DseForwardFromCaptureTest` (7 tests), `MutationVerbHandlerForwardingTest.forwardedCopyOfCapturedDseMessageAtVersion11` and `.answersTheCoordinatorOfCapturedDseForwardedMessage` (2026-10-15, tests only) | DSE's `FWD_FRM` bytes from A57's post-review dumps: DSE's forwarder messages (own address in the header, `FWD_FRM` then `CAL_BAC`) and the lab's upgraded forwarders' (the coordinator's address, `FWD_FRM` only) read; DSE's written byte for byte but for the creation time; the forwarded copy of a captured DSE message carries DSE's params; a target answers the `FWD_FRM` coordinator under DSE's id | pass; `forwardedCopyOfCapturedDseMessageAtVersion11` fails without the fix of section 3 |

The in-JVM tests use `TwoDataCenters`: six nodes, `datacenter1` with nodes 1-3 and `datacenter2` with nodes 4-6, one
rack each (or, with `testCaseWithTwoRacks`, a rack of two nodes and a rack of one in each), all starting as HCD 1.2 at
version 11, nodes 1, 4 and 5 upgraded (one data center partly, the other mostly).

The tests `plan/stages.md` lists for stage 14, item by item:

| Stage 14 test item | This round | Left, and why |
|---|---|---|
| In-JVM: the forwarding matrix | coordinator HCD 1.2 (for DSE) → forwarder HCD 1.2 → upgraded target, and coordinator upgraded → forwarder HCD 1.2 → upgraded target: the existing `forwardingAcrossDatacentersInBothDirections`, by success at `ALL` (in its four-node layout the routes recorded under the upgraded coordinator 1 include `4->3`, HCD 1.2 to upgraded); coordinator upgraded → upgraded forwarder → HCD 1.2 target: the same test (`3->4` under coordinator 1); coordinator HCD 1.2 → upgraded forwarder → HCD 1.2 target: the same test; with DSE's per-target ids, to targets of both versions: the regression of commit 1 | none in-JVM (HCD 1.2's forwarder honours per-target ids as DSE does, and an upgraded coordinator lists one id); DSE's own forwarder code: lab |
| In-JVM: counter writes at `QUORUM`/`LOCAL_QUORUM`, leader of either version | done | none |
| In-JVM: materialized views with a remote paired replica | done (pairing is per data center, A43 Q43.11) | DSE's old-entry deletions to every data center: lab |
| In-JVM: `EACH_QUORUM` reads and writes | done | none |
| In-JVM: hints for a remote data center | done through the hinted Paxos commit: upgraded → HCD 1.2 written and delivered, HCD 1.2 → upgraded written only (DSE never delivers it in the mixed phase) (the hint path of a plain write is the same, `hintOnFailure`; stage 7's `MixedModeHintsTest` covers upgraded → HCD 1.2 in one data center, its reverse is `@Ignore`d: HCD 1.2 does not deliver hints to a node of another schema version) | none |
| In-JVM: read repair across data centers | done | none |
| In-JVM: batchlog endpoints | done | none |
| In-JVM: Paxos at `SERIAL` and `LOCAL_SERIAL` | done | none |
| In-JVM: `internode_compression: dc`, `internode_encryption: dc` | not done | blocked: HCD 1.2 forced to version 11 fails an inbound pre-4.0 connection requesting 11 (an assertion expecting 10, `InboundConnectionInitiator.java:352-353` of `origin/hcd-1.2.3`; with assertions off it would answer 10, not 11), so with real connections (`Feature.NETWORK`) neither the upgraded nodes nor the other HCD 1.2 nodes can connect to it (`Dse6GossipTest.hcd12PeerAtTheDialectJoinsDse6Nodes` is `@Ignore`d for that reason); it needs an HCD 1.2 stand-in that accepts version 11 inbound, otherwise lab only (owner decision, section 7); unit tests of the legacy LZ4 framing and of the TLS ports exist; DSE's own rules: lab |
| In-JVM: the stage 9 check with `system_auth` on `SimpleStrategy` and on `NetworkTopologyStrategy` | done (code round 2, 2026-10-14: `MixedModeMultiDcAccessControlTest`) | none: on `NetworkTopologyStrategy` the `LOCAL_QUORUM` read stays in the node's data center (for node 1 also with its messages to the other data center dropped); on `SimpleStrategy` it is unavailable with every node up and the check refuses once a further attempt would start after the (shortened) wait, with the documented text, `QUORUM` reads it, and `dse_restrictions_local_check_only` misses a grant the node does not replicate (item 16) |
| In-JVM: data center and rack imported from DSE's nodes files with two data centers | done as unit tests (code round 2, 2026-10-14: `CC4NodesFileReaderDseTest` on A49's files, copied to `test/data/dse-compat/nodes/dse-6.9.26-2dc` and `-2dc-mixed`) | in-JVM not meaningful (the HCD 1.2 stand-ins write no DSE nodes files, the import is local to the starting node, and the files' 192.168.57.x peers are foreign to an in-JVM cluster): unit tests in place of the gate's in-JVM item, accepted by the owner (decision 3bj) |
| In-JVM: `prefer_local` reconnection (`GossipingPropertyFileSnitch`) | not possible | needs gossip and distinct private and public addresses: the in-JVM tests run without gossip, the harness gives each node one address, and with real connections (`Feature.NETWORK`) the connections to HCD 1.2 do not form (items 8 and 9): lab |
| In-JVM: replica placement across data centers and racks | done (code round 2, 2026-10-14: `MixedModeMultiDcPlacementTest` on `TwoDataCenters.testCaseWithTwoRacks`, a rack of two nodes and a rack of one in each data center) | choosing between nodes of a rack already used (more replicas than racks, fewer than nodes) needs four nodes in a data center: not covered, nor in the lab |
| Unit: golden bytes of DSE's `FWD_TO`/`FWD_FRM` | `FWD_TO` done (2026-10-15: `DseForwardToCaptureTest`, the bytes of A57 section 1 verbatim, both directions; `MutationVerbHandlerForwardingTest.idPerTargetFromCapturedDseMessage`); found the padding bug of section 3 | `FWD_FRM` done too (2026-10-15: `DseForwardFromCaptureTest`, from A57's post-review dumps) |
| Unit: the preflight's EC2 warning and the aggregate by data center | done (EC2 in stage 12b; the aggregate here) | none |
| Unit: `PaxosRollbackTest` on a two-DC layout | existing (`needsTheSerialConsistencyWhereTheQuorumsDiffer`, `checksTheDataCenter`) | the rollback on a real two-DC layout: lab |
| Lab only: seeds and the shadow round, `SEVERITY`, DSE's `system.peers` rows, schema pulls, `Ec2MultiRegionSnitch` | n/a | section 6 |
| Scale: the preflight aggregate over hundreds of reports | done (`ClusterAggregateTest.threeHundredReports`: READY, `reports_read`, the length of `TOPOLOGY_MISMATCH`) | the time and memory on hundreds of real reports: a synthetic benchmark or a production dry run (item 17) |
| Scale: gossip and handshakes with hundreds of peers; a data center outage; the time per node | n/a | items 17 to 19 |
| Tools: lab playbooks for two data centers | not done | the lab repository, with the two-DC lab round once the owner chooses its host (section 6) |

Open from A44, for the next code round: the text and remedy of the preflight's `INTERNODE_TLS` warning (A44 follow-up
3: it still says "change nothing on DSE", where decision 3ab recommends DSE's legacy port on DSE 6.9). Not done in this
round: it is not data-center work, and this round's scope was the stage 14 audit, its tests and fixes. *Done
(2026-10-08, decision 3am): the texts replaced; `INTERNODE_TLS` blocks on DSE 6.9.7+ without DSE's legacy TLS port
(stage 12b).*

## 5. For the multi-DC runbook revision

Not applied in this round (but for the dated note in appendix A.11); the revision comes after the two-DC lab.
*Applied 2026-10-10 as `RUNBOOK.md` 1.1 (decision 3au; section 8 says how).*
*2026-10-09 (A49): written out in section 8, ready to apply in one step; not applied, pending the owner (A49 follow-up
1).* *Decided the same day (decision 3ap): applied after the next two-DC round (Q51) is reviewed, in its variant (b);
section 8's rules for a rollback and for a data center that is down are decided (3ar).*

1. Header, §0 and §1 "Build requirement": the one-data-center limitation lifted only for the validated topology; the
   build requirement moved to a build with this round's code, and its list of fixes gains the forwarding fix (without
   it, the writes coordinated by DSE that need more than one acknowledgement from a data center an upgraded node
   forwards into time out); several data centers on DSE 6.8 stay unvalidated (decision 3k).
2. The order across data centers (one data center at a time, rack by rack, or one node per data center in turn, as the
   lab decides), how many nodes at once on a large cluster, and the seeds: upgraded last in each data center.
   *After decision 3aj (2026-10-08):* one data center at a time, one node at a time, the seeds last in each data center;
   the order of work names the data centers in the order chosen by the operator and forbids starting one while another
   is partly upgraded (after a rollback, that data center is finished first); the hints text of item 5 then describes
   the order taken, which is the worst case (every DSE node of the other data centers holds its hints for each node of
   the data center being upgraded until it is upgraded itself), with the disk to watch there; the time limit of item 8
   counts the nodes of every data center one after the other.
3. Gates per data center: `nodetool status` and P2's schema versions per data center; table counts at `ALL` replaced by
   counts that survive a data center being down (per data center at `LOCAL_QUORUM`); P7's output per data center.
4. Applications: drivers with data-center-aware load balancing and the local data center set; `LOCAL_QUORUM` and
   `LOCAL_SERIAL` (not `LOCAL_ONE`) in a data center being upgraded; `EACH_QUORUM` supported (item 6).
5. Hints: the held hints on the DSE nodes of every other data center, worst when a whole data center is upgraded first;
   the disk to watch there; writes missed after the window wait for read repair or F3.
6. `system_auth` with `NetworkTopologyStrategy` and replicas in every data center before the first node (per the owner
   decision), and the stage 9 startup check per data center; the `dse_restrictions_local_check_only` fallback. *After
   decision 3ai (2026-10-08):* a precondition of section 1 for a cluster with several data centers: `system_auth`,
   `system_distributed` and `system_traces` (and DSE's replicated keyspaces, as DSE recommends) on
   `NetworkTopologyStrategy` with replicas in every data center (three, or as many as the data center has nodes), set
   with `ALTER KEYSPACE` before the full repair of section 1 item 6, which then also copies their rows to the new
   replicas (an `ALTER` moves no data: until that repair an authentication read can land on a replica without the role);
   a check in the order of work (`DESCRIBE KEYSPACE` of each, or a preflight finding in a later code round); the stage 9
   check then reads `system_auth` at `LOCAL_QUORUM` in each node's own data center. *Corrected (2026-10-09, A49
   review): the full repair of item 6 comes too late for the copy (days later, and after the `ALTER` the new replicas
   serve authentication reads empty); decision 3ai asks for the repair of those keyspaces right after the `ALTER`, with
   their NodeSync flags already off: section 8.4, item 7.*
7. Rollback (§4 steps 5-6): `--serial-consistency` per keyspace, the `LOCAL_SERIAL` reads through a node of the same
   data center; the "not validated" marks removed once the lab runs them.
8. Flag drop and F3: the repair per data center (`nodetool repair -pr` on every node of every data center, or per data
   center with `-dc`), `system_distributed` included; the time limit (`gc_grace_seconds`) at scale (item 19).
9. TLS and compression: the same `ssl_storage_port` and `internode_encryption` on every node of every data center;
   `internode_compression: dc` across data centers once the lab has run it; after a rollback with TLS on DSE 6.9 without
   DSE's legacy port (decision 3ab), the restarts of the DSE nodes that encrypt towards the rolled-back node, with `dc`
   those of the other data centers.
10. EC2 with several regions: `ec2_naming_scheme=legacy`, `dc_suffix`, the private and broadcast addresses
    (`Ec2MultiRegionSnitch`), marked not validated unless a cloud lab runs it.
11. The snitch settings to carry per node: `cassandra-rackdc.properties` (`dc` and `rack` as DSE's `nodes/local` records
    them, and `prefer_local` as DSE has it) with `GossipingPropertyFileSnitch`, in every data center.
12. A data center outage during the mixed phase: no upgrade step while it lasts, the hints to watch when it returns
    (item 18).
13. The preflight aggregate over every node of every data center, its listing by data center and the
    `TOPOLOGY_MISMATCH` warning (appendix A.11, which has a dated note on them since this round: a newer build may show
    them in one data center too, a rack mismatch for instance).
14. Every passage marked *(several data centers: not validated, stage 14)* validated or changed.

## 6. The two-DC lab (draft plan; the owner decides)

Topology: two data centers of three DSE 6.9.26 nodes and the tools box. In each data center, two racks: one of two
nodes and one of one node, so that the rack rule places replicas otherwise than `SimpleStrategy` (the A42 review §1:
three racks of one node cannot exercise it); keyspaces on `NetworkTopologyStrategy` with two and with three replicas in
each data center; internode TLS on (`dc`, then `rack`) and `internode_compression: dc`. `plan/stages.md` stage 14
"Lab" planned three racks of one node per data center; this changes it, with the same number of VMs.

Memory. The collector's host has 31510 MiB in `free -m` (31.4 GiB by the kernel's page count, A43 Q43.00). In A44's
captures (`collect/answers/captures/q44-6926/*/host-free.txt`), with the VMs off `free -m` showed 19084 to 25594 MiB
available (the `free` column 13119 to 19120 MiB, near A30's ~16 GB available); with today's four VMs running
(three nodes of 4 GB and the tools box of 2 GB, about 14 GB once busy), 7415 to 11547 MiB available, the runs with TLS
lowest. `AGENTS.md` ("The lab host") asks for at least 16384 MiB available before the VMs start and at least 2048 MiB
with them running. Seven VMs at today's size (six nodes of 4 GB and the tools box of 2 GB, about 26 GB) do not fit.
Options:

| Option | VMs | Memory once busy (about) | Fits the host? | Fidelity, cost |
|---|---|---|---|---|
| A. Smaller VMs | 6 nodes of 2 GB (1 GB heap), tools box of 1 GB | 13 GB | yes (6 GB or more left with 19 GB available) | full topology; heaps far below production, GC pauses and timeouts likelier (three of A42's four canary failures came from the host running out of memory), so the canary must stay light; DSE and HCD 2.0 with 1 GB heaps not tried yet |
| A'. Mid-size VMs | 6 nodes of 3 GB, tools box of 1 GB | 19 GB | only when 21 GB or more are available | full topology, heaps closer to today's |
| B. Fewer nodes per data center | 2 + 2 nodes of 3 GB, tools box of 1.5 GB | 13.5 GB | yes | two nodes per data center: `LOCAL_QUORUM` (RF 2) is unavailable in a data center during each restart, so the zero-failure canary needs other levels; no rack of two nodes beside a rack of one |
| C. A second host | data center 1 on the current host (3 nodes of 4 GB), data center 2 and the tools box on a second host with at least 16 GB available | 12 GB and 14 GB | yes | best fidelity: today's VM sizes, a real network between data centers (latency can be added); needs a second machine and networking between the hosts (a routed or bridged network, or a tunnel) and a two-host inventory in the lab playbooks |
| D. Cloud VMs | seven small instances, optionally in two regions | n/a | n/a | also covers `Ec2MultiRegionSnitch` (item 12); cost and access to decide |
| E. Development runs on our 6.8.65 lab | two data centers of three nodes of 4 GB, tools box of 2 GB | 26 GB | that host's memory to be checked | not a gate (decision 3k: the gate is 6.9.26); finds problems before the collector's run |

Recommendation: C for the gate if a second host is available, otherwise A (or A' when the host has the memory) with
the host freed of other workloads and checked as `AGENTS.md` says; E for development runs once its host is checked.

Tests (each with captures, as Q44), per data center and across data centers:
1. M1 across data centers: the cross-DC handshake and gossip in both directions under `internode_compression: dc` and
   `internode_encryption: dc`, then `rack`; `nodetool status` from both products in both data centers; `system.peers`
   rows (data center, rack) on both sides; a packet capture of the cross-DC handshake. (The handshake and gossip ran
   with `dc` in A51, with `rack` in A57 and with `all` in A58; the capture: done in A58 section 1, without TLS and with
   `internode_compression: dc`, a node's upgrade captured on both sides, across data centers and within one.)
2. M2 per data center and across them: reads, writes and paging through DSE and upgraded coordinators of both data
   centers, at `LOCAL_QUORUM`, `QUORUM` and `EACH_QUORUM`. (Done: A56, one product in each data center; A57, a data
   center running both.)
3. M3 per data center and across them: LWTs at `LOCAL_SERIAL` and `SERIAL`, counters, hints, logged batches and views
   (DSE's deletions of old view entries reaching upgraded replicas of the other data center: a view row moved through a
   DSE coordinator, read at `ALL` in both data centers). (A56 and A57, as item 2: M3's LWT checks at `SERIAL`, counters,
   logged, unlogged and conditional batches, and the views check, every check passed but decision 3t's write timeouts;
   `LOCAL_SERIAL` through the default canary's conditional updates in both; hints: A57's upgrades converted the hints
   DSE held for the upgraded nodes of both data centers, 7576 in all, none dropped, A56 had no upgrade; DSE's own
   deletions of old view entries in the other data center not verified.)
4. Forwarding: a capture of DSE's `FWD_TO` (done: A57 section 1) and `FWD_FRM` (done: dumped at A57's post-review,
   2026-10-15) for the golden bytes, a DSE coordinator's write failing behind an upgraded forwarder (done: A58 section
   2; see section 3 above), DSE forwarding for an upgraded coordinator; `EACH_QUORUM` writes through DSE coordinators
   while an upgraded node is the first replica of the other data center (item 1).
5. The canary per data center at `LOCAL_QUORUM`, and at `QUORUM` and `EACH_QUORUM`, through DSE and upgraded
   coordinators of both data centers: zero failed requests.
6. Placement: `nodetool getendpoints` through a DSE and an upgraded node for keys of the keyspaces with two and three
   replicas per data center (the racks of two and one nodes).
7. The upgrade order chosen for the gate (one data center at a time, or one node per data center in turn), with the
   held hints of every DSE node measured (`du` of the hints directories) and the time per node.
8. Seeds: a DSE non-seed node restarted while every seed of its data center is upgraded, then while every seed is.
9. `prefer_local=true` with `GossipingPropertyFileSnitch`: the reconnection to the private address in both directions
   inside a data center (where the lab's addresses allow it).
10. M5 rollback at `LOCAL_SERIAL` with `dsepreflight --paxos-rollback` on the two-DC layout, with TLS (`dc`), with and
    without DSE's legacy port (decision 3ab: which DSE nodes need the restart), and a rollback with TLS while another
    node stays upgraded (the upgraded node's view of the rolled-back node; A44 follow-up 8).
11. Schema pulls counted per reason per DSE node for an hour (Q44's script), per data center, around the restarts.
12. The stage 9 check on an upgraded node's restart with `system_auth` on `NetworkTopologyStrategy` (and, as a
    development run, on `SimpleStrategy`).
13. The preflight on all six nodes and the aggregate (listing by data center, no `TOPOLOGY_MISMATCH`).
14. M4: the full upgrade, the flag drop and F3's repair per data center, with TLS on, so with two or more upgraded nodes
    and through the flag drop (A44 follow-up 8). (Done with `rack`: A57; with `all`: A58.)
15. A DSE-to-DSE capture with `dc` in one data center (the A31 method): DSE compresses nothing there (A43 Q43.03).
16. `nodetool gossipinfo` on an upgraded node: no `SEVERITY` for DSE peers.
17. Optional: a short outage of one data center (item 18).

## 7. Owner decisions needed

1. The two-DC lab host: option A, A', B, C, D or E (section 6), and the topology with a rack of two nodes in each data
   center. *Decided 2026-10-08 (decision 3ag):* "use small VMs, this is a functional test, not load test": option A,
   with the topology of section 6 (the lab sizes the node VMs at 2048 MB with heaps of about 530 MB, the tools box at
   1024 MB).
2. The stage gate's "in-JVM two-DC tests green" for `internode_compression: dc` and `internode_encryption: dc` (items 8
   and 9): an HCD 1.2 stand-in that accepts version 11 inbound (a change to the HCD 1.2 peer jar the tests use), or
   these two items lab-only. *Decided 2026-10-08 (decision 3ah):* "lab only".
3. `system_auth` (and `system_distributed`, `system_traces`) on `NetworkTopologyStrategy` with replicas in every data
   center: required before the upgrade, or recommended only (item 16). *Decided 2026-10-08 (decision 3ai):* "required"
   (taken to cover the three keyspaces of the question); section 5 item 6 has the runbook text it implies.
4. The upgrade order across data centers for the gate run (one data center at a time, or one node per data center in
   turn), and whether more than one node may be upgraded at once on a large cluster (both after the lab's measurements;
   item 19). *Decided 2026-10-08 (decision 3aj):* "one DC at a time"; the nodes at once were not answered, so one node
   at a time stays, as the runbook does; section 5 item 2 has the runbook text.
5. How to measure at scale (item 17): a synthetic benchmark of many simulated peers, or a dry run on a production-like
   cluster. *Decided 2026-10-08 (decision 3ak):* neither for now: "we will think later to testing a scale, once the team
   agrees on the design we will have access to cloud VMs, but we have to demonstrate that this story works well end to
   end at small scale". Items 17 and 19 wait for cloud VMs; the gate is the two-DC run end to end.

## 8. The multi-DC runbook revision, as proposed after A49 (2026-10-09; applied 2026-10-10 as `RUNBOOK.md` 1.1)

*Applied (2026-10-10, decision 3au: "yes" to applying it now with the items not run listed "not validated"):*
`RUNBOOK.md` version 1.1 takes this section in its variant (b), with A51's results, in one step, and the owner's
answers of the same day: the restart gate waits for the restarted DSE node's client port (3av); T2 restarts only the
DSE nodes that still show the rolled-back node `DN` at their turn, in every topology (3aw, so 8.6's text replaced the
one-data-center T2 too), with several data centers a DSE node of another data center first (3ax, so 8.6's *(our
proposal, A51 follow-up 4)* is now a decision). Where 1.1 differs from the text below: the build requirement moved to
the whole work as of 2026-10-10 (its last code change dates from 2026-10-08: the forwarding fix and stage 12b's block
both included) instead of "as of 2026-10-07 and, with several data centers, stage 14's first code round"; T0 is out of
the not-validated list (A49 and A51 ran it), and so are the path of §4 step 5 before the restore (A51 and our 6.8.65
run of 2026-10-09) and a rollback with DSE's legacy TLS port and more than one upgraded node (A51); the list gains
section 1 item 7 on a cluster that already holds roles and data (the labs altered the keyspaces before any data), T2 in
one data center with 3aw's rule (not run), and scale in tens to hundreds of nodes (3ak). Section 1 item 7's repair is
`nodetool repair -full <keyspace>` on every node, as 8.4 proposed, with `system_auth` first (new in 1.1); its
replication factor is at least three per data center, a higher one kept (8.4 said three). Lines cited below are those of
`RUNBOOK.md` before 1.1.

*Owner decisions of 2026-10-09 (`plan/stages.md`, 3ap to 3at):* variant **(b)**: the revision waits for the next
two-DC round, Q51 (B1, the rollback's Paxos steps, and B2, internode TLS between data centers), and is applied in one
step once that round is reviewed, with what it shows (3ap: "wait for TLS checks, let's run them now"); `RUNBOOK.md`
keeps its limitation until then. The two rules this section proposed, a data center with a rolled-back node finished
first and no upgrade step while a data center is down, are decided (3ar: "yes"): their marks *(our proposal)* are
replaced by *(decision 3ar)* below. The `prefer_local` reconnection is lab only (3aq: "yes"): it stays in the "not
validated" list of 8.8. Which DSE nodes T2 restarts with `internode_encryption: dc` (A49 follow-up 4): only those that
show the rolled-back node `DN` at T2's check, typically the DSE nodes of the other data centers (decision 3at: "let's
restart the fewer number of nodes possible, because in theory it is less disruptive"); 8.6 has the text, which Q51
checks on DSE 6.9.26. The text below is still written as variant (a), with the *[(b)]* marks;
applying it means taking every *[(b)]* change with Q51's result.

*Q51's result (A51, reviewed 2026-10-09, `collect/REVIEW-ROUND3.md` A51):* B1 met (on two data centers of DSE 6.9.26,
steps 5 and 6 on the designed open rounds once, at the first rollback, then 47/47 checks; the second rollback on the
canaries' 90 open rounds; the later checks re-read the values); B2 met for `internode_encryption: dc` (`dc2`'s upgrade
with DSE's legacy port on, a rollback with it, one without it with T2; `dc2` then finished with the port off, not the
required setting). Not run: `all` across data centers on DSE 6.9 (section 6; only our DSE 6.8.65 run did it), `rack`
across data centers, the last node of a data center upgraded with the legacy port on under TLS, and the second data
center's upgrade and the flag drop with internode TLS. So the *[(b)]* changes below read "with or without internode TLS,
as validated" as: without internode TLS, or with `internode_encryption: dc`; with `all` or `rack` between data centers
and through the second data center's upgrade and the flag drop, "not validated" (8.8). Applying the revision so is the
owner's open question (A51 follow-up 1: the coordinator recommended "yes", not answered yet). T2 with several data
centers: 8.6 is updated with A51's finding. At the check, about 30 s after DSE's start, every node showed the
rolled-back node `DN`, the DSE node of its own data center and the upgraded node included; one restart was made, and the
others showed it `UN` at their turn; whether the restart was needed is not settled. Validated in addition: a DSE node
forwarding writes to upgraded nodes of its data center (A51's capture inside `dc2`), out of 8.8.

Section 5 listed what the revision changes; this section writes it out, so that it can be applied to `RUNBOOK.md` in one
step once the owner decides (`collect/REVIEW-ROUND3.md`, A49 §7 and follow-up 1). It rests on A49 (DSE 6.9.26, two data
centers of three nodes, without TLS), our 6.8.65 development run of 2026-10-08, decisions 3ai (`system_auth`,
`system_distributed` and `system_traces` on `NetworkTopologyStrategy` in every data center, required, with the repair
that must follow the `ALTER`), 3aj (one data center at a time; one node at a time stays) and 3ao (every DSE node
restarted after the last rollback with internode TLS on DSE 6.9), and the audit's items. Rules marked *(our proposal)*
were not in an owner decision when this section was written; decision 3ar has since confirmed the two rules (marked
*(decision 3ar)* now; the exception for a re-upgrade is marked *(our reading of decision 3ar)*). Two variants, by the
owner's answer to A49's follow-up 1: **(a)** applied now, for clusters without internode TLS, several data centers with
internode TLS being out of scope, and the rollback's `LOCAL_SERIAL` path not validated; **(b)** applied after the next
two-DC round has run the rollback's `LOCAL_SERIAL` path (B1) and internode TLS between data centers (B2), with what that
round shows. The text below is (a); the marks *[(b)]* say what changes for (b). Section and line numbers are those of
`RUNBOOK.md` at `0e9032703fd`.

**8.1 Header.**
* Version: append "; revised <date> for several data centers (stage 14: the collector's two-DC round A49 on DSE 6.9.26,
  our 6.8.65 development run, decisions 3ai and 3aj)".
* Status: unchanged ("Not for production", decision 3q).
* Build required, the whole cell: "An HCD 2.0 tarball of a build that includes the whole DSE 6 compatibility work as of
  2026-10-07 and, with several data centers, stage 14's first code round of 2026-10-08 (the forwarding fix, merged as
  `8d27131132`; section 1, "Build requirement"); a build with stage 12b's code round of 2026-10-08 also blocks a missing
  DSE legacy TLS port in the preflight (decision 3am); run on JDK 17 (section 1, "Build requirement")".
* Scope, the whole cell: "One or more data centers; several data centers only on DSE 6.9 (on DSE 6.8 they are not
  validated, decision 3k) and only without internode TLS (`internode_encryption: none` on every node; several data
  centers with internode TLS are out of scope in this version) *[(b): with or without internode TLS, as validated]*.
  Racks as tested: three racks of one node each (one data center); two data centers of three nodes, each with a rack
  of two nodes and a rack of one (with three replicas per data center, so the rack rule itself did not run). Clusters
  without encrypted (TDE) tables, and without a KMIP key provider."
* Validated: append "Several data centers, without internode TLS (A49, 2026-10-09, DSE 6.9.26, the collector's lab;
  and our DSE 6.8.65 lab, 2026-10-08, a development run with the same build line): two data centers of three nodes,
  `internode_compression: dc`, `system_auth`, `system_distributed`, `system_traces` and DSE's replicated keyspaces on
  `NetworkTopologyStrategy` with three replicas in each data center; the preflight aggregate by data center and rack;
  the full repair; one data center at a time, one node at a time, the seed last in each; writes at `EACH_QUORUM` and
  `ALL` and counter increments at `ALL` through every node, DSE ones included, with one data center fully upgraded and
  the other on DSE, then partly upgraded (the forwarding fix of the build requirement); a rollback of a node that is
  not a seed, with its data center's seed on HCD 2.0 and the other data center on DSE (section 4 without steps 5 and 6,
  and T0, T1 and T3 as a rehearsal); the flag drop, F3 data center by data center, F4; a client at `LOCAL_QUORUM` with
  conditional updates at `LOCAL_SERIAL` in each data center, through a data-center-aware policy: no failed request and
  no wrong read (56353 writes and reads and 13989 conditional updates in A49). DSE's `system.peers` and HCD 2.0's
  `system.peers_v2` agree on every node's data center, rack, host id and tokens through the mixed phase."
* Not validated, item by item: "Several data centers;" → the list of 8.8; "more than three nodes" → "more than three
  nodes in a data center or six in all"; "a rack with more than one node" → "the rack rule (racks of two nodes ran in
  A49, with three replicas per data center, so every node held every key)"; "internode TLS with more than two upgraded
  nodes, through the flag drop and between data centers" → "internode TLS with more than two upgraded nodes and through
  the flag drop" (between data centers it is out of scope, Scope) *[(b), with A51: "internode TLS with more than two
  upgraded nodes in a data center, `all` and `rack` between data centers on DSE 6.9, the last node of a data center
  upgraded with DSE's legacy port on, and the second data center's upgrade and the flag drop with internode TLS"; `dc`
  between data centers validated]*; "compression between data centers;" removed (A49, 6.8.65 run); "the preflight's
  blocking `INTERNODE_TLS` (decision 3am: unit tests only, no lab round has run a build with it yet)" → "the preflight's
  blocking `INTERNODE_TLS` (decision 3am: unit tests only; A49 ran a build with it, without internode TLS, where it does
  not act)"; "DSE's own rule for `internode_compression: dc` (Q43.03)" kept (no DSE-to-DSE capture with `dc` yet; A49
  ran `dc` across data centers without capturing the framing).

**8.2 "The procedure in brief".** In the last sentence of "What it is": "covers one data center and DSE core only" →
"covers one or more data centers (several only on DSE 6.9 and without internode TLS *[(b): as validated]*) and DSE core
only". Phase 3 gains, first: "With several data centers, one data center at a time, the seeds last in each (section 3,
"Order across data centers")."

**8.3 Section 0, the first bullet,** replaced by:

* **First version: not for production** (decision 3q). This version is for review by the upgrade owner's team and must
  not be used on a production cluster. It is validated on one data center with three racks of one node each, on DSE
  6.8.65 and 6.9.26, and on two data centers of three nodes, each with a rack of two and a rack of one, on DSE 6.9.26
  (and on our DSE 6.8.65 lab as a development run), without internode TLS (header). Several data centers on DSE 6.8 stay
  unvalidated (decision 3k): the procedure is the same. Several data centers with internode TLS are out of scope in this
  version *[(b): drop this sentence]*. With several data centers: `system_auth`, `system_distributed`, `system_traces`
  and DSE's replicated keyspaces must be on `NetworkTopologyStrategy` with replicas in every data center, and repaired,
  before the first node (section 1 item 7, decision 3ai); the upgrade goes one data center at a time (section 3,
  decision 3aj); the rollback's Paxos step (section 4 steps 5 and 6) has run in one data center only, where `SERIAL` and
  `LOCAL_SERIAL` use the same quorum *[(b): drop this clause]*. The validation at scale (the labs have three and six
  nodes) is deferred until cloud VMs are available (decision 3ak); racks of more than one node have not exercised the
  rack rule (A42 §1, A49). The preflight tool lists the nodes by data center and warns `TOPOLOGY_MISMATCH` when the
  reports record a node with more than one data center or rack (appendix A.11). Passages that apply only with several
  data centers and have not run in a lab are marked *(several data centers: not validated)*.

The TLS bullet's last paragraph, "Compression between data centers is not validated either, nor internode TLS between
data centers: stage 14 validates both." → "`internode_compression: dc` between data centers ran without TLS (A49, our
6.8.65 run); several data centers with internode TLS are out of scope in this version *[(b): validated as the round
shows]*."

**8.4 Section 1.**
* "Build requirement", a new bullet after the TLS one: "with several data centers, an upgraded node that forwards a DSE
  coordinator's write into its data center sends each target the message id DSE listed for it (stage 14's first code
  round, 2026-10-08; without it, writes coordinated by DSE that need more than one acknowledgement from a data center an
  upgraded node forwards into time out: `ALL`, `EACH_QUORUM`, `QUORUM` where the other data centers cannot make the
  quorum, counters with a DSE leader at those levels)". Its first sentence, "that includes the whole DSE 6 compatibility
  work as of 2026-10-07" → "that includes the whole DSE 6 compatibility work as of 2026-10-07 and, with several data
  centers, stage 14's first code round of 2026-10-08 (the forwarding fix below)".
* A new item, **7. Several data centers: the replication of the replicated system keyspaces** (decision 3ai; skip with
  one data center): "On a DSE node: `SELECT keyspace_name, replication FROM system_schema.keyspaces;`. Each of
  `system_auth`, `system_distributed`, `system_traces` and DSE's keyspaces replicated per data center (`dse_security`,
  `dse_leases`, `dse_perf`, and any other the cluster has that is on `SimpleStrategy` or `NetworkTopologyStrategy`;
  leave those on `EverywhereStrategy` or `LocalStrategy`) must be on `NetworkTopologyStrategy` with every data center
  listed, with three replicas, or as many as the data center has nodes if fewer. Otherwise, as DSE's own guidance for
  several data centers says, in this order: (1) the NodeSync flag is off on every table of these keyspaces (item 6,
  first part: DSE's repair skips a table whose flag is on); (2) `ALTER KEYSPACE <keyspace> WITH replication = {'class':
  'NetworkTopologyStrategy', '<dc1>': 3, '<dc2>': 3};` (every data center, its exact name from `nodetool status`), once
  per keyspace, through one DSE node; (3) at once, `nodetool repair -full <keyspace>` for each altered keyspace on every
  node of every data center, one node at a time, every command exiting 0: an `ALTER KEYSPACE` moves no data, and until
  this repair an authentication read can land on a new replica without the role; a failed command is run again, whole,
  on its node, with P1 on every node; (4) then the order of work goes on (item 0 at step 5). These are schema changes,
  so they come before item 0 (step 3b of the order of work). Why: the stage 9 startup check of an upgraded node reads
  `system_auth` at `LOCAL_QUORUM`, which with `SimpleStrategy` can find no replica in the node's data center (the node
  then refuses to start after the wait, section 3, "Starting an upgraded node while other replicas are down"); and F3
  repairs `system_distributed` per data center. In A49 the lab altered the keyspaces when it created the cluster and ran
  `nodetool repair -full <keyspace>` on every node right after; it copied nothing, there being no data yet and the
  NodeSync flags still on."
* Order of work: after step 3, "3b. Several data centers: item 7 (the `ALTER` and its repair; schema changes, so before
  item 0)"; after step 4, "4b. Several data centers: write down the order of the data centers (the operator's choice)
  and, in each, the nodes that are not seeds, then the seeds (section 3, "Order across data centers")". Item 0's
  "(after any schema change of item 6)" → "(after any schema change of items 6 and 7)".
* Item 0: append "With several data centers, run it on every node of every data center and aggregate all the reports
  together: the aggregate lists the nodes by data center and rack (`Reports read: <n>, in <m> data centers`); every
  data center and rack must be the one `nodetool status` shows, and no `TOPOLOGY_MISMATCH` may be left unexplained
  (appendix A.11)."
* Item 6 (the full repair): "every node in turn" → "every node of every data center in turn, one data center after the
  other (A49: `dc1`, then `dc2`)"; the time limit: "Plan the order and the pace of the nodes to fit" → "Plan the order
  and the pace of the nodes of every data center, one data center after the other (decision 3aj), to fit".

**8.5 Section 3.**
* A new paragraph at the top, **Order across data centers** (decision 3aj): "With several data centers, upgrade one data
  center at a time, in the order written down in section 1, one node at a time, the seeds of that data center last.
  Never upgrade a node of another data center while one is partly upgraded. After a rollback (section 4), the data
  center of the rolled-back node is finished first (the node upgraded again, or the data center's other upgraded nodes
  rolled back) *(decision 3ar)*; this takes precedence over the previous rule: the re-upgrade of a node rolled back in a
  data center already finished is allowed while another data center is partly upgraded, and nothing else is upgraded
  until it is done *(our reading of decision 3ar)*. Make no upgrade step while a data center is down or unreachable (its
  nodes `DN` in `nodetool status`): wait until every node of every data center is `UN`, then check the hints (below)
  *(decision 3ar)*. The lab upgraded `dc2`, then `dc1`; nothing depends on which goes first."
* P1, P2: "on every node" → "on every node of every data center"; P2: "in the mixed phase exactly two, one listing
  only DSE nodes (of any data center) and one listing only upgraded nodes". P3: "the same release on every DSE node"
  → "the same release on every DSE node of every data center". P7: "one line per DSE node" → "one line per DSE node of
  every data center".
* Step 7 (the gate): "table counts at ALL" → "table counts at `ALL` and at `LOCAL_QUORUM` through a node of each data
  center (all equal)"; "monitoring green" per data center. The counts at `ALL` stay (audit section 5 item 3 proposed
  replacing them): no upgrade step runs while a data center is down (above), so they are always possible at a gate, and
  they are the only count that reads every replica.
* "Starting an upgraded node while other replicas are down": the passage marked *(several data centers: not
  validated, stage 14)* (l. 932) is replaced by "With several data centers `system_auth` has replicas in every data
  center (section 1 item 7), so the check reads in the node's own data center: `nodetool compatstatus` shows `DSE access
  controls ignored : 0 (found by a LOCAL_QUORUM read)` (A49, every upgraded node)."
* "Seeds": "The labs list every node as a seed." (l. 937) → "The one-data-center labs list every node as a seed; the
  two-data-center lab has one seed per data center, the first node of each." The marked sentence (l. 946) becomes
  "With several data centers, the seeds of each data center go last in it (section 1). A49 rolled back a DSE node that
  is not a seed while its data center's seed ran HCD 2.0 and the other data center's seed ran DSE: it rejoined. A DSE
  node started while every seed of the cluster runs HCD 2.0 (possible only after the last seed's upgrade, for a node
  rolled back then) is not validated, as above."
* "Expected load": after the A44 sentence, "With two data centers (A49, DSE 6.9.26): each upgraded node counted about
  three pulls per DSE node of either data center at its start (15 with five DSE peers, down to 3 with one; node 4,
  `dc2`'s seed, 10 with three), and none afterwards." In the hints passage, after "until that DSE node is itself
  upgraded": "With several data centers upgraded one at a time, every DSE node of the data centers still on DSE holds
  such hints for every node of the data centers already upgraded, until it is upgraded itself (A49: the last DSE node,
  node 1, held five files, one per upgraded node, 18 to 21 KB and 187 to 221 hints each, at the lab's load); check the
  hints directory of the DSE nodes of every data center at each gate."
* Step 3 (the settings to carry), append: "With several data centers: each node keeps the data center and rack DSE
  recorded in its `nodes/local` (`cassandra-rackdc.properties` as DSE had it, `prefer_local` included); every node of
  every data center uses the same `ssl_storage_port` (and, out of scope here, the same `internode_encryption`); with
  `Ec2Snitch` or `Ec2MultiRegionSnitch`, `ec2_naming_scheme=legacy` and DSE's `dc_suffix`, and with
  `Ec2MultiRegionSnitch` the private and broadcast addresses as DSE had them *(several data centers: not validated)*."
* Step 6b: append "With several data centers, the same on DSE nodes of every data center (A49). `nodetool gossipinfo`
  on an upgraded node shows DSE's own states under this software's names for their ordinals: `X_11_PADDING` for
  `DSE_GOSSIP_STATE`, `X2` to `X7` for DSE's ports and schema compatibility version. DSE's `system.peers` keeps, for an
  upgraded node, the `server_id`, `jmx_port`, `storage_port_ssl` and `native_transport_port_ssl` it stored when the
  node ran DSE (they are no longer gossiped)."

**8.6 Section 4.**
* "Time limit": "every node in turn" → "every node of every data center in turn" in the repair after the last rollback.
* After the restore, before "What to expect in the logs": "With several data centers, finish the data center of the
  rolled-back node before any other node is upgraded (section 3, "Order across data centers") *(decision 3ar)*."
* "What to expect in the logs at DSE's start": append "A49 (DSE 6.9.26, two data centers, two upgraded peers in the
  node's data center, the other data center on DSE): two such lines."
* Steps 5, 6 and the end of the restore (l. 1088, 1129, 1139, 1176): the marks stay for B1, shortened to *(several data
  centers: not validated)* *[(b): removed, with the round's result]*.
* T2 (decision 3at, *[(b)]*: with Q51's result, A51 §3): replace "Otherwise restart every other DSE node" with
  "Otherwise, with one data center, restart every other DSE node", and after that sentence (it ends "including any that
  shows this node `UN` again by its turn") add the case of several data centers: "With several data centers, write down
  at the check every node's view of this node, by data center, upgraded nodes included. Then take each DSE node that
  showed it `DN` at the check, in turn, one of another data center first when there is one *(our proposal, A51 follow-up
  4)*: read its view again just before its turn, and restart it, behind the restart gate, only if it still shows this
  node `DN` (decision 3at). Any DSE node can be on the list, of any data center: with `internode_encryption: dc`, A51
  (DSE 6.9.26) found every node showing this node `DN` at the check, the DSE node of this node's own data center and the
  upgraded node included. After the first restart, of a DSE node of the other data center, the other DSE nodes showed it
  `UN` at their turn: one restart in all. Never restart an upgraded node in T2. An upgraded node that showed this node
  `DN` must show it `UN` by T3, within the 10 minutes; otherwise stop and report (in A51 it recovered without a
  restart)." (In A51 the first node restarted was first by the inventory's order, not by a choice.) The rule is what
  each node shows, never the theory, and the re-check at each turn, not the data center, keeps the restarts to the
  fewest. Whether the first restart is what freed the other nodes, or they would have shown `UN` anyway because the
  check, about 30 s after DSE's start, fell inside its gossip-settle window, is not settled (A51 §3; the logs are asked
  for, A51 follow-up 5). The "not validated" list (8.8) gets "T2 with several data centers beyond one run (A51)". If the
  owner answers that 3at's narrowing applies to one data center too (A51 follow-up 3), the same text replaces the
  one-data-center T2.
* "With internode TLS on DSE 6.9" and the restart after the last rollback (decision 3ao): unchanged; several data
  centers with internode TLS are out of scope (Scope) *[(b), with A51: in scope with `dc`; the restart after the last
  rollback with several data centers did not run (8.8)]*.

**8.7 Section 5 and the appendices.**
* F1: "P1 passes and there is one schema version" → "P1 passes on every node of every data center and there is one
  schema version".
* F2: append "With several data centers, the nodes of one data center, then the next (A49: `dc1`, then `dc2`). At the
  first start in `NONE` the schema version changes: HCD 2.0 makes then the additions to the replicated system keyspaces
  that `DSE_6` defers; for a few seconds the nodes can show several schema versions (A49's client saw three new ones
  within a second), then one."
* F3: "on each node in turn" → "on each node of every data center in turn, one data center after the other (A49: 3.9 to
  5.8 s per node for the keyspaces, 2.5 to 4.3 s for `system_distributed`)", and the same for its second "on each node".
* Appendix A.11: the dated note of 2026-10-08 on the aggregate by data center gains "seen on real reports in A49: six
  nodes in two data centers, no `TOPOLOGY_MISMATCH`".
* Appendix C, "Load balancing": the marked sentence (l. 1872) becomes "With several data centers: the drivers'
  data-center-aware policy with the local data center set, `LOCAL_QUORUM` and `LOCAL_SERIAL` in a data center being
  upgraded (not `LOCAL_ONE`: a read served by an upgraded node can miss the writes it missed while it switched, which
  the DSE nodes hold as hints until their own upgrade, section 3b "Expected load"). Writes at `EACH_QUORUM` and `ALL`
  through every node ran in A49; reads at `QUORUM` or `EACH_QUORUM`, and anything at `QUORUM`, are not validated
  *[(b), with A51: "single-row writes and reads at `QUORUM` and `EACH_QUORUM` and conditional updates at `SERIAL` ran
  in A51; reads beyond single rows and paging at those levels are not validated"]*. An
  upgraded node appears in DSE's `system.peers` with `dse_version` 6.8.1 (section 3b step 6b)."

**8.8 "Not validated", for several data centers** (the header's list and §0, each item also marked where it applies;
*[(b)]* with A51: remove the Paxos step and the DSE forwarder item below; add internode TLS `all` across data centers on
DSE 6.9 (two data centers: our DSE 6.8.65 run only), `rack` across data centers, the second data center's upgrade and
the flag drop with internode TLS, the restart of every DSE node after the last rollback (decision 3ao) with several data
centers, T2 with several data centers beyond one run, the cause of its recovery not settled, nor whether its check falls
inside DSE's start, the last node of a data center upgraded with DSE's legacy port on under TLS, placement on keyspaces
of replication factor 1 and 2, and the schema-pull counts per DSE node and reason (both from A49 §7); in the item on
`QUORUM` and `EACH_QUORUM`, "reads and paging" becomes "reads beyond single rows and paging", and "writes at `QUORUM`"
and "LWTs at `SERIAL`" are removed, since A51's canaries ran them): the rollback's Paxos step on several data centers
(section 4 steps 5 and 6: `--serial-consistency` per keyspace, the `LOCAL_SERIAL` reads through a node of the same data
center; B1) *[(b): removed]*; reads and paging at `QUORUM` and `EACH_QUORUM`, writes at `QUORUM`, LWTs at `SERIAL`,
logged batches and materialized views across data centers in a lab (the in-JVM tests of stage 14 cover them with HCD 1.2
for DSE; DSE's own deletions of old view entries in the other data centers are unverified); a DSE node forwarding a
write to an upgraded node of its data center (A49's checks did not record which forwarder took each write); the rack
rule (replica placement with a rack of more than one node); a DSE node started while every seed of the cluster runs HCD
2.0; `prefer_local` reconnection to a private address; `Ec2MultiRegionSnitch` across regions (the header's "EC2
snitches" item stays); a data center outage during the mixed phase (no upgrade step while it lasts); the hints held per
DSE node and the time per node at scale (more than six nodes); several data centers on DSE 6.8. (Not part of the cell:
several data centers with internode TLS are out of scope in (a), Scope.)

**8.9 The passages marked *(several data centers: not validated, stage 14)*, one by one** (lines of `RUNBOOK.md` at
`0e9032703fd`): l. 230 (§0, the marking rule): replaced by the last sentence of 8.3, the mark shortened to *(several
data centers: not validated)*; l. 932 (§3, `system_auth` on `SimpleStrategy`): replaced (8.5); l. 946 (§3, seeds):
replaced (8.5); l. 1088, 1129, 1139 and 1176 (§4 steps 5, 6 and the restore, the Paxos step): kept for B1, shortened
*[(b): removed]*; l. 1872 (appendix C): replaced (8.7).
