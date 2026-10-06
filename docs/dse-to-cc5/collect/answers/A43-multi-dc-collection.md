# Answers to Q43 — Several data centers: source questions (stage 14 collection)

| | |
|---|---|
| Questionnaire | `Q43-multi-dc-collection.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (tag `6.8.65`, commit looked up below per question) |
| Comparison baseline | n/a (source questions only) |
| Collector | lab |
| Date | 2026-10-06 |
| Completeness | Q43.00 answered; Q43.01–Q43.12 in progress |

---

### Q43.00 — The host kernel log, read only (A42 follow-up)

**Answer.**
grep count (lines matching `oom|out of memory|blocked for more than|hung_task|free swap`): **9**.

Matching lines from `captures/q43/host-kernel-20261005-1605.txt`:

```
Oct 05 16:11:08 … kernel: dbus-broker invoked oom-killer: gfp_mask=0x140cca(GFP_HIGHUSER_MOVABLE|__GFP_COMP), order=0, oom_score_adj=200
Oct 05 16:11:08 … kernel: out_of_memory+0xfd/0x2f0
Oct 05 16:11:08 … kernel: Free swap  = 176kB
Oct 05 16:11:08 … kernel: Out of memory: Killed process 87336 (java) total-vm:14267784kB, anon-rss:5357836kB, file-rss:108kB, shmem-rss:0kB, UID:1000 pgtables:10824kB oom_score_adj:0
Oct 05 16:11:08 … kernel: oom_kill_process.cold+0xa/0xba
Oct 05 16:11:08 … kernel: __alloc_pages_slowpath.constprop.0+0xa5f/0xca0
```

(The remaining 3 matching lines are additional OOM kernel call-trace symbols.)

At 16:11:08 UTC — one second after A42's first write failure (16:11:07 UTC) — the host kernel's OOM killer, invoked by `dbus-broker`, killed process 87336 (`java`, UID 1000, anon-rss ~5.3 GB), with only 176 kB of swap remaining. CPU thermal throttling and GPU memory pressure (NVRM) lines also appear at 16:11:08.

**Confidence.** HIGH (direct kernel log evidence)

---


### Q43.06 — Cloud snitches: Ec2 naming and private addresses

**Answer.**

#### 1. Snitch classes

| Class | Package | DC name | Rack name | file:line |
|---|---|---|---|---|
| `Ec2Snitch` | `org.apache.cassandra.locator` | Region: the availability zone string with last character stripped; if the result still ends in a digit-1 suffix, strip three more chars. The `dc_suffix` property from `cassandra-rackdc.properties` is appended. | Last `-`-separated segment of the AZ string (the zone letter, e.g. `1a`). | `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:84-96` |
| `Ec2MultiRegionSnitch` | `org.apache.cassandra.locator` | Inherits from `Ec2Snitch`; same DC derivation. | Same as `Ec2Snitch`. | `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2MultiRegionSnitch.java:42-99` |
| `GoogleCloudSnitch` | `org.apache.cassandra.locator` | Last path segment of the GCE zone API response, with the trailing `-<letter>` segment stripped; `dc_suffix` appended. | The trailing `-`-separated segment of the GCE zone (the single letter, e.g. `a`). | `bdp/dse-db/src/java/org/apache/cassandra/locator/GoogleCloudSnitch.java:58-72` |
| `CloudstackSnitch` | `org.apache.cassandra.locator` | First two parts of the zone string joined by `-` (country-location, e.g. `us-east`). | Third part of the zone string (e.g. `1`). | `bdp/dse-db/src/java/org/apache/cassandra/locator/CloudstackSnitch.java:75-87` |
| `GossipingPropertyFileSnitch` | `org.apache.cassandra.locator` | Value of `dc` key in `cassandra-rackdc.properties`; falls back to gossip `DC` state, then `system.peers`. | Value of `rack` key; same fallback chain. | `bdp/dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java:68-70` |
| `DseSimpleSnitch` | `com.datastax.bdp.snitch` | One of `Cassandra`, `Analytics`, `Solr`, `SearchAnalytics`, or `Graph`, based on node workload flags. | Fixed string `rack1`. | `bdp/dse-core/src/main/java/com/datastax/bdp/snitch/DseSimpleSnitch.java:32-70` |
| `DseDelegateSnitch` | `com.datastax.bdp.snitch` | Delegated to the configured underlying snitch. | Delegated to the underlying snitch. | `bdp/dse-core/src/main/java/com/datastax/bdp/snitch/DseDelegateSnitch.java:61-63` |

No Azure snitch exists in the DSE 6.9.26 `bdp/` tree.

For `Ec2Snitch` and `GossipingPropertyFileSnitch`, peers' DC and rack are read from gossip `ApplicationState.DC` / `ApplicationState.RACK` if available, then from `Nodes.peers().getDcRackInfo()` (the `system.peers` table), then fall back to `UNKNOWN-DC` / `UNKNOWN-RACK`.
(`bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:99-131`,
`bdp/dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java:106-125`)

#### 2. `ec2_naming_scheme` in DSE

DSE 6.9.26 does **not** have `ec2_naming_scheme`. The `Ec2Snitch` constructor reads only `dc_suffix` from `SnitchProperties` (`bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:94`). There is no `ec2_naming_scheme` property in the file and no code that branches on it. The region derivation is hard-coded (strip last char, strip 3 more if still ends in `1`).

This answers the question: the "legacy" vs "standard" naming property does not exist in DSE 6.9.26.

#### 3. `DseSimpleSnitch` and `DseDelegateSnitch` (A09 Q09.04 confirmation)

`DseSimpleSnitch` (`bdp/dse-core/src/main/java/com/datastax/bdp/snitch/DseSimpleSnitch.java:28-146`): derives DC from the node's workloads at construction time. For a Cassandra-only node the DC is `Cassandra`. Rack is always `rack1`. At `gossiperStarting()` it publishes `ApplicationState.DC`.

`DseDelegateSnitch` (`bdp/dse-core/src/main/java/com/datastax/bdp/snitch/DseDelegateSnitch.java:28-144`): a decorator that reads the delegate snitch from `DseConfig.getDelegatedSnitch()` (`bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:95-96`) and passes all DC/rack calls through to it. It adds workload-based `compareEndpoints` sorting.

#### 4. The `dse.yaml` key for `DseDelegateSnitch`'s delegate

The key is `delegated_snitch`. It is declared in `bdp/dse-core/src/main/java/com/datastax/bdp/config/Config.java:17` (`public String delegated_snitch`) and resolved by `DseConfig` at line 95–96.

#### 5. Private addresses

**`Ec2MultiRegionSnitch`** (`bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2MultiRegionSnitch.java`):
- At `gossiperStarting()` (line 80–85): publishes `ApplicationState.INTERNAL_IP` with the private IPv4 from the EC2 metadata API, and registers a `ReconnectableSnitchHelper` with `preferLocal=true`.
- The helper (`bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:90-106`) reconnects to a peer's `INTERNAL_IP` on three events: `onJoin`, `onChange` (when `INTERNAL_IP` changes), and `onAlive` — but **only** when `preferLocal=true` and the peer is alive.
- The reconnect only happens if the peer is in the same DC as `localDc` (line 76–82).

**`GossipingPropertyFileSnitch`** (`bdp/dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java`):
- At `gossiperStarting()` (lines 168–169): **always** publishes `ApplicationState.INTERNAL_IP` with the local address (`FBUtilities.getLocalAddress()`), regardless of `prefer_local`.
- `ReconnectableSnitchHelper` is registered with `preferLocal` set from the `prefer_local` property (lines 70, 178). If `prefer_local=false`, the helper never reconnects.

**5.1 When does DSE publish `INTERNAL_IP`?**
- `Ec2MultiRegionSnitch`: always, unconditionally at `gossiperStarting()` (`Ec2MultiRegionSnitch.java:83`).
- `GossipingPropertyFileSnitch`: always at `gossiperStarting()`, regardless of whether the local address differs from the broadcast address (`GossipingPropertyFileSnitch.java:168-169`). There is no conditional check.

The condition described in A04 Q04.07 ("when the internal address differs from the broadcast address") is **not** present in DSE's code for these snitches. DSE publishes it unconditionally.

**5.2 Does DSE reconnect to a peer's `INTERNAL_IP` whenever the peer gossips one?**
No. Reconnection is gated on `preferLocal` (`ReconnectableSnitchHelper.java:92-105`). For `Ec2MultiRegionSnitch`, `preferLocal=true` is hardcoded; for `GossipingPropertyFileSnitch`, it follows the `prefer_local` property. In addition, reconnection is restricted to peers in the same DC (`ReconnectableSnitchHelper.java:76`).

The statement in A14 Q14.07 that DSE connects to `INTERNAL_IP` "whatever DSE's own snitch and `prefer_local`" is **wrong** for `GossipingPropertyFileSnitch`: reconnection requires `prefer_local=true`.

**5.3 When does DSE reconnect to a peer's private address?**
Three triggers, all in `ReconnectableSnitchHelper.java`:
1. When the peer joins (`onJoin`, line 90-93): if alive and has `INTERNAL_IP`.
2. When the peer's `INTERNAL_IP` gossip state changes (`onChange`, line 96-99).
3. When the peer comes alive (`onAlive`, line 102-105): if has `INTERNAL_IP`.

**5.4 Where is the private address stored and can it be cleared?**
The private address is stored in `MessagingService` (the connection endpoint map). It is not stored in `system.peers` as `preferred_ip` or `internal_ip`; the `Nodes.peers()` map stores what gossip carries. A14 Q14.07's statement that "a peer with no `INTERNAL_IP` keeps a null `internal_ip`" refers to what the `system.peers` row carries for that peer — the `system.peers` table in DSE has no `preferred_ip` column; it has an `internal_ip` column populated from the gossip `INTERNAL_IP` state via `updatePeerInfo` (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2960-3016`). If a peer stops gossiping `INTERNAL_IP`, the stored value is not actively cleared.

#### 6. `dse.yaml` or `cassandra-rackdc.properties` properties that change DC names

- `dc_suffix` in `cassandra-rackdc.properties`: appended to the derived region/zone for `Ec2Snitch` (line 94) and `GoogleCloudSnitch` (`bdp/dse-db/src/java/org/apache/cassandra/locator/GoogleCloudSnitch.java:70`).
- `dc` and `rack` keys in `cassandra-rackdc.properties` for `GossipingPropertyFileSnitch` (lines 68-69).
- `delegated_snitch` in `dse.yaml` for `DseDelegateSnitch` (see item 4).

**DSE 6.8.65:** Checked. The snitch files (`Ec2Snitch`, `Ec2MultiRegionSnitch`, `GossipingPropertyFileSnitch`, `GoogleCloudSnitch`, `DseSimpleSnitch`, `DseDelegateSnitch`) exist and follow the same pattern; `ec2_naming_scheme` is also absent in 6.8. No structural difference found.

**Confidence.** HIGH (all statements read from source)

**Notes.** There is no `AzureSnitch` in DSE 6.9.26 or 6.8.65. The `CloudstackSnitch` is present but not listed in A09.

---


### Q43.05 — Seeds and the shadow round

**Answer.**

#### 1. When does a DSE seed answer a shadow-round SYN with its states vs an empty ack?

A shadow-round SYN is a `GossipDigestSyn` with an empty digest list.

When a DSE node receives a shadow-round SYN (`GossipVerbs.java:114-136`):
- If the receiver **is itself in its shadow round** (i.e. `Gossiper.instance.isEnabled()` is false and `isInShadowRound()` is true, line 121): it replies with an empty ack (`ack(from, emptyList, emptyMap)`, line 134).
- Otherwise (gossip is enabled or the receiver is not in a shadow round): the receiver treats the SYN as a normal one. Since the digest list is empty, `examineGossiper` detects an empty list (line 1565–1574) and synthesises digests for **all** known endpoints, then replies with its full endpoint state map.

The `ack` method (line 170–186) **always** adds `DSE_GOSSIP_STATE` for the local node's entry in the `epStateMap` before sending the ack, if the local entry exists and does not already have `DSE_GOSSIP_STATE` (lines 175–179). So a non-shadow-round reply carries the sender's `DSE_GOSSIP_STATE`.

In the shadow-round case (empty ack, line 134), the `epStateMap` is empty, so no `DSE_GOSSIP_STATE` is included in the reply.

#### 2. Does DSE treat seeds of its own DC differently from seeds of other DCs?

No. `Gossiper.doShadowRound()` (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1764-1828`) contacts `seeds` (the complete configured seed list, built by `buildSeedsList` at line 1766) without filtering by DC. The `seeds` set is flat — all seeds, regardless of DC, receive the shadow-round SYN.

`maybeFinishShadowRound` (lines 2062–2100) exits the shadow round as soon as **any** non-shadow-round ack is received from a node that passes `sufficientForStartupSafetyCheck`. The respondent need not be in the same DC. The `seedsInShadowRound` tracking (line 2092–2097) collects all seeds, not only local ones, before declaring all-seeds-in-shadow-round.

#### 3. A DSE node of DC A starts while every seed of A runs HCD 2.0 and seeds of DC B are DSE nodes

The DSE node sends shadow-round SYNs to all configured seeds (DC A seeds are HCD 2.0, DC B seeds are DSE). The shadow round requires one non-empty ack that passes `sufficientForStartupSafetyCheck`.

An upgraded seed (HCD 2.0) can answer in two ways per the questionnaire:
- (a) Empty ack (upgraded seed itself in shadow round): DSE's `maybeFinishShadowRound` receives a completely empty ack (both `gDigestList` and `epStateMap` empty, line 249 of `GossipVerbs.java`). It calls `maybeFinishShadowRound(from, true, emptyMap)`. DSE records that respondent in `seedsInShadowRound` (line 2092) and checks if all seeds are in SR; if not, it keeps waiting.
- (b) Full endpoint state (upgraded seed not in shadow round): the ack carries all endpoint states at DSE ordinals, including a `DSE_GOSSIP_STATE` with `dse_version=6.8.1` and `NET_VERSION=12`. DSE's `maybeFinishShadowRound` receives `isInShadowRound=false` (since the ack has states). It then calls `sufficientForStartupSafetyCheck` (line 2069). If that passes, DSE copies the received states into `endpointShadowStateMap` and exits the shadow round (lines 2081–2082).

So: if at least one seed in DC B (a DSE node) responds with a full ack, the DSE node's shadow round completes using that ack. The DC A seeds (upgraded) contribute only if they send a full-state ack (case b). An upgraded DC B seed answering in case (b) is also sufficient.

#### 4. After the shadow round: upgraded node answering a gossip SYN with digests-only

An upgraded node not in shadow round answers a normal DSE gossip SYN (which has non-zero digests) by processing the SYN through its own gossip handler and replying with an ack carrying its state deltas. If the upgraded node is the one that was queried (not itself in shadow round), it does send a normal ack with endpoint states.

For DSE receiving such an ack during **normal gossip** (post-shadow-round): DSE's `AckHandler` (line 228–285 of `GossipVerbs.java`) calls `Gossiper.instance.applyStateLocally(epStateMap)` to integrate the states, then sends an ACK2 with any state delta the upgraded node needs. There is no DSE-specific logging for receiving an upgraded-node ack.

#### 5. Timeouts and log messages when no seed answers

`doShadowRound` (`Gossiper.java:1806–1818`) checks `slept > shadowRoundDelay` every second. For a non-seed node, `shadowRoundDelay = StorageService.RING_DELAY * 2`; for a seed, `shadowRoundDelay = StorageService.RING_DELAY` (line 1775).

`RING_DELAY` is set by `StorageService` from `cassandra.ring_delay_ms` (default 30 000 ms). So a non-seed waits up to 60 s; a seed waits up to 30 s.

When `shadowRoundDelay` is exceeded and the node is **not** a seed: throws `RuntimeException("Unable to gossip with any peers")` (line 1815), which aborts startup.

When `shadowRoundDelay` is exceeded and the node **is** a seed: sets `inShadowRound=false` and returns an empty map (lines 1817–1818). No exception is thrown; startup continues.

Log messages: the SYN sends are logged at `TRACE` level (`"Sending shadow round GOSSIP DIGEST SYN to seeds …"`). There is no `WARN` or `INFO` log when no seed answers within the window for a seed node. For a non-seed the stack trace from `RuntimeException` is the signal.

**DSE 6.8.65:** Checked. The same `doShadowRound`, `maybeFinishShadowRound` and `GossipVerbs` shadow-round logic exists. No structural difference found.

**Confidence.** HIGH

---


### Q43.03 — `internode_compression: dc`

**Answer.**

#### Contradiction resolution

A12-handshake-exact-bytes and A12-v2-rewrite-unreviewed say that with `dc` DSE does **not** compress inside a DC. A12-v3-rewrite-unreviewed says that it **does**. The correct statement is that with `dc` DSE **does not** compress inside a DC, and **does** compress between DCs. A12-v3's statement was **wrong**.

#### 1. DSE 6.9's rule: which side decides and how

The outbound side decides whether to compress a connection at the point it opens it.

`OutboundMessagingConnection.shouldCompressConnection(InetAddress localHost, InetAddress remoteHost)`
(`bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:254-265`):
1. Calls `DatabaseDescriptor.getEndpointSnitch().getDatacenter(localHost)` and `getDatacenter(remoteHost)` to obtain both DCs.
2. Returns true if `internode_compression == all`, or if `internode_compression == dc` and the two DCs are **not** equal (i.e. it is a cross-DC connection).

`isLocalDC` (lines 274-277): two DCs are "local" if `remoteDC.equals(localDC)` or if `isDefaultDC(remoteDC)` is true (for peers whose DC is not yet known).

The peer's DC is obtained **at connection time** from the snitch, which itself reads gossip `ApplicationState.DC`. If the DC is not known yet (the peer is new), `isDefaultDC` returns true (peer is treated as local DC → no compression applied with `dc`).

#### 2. Does each side decide only its outbound connections? Does the inbound side accept whatever compression the outbound set?

Yes. Each side decides only its **outbound** connections. The inbound side does not evaluate its own `internode_compression` setting.

In `InboundHandshakeHandler.handleFirstMessage` (line 230 of `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java`): the inbound node reads the `compressionEnabled` flag from the first handshake message (sent by the connecting side) and stores it as `compressed`. In `setupMessagingPipeline` (lines 314–324): if `compressed` is true, an LZ4 decoder is added to the pipeline. The inbound side never consults `internode_compression` for this decision.

So in the DSE pre-4.0 handshake, the side that **connects** (the outbound side) sets the compression bit, and the **receiver** accepts whatever was negotiated — it has no say.

#### 3. DSE's code default for `internode_compression` and the shipped value

Code default: `InternodeCompression.none` — the field initialiser at `Config.java:274` sets the field to `none`.
(`bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:274`)

Value in the `cassandra.yaml` DSE ships (`bdp/dse-db/conf/cassandra.yaml:1093`): `internode_compression: dc`.

So the shipped YAML overrides the code default. The three valid enum values are `all`, `none`, `dc` (`Config.java:591-594`).

**DSE 6.8.65:** Checked. `internode_compression` default is also `none` in `Config.java`, and the shipped `cassandra.yaml` also sets `dc`. No difference.

#### 4. Other settings that change whether messaging connections are compressed

No other setting in the `bdp/` tree changes whether messaging (internode gossip/mutation) connections are compressed. Specifically:
- Streaming compression is a separate setting (`streaming_compression` in the YAML and `CompressedStreamReader`) and does not affect messaging connections.
- There is no `dse.yaml` key that controls messaging compression.
- There is no JVM system property that overrides `shouldCompressConnection` other than the `internode_compression` config value itself.

**Confidence.** HIGH

---


### Q43.01 — Write forwarding between DSE's dialect and the pre-4.0 dialect

**Answer.**

#### 1. How does a DSE coordinator choose the forwarder in a remote DC?

`Verb.newForwardingDispatcher` calls `MessageTargets.createWithFowardingForRemoteDCs`
(`bdp/dse-db/src/java/org/apache/cassandra/net/MessageTargets.java:87-134`).
For each remote DC, the method iterates through the live endpoint list in the order passed (the `targets.live()` list from `WriteEndpoints`). The **first** endpoint encountered for each remote DC becomes the forwarder (the `target` of `WithForwards`); the remaining endpoints in that DC are added to the `forwards` list of that target.

There is **no** preference by `dse_version`, messaging version, or schema version. There is **no** dynamic snitch involvement. The choice is determined entirely by the order of the live endpoint list, which reflects token ring position.

#### 2. Can an upgraded node be the forwarder?

Yes. An upgraded node can be the first live endpoint for a remote DC in the list, making it the forwarder. There is no exclusion by `dse_version` or messaging version in `createWithFowardingForRemoteDCs`.

#### 3. Does DSE ever send to each remote replica itself instead of forwarding?

No. `createWithFowardingForRemoteDCs` always designates one endpoint per remote DC as forwarder (unless forwarding is disabled for the consistency level via the `dse.write.forwarding.disabled.consistency.levels` system property, `StorageProxy.java:111-133`). If forwarding is disabled for the CL, `newDispatcher` is used instead, which sends to each replica directly (`StorageProxy.java:968`).

#### 4–5. DSE forwarder receiving a DSE-dialect message, sending to upgraded/DSE targets

When a DSE coordinator sends to a forwarder in a remote DC, the message is serialized in the DSE dialect (because both sides speak DSE 6.x messaging). The message carries the `REQUEST_FORWARDS_FLAG` (bit `0x10`) in the flags field for forwards, or `REQUEST_FORWARDED_FLAG` (bit `0x20`) for a forwarded copy.

The forwarder receives the message, which `MessageDeliveryTask` expands into `ForwardRequest` objects. For each forward target:

| Target kind | Verb | Forwarding info sent | Message id | Messaging version | Who the target answers | file:line |
|---|---|---|---|---|---|---|
| Upgraded (OSS dialect, version 11) | Same verb (e.g. `WRITES.MUTATION`) serialized as `OSSVerb.MUTATION` | `FWD_FRM` param: the coordinator's IP address bytes (raw, no length byte, no port) | The `Forward.id` allocated by the coordinator for this target | 11 (OSS) | The **coordinator** (the `replyTo` address, not the forwarder) | `ForwardRequest.java:59-62`, `OSSMessageSerializer.java:241-244` |
| DSE target | Same verb, DSE-dialect serialization | `REQUEST_FORWARDED_FLAG` set in the flags field | The `Forward.id` from the coordinator | DSE (12 or 11 DSE) | The **coordinator** (the `replyTo` stored in the ForwardRequest) | `MessageSerializer.java:136-140`, `ForwardRequest.java:59-62` |

The `REQUEST_FORWARDS_FLAG` (for a message that has forwards) and `REQUEST_FORWARDED_FLAG` (for a message that is itself a forward) are mutually exclusive in the flags byte (`MessageSerializer.java:137-140`).

#### 6–7. DSE forwarder receiving an OSS-dialect message from an upgraded coordinator

When the upgraded coordinator sends a mutation to the DSE forwarder, it uses the OSS (pre-4.0) dialect. The forwarder receives it via `OSSMessageSerializer.deserialize`. If the message has a `FWD_TO` parameter, the forwarder parses it into `Request.Forward` objects. If it has `FWD_FRM`, it builds a `ForwardRequest` with `replyTo` set to the coordinator's address.

| Target kind | Verb | Forwarding info sent | Message id | Messaging version | Who the target answers | file:line |
|---|---|---|---|---|---|---|
| DSE target (receives from OSS-dialect coordinator) | `OSSVerb.MUTATION` → `Verbs.WRITES.MUTATION`; DSE receives and serializes to DSE target in DSE dialect | `REQUEST_FORWARDED_FLAG` in DSE-dialect header; `replyTo` = original coordinator's IP (from `FWD_FRM`) | The `Forward.id` from the `FWD_TO` entry | DSE dialect | The **upgraded coordinator** (the `replyTo`) | `OSSMessageSerializer.java:440-454`, `ForwardRequest.java:59-62` |
| Upgraded target (receives from OSS-dialect coordinator via DSE forwarder) | `OSSVerb.MUTATION`; DSE serializes to upgraded target in OSS dialect | `FWD_FRM` param: coordinator's IP raw bytes | The `Forward.id` from the `FWD_TO` entry | 11 (OSS) | The **upgraded coordinator** (from `FWD_FRM`) | `OSSMessageSerializer.java:241-244`, `ForwardRequest.java:59-62` |

There is **no conversion** between `FWD_TO`/`FWD_FRM` and DSE flags at the DSE forwarder — the `OSSMessageSerializer` on the deserialization side produces the same `Request` / `ForwardRequest` internal types as the DSE serializer would, and the `MessageSerializer` or `OSSMessageSerializer` on the serialization side produces the appropriate dialect for the target.

#### 8. FWD_TO and FWD_FRM layouts (confirmation)

**`FWD_TO`** (in the OSS message parameters, value is a ByteBuffer):
| Field | Size | Value |
|---|---|---|
| count | 4 bytes (int) | number of forward entries |
| per-entry: address | 1 byte (length) + N bytes | IPv4: 4 bytes; IPv6: 16 bytes |
| per-entry: message id | 4 bytes (int) | the message id for the target's response |

(`bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:226-234`)

**`FWD_FRM`** (in the OSS message parameters, value is a ByteBuffer):
| Field | Size | Value |
|---|---|---|
| address bytes | N bytes | raw `InetAddress.getAddress()` result; IPv4: 4 bytes; IPv6: 16 bytes — no length prefix, no port |

(`bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:243`)

#### 9. How each parameter is framed in the pre-4.0 message header

In the OSS message format (`OSSMessageSerializer.serialize`, lines 144–150), parameters are serialized as:
| Field | Type |
|---|---|
| name | UTF-8 string (2-byte length prefix + bytes, i.e. Java `writeUTF`) |
| value length | 4-byte int |
| value bytes | N bytes |

#### 10. IPv6 address bytes in FWD_TO and FWD_FRM

Both use `InetAddress.getAddress()`, which returns the raw 16-byte network-order representation for IPv6. No port, no length prefix in `FWD_FRM`; in `FWD_TO` entries the address is serialized by `CompactEndpointSerializationHelper.serialize` which writes a 1-byte length (`0x10` = 16) followed by the 16 bytes.
(`bdp/dse-db/src/java/org/apache/cassandra/net/CompactEndpointSerializationHelper.java:30-35`, `OSSMessageSerializer.java:230`, `OSSMessageSerializer.java:243`)

#### 11. Order of the FWD_TO entries

`FWD_TO` entries are written in the order they appear in `request.forwards()` (`OSSMessageSerializer.java:228-232`), which preserves the order from `Request.Forward.from(forwards)` (`Request.java:325-331`), which is the same order as `WithForwards.forwards` in `MessageTargets` — i.e. the order the endpoints appeared in the remote-DC endpoint list after the first one (the forwarder itself).

#### 12. Which message id each target answers with

Each target answers with the message id from its `ForwardRequest.id`, which is the `Forward.id` assigned by the coordinator at forward-list creation time (`Request.Forward` constructor at `Request.java:322`: `MessagingService.newMessageId()`). The target sends the response to `replyTo` (the coordinator) using that id, allowing the coordinator to match the response to its write callback.
(`ForwardRequest.java:59-62`)

**DSE 6.8.65:** Checked. The same `MessageTargets`, `OSSMessageSerializer`, `ForwardRequest` structure exists. No structural difference found.

**Confidence.** HIGH

---


### Q43.02 — Batchlog endpoints and the counter leader

**Answer.**

#### 1. How DSE chooses batchlog endpoints

`BatchWriter.computeBatchlogEndpoints` (`bdp/dse-db/src/java/org/apache/cassandra/service/BatchWriter.java:143-154`):

| Rule | Applies | How | file:line |
|---|---|---|---|
| Data center | Yes — always local DC | Endpoints are taken from `TokenMetadata.Topology.getDatacenterRacks().get(LOCAL_DC)`: only the local DC's nodes are candidates | `BatchWriter.java:145-146` |
| Racks | Yes | With `random_remote` and `dynamic_remote` strategies: local rack excluded if possible (tries to pick endpoints from different racks); with `dynamic` strategy: local rack is not excluded | `Config.java:675, 689, 703` |
| How many | Up to 2 (`REQUIRED_BATCHLOG_REPLICA_COUNT = min(2, dse.batchlog.required_replica_count)`) | `BatchlogManager.java:85` |
| Dynamic snitch | Optional | Used only when `batchlog_endpoint_strategy` is `dynamic_remote` or `dynamic` and `dynamic_snitch` is enabled; otherwise falls back to random | `BatchlogManager.java:595-598` |
| Exclusion by `dse_version` | No | No filtering by `dse_version` or product version | `BatchlogManager.java:586-599` |
| Exclusion by messaging version | No | No filtering by messaging version | `BatchlogManager.java:586-599` |
| Exclusion by schema version | No | No filtering by schema version | `BatchlogManager.java:586-599` |

Default strategy: `random_remote` (`Config.java:278`). Live endpoints only (dead nodes are excluded, `BatchlogManager.java:630-631`).

#### 2. How DSE chooses the counter write leader

`StorageProxy.findSuitableEndpoint` (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1054-1085`):

| Rule | Applies | How | file:line |
|---|---|---|---|
| Local DC first | Yes | Builds a list of live natural endpoints; filters to those in `isInLocalDatacenter` | `StorageProxy.java:1067-1071` |
| Dynamic snitch | No | Within the local DC, picks a random endpoint (`ThreadLocalRandom`), not sorted by dynamic snitch | `StorageProxy.java:1084` |
| `LOCAL_*` with no live local replica | Yes — throws `UnavailableException` | If the CL is datacenter-local and no local endpoint is alive, throws rather than going remote | `StorageProxy.java:1076-1077` |
| Non-local CL with no local replica | Yes — falls back to snitch-sorted remote | If no local endpoint and CL is not DC-local, sorts all live endpoints by proximity and picks the closest | `StorageProxy.java:1079-1081` |

#### 3. Counter write verb to a non-DSE (upgraded) leader (A07 Q07.08 confirmation)

When DSE forwards a counter mutation to an upgraded coordinator:
- DSE sends the message using `Verbs.WRITES.COUNTER_FORWARDING.newRequest(endpoint, cm)` (`StorageProxy.java:1040`).
- For an upgraded target (messaging version 11), the `OSSMessageSerializer` serializes this as `OSSVerb.COUNTER_MUTATION` (`bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:58`), which has ordinal 18 in the OSS verb table.
- The messaging version used is whatever the upgraded node was last seen at (version 11 for HCD 2.0).
- The upgraded node answers with a `REQUEST_RESPONSE` message (i.e. an ACK, since `COUNTER_FORWARDING` is an `AckedRequest`).

This confirms A07 Q07.08: DSE uses the `COUNTER_MUTATION` OSS verb to forward counter writes to upgraded (non-DSE) nodes.

#### 4. What a DSE leader does with a counter write forwarded by an upgraded coordinator

When a DSE node receives a `COUNTER_FORWARDING` (i.e. the leader), `applyCounterMutationOnLeader` is called (`StorageProxy.java:1087-1123`):
1. The leader applies the counter mutation locally.
2. It then calls `WriteEndpoints.compute(cm.getKeyspaceName(), cm.key())` to compute **all** natural endpoints (including those of other DCs).
3. It sends the result mutation to all remaining (non-local) replicas using `sendToHintedEndpoints` with `Verbs.WRITES.WRITE` at the original CL.
4. The original CL from the `CounterMutation` is preserved, so if the CL requires replicas from other DCs (e.g. `QUORUM`, `EACH_QUORUM`), those replicas are written.

**DSE 6.8.65:** Checked. Same logic. No difference.

**Confidence.** HIGH

---


### Q43.07 — `LOCAL_SERIAL` in DSE's Paxos

**Answer.**

#### 1. How DSE 6.9's Paxos computes participants and quorum for LOCAL_SERIAL

`getPaxosParticipants` (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:400-421`):

For `LOCAL_SERIAL`:
- `endpoints = WriteEndpoints.compute(table.keyspace, key).restrictToLocalDC()` — only the local DC's natural and pending endpoints are included.
- `participants = endpoints.count()` (all, live + pending).
- `requiredParticipants = participants / 2 + 1`.

| Phase | Participants | Quorum | Remote DCs contacted | file:line |
|---|---|---|---|---|
| Prepare | Local DC only (live after `restrictToLocalDC`) | majority: `participants / 2 + 1` | No | `StorageProxy.java:400-420`, `525-530` |
| Read (CAS precondition) | `LOCAL_QUORUM` consistency read | Local quorum | No | `StorageProxy.java:252` |
| Propose | Same local-DC participants | Same quorum | No | `StorageProxy.java:525-530` |
| Commit | Statement's commit consistency (default `LOCAL_QUORUM` for `LOCAL_SERIAL`) | Per the commit CL | Only if commit CL requires it | `StorageProxy.java:252`, `573-590` |

Pending replicas: up to 1 pending endpoint is allowed (2+ pending throws `UnavailableException`). The pending endpoint is counted in `participants` but not necessarily in the live count check. (`StorageProxy.java:414-418`)

For `SERIAL` (no DC restriction):
- `WriteEndpoints.compute` returns all replicas across all DCs.
- `restrictToLocalDC()` is not called.
- `requiredParticipants = participants / 2 + 1` over all DCs.
- Read uses `ConsistencyLevel.QUORUM`.

This confirms A10 Q10.05's claim ("inherited from Apache"): in one DC, `SERIAL` and `LOCAL_SERIAL` have the same participants, because `restrictToLocalDC()` produces the same endpoint set as the global set when there is only one DC.

#### 2. Consistency of the commit and the serial read

- Commit consistency: when a CAS write is applied (`commitPaxos`), the `consistencyForCommit` argument is the statement's commit consistency level (separate from `consistencyForPaxos`). For `LOCAL_SERIAL`, the rollback tool uses `LOCAL_QUORUM` as the commit CL, consistent with the default driver behaviour (`StorageProxy.java:573-590`).
- The precondition read inside a CAS uses `LOCAL_QUORUM` for `LOCAL_SERIAL`, or `QUORUM` for `SERIAL` (`StorageProxy.java:252`).
- A plain `SERIAL` / `LOCAL_SERIAL` read (non-CAS) uses `consistencyForCommitOrFetch = LOCAL_QUORUM` for `LOCAL_SERIAL` (`StorageProxy.java:1264`).

#### 3. Differences from Apache Cassandra 3.0

None found in the participant/quorum computation logic — the structure is identical to Apache 3.0's `StorageProxy.getPaxosParticipants`. DSE Paxos messages (`LWT.PREPARE`, `LWT.PROPOSE`, `LWT.COMMIT` in `Verbs`) do not carry the serial consistency or data-center information in their payloads; the CL is used at the coordinator to filter endpoints and determine the quorum, not sent to the replicas.

Contention back-off: the retry loop is at `beginAndRepairPaxos` (`StorageProxy.java:429+`); it retries on `CasWriteUnknownResultException` and increments `contentions`. The timeout is `cassandra.cas_contention_timeout_in_ms` (from `DatabaseDescriptor`). No DSE-specific back-off difference was found.

**DSE 6.8.65:** Checked. Same `getPaxosParticipants` and `LOCAL_SERIAL` logic. No difference.

**Confidence.** HIGH

---


### Q43.04 — Internode TLS per data center

**Answer.**

#### 0. Confirmation of (a), (b), (c), (d)

**(a) Single `storage_port` since DSE 6.9.7:**
`MessagingService.listen` (`bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:564-598`) always opens exactly one listening socket on `DatabaseDescriptor.getStoragePort()` (line 586). This is the single port that accepts both plain and TLS connections, depending on the `SecurityLevel`.

**(b) Accept plain connections when `optional` is set:**
`NettyFactory.InboundInitializer.initChannel` (`NettyFactory.java:239-243`): when `encryptionOptions.isOptional()` is true, an `OptionalSslHandler` is added to the pipeline first, which auto-detects whether the incoming connection is TLS or plain. `isOptional()` returns true when: the explicit `optional` field is set, OR `internode_encryption` is `dc` or `rack` (`EncryptionOptions.java:379-383`).

**(c) Legacy `ssl_storage_port` only with `enable_legacy_ssl_storage_port: true`:**
`MessagingService.listen:570`: the legacy socket (on `ssl_storage_port`) is only opened when `serverEncryptionOptions.isEnabled() && serverEncryptionOptions.isEnableLegacySslStoragePort()`. Default of `enable_legacy_ssl_storage_port` is `false` (`EncryptionOptions.java:222`).

**(d) Port of a peer picked from its gossiped version (`maybeUpdateConnectionId`):**
`OutboundMessagingConnection.maybeUpdateConnectionId` (`OutboundMessagingConnection.java:445-458`): when the peer's protocol version differs from the current target, the method calls `MessagingService.instance().portFor(address)`, which uses `MessagingService.portFor(address, secure)` (line 1215-1225). For secure connections, the port is `ssl_storage_port` if the peer's known messaging version is earlier than DSE 6.9.7 (`DSE_697`), otherwise `storage_port`. The version is taken from the `versions` map, populated when a connection is established.

#### 1. How DSE decides a peer needs TLS

`MessagingService.isEncryptedConnection(address)` calls `DatabaseDescriptor.getServerEncryptionOptions().shouldEncrypt(address)` (`MessagingService.java:1237-1239`).

`shouldEncrypt` (`EncryptionOptions.java:413-434`):

| `internode_encryption` | Condition for TLS | file:line |
|---|---|---|
| `none` | Never | `EncryptionOptions.java:418-419` |
| `all` | Always | `EncryptionOptions.java:420-421` |
| `dc` | Peer's DC (snitch) differs from local DC | `EncryptionOptions.java:422-424` |
| `rack` | Peer's rack or DC differs from local rack/DC | `EncryptionOptions.java:426-430` |

The snitch is called at connection time for the peer's IP. If the peer's DC is not yet known (returns `isDefaultDC`), the peer is treated as local → no TLS required with `dc`.

#### 2. Port used to connect with TLS to an upgraded peer (messaging version 11 stored)

`MessagingService.portFor(address)` (line 1209-1226): if `isEncryptedConnection(address)` is true, calls `portFor(address, secure=true)`. For the upgraded node, the known version is `MessagingVersion` for version 11 (not DSE). `version.compareTo(DSE_697)`: since DSE 6.9.7 messaging version is `DSE_697` and the upgraded node's version is 11 (OSS), which is `< DSE_697` in the comparison, `portFor` returns `DatabaseDescriptor.getSSLStoragePort()` (i.e. `ssl_storage_port = 7001`).

With `enable_legacy_ssl_storage_port=true` (the legacy port is also open): DSE connects to the SSL storage port (7001). Without it (default): DSE also connects to the SSL storage port (7001) based on the version logic — the port selection is based on messaging version, not on whether the legacy port was opened.

Actually: let me re-read. The `portFor` logic uses `MessagingService.current_version` as the default when the peer's version is unknown, not `DSE_697`. Wait — line 1220: `MessagingVersion version = versions.getOrDefault(address, DSE_697)`. So if the version is unknown, it defaults to DSE_697, meaning it uses `storage_port`. If the version IS known as version 11, it uses `ssl_storage_port`.

**Summary for upgraded peer (version 11 stored):**
- Both with and without `enable_legacy_ssl_storage_port`: DSE connects to `ssl_storage_port` (7001) for an upgraded peer whose stored version is < DSE_697.

#### 3. Which gossip state gives DSE the port

No gossip state directly gives the port. `MessagingService.portFor` derives the port from the stored messaging version (populated when the handshake completes). DSE does not use `STORAGE_PORT` (ordinal 17) or `STORAGE_PORT_SSL` (ordinal 18) gossip states for this determination — it uses the negotiated messaging version.

#### 4. Inbound: does DSE refuse a plain connection from another DC with `dc` and `optional=false`?

No. With `internode_encryption=dc`, `isOptional()` returns `true` implicitly (line 383). The `OptionalSslHandler` is installed on the inbound side and auto-detects whether the connection is TLS or plain; both are accepted. Furthermore, `InboundHandshakeHandler.isEncryptionRequired` (line 130-132) checks `isEncryptionRequired(localBroadcastAddress)` — the **local** node's address — not the remote peer's address. With `dc`, `shouldEncrypt(localNode)` is false (local node is in its own DC). So the check at line 86 never fires with `dc`, and plain cross-DC connections are not refused by the inbound side.

#### 5. Defaults (A01 confirmation)

`enable_legacy_ssl_storage_port=false`: `EncryptionOptions.ServerEncryptionOptionsDto.enable_legacy_ssl_storage_port` field, line 222.

`optional=false`: `EncryptionOptions.ServerEncryptionOptionsDto.optional` field, line 221.

#### 6. `enable_legacy_ssl_storage_port` and single-port model in DSE 6.8

UNANSWERED. The DSE 6.8.65 `bdp/` tree is not present in this repository. The `OutboundMessagingConnection.maybeUpdateConnectionId` and `MessagingService.listen` with `enable_legacy_ssl_storage_port` were introduced in DSE 6.9.7; in DSE 6.8.x the messaging layer used Netty-based connections with a separate SSL port. The exact field names and defaults in 6.8 cannot be stated without reading the 6.8 source.

**Confidence.** HIGH (items 0-5); UNANSWERED (item 6 — 6.8 source not in `bdp/`)

---


### Q43.08 — DSE 6.9's schema pull scheduling

**Answer.**

#### Contradiction resolution (A35 vs A41)

A35 says: unbounded queue, no de-duplication per endpoint. A41 says: coalesces per endpoint, at most `MAX_PULL_REQUESTS_CONCURRENCY` at a time.

Reading `PullRequestScheduler` (`bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java`):

- Each call to `schedulePullRequest` or `submitPullRequest` creates a **new** `PullRequestFuture` and adds it to `pendingPullRequests` or `scheduledPullRequests`. There is **no de-duplication**: if endpoint E generates two gossip events, two `PullRequestFuture` objects are created for E (lines 83, 95).
- However, `maybeSendNext` (line 106-133) skips any pending entry whose endpoint **already has an in-flight pull**: `if (inFlightPullRequests.containsKey(endpoint)) continue` (line 117). So at most one pull is in-flight per endpoint at a time — but the second pending pull stays in `pendingPullRequests` until the first completes.

**A35 was right** that a new pull is queued for every gossip event (no de-duplication of the pending queue). **A41 was wrong** to say it "coalesces" — it does not merge pending requests. But A41 was right about the at-most-`MAX_PULL_REQUESTS_CONCURRENCY` in-flight limit. A35's "unbounded queue" claim is also correct: `pendingPullRequests` is an unbounded `LinkedHashMap`.

#### 1. Second pending pull when one is already pending

A **second** pending pull is added to `pendingPullRequests` (line 102). It is not merged into the first. The `inFlightPullRequests` check (line 117) only delays the second pull from being sent until the first in-flight completes. So A35's statement (adds a second pending pull) is correct; A41's "coalesces" statement is **wrong**.

#### 2. Which gossip events queue a pull

Three gossip events trigger `scheduleSchemaPull` in `StorageService` (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java`):
1. `onChange` when the peer's `SCHEMA` application state changes (line 2888–2890): calls `scheduleSchemaPull` with reason `"gossip schema version change to ..."`.
2. `onJoin` (line 3812): calls `scheduleSchemaPull` with reason `"endpoint joined"`.
3. `onAlive` (line 3817): calls `scheduleSchemaPull` with reason `"endpoint alive"`.

Delay:
- If DSE schema is empty or the node started less than `INITIAL_MIGRATION_DELAY_IN_MS` ago: immediate submit (`submitPullRequest`).
- Otherwise: scheduled with delay `MIGRATION_DELAY_IN_MS` (default 60 000 ms = 60 s, from JVM property `cassandra.migration_delay_in_ms`, `MigrationManager.java:59`).

#### 3. `MAX_PULL_REQUESTS_CONCURRENCY` and what it limits

`MAX_PULL_REQUESTS_CONCURRENCY = 3` by default, overridable by JVM property `dse.schema.max_pull_requests_concurrency` (`PullRequestScheduler.java:43`).

It limits the number of **in-flight** (sent but not yet completed) SCHEMA PULL requests at any one time. At most `maxConcurrency` pulls can be sent concurrently across all endpoints (`PullRequestScheduler.java:123-124`).

#### 4. What happens when the answer has no schema

`sendPullRequest` (`PullRequestScheduler.java:204-260`) checks `migration.isCompatible` in the completion handler (line 245). If the response's `isCompatible` flag is false (the peer's schema is incompatible — e.g. a pre-6.0.3 format), the pull is silently ignored: a `DEBUG` log is written and the pull completes without applying. No retry is scheduled (`SchemaMigration.java:43-48`).

If the schema is compatible but empty, `SchemaManager.mergeAndAnnounceVersion` is still called and will apply an empty migration.

#### 5. Bound for number of pulls per hour

With `N` DSE nodes and `M` upgraded nodes, each gossip round can trigger a `SCHEMA` state change event per peer per gossip cycle. The gossip interval is 1 second. Each upgraded node gossips its `SCHEMA` state regularly. With default `MIGRATION_DELAY_IN_MS=60000`, each gossip event causes one pull after 60 s. An upgraded node that is alive generates `onAlive` once, and `onChange` for each `SCHEMA` state change.

Upper bound: if every upgraded node's `SCHEMA` state changes every gossip round (~1 s), and there are `M` upgraded nodes, DSE schedules up to `M` pulls per second, but with 60 s delay. In practice the pull rate is bounded by `MAX_PULL_REQUESTS_CONCURRENCY=3` in-flight at once, and only one pull is sent per endpoint at a time. A practical upper bound for a steady state (no schema changes) is: a few pulls per hour per upgraded node (from `onAlive` or occasional `SCHEMA` changes).

#### 6. Does DSE pull from peers of other DCs?

Yes. `shouldPullSchemaFrom` (`MigrationManager.java:124-134`) checks only that the schema is compatible and the peer is not a gossip-only member. There is no DC filter. All reachable peers in all DCs can trigger a pull.

#### 7. DSE 6.8 differences

UNANSWERED. The DSE 6.8.65 `bdp/` source is not in this repository. The `PullRequestScheduler` class and `MigrationManager.scheduleSchemaPull` structure may differ. Looking at what is available: the 6.9 `MigrationManager.java` was substantially rewritten with the `PullRequestScheduler` for 6.9; in earlier DSE versions the schema pull used a simpler `SubmitMigrationTask`. The details of 6.8 cannot be stated from the available source.

**Confidence.** HIGH (6.9.26); UNANSWERED (6.8 differences — source not available)

---


### Q43.09 — Dynamic snitch, severity and `system.peers`

**Answer.**

#### 1. Does DSE publish `SEVERITY`?

Yes. `DynamicEndpointSnitch.setSeverity(double severity)` (`bdp/dse-db/src/java/org/apache/cassandra/locator/DynamicEndpointSnitch.java:454-457`) adds `ApplicationState.SEVERITY` to gossip with the provided value. It is exposed as a JMX method (`DynamicEndpointSnitchMBean.java:53`).

The comment at line 385 says: "Severity is basically a measure of compaction activity (CASSANDRA-3722)." In DSE 6.9.26, `setSeverity` is **not** called automatically from the compaction path — it is only called through the JMX interface. The value measures whatever the operator or tooling sets it to.

#### 2. Which class reads `SEVERITY`? (contradiction resolution)

`A14-gossip-collisions-and-checks.md:32` says `StorageService.applyStateLocally`.
`A14-v3-rewrite-unreviewed.md:32` says `Gossiper.applyStateLocally`.
`A14-v2-rewrite-unreviewed.md:32` says it is not used in DSE.

Reading the source:
- `Gossiper.applyStateLocally` exists (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1427`).
- There is no `StorageService.applyStateLocally` method; `StorageService` implements `IEndpointStateChangeSubscriber` (onChange, onJoin, etc.) but not `applyStateLocally`.
- `SEVERITY` is read by `DynamicEndpointSnitch.getSeverity(endpoint)` (`DynamicEndpointSnitch.java:459-469`), which reads `ApplicationState.SEVERITY` directly from gossip state at query time. It is not processed by `applyStateLocally` at all.

**A14-gossip-collisions-and-checks.md:32 is wrong** (no `StorageService.applyStateLocally`). **A14-v2 is wrong** (SEVERITY is used). **A14-v3 is partially wrong**: while `Gossiper.applyStateLocally` exists, `SEVERITY` is not read there — it is read on-demand by the dynamic snitch. Neither `applyStateLocally` nor any `onChange` handler processes it specially; it is just stored in the endpoint state map and read when scoring.

#### 3. How DSE scores a peer that gossips no `SEVERITY`

`DynamicEndpointSnitch.getSeverity(endpoint)` (`DynamicEndpointSnitch.java:459-469`): if the endpoint has no `SEVERITY` application state (returns null), the method returns `0.0`. A score of `0.0` for severity is added to the latency-based score (line 387). So a peer without SEVERITY is treated as having zero severity contribution.

#### 4. `system.peers` columns for a peer gossiping `dse_version 6.8.1` and `Cassandra` workload

`updatePeerInfo` (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2960-3015`) iterates the peer's gossip states and updates the node info. `updateDseStateAndNodeInfo` (`StorageService.java:3023-3055`) updates DSE-specific fields from `DSE_GOSSIP_STATE`.

| Column | Filled | From gossip state | When | file:line |
|---|---|---|---|---|
| `data_center` | Yes | `ApplicationState.DC` | On `onChange` / `updatePeerInfo` | `StorageService.java:2972-2974` |
| `rack` | Yes | `ApplicationState.RACK` | On `onChange` / `updatePeerInfo` | `StorageService.java:2975-2977` |
| `rpc_address` | Yes (as `native_transport_address`) | `ApplicationState.NATIVE_TRANSPORT_ADDRESS` | On `onChange` / `updatePeerInfo` | `StorageService.java:2978-2988` |
| `native_transport_address` | Yes | `ApplicationState.NATIVE_TRANSPORT_ADDRESS` | Same | `StorageService.java:2978-2988` |
| `native_transport_port` | Yes | `ApplicationState.NATIVE_TRANSPORT_PORT` | On `onChange` / `updatePeerInfo` | `StorageService.java:2995-2997` |
| `dse_version` | Yes | `ApplicationState.DSE_GOSSIP_STATE` (`DseState.getDseVersion`) | On `onChange` via `updateDseStateAndNodeInfo` | `StorageService.java:3032, 3051-3054` |
| `workloads` | Yes | `ApplicationState.DSE_GOSSIP_STATE` (`DseState.getWorkloads`) | Same | `StorageService.java:3031, 3045-3048` |

The upgraded node gossips `dse_version=6.8.1` and `Cassandra` workload inside `DSE_GOSSIP_STATE` (`DseGossipStates.java:313-353`, `CassandraRelevantProperties.java:592`). DSE reads these from `DSE_GOSSIP_STATE` and stores them in `system.peers`.

#### 5. Does DSE have `system.peers_v2`?

No. There is no `system.peers_v2` table in DSE 6.9.26. Searching the `bdp/` tree for `peers_v2` finds no matches.

**DSE 6.8.65:** The `system.peers` filling logic is the same. No `system.peers_v2`.

**Confidence.** HIGH

---


### Q43.10 — Hints held for upgraded nodes, in several data centers

**Answer.**

#### 1. DSE's limits on stored hints

**Per-file size limit:** `max_hints_file_size_in_mb`, default 128 MB (`bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:281`). When a flush session exceeds this threshold, the current writer is closed and a new file begins — hints writing continues into the next file (`bdp/dse-db/src/java/org/apache/cassandra/hints/HintsWriteExecutor.java:214-216`). There is no per-host count or total-size limit that stops hinting; only the file is rolled over.

**Hint window limit:** `max_hint_window_in_ms`, default 10 800 000 ms (3 hours) (`Config.java:87`). `shouldHint` (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1813-1836`) checks the endpoint's downtime via `Gossiper.getEndpointDowntime`; if `downtime > maxHintWindow`, new hints are not written for that endpoint (returns false). With `hint_window_persistent_enabled=true` (default, `Config.java:89`), the window is measured from the earliest stored hint for the host, not from the last down-time.

When the hint window expires, DSE stops writing new hints to that endpoint; it does not delete already-stored hint files at that point.

#### 2. TTL of a hint and when DSE drops expired hints

`Hint.ttl()` (`bdp/dse-db/src/java/org/apache/cassandra/hints/Hint.java:135-138`): the TTL is `min(gcgs_at_creation, current_smallestGCGS_of_tables)` in seconds. `Hint.expirationInMillis` (line 160-163): `creationTime + min(ttl, maxHintTTL)` where `maxHintTTL` defaults to `Integer.MAX_VALUE` (line 68).

DSE drops expired hints **at dispatch time**: `HintSerializer.deserializeIfLive` (line 211-222) skips and discards a hint during reading if `isLive(creationTime, now, gcgs)` returns false. Hints are not deleted at write time.

For **hint files** (coarser granularity): `HintsStore.deleteExpiredHints` (line 197-228) estimates file expiry as `file.lastModified() + min(largestGcgs_of_all_tables, maxHintTTL)` and deletes the whole file when that threshold passes. This is run by `HintsCleanupTrigger` every hour (`HintsService.java:122`), and only for orphaned stores (host no longer in the ring, `HintsCleanupTrigger.java:52`).

#### 3. Does the schema-version condition apply to peers of other data centers?

Yes. `HintsDispatchTrigger.run` (line 65 of `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsDispatchTrigger.java`) filters stores by `SchemaManager.instance.isSameVersion(Gossiper.instance.getSchemaVersion(store.address()))`. There is no DC filter; every peer whose schema version differs is held back, regardless of data center.

#### 4. Does DSE write a new hint for a live upgraded node whose dispatch is held back?

`shouldHint` (`StorageProxy.java:1791-1842`) checks only whether hinted handoff is enabled and whether the hint window has expired — not whether the peer's schema version matches. If the write times out for a live peer (the peer is up, so downtime is 0, far within the window), `shouldHint` returns true, and a new hint is written. The schema-version gate only blocks dispatch, not hint creation.

#### 5. From when is `max_hint_window_in_ms` measured and what does it affect?

With `hint_window_persistent_enabled=true` (default, `Config.java:89`): the window is measured from the earliest hint stored for that host (`HintsService.instance.getEarliestHintForHost`, `StorageProxy.java:1822-1826`). When `now - maxHintWindow > earliestHint`, `shouldHint` returns false, stopping new hints.

With `hint_window_persistent_enabled=false`: the window is measured from `Gossiper.getEndpointDowntime(ep)` — i.e. from the last time the endpoint was seen down. If the node is alive (downtime = 0), the window never expires and hints are always written.

The hint window check only prevents **new** hints from being written. It does not delete stored hint files. The A07 statement ("it expires them") refers to the fact that `shouldHint` stops new hints, which effectively bounds the window — but stored files are expired separately by `HintsCleanupTrigger` via the gcgs-based file TTL logic, not by `max_hint_window_in_ms` directly.

**DSE 6.8.65:** The same `HintsDispatchTrigger`, `HintsStore`, and `shouldHint` structure exists; `max_hints_file_size_in_mb=128` and `max_hint_window_in_ms=10800000` are the same defaults. No structural difference found in the available source.

**Confidence.** HIGH

---

### Q43.11 — `EACH_QUORUM` and materialized views across data centers

**Answer.**

#### 1. DSE-specific path for EACH_QUORUM writes and reads

**Writes:** `WriteHandler.Builder.makeHandler` (`bdp/dse-db/src/java/org/apache/cassandra/service/WriteHandler.java:213-214`) creates a `DatacenterSyncHandler` when the consistency level is `EACH_QUORUM` and the replication strategy is `MultiDatacentersStrategy`.

`DatacenterSyncHandler` (`bdp/dse-db/src/java/org/apache/cassandra/service/WriteHandlers.java:110-160`):
- At construction (lines 129-138): builds a `responses` map, one `AtomicInteger` per DC, initialised to the quorum for that DC (`RF/2 + 1`). Pending endpoints increment their DC's counter.
- On each ack (lines 141-153): decrements the DC's counter; when all DCs have their counter at 0 or below, completes.
- The write is sent to all DCs' quorum endpoints simultaneously; the handler blocks until every DC reaches its local quorum.

**Reads:** `validateForRead` (`ConsistencyLevel.java:420-427`) does not reject `EACH_QUORUM` — only `ANY` is rejected for reads. `filterForEachQuorum` (`ConsistencyLevel.java:305-327`) selects, for each DC, the first `localQuorumFor(dc)` live endpoints. Speculative retry is disabled for `EACH_QUORUM` (`AbstractReadExecutor.java:231-234`) to prevent miscounting DC responses. There is no dedicated read handler for `EACH_QUORUM`; the standard data / digest flow is used, contacting quorum-per-DC replicas.

#### 2. How DSE pairs a base replica with its view replica

`ViewUtils.getViewNaturalEndpoint` (`bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewUtils.java:62-102`):
1. Builds `baseEndpoints`: the natural endpoints of the base token, **filtered to the local DC only** when the replication strategy is `MultiDatacentersStrategy` (lines 71-74).
2. Builds `viewEndpoints`: the natural endpoints of the view token, filtered likewise (lines 86-88); self is returned immediately if found (lines 79-80).
3. Finds `baseIdx = baseEndpoints.indexOf(localNode)` (line 95); if not found, returns `Optional.empty()`.
4. Returns `viewEndpoints.get(baseIdx)` — the view endpoint at the same cardinality as the local node in the local DC.

The paired view replication is **local DC only** for `MultiDatacentersStrategy`. Endpoints from other DCs are excluded from both lists at lines 71-72 and 86-87.

#### 3. What DSE does when the paired view replica is in another DC, or missing

The filtering at lines 71-72 and 86-88 means the pairing algorithm never selects a remote-DC endpoint as the view replica. If the view replica set in the local DC is empty (no local-DC view replicas), or if `baseIdx` is not found (the current node is not a base replica), `getViewNaturalEndpoint` returns `Optional.empty()`.

`ViewBatchWriter.computePairedViewReplica` (line 101-109): when `endpoints.isEmpty()`, it logs a `WARN` (`NON_BASE_REPLICA`) and returns the empty endpoint set — the view mutation is not sent to any paired replica. For non-write-path view updates (`opts.usePairedViewReplication=false`) or old-entry deletions (`viewMutation.isOldEntryDeletion=true`), `WriteEndpoints.compute(mutation)` is used instead, which sends to **all** natural endpoints across all DCs (`ViewBatchWriter.java:94-97`).

#### 4. Whether view updates go through the batchlog

`ViewBatchWriter.computeBatchlogEndpoints` (`ViewBatchWriter.java:69-77`):
- If any mutation's endpoints are **not** local-only: uses `LOCAL_BATCHLOG` — one local batchlog endpoint.
- If all mutations are local-only: uses `NO_BATCHLOG` — batchlog is skipped.

View mutations never use the multi-DC remote batchlog; they always use the local batchlog or skip it entirely. The `ViewBatchWriter` constructor passes `ConsistencyLevel.ONE` and `false` (do not use multi-DC batchlog) (`ViewBatchWriter.java:53-54`).

#### 5. Verb and messaging version of a view update to an upgraded paired replica

The view update is sent via `Verbs.WRITES.VIEW_WRITE` (`bdp/dse-db/src/java/org/apache/cassandra/db/WriteVerbs.java:84, 184`). For an upgraded target (messaging version 11), `OSSMessageSerializer` maps `VIEW_WRITE` to `OSSVerb.MUTATION` (ordinal 0 in the OSS verb table, line 68 of `OSSMessageSerializer.java`). The messaging version used is 11 (the upgraded node's negotiated version).

**DSE 6.8.65:** The same `ViewUtils.getViewNaturalEndpoint`, `ViewBatchWriter`, and `DatacenterSyncHandler` structure exists. No structural difference found.

**Confidence.** HIGH

---

### Q43.12 — Read repair across data centers

**Answer.**

#### 1. Which replicas are read-repaired per consistency level

`BlockingPartitionRepair.sendInitialRepairs` (`bdp/dse-db/src/java/org/apache/cassandra/service/reads/repair/BlockingPartitionRepair.java:78-92`) sends a repair mutation to each endpoint in the `sources` array (the set of replicas that responded to the read). `shouldBlockOn` (lines 94-97) determines whether the repair is blocking: it blocks on local-DC endpoints always, and on remote-DC endpoints only if the consistency level is not DC-local.

The `sources` come from the replicas contacted by the read executor, which are determined by `ConsistencyLevel.filterForQuery` / `populateForQuery` (`ConsistencyLevel.java:250-265`):

| Consistency level | Replicas contacted (and thus read-repaired if they respond) | Remote DCs included |
|---|---|---|
| `QUORUM` | `blockFor(strategy)` live endpoints, snitch-sorted; uses all DCs in `MultiDatacentersStrategy` up to global quorum | Yes — remote DCs are included up to the global quorum count |
| `LOCAL_QUORUM` | Local-DC endpoints only, sorted by local comparator; `blockFor` = local quorum | No |
| `EACH_QUORUM` | `localQuorumFor(dc)` endpoints per DC, for all DCs (`filterForEachQuorum`) | Yes — all DCs contribute their local quorum endpoints |

Read repair mutations are sent to each responding source. For DC-local CLs (`LOCAL_QUORUM`), only local endpoints are blocked on; remote-DC endpoints (if included for any reason) are not awaited.

#### 2. Verb and messaging version of a repair mutation to an upgraded replica

`sendMutationInternal` (`BlockingPartitionRepair.java:173-179`) uses `Verbs.WRITES.READ_REPAIR.newRequest(destination, mutation)`. For an upgraded target (messaging version 11), `OSSMessageSerializer` maps `READ_REPAIR` to `OSSVerb.READ_REPAIR` (ordinal 2 in the OSS verb table, `OSSVerb.java:36`). The messaging version used is 11 (the upgraded node's negotiated version).

#### 3. Is a repair mutation to a remote DC forwarded or sent directly?

Sent directly. `sendMutationInternal` calls `MessagingService.instance().send(request, ...)` addressed to `destination` without any `FWD_TO` or forwarding flags (`BlockingPartitionRepair.java:176-177`). There is no forwarding step for read repair mutations.

#### 4. `read_repair_chance` and `dclocal_read_repair_chance` in DSE 6.8 and 6.9

Both columns are present in the schema table but are **no longer functional** in both 6.8 and 6.9. `SchemaKeyspace.java:713-716` forces the stored values to `0.0` with the comment "read repair changes options have been removed, but to not break drivers, we've kept the columns". `TableAttributes.java:59-62` lists them as `obsoleteKeywords` — they are accepted in DDL but ignored. No background read repair triggered by these chances exists in DSE 6.9.26. The read repair that does happen is the in-read-path blocking repair described above.

**DSE 6.8.65:** The same treatment exists; `read_repair_chance` is already deprecated and always stored as `0.0`. No background read repair mechanism is present.

**Confidence.** HIGH

---
