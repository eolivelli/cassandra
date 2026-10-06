# Answers to Q45 — A43 follow-ups: source questions (stage 14 collection)

| | |
|---|---|
| Questionnaire | `Q45-a43-follow-ups.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (tag `6.8.65`, commit `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`) |
| Comparison baseline | n/a (source questions only) |
| Collector | bob |
| Date | 2026-10-06 |
| Completeness | IN PROGRESS |

---

### Q45.0

In `A43-v2-multi-dc-collection.md`.

---

### Q45.1 — The DSE 6.8.65 source

**Item 0.** While writing A43 I did not open a DSE 6.8.65 source tree. The A43 header says "6.8.65 tree is not present in this repository". The ten "Checked, no difference" statements in A43 were not read from the 6.8.65 source; they were inferred.

**Item 1.** The clone exists at `$HOME/dev/bdp`.
```
OK
```

**Item 2.** After `git -C $HOME/dev/bdp fetch --all --tags`:
```
git -C $HOME/dev/bdp tag -l '*6.8.65*'
```
```
6.8.65
6.8.65-rc1
6.8.65-rc2
```
```
git -C $HOME/dev/bdp branch -a | grep -E '6\.8'
```
(remote branches listed; includes `remotes/origin/6.8.65-rel`)

Tag picked: `6.8.65`.

**Item 3.** Worktree added at `$HOME/dev/bdp-6.8.65` with:
```
T=6.8.65
git -C $HOME/dev/bdp worktree add --detach $HOME/dev/bdp-6.8.65 "$T"
cat $HOME/dev/bdp-6.8.65/VERSION.txt
git -C $HOME/dev/bdp-6.8.65 log -1 --format='%H %cd'
```
```
6.8.65
4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5 Fri Jul 17 15:46:06 2026 +0200
```
Tag: `6.8.65`. Commit: `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`, date: `Fri Jul 17 15:46:06 2026 +0200`. `VERSION.txt` prints `6.8.65`.

**Item 4.**

| # | A43 line | A43 section and statement | 6.8.65 | What differs (one sentence; empty if same) | 6.8.65 file:line |
|---|---|---|---|---|---|
| 1 | 115 | Q43.06: the snitch classes; no `ec2_naming_scheme` | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:80-96` |
| 2 | 119 | Q43.06 Notes: no Azure snitch | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/locator/` (no Azure snitch file) |
| 3 | 174 | Q43.05: the shadow round | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1740-1818` |
| 4 | 219 | Q43.03: `internode_compression` code default `none`, shipped `cassandra.yaml` `dc` | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/config/Config.java:274`, `bdp-6.8.65/dse-db/conf/cassandra.yaml:1073` |
| 5 | 318 | Q43.01: write forwarding | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/net/MessageTargets.java:87` |
| 6 | 374 | Q43.02: batchlog endpoints, counter leader | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:85`, `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1054` |
| 7 | 423 | Q43.07: `LOCAL_SERIAL` participants | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:400-421` |
| 8 | 605 | Q43.09: the `system.peers` columns; no `peers_v2` | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2952-3015` |
| 9 | 648 | Q43.10: hint file size 128 MB, window 3 h | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/config/Config.java:87,281` |
| 10 | 642 (a 6.9.26 fact) | Q43.10.5: `hint_window_persistent_enabled` exists, default true | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/config/Config.java:89` |
| 11 | 697 | Q43.11: view pairing, `DatacenterSyncHandler` | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/service/WriteHandler.java:214`, `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/db/view/ViewUtils.java:62` |
| 12 | 731, 733 | Q43.12.4: `read_repair_chance` stored as 0 | same | | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:707-710` |

**Item 5.** Q43.04.6 from the 6.8.65 tree.

The field `enable_legacy_ssl_storage_port` does not exist in the 6.8.65 `EncryptionOptions` class. The 6.8.65 `MessagingService.listen` method opens sockets based solely on the `internode_encryption` setting: one TLS socket on `ssl_storage_port` when encryption is not `none`, and one plain socket on `storage_port` when encryption is not `all`. There is no separate `enable_legacy_ssl_storage_port` flag.

| item | answer | 6.8.65 file:line |
|---|---|---|
| (a) `enable_legacy_ssl_storage_port` exists and its default | does not exist in 6.8.65 | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java` (field absent) |
| (b) ports DSE 6.8.65 listens on with `internode_encryption: all` and defaults | `ssl_storage_port` only | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:556-565` |
| (c) port DSE 6.8.65 connects to with TLS for a peer with stored version 11 | `ssl_storage_port` (the only TLS port, returned by `portFor(true)`) | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1166-1169` |

**Item 6.** Q43.08.7 from the 6.8.65 tree.

The `PullRequestScheduler` class exists in 6.8.65. The limit and the three triggering events are the same as 6.9.26.

| item | answer | 6.8.65 file:line |
|---|---|---|
| (a) schema pull class (is it `PullRequestScheduler`?) | yes, `PullRequestScheduler` | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:1` |
| (b) limit of in-flight pulls and its value | `MAX_PULL_REQUESTS_CONCURRENCY`, default 3, settable by JVM property `dse.schema.max_pull_requests_concurrency` | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:43` |
| (c) gossip events that queue a pull, and the delay | `onChange` on `SCHEMA` state change, `onJoin`, `onAlive`; delay `MIGRATION_DELAY_IN_MS` (60 s) unless bootstrapping | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2882,3804,3809` |

**Confidence.** HIGH

---

### Q45.2 — The TLS port towards an upgraded node

1. Table of port DSE uses for TLS, one row per case:

| case | port DSE connects to | file:line |
|---|---|---|
| (a) TLS, no version stored yet for the peer | `storage_port` (default version is `DSE_697`, which is `>= DSE_697`, so `storage_port` is chosen) | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1220-1225` |
| (b) TLS, stored version 11 | `ssl_storage_port` (version 11 is `< DSE_697`) | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225` |
| (c) TLS, stored version a DSE 6.8 one | `ssl_storage_port` (any DSE 6.8 messaging version is `< DSE_697`) | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225` |
| (d) TLS, stored version DSE 6.9.7 or later | `storage_port` (version `>= DSE_697`) | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225` |
| (e) no TLS | `storage_port` | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1218` |

2. `enable_legacy_ssl_storage_port` does not change any row of the port selection table. It only controls whether DSE opens an additional listening socket on `ssl_storage_port` for inbound connections; it is not read by `portFor`. yes/no: **no**. `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:564-595` (the inbound `listen` method checks this flag; `portFor` does not).

3. Places that write the stored version:

| file:line | method | when |
|---|---|---|
| `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304` | `handleFirstMessage` | at the completion of the inbound handshake |
| `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:544` | completion of the outbound connect future | at the completion of the outbound handshake |
| `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2933-2944` | `updateNetVersion` (called from `onChange` for `NET_VERSION` gossip state) | when a peer gossips its `NET_VERSION` state |

Both A02 Q02.08 and A43 Q43.04.0 (d) are partially right: the gossip `NET_VERSION` writes the version (A02), and the handshake also writes it (A43). Both sources populate the same map.

4. If nothing listens on the peer's `ssl_storage_port`: no, DSE does not try `storage_port` as a fallback. The connection attempt to `ssl_storage_port` fails and DSE retries after a backoff on the same port. `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:500-510`.

**Confidence.** HIGH

---

### Q45.3 — TLS: DSE's inbound side

1. With `internode_encryption: dc`, DSE's inbound encryption check evaluates **DSE's own** broadcast address. The check at line 86 calls `isEncryptionRequired(localBroadcastAddress)` where `localBroadcastAddress = FBUtilities.getBroadcastAddress()`. `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:85-86`.

2. With `internode_encryption: all` and `optional: false`: yes, DSE accepts on `storage_port` a TLS connection whose first handshake message asks for messaging version 11. The `storage_port` listener has a required `SslHandler` (not `OptionalSslHandler`) in its pipeline; the TLS handshake completes at the SSL layer before the messaging handler sees the version 11 first message. With the channel encrypted, `isChannelEncrypted(ctx)` returns true and the check at line 86 does not reject the connection. `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:242-250`, `InboundHandshakeHandler.java:86`.

3. Same setting, a plain connection on `storage_port`: refused. The required `SslHandler` at the head of the pipeline rejects the plain connection at the TLS layer; the connection is closed. If the plain bytes reach `InboundHandshakeHandler` despite `isChannelEncrypted` being false, DSE logs `"peer {} attempted to establish an unencrypted connection (broadcast address {})"` at WARN and closes the channel. `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:242-250`, `InboundHandshakeHandler.java:86-92`.

**Confidence.** HIGH

---

### Q45.4 — Private address: which address DSE dials

1. The method that gives the address DSE dials for a peer is `Nodes.peers().getPreferredIP(peer)`, called in `MessagingService.getMessagingConnection`. It returns the stored `preferred_ip` for the peer if one is set in `nodes/peers`, otherwise the peer's broadcast address. Class: `Nodes.Peers`, method: `getPreferredIP`. `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:871-875`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1153`.

2. Table. The peer gossips `INTERNAL_IP` in every row.

| case | address DSE dials | file:line |
|---|---|---|
| (a) `GossipingPropertyFileSnitch`, `prefer_local=false`, same DC | broadcast address (no reconnect: `ReconnectableSnitchHelper` registered with `preferLocal=false` never fires `reconnectWithNewIp`) | `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:92,98,104` |
| (b) `GossipingPropertyFileSnitch`, `prefer_local=true`, same DC | `internal_ip` (reconnect fires via `ReconnectableSnitchHelper` on join/change/alive; `reconnectWithNewIp` stores `internal_ip` as `preferred_ip`) | `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:76-82`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:694` |
| (c) `GossipingPropertyFileSnitch`, peer in another DC | broadcast address (the reconnect checks `snitch.getDatacenter(peer).equals(localDc)` and skips a peer in a different DC, for either value of `prefer_local`) | `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:76` |
| (d) `Ec2MultiRegionSnitch`, `preferLocal=true` (hardcoded), same DC | `internal_ip` (reconnect fires as in case b) | `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2MultiRegionSnitch.java:85-86`, `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:76-82` |
| (e) `Ec2MultiRegionSnitch`, peer in another DC | broadcast address (reconnect skips different-DC peers regardless of `prefer_local`) | `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:76` |

3. A14 Q14.07 was wrong. A43 Q43.06.5.2 was right about the reconnect helper being the mechanism, but did not describe the initial connection path via `getPreferredIP`. Neither was complete: A14 said `internal_ip` is used for every peer that gossips one regardless of `prefer_local`, which is wrong; A43 described only the reconnect helper and missed the `getMessagingConnection` path.

**Confidence.** HIGH

---

### Q45.5 — `preferred_ip` or `internal_ip`

1. Table:

| | column of `system.peers` | field of DSE's `nodes/peers` file | file:line of the column or field list |
|---|---|---|---|
| `preferred_ip` | yes | yes | `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LegacySystemKeyspaceToNodes.java:178,181`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/PeersSystemView.java:35`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/PeerInfo.java:32` |
| `internal_ip` | no | no | (not found in the `bdp/` tree as a column or field name) |

2. Table. (`NodeInfo.setInternalIP` from A14 does not exist in the source; the correct method is in `PeerInfo`.)

| method | column or field it writes or reads | file:line |
|---|---|---|
| `PeerInfo.setPreferredIp` | `preferred_ip` field of `PeerInfo`, written to `nodes/peers` files | `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/PeerInfo.java:38-44` |
| `PeerInfo.getPreferredIp` | `preferred_ip` field of `PeerInfo`, read from `nodes/peers` files | `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/PeerInfo.java:32-36` |

3. A04 Q04.11 was right: DSE 6.9's `system.peers` (via `LegacySystemKeyspaceToNodes`) and `nodes/peers` files (via `PeersSystemView`) have a `preferred_ip` column. A43 Q43.06.5.4 was wrong: it said neither `preferred_ip` nor `internal_ip` is stored in `system.peers`, and that the column is `internal_ip`; neither claim is supported by the source.

**Confidence.** HIGH

---

### Q45.6 — Hints for a live upgraded node

1. Table of checks in `shouldHint`, in order:

| # | condition | outcome on "no" | outcome on "yes" | file:line |
|---|---|---|---|---|
| 1 | Is hinted handoff enabled? | hint not written (returns false) | next check | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1799` |
| 2 | Is the peer's DC in the disabled-DCs set? | next check | hint not written (returns false) | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1801-1808` |
| 3 | Is `endpointDowntime > maxHintWindow`? | `hintWindowExpired` stays false; next check | `hintWindowExpired` set true; skip to final check | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1812-1814` |
| 4 | Is `tryEnablePersistentWindow` true AND window not yet expired AND `hintWindowPersistentEnabled`? | skip the persistent-window check | fetch earliest hint for host; set `hintWindowExpired = now - maxHintWindow > earliestHint` | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1816-1828` |
| 5 | Is `hintWindowExpired`? | hint written (returns true) | hint not written (returns false, increments past-window metric) | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1830-1835` |

2. With `hint_window_persistent_enabled: true` and the peer alive: yes, the oldest-stored-hint check is made. The peer alive means `endpointDowntime = 0`, so check 3 leaves `hintWindowExpired = false`. Check 4 then enters (since `tryEnablePersistentWindow=true`, window not expired, and `hintWindowPersistentEnabled()=true`), fetches the earliest hint, and may set `hintWindowExpired = true` if the hint is older than the window. `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1816-1828`.

3. Default of `hint_window_persistent_enabled`: `true`. `bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:89`.

4. No per-host size limit on stored hints. The only size setting is `max_hints_file_size_in_mb` (default 128 MB per file; when exceeded a new file is started, but hinting continues). `bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:281`.

5. A43 Q43.10.4 was wrong: it stated that with a live peer (downtime 0), `shouldHint` returns true without considering the persistent window's oldest-hint check. In fact, check 4 does run for a live peer when `hint_window_persistent_enabled=true`, and can stop new hints once the oldest stored hint is older than the window. A43 Q43.10.1 and Q43.10.5 were right: the persistent window measures from the oldest stored hint and stops new hints when that check fires.

**Confidence.** HIGH

---

### Q45.7 — Paxos commit with `LOCAL_SERIAL`

1. For a `LOCAL_SERIAL` LWT, every data center. The first call to `commitPaxos` uses `WriteEndpoints.compute(proposal)` (not `.restrictToLocalDC()`), which includes all natural and pending replicas of every data center. `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:573-576`.

2. The commit waits for the `consistencyForCommit` parameter passed to `cas`. There is no fixed value or default tied to `LOCAL_SERIAL`; the level comes from the statement (set by the driver or the CQL layer). `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:224-234,366`.

3. Yes, DSE writes hints for dead replicas of the commit. `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:584`.

4. Wrong A43 statements of Q43.07.1–2: the table row "Commit" column "Remote DCs contacted" said "Only if commit CL requires it" (A43 line 399), and Q43.07.2 said "default `LOCAL_QUORUM` for `LOCAL_SERIAL`" (A43 line 413). Both are wrong: the commit always goes to all data centers regardless of the CL, and there is no `LOCAL_SERIAL`-specific default commit level.

**Confidence.** HIGH

---

### Q45.8 — Schema pulls: who makes so many

1. Command run from the repository root:
```
grep -rn -E 'scheduleSchemaPull|schedulePullRequest|submitPullRequest' bdp/ --include='*.java'
```
Output (declarations and test files excluded; only callers from the `bdp/` tree):
```
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:69:    public void scheduleSchemaPull(InetAddress endpoint, EndpointState state, String reason)
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:112:            scheduler.submitPullRequest(endpoint);
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:118:            scheduler.schedulePullRequest(endpoint, MIGRATION_DELAY_IN_MS, TimeUnit.MILLISECONDS);
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:81:    synchronized void schedulePullRequest(InetAddress endpoint, long delay, TimeUnit timeUnit)
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:84:        schedulePullRequest(endpoint, pullRequestFuture, delay, timeUnit);
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:87:    private synchronized void schedulePullRequest(InetAddress endpoint, PullRequestFuture pullRequestFuture, long delay, TimeUnit timeUnit)
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:93:    synchronized void submitPullRequest(InetAddress endpoint)
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:144:                schedulePullRequest(endpoint, pullRequestFuture, delayBeforeNextRetry, TimeUnit.MILLISECONDS)
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2890:                        MigrationManager.instance.scheduleSchemaPull(endpoint, epState, String.format("gossip schema version change to %s", value.value));
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3812:        MigrationManager.instance.scheduleSchemaPull(endpoint, epState, "endpoint joined");
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3817:        MigrationManager.instance.scheduleSchemaPull(endpoint, state, "endpoint alive");
```

Table of callers (excluding method declarations and internal scheduler re-scheduling):

| # | file:line | calling method | event or situation | delay |
|---|---|---|---|---|
| 1 | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2890` | `onChange` (for `SCHEMA` state) | a peer's `SCHEMA` gossip state has a higher gossip version | `MIGRATION_DELAY_IN_MS` (60 s) unless the schema is empty or the node is bootstrapping |
| 2 | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3812` | `onJoin` | a peer joins the ring | same |
| 3 | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3817` | `onAlive` | a peer transitions to alive | same |
| 4 | `bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:144` | `onCompletePullRequest` (internal retry) | a pull request failed with an error | exponential backoff up to `MAX_RETRIES` (3) |

2. When DSE receives a `SCHEMA` gossip state for a peer with the same UUID value but a higher gossip version counter: yes, `onChange` fires and queues a pull. In `applyNewStates`, all states from the remote endpoint that have a higher gossip version than the local copy are included in `remoteStates` and each triggers `doOnChangeNotifications`, regardless of whether the UUID value changed. `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1507-1521`.

3. Row 1 in the table above (caller: `onChange` for `SCHEMA`). The gossip version counter of an upgraded node's `SCHEMA` state increments in each gossip round in which that state is re-gossiped, even when the schema UUID has not changed. Each increment triggers another queued pull toward the upgraded node with a 60 s delay.

4. When DSE gets a pull answer that carries no schema mutations (schema-compatible, empty mutations list): `mergeAndAnnounceVersion` is called, which calls `merge` (a no-op for an empty mutation set) and then `updateVersionAndAnnounce`, which re-gossips DSE's own schema with an incremented gossip version. The pull completes; no further pull is scheduled by the scheduler. At DEBUG level, DSE logs "Merged schema migration response from {}". `bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:248-254`, `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaManager.java:920-926`. Does it queue another pull? no. Does it log anything? yes, at DEBUG level: "Got schema migration response from {}" and "Merged schema migration response from {}".

**Confidence.** HIGH

---

### Q45.9 — Shadow round: when an answer is enough

1. Table of conditions `sufficientForStartupSafetyCheck` tests, one row per condition:

| # | condition | file:line |
|---|---|---|
| 1 | The answer's state map has no entry for the local node's broadcast address | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2057-2060` |
| 2 | The answer's entry for the local node is a dead state (i.e. `isDeadState` returns true) | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2060` |
| 3 | The answer's entry for the local node contains `ApplicationState.HOST_ID` | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2060` |

The function returns true (sufficient) if any of conditions 1, 2 or 3 holds; false otherwise (the shadow round continues).

2. Yes, the shadow round ends, with no state, once every listed seed has answered with an empty ack (indicating it is itself in a shadow round). When `seedsInShadowRound.containsAll(seeds)` is true, `inShadowRound` is set to false and `seedsInShadowRound` is cleared. `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2090-2097`.

3. Yes, DSE logs a WARN when a shadow-round answer comes from a node that is not a seed. The message text is: `"Received an ack from {}, who isn't a seed. Ensure your seed list includes a live node. Exiting shadow round"`. `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2076-2078`.

**Confidence.** HIGH

---

### Q45.10 — The counter verb's id on the wire

1. One-row table:

| name | position in DSE's `OSSVerb` enum, counting from 0 | id written on the wire in the pre-4.0 dialect | file:line of the enum entry | file:line where the id is written |
|---|---|---|---|---|
| `COUNTER_MUTATION` | 24 | 24 | `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:58` | `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:141` |

2. A43 Q43.02.3 was wrong: it said "ordinal 18", which is the position of `DEFINITIONS_UPDATE`. The wire id is 24 (`out.writeInt(ossVerb.ordinal())`). A03 and A13 were right.

**Confidence.** HIGH

---

### Q45.11 — Ec2 names

1. Table:

| zone | data center | rack | file:line of the rule |
|---|---|---|---|
| `us-east-1a` | `us-east` | `1a` | `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:90-92` |
| `us-east-2b` | `us-east-2` | `2b` | `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:90-92` |
| `eu-west-1c` | `eu-west` | `1c` | `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:90-92` |
| `ap-southeast-2a` | `ap-southeast-2` | `2a` | `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2Snitch.java:90-92` |

The rule: the rack is the last `-`-separated segment of the AZ string. The data center is derived by stripping the last character of the full AZ string; if the result ends in `1`, the data center is instead the full AZ string with its last three characters removed.

2. No. A43's wording said "strip the last character; if it still ends in 1, strip three more", which implies stripping three more from the already-shortened string. The correct rule strips three characters from the original AZ string (not from the stripped result), giving `us-east` (not `us-eas`) for `us-east-1a`.

**Confidence.** HIGH

---

### Q45.12 — Read repair: extra replicas

1. Yes, DSE sends the repair mutation to a replica it did not read from when a contacted replica is slow. The `maybeSendAdditionalWrites` method schedules a speculative write after a delay; when it fires, `doSpeculativeWrite` sends the repair to all live replicas that were not in the original read's `participants` set. The delay is `cfs.sampleWriteLatencyNanos` — the column family's sampled write latency. `bdp/dse-db/src/java/org/apache/cassandra/service/reads/repair/BlockingPartitionRepair.java:198-260`, `bdp/dse-db/src/java/org/apache/cassandra/service/reads/repair/BlockingReadRepair.java:83`.

2. Only those that differ. `sendInitialRepairs` sends a repair mutation only to each participant for which `repairs[i]` is non-null, meaning a repair is needed (the participant's answer differed from the merged result). Participants whose answers matched the merge receive no repair. `bdp/dse-db/src/java/org/apache/cassandra/service/reads/repair/BlockingPartitionRepair.java:78-93`.

**Confidence.** HIGH

---
