# Answers to Q53 — DSE 6.9.26: which port a node dials after a peer restarts

| | |
|---|---|
| Questionnaire | `Q53-dse-messaging-ports.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | n/a |
| Comparison baseline | n/a |
| Collector | collector |
| Date | 2026-10-12 |
| Completeness | 5 answered / 5 total (Q53.1–Q53.5), 0 UNANSWERED |

---

### Q53.1 — Where the log lines come from

```
0c77b67
== Creating messaging pool to
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1155:Creating messaging pool to
== with a different port for secure communication
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:456:with a different port for secure communication
== Forcing conviction of
bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:329:Forcing conviction of
== due to dead state
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1368:due to dead state
== Sending messages to
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1039:Sending messages to
== Failed to receive echo reply
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1282:Failed to receive echo reply
== too many failed echo attempts
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1286:too many failed echo attempts
== Pending echos did not reach
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2369:Pending echos did not reach
```

All eight patterns found at or within five lines of the expected file:line pairs. No UNANSWERED patterns.

**Confidence.** HIGH — output pasted directly from the command.

---

### Q53.2 — The port of a new outbound connection

| Question | Answer (in words) | file:line |
|---|---|---|
| What decides whether a new pool towards the peer connects on `storage_port` or on `ssl_storage_port`: every input it reads | Two inputs. First, `isEncryptedConnection` checks the `internode_encryption` setting and the endpoint snitch to decide whether the connection must be encrypted. If not encrypted, `storage_port` is chosen unconditionally. If encrypted, the second input is the entry for the peer's address in the `versions` map (a concurrent map from address to `MessagingVersion`). If no entry exists the code defaults to `DSE_697`. The port is `ssl_storage_port` if the stored `MessagingVersion` compares below `DSE_697`, otherwise `storage_port`. | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1148-1225` |
| The rule, for the setting above (`internode_encryption: dc`), towards a peer of another data center: when `ssl_storage_port`, when `storage_port` | For a peer in a different data center, `isEncryptedConnection` evaluates to true (the `dc` case falls through and the method yields true). Then the port is `ssl_storage_port` only when the stored `MessagingVersion` for that peer is strictly below `DSE_697`; otherwise (entry absent, entry is `DSE_697`, or entry is any version above `DSE_697`) the port is `storage_port`. | `bdp/dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:422-424`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1220-1225` |
| Where each input about the peer comes from, and when it is set | The `versions` map is written by two code paths: (a) the inbound handshake handler writes the peer's version when the peer opens a connection to this node (`InboundHandshakeHandler.java:304`); (b) the outbound handshake handler writes the negotiated version when a handshake completes outbound (`OutboundMessagingConnection.java:544`). The map entry is set as soon as either handshake completes. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:544` |
| When each input about the peer is cleared or reset | The `versions` map entry for a peer is removed only when `removeEndpoint` is called on the gossiper (i.e. the peer is removed from the cluster). `markDead` and `convict` do not remove the entry. `resetVersion` is called only from `removeEndpoint`. | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:876-886` |
| Is the port chosen once, when the pool is created, or again at each connection attempt? | The port is recomputed at each connection attempt. The method `maybeUpdateConnectionId` is called inside `tryConnect` (before every TCP connect attempt) and looks up the current `versions` map entry, then re-evaluates `portFor`. If the stored version has changed since the pool was created (or since the last attempt), the `connectionId` is replaced with one carrying the updated port. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:429`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-458` |
| Where `internode_encryption: rack` or `all` change the rule | For `all`, the `shouldEncrypt` method produces true for every peer unconditionally (the switch falls through without yielding false). For `rack`, it produces false only for peers in the same rack of the same data center; peers in different racks or different data centers get true. The result feeds into the same `portFor` logic, so the same version-based port selection applies to all cases where encryption is required. | `bdp/dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:420-433` |

**Confidence.** HIGH — read the full code paths.

---

### Q53.3 — `changing connectionId to <x> with id <x> from <x> to <x> via (<x>,<x>), with a different port for secure communication, because peer version is <x>`

The log text is produced by a single logger.debug call at `OutboundMessagingConnection.java:456`. The format pattern takes the `connectionId` object as its first argument and `protocolVersion` as its second. The `toString` method of `OutboundConnectionIdentifier` renders the object as `<x> with id <x> from <x> to <x> via (<x>,<x>)` (connection type, numeric id, local address, remote address, connection-local address, connection-remote socket address). That renders the first argument placeholder as those five sub-values, giving the seven-placeholder form the questionnaire shows.

| Question | Answer (in words) | file:line |
|---|---|---|
| The condition that makes DSE log this line and change the port | The condition is checked inside `maybeUpdateConnectionId`: encryption is configured for the connection (the `encryptionOptions` field is not null) and the protocol version currently stored in the `versions` map for the peer's address differs from the `targetProtocolVersion` that was recorded when the last connection attempt started. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:447-458` |
| When the condition is checked: at each connection attempt, on an established connection, or both | At each connection attempt only. `maybeUpdateConnectionId` is called from `tryConnect`, which runs before every TCP connect attempt. It is not called on an already-established connection. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:429` |
| What can make the condition true for a peer whose pool connects on `ssl_storage_port` | A connection received from the peer (inbound handshake) or a completed outbound handshake writes a new `MessagingVersion` for that peer into the `versions` map. If the newly written version is `DSE_697` or above (i.e. the peer is now running DSE 6.9.7+), `portFor` yields `storage_port` on the next `tryConnect`, making the stored version differ from the previous `targetProtocolVersion`. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1220-1225` |
| Is an established, working connection ever moved to the other port? | No. The check runs only at the start of a new `tryConnect`. A channel that is already in `READY` state is not interrupted; the port change takes effect only when the next reconnect attempt begins. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:388-435`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-458` |
| Which peer versions move a connection to `ssl_storage_port`, and which to `storage_port`; what `12` and `dse(6)` stand for | A stored `MessagingVersion` that compares below `DSE_697` causes `portFor` to yield `ssl_storage_port`. The handshake integer for `DSE_697` is `dse(6)`, which the `ProtocolVersion.dse` factory encodes as the DSE version number shifted 8 bits left (giving 1536). Any version at or above `DSE_697`, or a missing entry (defaulting to `DSE_697`), yields `storage_port`. The value `12` is the OSS 4.0 handshake integer (plain, unshifted), corresponding to `MessagingVersion.OSS_40`; it is numerically below 1536, so it produces `ssl_storage_port`. The value `dse(6)` is the string form of `DSE_697`'s handshake integer; it equals `DSE_697`, so it produces `storage_port`. | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`, `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:60-64,109-112`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1220-1225` |
| Where the peer version in this line comes from, and what sets it to `12` for a peer just restarted on DSE 6.9.26 | The version in the log is the value looked up from the `versions` map for the peer's address at the moment `maybeUpdateConnectionId` runs. For a peer that was just restarted on DSE 6.9.26 the version `12` (`OSS_40`) would only appear if the peer had connected to this node with that handshake version before the `versions` map entry was updated to `dse(6)`. In the A52 lab scenario this happened because the rolled-back node connected while the restarting node (node 5) had not yet completed the DSE handshake, leaving `OSS_40` in the map; the subsequent inbound handshake from node 5 (DSE 6.9.26) then wrote `dse(6)`, triggering the port change back to `storage_port`. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:449-456`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304` |

**Confidence.** HIGH — all code paths read directly; the `dse(6)` transitional state for version `12` is inferred from the map-write timing, rated MEDIUM for that single sub-item.

---

### Q53.4 — The peer marked down, and the connections at gossip settle

| Question | Answer (in words) | file:line |
|---|---|---|
| `Forcing conviction of <x>` and `Not marking <x> alive due to dead state`: what each does to the outbound pool | `Forcing conviction of <x>` (FailureDetector.forceConviction) fires the `convict` callback on every listener; Gossiper.convict calls `markDead`, which marks the endpoint state dead and moves the address from `liveEndpoints` to `unreachableEndpoints`. It does not touch the outbound pool; the pool is kept. `Not marking <x> alive due to dead state` (Gossiper line 1368) also calls `markDead` for the same reason. Neither path calls `destroyConnectionPool` or removes the entry from `channelManagers`. | `bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:327-333`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:441-460`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1319-1331` |
| After that, what creates the pool again, and which port rule applies | Because `markDead` does not destroy the pool, the existing pool remains in `channelManagers` and keeps retrying. The pool is destroyed (and a new one is created lazily on the next send) only when `destroyConnectionPool` is called — either from `removeEndpoint` (node removed from cluster) or from the echo-failure reset. When a new pool is created the messaging service applies `portFor` with the current `versions` map entry, using the same version-based rule described in Q53.2. | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1142-1161`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:675-681` |
| `Sending messages to <x>` at a node's start: which peers it is logged for | It is logged only for peers that are members of the token ring and that gossip considers live (returned by `getLiveRingMembers`, which filters `Gossiper.getLiveMembers` to token-ring members), excluding the local node. Peers marked dead or not yet in the ring are not included. | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1006-1043`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3965-3985` |
| What it does to the connections towards that peer | It sends two `SINGLE_READ` requests (one short-key, one long-key) to the peer via `MessagingService.sendSingleTarget`. This causes the messaging service to look up or create a pool for that peer; if no pool exists a new one is created (with the port computed at creation time). The send attempt triggers an outbound connect if the pool is not yet connected. | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1039-1042` |
| `Pending echos did not reach 0 after <x> tries, forcing. <x> outstanding echos`: what it does with those peers | It forces gossip to proceed regardless of outstanding echoes; it does not act on the peers themselves. Peers whose echo is still outstanding at that point are not removed from the `pendingEchos` map, but gossip continues without waiting further. Those peers are not left out of `Sending messages to` for that reason: `getLiveRingMembers` looks at the `liveEndpoints` set, not at the echo state. | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2354-2369` |
| Is a peer left out of `Sending messages to` when its echo reply failed, or when gossip says it restarted but was never marked `is now UP`? | A peer whose echo failed stays in `unreachableEndpoints` (because `realMarkAlive` was never called), so `Gossiper.getLiveMembers` does not include it, and `getLiveRingMembers` excludes it. It is therefore left out of `Sending messages to`. A peer whose gossip generation changed (logged as `Node <x> has restarted, now UP` at line 1347) but which then fails its echo is in the same situation: `markAlive` started but `realMarkAlive` was never reached, so the peer is not live. | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1263-1296`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1300-1309`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3970-3985` |

**Confidence.** HIGH — all paths read directly.

---

### Q53.5 — Echoes, and whether a node gets out of it by itself

| Question | Answer (in words) | file:line |
|---|---|---|
| `Failed to receive echo reply from <x>`: which node sends the echo, which waits for the reply, and the time between two attempts | The node that has received gossip about the peer (i.e., the node whose `markAlive` was triggered) sends the echo to the peer and waits for the reply. The time between the gossip round that triggers `markAlive` and the next attempt is governed by the gossip interval: `Gossiper.intervalInMillis`, defaulting to 1000 ms (set by the system property `cassandra.gossip_interval_ms`). A new echo is only sent on the next occasion `markAlive` is called for the same peer (i.e. when the next gossip round still shows the peer as not-alive but not dead). | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:100`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1263-1296` |
| `Resetting connection pool to <x>, too many failed echo attempts: <x>. …`: the threshold (name and value), on which node it runs | The threshold is `echo_attempts_before_reset`, default value 10 (`Config.java:144`). The reset runs on the node that is sending the echoes (the node whose `sendEchoRequest` failure callback counted the failures), not on the peer. | `bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:144`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1284-1289` |
| What the reset does to the pools of that node towards the peer, and which port rule applies to the new pool | The reset invokes `destroyConnectionPool` for the peer's address, which removes the pool from `channelManagers` and closes it. No new pool is created immediately. The next send to that peer causes the messaging service to create a fresh pool; at creation time the pool reads the current `versions` map entry and applies the version-based port rule from Q53.2 (`storage_port` if the entry is `DSE_697` or absent, `ssl_storage_port` if it is strictly below `DSE_697`). | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1288`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:675-681`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1142-1161` |
| After a first reset, do the attempts and the resets go on (how often), or stop | After a reset the per-address failure counter for that peer is reset to zero. Gossip continues sending echo requests on each subsequent `markAlive` call. If the peer remains unreachable, failures accumulate again and after another 10 failures a second reset is triggered. The cycle repeats indefinitely as long as gossip believes the peer is transitioning to alive and echoes keep failing. | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1287-1289` |
| Does the reset on one node close the connections that the other node holds, or only its own | Only its own. `destroyConnectionPool` operates on the local `channelManagers` map and closes the local outbound pool. The peer's inbound or outbound connections are not touched by this call. | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:675-681` |

A DSE node whose pool towards the peer connects on the peer's `ssl_storage_port`, while the peer listens on `storage_port` only, moves to `storage_port` by itself when: after 10 consecutive failed echo replies the node destroys the pool; on the very next send it creates a new pool and at that moment the peer's entry in the `versions` map is `DSE_697` or above (either because the peer connected inbound and the handshake recorded `dse(6)`, or because the entry is absent and the default `DSE_697` is used), so `portFor` yields `storage_port` for the new pool — `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1284-1289`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1220-1225`.

**Confidence.** HIGH — all paths read directly.

---
