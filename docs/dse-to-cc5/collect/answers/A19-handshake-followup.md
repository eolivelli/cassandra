# Answers to Q19 — Handshake follow-up (after A12/A14)

| | |
|---|---|
| Questionnaire | `Q19-handshake-followup.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 6 answered / 6 total, 0 UNANSWERED |

---

### Q19.01 — `handleStart` check order and the "reply with own version" case

**Answer.**
`InboundHandshakeHandler.handleStart` (lines 188-261) performs these checks in order for a messaging msg1:

1. **Line 191**: `FirstHandshakeMessage.maybeDecode(in)` — decode msg1; if incomplete, return `State.START`.
2. **Line 198**: `if (msg.mode == NettyFactory.Mode.STREAMING)` — streaming path (separate logic).
3. **Line 219**: `if (MessagingVersion.from(version) == null)` — is the peer's handshake version known?
   - If **true** (unknown): log error "Unable to read obsolete handshake version {0}...", close channel, return `HANDSHAKE_FAIL`. **No msg2 sent.**
   - If **false** (known): continue.
4. **Line 233**: `localVersion = MessagingService.current_version.protocolVersion()` — get local DSE version (e.g., `dse(6)` = 1536).
5. **Line 234**: `compatibleVersion = localVersion.compatibleVersion(version)` — find mutually supported version.
6. **Line 235**: `if (compatibleVersion == null)` — peer is newer or incompatible:
   - Log "Peer wants to use a protocol version ({0}) incompatible... Responding with local version ({1})."
   - `version = localVersion` (override with local version).
7. **Line 245**: `else if (!compatibleVersion.equals(version))` — peer is older but compatible:
   - Log "Peer wants to use... different but compatible... Agreed on version {0}."
   - `version = compatibleVersion`.
8. **Line 255**: Send msg2 with `version.handshakeVersion`.

**Results for each version byte** (as carried in msg1 flags, bits 8–15 for OSS, bits 24–31 for DSE with 0xFF in bits 8–15):

| msg1 version byte(s) | Decoded `ProtocolVersion` | `MessagingVersion.from()` result | `compatibleVersion` | Action |
|---|---|---|---|---|
| `10` (OSS) | `oss(10)` | `OSS_30` | `oss(10)` (exact match, peer < local) | Send msg2 = **10** |
| `11` (OSS) | `oss(11)` | `OSS_3014` | `oss(11)` (exact match, peer < local) | Send msg2 = **11** |
| `12` (OSS) | `oss(12)` | `OSS_40` | `oss(12)` (exact match, peer < local) | Send msg2 = **12** |
| `13` (OSS) | `oss(13)` | `OSS_40` (13 > 12, next is DSE_60) | **null** (no MessagingVersion has protocolVersion == oss(13)) | Override to local, send msg2 = **1536** |
| `100` (OSS) | `oss(100)` | `OSS_40` | **null** | Override to local, send msg2 = **1536** |
| `101` (OSS) | `oss(101)` | `OSS_40` | **null** | Override to local, send msg2 = **1536** |
| `110` (OSS) | `oss(110)` | `OSS_40` | **null** | Override to local, send msg2 = **1536** |
| `255` + rel 6 (DSE) | `dse(6)` | `DSE_697` (exact) | `dse(6)` (peer == local) | Send msg2 = **1536** |
| `255` + rel 9 (DSE future) | `dse(9)` | `DSE_697` (future → returns max) | **null** (no MessagingVersion has protocolVersion == dse(9)) | Override to local, send msg2 = **1536** |
| `0` (OSS) | `oss(0)` | **null** (0 < 10, no previous) | N/A | **Close without msg2** (check #3 fires) |

**Contradiction resolution:**
- **A12 Q12.03 was WRONG**: It stated "`MessagingVersion.from(ProtocolVersion.oss(110))` returns **null**". Actually `MessagingVersion.from(oss(110))` returns `OSS_40` (non-null). The "close without msg2" only happens for OSS versions **0–9** where `MessagingVersion.from` returns null.
- **A02.04 was PARTLY CORRECT**: "unknown → reply 1536, peer downgrades in msg3" applies to OSS versions **13–255** and future DSE versions where `MessagingVersion.from` returns non-null but `compatibleVersion` returns null. It does NOT apply to OSS 0–9.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:188-261` (handleStart), `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139` (from), `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:104-107` (fromHandshakeVersion), `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145` (compatibleVersion).

**Confidence.** HIGH

> **Erratum (2026-10-30, local run on DSE 6.8.65).** The table is DSE 6.9's (read from 6.9.25; DSE 6.9.26 echoes 11 as
> it says). DSE 6.8.65 answers a plain pre-4.0 first message at `11` with its own version, `1024` (relative 4 << 8),
> not with `11`. An upgraded node whose check required the exact echo (the review fix of split P11, integration
> commit `c6debdf154`) refused it: DEBUG `Result of connection initiation ... is INCOMPATIBLE` and `Incompatible peer:
> /<ip>:7000, messaging version: 1024` once a second, then ERROR `Unable to gossip with any peers` in the shadow
> round after 60 s. With the check before it, which compared the answer after mapping a DSE version to the dialect, the
> upgraded node sent its third message at 11 and DSE 6.8.65 accepted it on the same socket (L04 on build `125c9a2d960`,
> and the lab runs on DSE 6.8.65). The fix (P11's follow-up) accepts the echo or, at 11, a well-formed DSE version.
> What DSE 6.8 answers to `10` and `12`, and the lines of its `handleStart` that give `1024`, have not been read.

---

### Q19.02 — DSE-initiated sequence, per attempt

**Answer.**
**Scenario**: DSE 6.9.7+ (local `DSE_697`, handshakeVersion 1536) initiates connection to a peer.

#### Attempt 1: DSE sends msg1 with flags `0x0600FF00` (relative 6, DSE marker)
- Peer (HCD 1.2 with `-Dcassandra.dse.messaging.version=6`) decodes: requested=255, min=0, max=6 → takes DSE branch, replies **msg2 = 10** (`Accept.respondPre40(accept.min)`).
- **DSE receives msg2 = 10**:
  - `version` (peer) = `oss(10)`, `localVersion` = `dse(6)` (1536)
  - `compatibleVersion = dse(6).compatibleVersion(oss(10))` → finds `OSS_30`, returns lower = `oss(10)` (10 < 1536)
  - `compatibleVersion != null` and `!= version` → log "Agreed on version 10"
  - **DSE sends msg3 at 10 on the same socket** (no parameters block, OSS version)
  - Stores `MessagingVersion.OSS_30` for peer via `MessagingService.setVersion(peer, OSS_30)` (in `OutboundHandshakeHandler.decode` line 223)
  - Handshake succeeds at `OSS_30` on this socket.

#### Attempt 2 (if peer had replied 11 instead, or for a peer that answers 11 to the DSE-flagged msg1):
- DSE receives **msg2 = 11**:
  - `version` (peer) = `oss(11)`, `localVersion` = `dse(6)` (1536)
  - `compatibleVersion = dse(6).compatibleVersion(oss(11))` → finds `OSS_3014`, returns lower = `oss(11)` (11 < 1536)
  - `compatibleVersion != null` and `!= version` → log "Agreed on version 11"
  - **DSE sends msg3 at 11 on the same socket** (no parameters block)
  - Stores `MessagingVersion.OSS_3014` for peer
  - Handshake succeeds at `OSS_3014` on this socket.

#### Reconstructed HCD 1.2 → DSE sequence (step 5 confirmation):
The reconstruction in REVIEW-ROUND2.md step 5 says: "DSE has target 10 and receives 11 (peer newer). Either it accepts 11 and sends msg3 at 11 on the same socket, or it closes and reconnects with 11."

**Correction**: DSE **accepts 11 on the same socket** and sends msg3 at 11. It does **not** close and reconnect. The "close and reconnect" behavior in A12 Q12.02 only applies when the *outbound* side (DSE initiating) receives a msg2 **greater than its msg1 version** (e.g., DSE sends 1536, peer replies 1536? No — if peer > local, DSE closes). But here DSE's msg1 was 1536, peer replies 11 (< 1536), so DSE accepts the lower version on the same socket.

The "peer > local → close and reconnect" in A12 Q12.02 for msg2=1536 was describing the case where DSE initiates with a **lower** version (e.g., reconnecting with 10) and peer replies 1536. That case: DSE's `localVersion` = 10, `peerVersion` = 1536, `compatibleVersion` = null (no exact match for 1536 in DSE's known versions when local is 10), so DSE overrides to local (10) and sends msg2=10 — but wait, that's the inbound side. For outbound side receiving msg2 > msg1: `OutboundHandshakeHandler.decode` line 205: `compatibleVersion = version.compatibleVersion(peerVersion)`. If DSE reconnected with msg1=10 and peer replies 1536, `version` = 10, `peerVersion` = 1536. `oss(10).compatibleVersion(dse(6))` → looks for MessagingVersion with protocolVersion == dse(6) → NOT FOUND (local is OSS_30, doesn't know DSE versions) → returns null. Then DSE closes (line 215). So yes, for **outbound** side, peer > local → close and reconnect.

But for **inbound** side (DSE receiving), peer < local → accept on same socket.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:232-253` (inbound compatibleVersion logic), `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:196-237` (outbound decode), `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145` (compatibleVersion).

**Confidence.** HIGH

---

### Q19.03 — `MessagingVersion.from(ProtocolVersion)` as numbered steps

**Answer.**
Algorithm for `MessagingVersion.from(ProtocolVersion protocolVersion)` (lines 113-131):

1. Initialize `previous = null`.
2. Iterate `MessagingVersion.values()` in declaration order (OSS_30, OSS_3014, OSS_40, DSE_60, DSE_603, DSE_68, DSE_681, DSE_69, DSE_697).
3. For each `version`:
   a. `cmp = version.protocolVersion.compareTo(protocolVersion)` (compares `handshakeVersion`).
   b. If `cmp == 0` (exact match): **return `version`**.
   c. If `cmp > 0` (current version > requested): **return `previous`** (largest known version less than requested).
   d. Else (`cmp < 0`): `previous = version`, continue loop.
4. If loop completes (requested version > all known): **return `previous`** (largest known version, `DSE_697`).

**Results for each input:**

| Input `ProtocolVersion` | handshakeVersion | `MessagingVersion.from()` returns | Reason |
|---|---|---|---|
| `oss(9)` | 9 | **null** | 9 < 10 (OSS_30), `previous` = null |
| `oss(10)` | 10 | `OSS_30` | Exact match (cmp == 0) |
| `oss(11)` | 11 | `OSS_3014` | Exact match |
| `oss(12)` | 12 | `OSS_40` | Exact match |
| `oss(13)` | 13 | `OSS_40` | 13 > 12, next is DSE_60 (256), cmp > 0 → return previous = OSS_40 |
| `oss(101)` | 101 | `OSS_40` | Same logic: DSE_60 (256) > 101 → return previous = OSS_40 |
| `oss(110)` | 110 | `OSS_40` | Same logic |
| `dse(3)` | 768 | `DSE_68` | Exact match |
| `dse(6)` | 1536 | `DSE_697` | Exact match |
| `dse(9)` | 2304 | `DSE_697` | 2304 > all known, loop completes → return previous = DSE_697 |

**Earlier statements corrected:**
- **A12 Q12.03**: "`MessagingVersion.from(ProtocolVersion.oss(110))` returns **null**" → **WRONG**, returns `OSS_40`.
- **A12 Q12.02 row "110 → DSE_681"**: Impossible — 110 is an OSS value (< 256), maps to `OSS_40`, not a DSE version.
- **Round-1 A02.04 "13 → OSS_40"**: `MessagingVersion.from` returns `OSS_40`, but `compatibleVersion` for 13 returns null (no exact protocolVersion match). Different operations.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139`, `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:109-112` (compareTo uses handshakeVersion).

**Confidence.** HIGH

---

### Q19.04 — Initial outbound target and gossip `NET_VERSION`

**Answer.**

`OutboundMessagingConnection` constructor (lines 249-251):
```java
MessagingVersion targetVersion = MessagingService.instance().getVersion(connectionId.remoteAddress())
                                                         .orElse(MessagingService.current_version);
targetProtocolVersion = targetVersion.protocolVersion();
```

`StorageService.updateNetVersion` (lines 2934-2945) parses gossip `NET_VERSION` and calls `MessagingService.setVersion(endpoint, MessagingVersion.from(v))`.

**Initial `targetProtocolVersion` per gossip state:**

| Gossip `NET_VERSION` | Parsed `ProtocolVersion` | `MessagingVersion.from()` | `targetProtocolVersion` used |
|---|---|---|---|
| (a) `11` | `oss(11)` (handshakeVersion 11) | `OSS_3014` | `oss(11)` |
| (b) `12` | `oss(12)` (handshakeVersion 12) | `OSS_40` | `oss(12)` |
| (c) Nothing known | N/A | N/A | `MessagingService.current_version` (local `DSE_697` → `dse(6)`) |

**(d) Handshake negotiates different version than gossip value:**
- The handshake (inbound or outbound) **always wins**.
- On successful handshake, `MessagingService.setVersion(endpoint, negotiatedVersion)` is called (inbound: `InboundHandshakeHandler.handleMessagingStartResponse` line 304; outbound: `OutboundMessagingConnection.handleHandshakeResult` line 544).
- This **overwrites** the gossip-derived version in the `MessagingService.versions` map.
- Subsequent outbound connections will use the handshake-negotiated version.

**(e) Peer's `NET_VERSION` changes after connection established:**
- If gossip later delivers a different `NET_VERSION`, `updateNetVersion` calls `MessagingService.setVersion()` again, **overwriting** the map entry.
- **No reconnect is triggered** by the gossip version change alone.
- The existing connection continues with its negotiated version.
- Next reconnect (e.g., on connection failure) will use the new gossip version as initial target.

**`AssertionError` for unparseable value:**
- `updateNetVersion` (line 2934-2945) catches `NumberFormatException` and throws `AssertionError("Got invalid value for NET_VERSION application state: " + value.value)`.
- This is **not caught** in `StorageService.onChange` (line 2899) or `Gossiper.applyStateLocally`/`applyNewStates`/`doOnChangeNotifications`.
- The exception propagates to the Gossip stage executor (`JMXEnabledThreadPoolExecutor`).
- `DebuggableThreadPoolExecutor.afterExecute` (line 186-192) catches the exception via `logExceptionsAfterExecute` and **logs it as an error** ("Error in ThreadPoolExecutor").
- **Result**: Only that specific gossip message processing fails; the gossip stage thread **continues**. The peer's `NET_VERSION` is not applied, but other state from the same message may have been partially applied before the exception.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:249-251`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2898-2945` (updateNetVersion), `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868-874` (setVersion), `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:544`, `bdp/dse-db/src/java/org/apache/cassandra/concurrent/DebuggableThreadPoolExecutor.java:186-192, 218-240`.

**Confidence.** HIGH

---

### Q19.05 — Schema-incompatible peer: exact operator-visible behaviour

**Answer.**
`MigrationManager.maybeScheduleSchemaPull` (lines 80-122) and push path (`canPushToEndpoint` line 339-342) both call `SchemaManager.isSchemaCompatibleWith(endpoint)`.

`SchemaManager.isSchemaCompatibleWith(InetAddress)` (lines 1225-1233): retrieves the peer's compatibility version from the `endpointCompatibilityVersions` map; returns true only if the version is present (non-null) AND equals the local `COMPATIBILITY_VERSION` (2).
`isSchemaCompatibleWith(int)` (line 1244-1247): returns `remoteSchemaCompatibilityVersion == COMPATIBILITY_VERSION` (where `COMPATIBILITY_VERSION = 2`).

If peer's `SCHEMA_COMPATIBILITY_VERSION` (ordinal 20) is **absent**:
- `endpointCompatibilityVersions.get(endpoint)` returns `null`.
- `isSchemaCompatibleWith` returns **false**.
- **Pull**: `maybeScheduleSchemaPull` line 96: `if (!shouldPullSchemaFrom(endpoint))` logs:
  > `Not pulling schema from {endpoint}, because either the node is dead, it is not a part of the token ring, or DSE version at that node is not compatible`
  (DEBUG level, line 98-99)
- **Push**: `announce` → `canPushToEndpoint` returns false → **no push sent**.

**Frequency**: `maybeScheduleSchemaPull` is called from `onChange` (line 73) when `SCHEMA` version changes, and from `MigrationManager.announce` (via `mergeAndAnnounceVersion` → scheduler). With a mismatched peer, the scheduler runs every `MIGRATION_DELAY_IN_MS` (default 10000 ms / 10 s, `cassandra.migration_delay_in_ms` property). Each run logs the DEBUG message above.

**Exact log template** (from line 98-99):
```
Not pulling schema from <endpoint>, because either the node is dead, it is not a part of the token ring, or DSE version at that node is not compatible
```
Level: **DEBUG** (not WARN/INFO).

**Other operator-visible effects:**
- `nodetool describecluster` / `nodetool gossipinfo`: Shows the peer's `SCHEMA_COMPATIBILITY_VERSION` as absent/empty.
- **No "schema disagreement" warning at DDL time** on DSE — DDL announcements simply skip incompatible peers (silent at DEBUG).
- **No metric** exposed for skipped incompatible peers (only `SchemaPullScheduled` etc. for successful scheduling).
- The peer's `SCHEMA` (ordinal 2) value differs but is ignored for pull/push decisions.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:80-122, 339-342`, `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaManager.java:1225-1247, 1208-1216`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2768-2770` (updateEndpointCompatibilityVersion).

**Confidence.** HIGH

---

### Q19.06 — `versions.set` on the DSE side after a failed attempt

**Answer.**
After the "intentionally failed first attempt" (HCD 1.2 replies 10 to DSE's msg1=1536, DSE sends msg3=10 and stores `OSS_30` for the peer):

**Does anything reset that entry?**
1. **Peer marked down**: `Gossiper.removeEndpoint` (line 529) calls `MessagingService.resetVersion(endpoint)` which does `versions.remove(endpoint)`. **Yes**, if the peer is removed from gossip.
2. **Gossip `NET_VERSION` update**: If the peer later sends `NET_VERSION` via gossip, `StorageService.updateNetVersion` calls `MessagingService.setVersion(endpoint, ...)` which **overwrites** the entry. **Yes**, on next gossip receipt.
3. **Explicit `resetVersion`**: Only called from `Gossiper.removeEndpoint` (line 529) and `MessagingService` itself.

**Would a stale `OSS_30` entry survive a DSE restart?**
- **No**. The `MessagingService.versions` map is a `ConcurrentHashMap<InetAddress, MessagingVersion>` (line 868) held **in memory only**.
- It is **not persisted** in `nodes/` files (which store `NodeInfo` with host_id, tokens, ports, etc., but not messaging versions).
- On DSE restart, the map is empty; versions are re-learned from gossip `NET_VERSION` or from inbound handshakes.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868, 876-887` (versions map, resetVersion), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529` (removeEndpoint calls resetVersion), `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/` (NodeInfo fields — no messaging version).

**Confidence.** HIGH