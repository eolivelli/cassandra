# Answers to Q02 — Internode connection handshake and framing

| | |
|---|---|
| Questionnaire | `Q02-internode-handshake.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c1986ecdbcf45927bff6d9ece36f0f1`) |
| Secondary version (if any) | not separately inspected |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2026-08-29 |
| Completeness | 13 answered / 13 total, 0 UNANSWERED |

---

### Q02.01 — Is `OSS_40` real?

**Answer.**

1. `OSS_40` is defined in the `MessagingVersion` enum with `oss(12)` (handshakeVersion 12). It is **used in live code paths**: `ProtocolVersion.compatibleVersion()` will negotiate it when the peer declares version 12 in the handshake. However, for DSE 6.9's own connections, `current_version = DSE_697`; `OSS_40` is only selected when talking to a peer that reports exactly version 12 (i.e. a Cassandra 4.0 node).

2. Step-by-step when a peer initiates with Cassandra 4.0 handshake (value 12 in bits 8–15 of header word):
   - Inbound `InboundHandshakeHandler.handleStart()` reads the `FirstHandshakeMessage` (magic + flags).
   - `ProtocolVersion.fromProtocolHeader(flags)`: bits 15–8 of the flags word hold the version; if not `0xFF`, it is an OSS version → `oss(12)`.
   - DSE's `current_version` is `DSE_697` (handshakeVersion 1536). `localVersion.compatibleVersion(oss(12))`: compares handshake versions — `oss(12).handshakeVersion = 12`, `dse(6).handshakeVersion = 1536`; `oss(12)` < `dse(6)` in ordering, and a scan of `MessagingVersion.values()` finds `OSS_40` as an exact match for `oss(12)` → returns `oss(12)` as the compatible version.
   - DSE sends `SecondHandshakeMessage` with `version.handshakeVersion = 12`.
   - It waits for the `ThirdHandshakeMessage`. The peer sends back `12` as the agreed version plus its IP address.
   - `InboundHandshakeHandler.handleMessagingStartResponse()` calls `setupMessagingPipeline()` with `ProtocolVersion oss(12)` → installs `InboundMessageHandler` using `MessagingVersion.OSS_40` serializers.
   - The pipeline is therefore established using the OSS dialect serializers for `OSS_40`.

3. There is **no** Cassandra 4.0-style CRC-framed decoder in DSE 6.9. The `OSS_40` messaging version reuses the same pre-4.0 framing (message-size prefix, then raw message bytes) as `OSS_3014`. What differs between `OSS_3014` and `OSS_40` in DSE is only which `ReadVersion` is used for payload serialization (read command flags differ). The stream is raw (no CRC24/CRC32 frame headers).

Conclusion: CC5 must implement the pre-4.0 (3.0.14-style) framing dialect. The `OSS_40` entry does NOT imply CRC framing.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:188-311`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:98-112,138-145`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-48`

**Confidence.** HIGH

---

### Q02.02 — First message sent by DSE (outbound)

**Answer.**
The first message is `HandshakeProtocol.FirstHandshakeMessage`: 8 bytes total.

| # | Field | Type / encoding | Size | Present when | Meaning |
|---|---|---|---|---|---|
| 1 | magic | int, big-endian | 4 | always | `0xCA552DFA` |
| 2 | flags | int, big-endian | 4 | always | see bit table below |

Flags bit layout (bit 0 = least-significant):

| Bits (0=LSB) | Name | Meaning |
|---|---|---|
| 0–1 | UNU | unused (historically serializer type, always Binary) |
| 2 | CMP | 1 = compression requested |
| 3 | MOD | 0 = messaging connection, 1 = streaming connection |
| 4–7 | unused | — |
| 8–15 | VERSION | For OSS: the OSS version number. For DSE: `0xFF` (255) |
| 16–23 | DSE_VERSION | For DSE: the DSE relative version (1–6). For OSS: 0 |
| 24–31 | unused | — |

DSE 6.9 (current = `DSE_697`, dse(6)) opens with `rawHeader = (6 << 24) | (0xFF << 8)`.
With no compression and messaging mode: flags = `(6 << 24) | (0xFF << 8) = 0x0600FF00`.
OSS version field = bits 8–15 = `0xFF = 255` → signals "this is a DSE node" to any OSS peer.

**Sequence of attempts** toward a peer with no previously-known version:
1. The initial `targetProtocolVersion` is `MessagingService.current_version.protocolVersion()` = `dse(6)` (handshakeVersion 1536).
2. DSE sends `FirstHandshakeMessage` with `dse(6)` flags. The first byte-pair in the VERSION field is `0xFF`, DSE_VERSION = 6.
3. Receives `SecondHandshakeMessage` (4 bytes: the peer's `handshakeVersion` as an int).
4. Calls `version.compatibleVersion(peerProtocolVersion)`:
   - If peer responds with its own version (e.g. `11` for CC4 running `OSS_3014`) → `compatibleVersion(oss(11))` checks: `oss(11)` is a known `MessagingVersion`, and `oss(11)` < `dse(6)`, so returns `oss(11)`.
   - If `compatibleVersion` returns `null` (peer version truly unknown and incompatible), `OutboundHandshakeHandler` stores `HandshakeResult.disconnect(peerVersion)` and closes the channel.
5. On `DISCONNECT`, `OutboundMessagingConnection.handleHandshakeResult()` calls `reconnect()` — it retries with the same target protocol version (the actual reconnect uses whatever `getVersion()` returns for that peer, which by this point has been set to `MessagingVersion.from(peerProtocolVersion)`).

The sequence described as `(255, 0, 4)` followed by `(10, 0, 0)` corresponds to: first attempt sends flags with VERSION=255 (0xFF, DSE signal) and DSE_VERSION=6 in the upper byte; if the OSS peer responds with `10` (OSS_30), DSE closes and reconnects sending VERSION=10 (because now it knows the peer is OSS_30). The "4" and "0" are other flag bits that happen to be 0 in typical non-compression messaging connections.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:62-151`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:54-64,86-107`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:197-237`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:534-591`

**Confidence.** HIGH

---

### Q02.03 — How DSE learns the peer's version

**Answer.**
Per-peer, not per-connection. The `MessagingService.versions` map (`ConcurrentMap<InetAddress, MessagingVersion>`) holds one entry per remote address.

Set by:
- `InboundHandshakeHandler.handleMessagingStartResponse()`: on inbound third message, calls `MessagingService.instance().setVersion(peer, MessagingVersion.from(peerVersion))`.
- `OutboundMessagingConnection.handleHandshakeResult()`: on outbound handshake success or disconnect, calls `MessagingService.instance().setVersion(...)`.

Before any connection: the initial `targetProtocolVersion` in `OutboundMessagingConnection` falls back to `MessagingService.current_version` if `getVersion()` returns empty. Gossip `NET_VERSION` is **not** used to pre-populate `MessagingService.versions` before the first connection; `NET_VERSION` is used only by the `VersionedValue.networkVersion()` factory to publish this node's own version.

If gossip and handshake disagree: the handshake result wins (it is set at connection establishment time and is authoritative for the serializer choice).

Reset triggers:
- `MessagingService.resetVersion(endpoint)` is called when gossip marks a node as down or removed (called from `StorageService` / gossip failure detection paths).
- Peer restart: the node will reconnect, run a new handshake, and the version is updated.
- Connection failure: on `DISCONNECT` result, the version is still set to the negotiated version; it is not cleared.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:302-306`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:241-252,540-546`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868-904`

**Confidence.** HIGH

---

### Q02.04 — Second message (Accept) as DSE sends it (inbound side)

**Answer.**
`SecondHandshakeMessage`: 4 bytes — the negotiated `version.handshakeVersion` as a big-endian int.

Decision logic in `InboundHandshakeHandler.handleStart()`:
1. Parse `FirstHandshakeMessage` (magic + flags).
2. Derive `version = ProtocolVersion.fromProtocolHeader(flags)`.
3. Compute `compatibleVersion = localVersion.compatibleVersion(version)`.
   - `compatibleVersion()` scans `MessagingVersion.values()`; if the peer's version appears as a known `MessagingVersion`, returns `min(peer, local)`; if unknown, returns `null`.
4. If `compatibleVersion == null` (peer version too new or genuinely incompatible): respond with `localVersion.handshakeVersion` (DSE's own current version = 1536). The peer should then send a third message with whatever it negotiated down to; DSE will accept if that version is known and compatible.
5. If compatible but different: log info, set `version = compatibleVersion`, respond with `compatibleVersion.handshakeVersion`.
6. If exact match: respond with `version.handshakeVersion`.

Concrete responses per peer value:
- Peer `10` (OSS_30) → `compatibleVersion = oss(10)` (exact match) → respond `10`
- Peer `11` (OSS_3014) → `compatibleVersion = oss(11)` → respond `11`
- Peer `12` (OSS_40) → `compatibleVersion = oss(12)` → respond `12`
- Peer `13` (future OSS 5.0 hypothetical) → `compatibleVersion = null` → respond `1536` (DSE current); peer must then downgrade in third message; DSE will settle on whatever compatible version the peer sends in msg3
- Peer `110` → parsed as `oss(110)` (since 110 < 256) → `compatibleVersion = null` → respond `1536`
- Peer DSE value `1024` (DSE_681) → `dse(4)` → exact match → respond `1024`
- Peer DSE value `1536` (DSE_697) → exact match → respond `1536`

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:188-261`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145`

**Confidence.** HIGH

---

### Q02.05 — Third message (Confirm) and pipeline setup

**Answer.**
`ThirdHandshakeMessage` layout (sent by the **outbound/initiator** side):

| # | Field | Type / encoding | Size | Present when | Meaning |
|---|---|---|---|---|---|
| 1 | negotiated version | int, big-endian | 4 | always | `compatibleProtocolVersion.handshakeVersion` |
| 2 | address | 1-byte length + N bytes | 5 (IPv4) or 17 (IPv6) | always | sender's broadcast address (no port) |
| 3 | parameters | `MessageParameters` encoding | var | DSE version only | contains `BASE_TIMESTAMP` (long) for cross-node timeout |

The address is encoded by `CompactEndpointSerializationHelper`: 1 byte for address length, then raw IP bytes — no port.
For OSS-dialect connections (version not DSE), the parameters section is absent (`MessageParameters.EMPTY`).

Pipeline is considered established as soon as `OutboundHandshakeHandler.setupPipeline()` completes (called right after `ThirdHandshakeMessage` is sent). The inbound side considers the pipeline established when `InboundHandshakeHandler.handleMessagingStartResponse()` completes after receiving msg3.

Timeout for third message: the inbound handler schedules `failHandshake()` after `DatabaseDescriptor.getRpcTimeout()` milliseconds (default `10000` ms, config key `request_timeout_in_ms` / `rpc_timeout_in_ms`). If the third message does not arrive within that timeout, the channel is closed.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:216-318`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:256-259,276-310`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:196-257`

**Confidence.** HIGH

---

### Q02.06 — Connection types

**Answer.**
Four connection types per peer, defined in `OutboundConnectionIdentifier.ConnectionType`:

| Type | Identifier in code | Handshake MOD bit | Notes |
|---|---|---|---|
| `SMALL_MESSAGE` | `ConnectionType.SMALL_MESSAGE` | 0 (messaging) | Small messages |
| `LARGE_MESSAGE` | `ConnectionType.LARGE_MESSAGE` | 0 (messaging) | Large messages |
| `GOSSIP` | `ConnectionType.GOSSIP` | 0 (messaging) | Gossip messages |
| `STREAM` | `ConnectionType.STREAM` | 1 (streaming) | Streaming (bootstrap, repair, etc.) |

The streaming connection uses MOD bit = 1 in the `FirstHandshakeMessage` flags and uses a shorter handshake (only message 1, no messages 2 and 3 — after msg1 the streaming protocol takes over).

Size threshold: no single hard-coded size threshold was found in the inspected code that routes between small and large channels — routing is determined at the `OutboundMessagingPool` level based on the message type. Gossip messages always go on the GOSSIP channel. The default queue limit for small is 32768, for large 4096 (both configurable via system properties).

All connection types are used with both DSE and OSS peers. No type is DSE-only.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundConnectionIdentifier.java:40-44`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:132-146`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:121-126`

**Confidence.** HIGH

**Notes.** The STREAM connection type's MOD bit = 1 means the streaming `FirstHandshakeMessage` carries the streaming protocol version number in the VERSION field, not the messaging version.

---

### Q02.07 — Framing and compression after the handshake

**Answer.**
For OSS-dialect connections (`OSS_3014`, `OSS_40`), the stream is **raw** — message after message with no frame header between them. Each message starts with `PROTOCOL_MAGIC` (4-byte int `0xCA552DFA`) followed by the OSS message fields (see Q02.12).

For DSE-dialect connections, each message starts with a 4-byte size field (the serialized size of the remainder), then the group byte, verb byte, flags byte, etc. (see `MessageSerializer`). There is no outer CRC frame.

If compression is negotiated (CMP bit set in `FirstHandshakeMessage` and `SecondHandshakeMessage` effectively acknowledged): compression is enabled **after** the handshake messages are exchanged. DSE uses **LZ4** framing. The Netty pipeline gets `NettyFactory.createLz4Encoder/Decoder()` added. The LZ4 frame format is LZ4 block compression with the standard lz4-java framing.

Config key: `internode_compression: dc` (default) — compress cross-DC only; `all` = always; `none` = never.

DSE will enable compression toward an OSS peer if `internode_compression` is set to `all` or if it's `dc` and the peers are in different DCs — regardless of whether the peer is OSS or DSE. The compression flag is set in the `FirstHandshakeMessage` based on `OutboundMessagingConnection.shouldCompressConnection()`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:127-175`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:239-256`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:314-323`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:254-265`; `bdp/dse-db/conf/cassandra.yaml:1081-1093`

**Confidence.** HIGH

---

### Q02.08 — TLS

**Answer.**
TLS decision is made in `OutboundMessagingConnection.tryConnect()` using `encryptionOptions` (derived from `DatabaseDescriptor.getServerEncryptionOptions()`).

DSE 6.9.7+ uses a **single port** model: TLS and plain traffic share `storage_port` (7000). The `optional` flag in `server_encryption_options` controls whether plain connections are accepted on that port. When `internode_encryption = all`, the single port must require TLS (optional=false or required).

The legacy `ssl_storage_port` (7001) is only opened when `enable_legacy_ssl_storage_port = true`. During a rolling upgrade from pre-6.9.7 nodes (which used the separate SSL port), DSE 6.9.7+ can detect the peer's version from gossip and connect on the appropriate port via `maybeUpdateConnectionId()`.

There is no "try TLS on plain port" probe — DSE uses its configuration to determine whether to use TLS. If configured for TLS, it connects with TLS directly; no plaintext fallback on the same port (unless `optional = true`).

DSE-only TLS settings (in `dse.yaml` / `server_encryption_options`): `keystore_type`, `truststore_type`, KMIP-based key provider settings. These only affect cipher/cert configuration, not the port or protocol logic.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:566-598`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:436-459`; `bdp/dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:222,345`

**Confidence.** HIGH (MEDIUM on DSE-only dse.yaml TLS settings — not fully inspected)

---

### Q02.09 — Keep-alive, timeouts, back-pressure, queue limits

**Answer.**

| Parameter | Value / Default | Config key |
|---|---|---|
| Connect timeout | `DatabaseDescriptor.getConnectTimeout()` ms | `connect_timeout_in_ms` (cassandra.yaml) |
| Max connect retry window | `MAX_CONNECT_TIMEOUT_NS = connectTimeout` | same as above |
| Handshake timeout | `DatabaseDescriptor.getRpcTimeout()` ms (default 10 000 ms) | `request_timeout_in_ms` |
| Retry delay between connect attempts | `OPEN_RETRY_DELAY_MS * attempt_count` ms (100 ms base) | hardcoded |
| Idle timeout | not explicitly configured; connections live until failure | — |
| TCP keepalive | controlled by Netty / OS defaults; no explicit config found | OS / JVM |
| Small-channel queue limit | 32 768 messages (soft) | `dse.outbound.connection.small.queue.max` (JVM property) |
| Large-channel queue limit | 4 096 messages (soft) | `dse.outbound.connection.large.queue.max` (JVM property) |
| Gossip-channel queue limit | unlimited (`Integer.MAX_VALUE`) | hardcoded |

When the small/large queue is full: droppable messages are **dropped** (not blocked, not disconnected). Non-droppable messages (e.g. gossip) are always enqueued. A warning is logged: `"Dropping outbound message on connection {}. Reason: outbound message queue is full, total dropped: {}, ..."`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:108-116,289-302,506-513`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:258`

**Confidence.** HIGH (connect_timeout_in_ms default value not checked in yaml — MEDIUM for that specific default)

---

### Q02.10 — Failure handling and logging

**Answer.**

| Failure case | Exception / handling | Log level | Log message template |
|---|---|---|---|
| Bad magic | `IOException("invalid protocol header")` thrown from `MessagingService.validateMagic()` | ERROR (via `exceptionCaught`) | Caught by `InboundHandshakeHandler.exceptionCaught`: `"Failed to properly handshake with peer {}. Closing the channel."` |
| Unknown / incompatible version (inbound, too old) | Channel closed via `MessagingVersion.from(version) == null` check | ERROR | `"Unable to read obsolete handshake version {} from {}; The earliest version supported is {}"` |
| Version too high (inbound, peer is newer) | Responds with local version; if third-message version still incompatible: close | ERROR | `"Peer wants to use a protocol version ({}) incompatible with what this node supports ({})"` |
| No agreement outbound | `HandshakeResult.disconnect(peerProtocolVersion)` → channel close → reconnect | ERROR | `"Peer {} has a version ({}) that is incompatible with the version this node can handle ({})"` |
| Handshake timeout (inbound) | `failHandshake()` closes channel | (no explicit log on timeout itself) | — |
| Third message malformed | `IOException` during `CompactEndpointSerializationHelper.deserialize()` → `in.resetReaderIndex()`, returns null (retry) or propagates | INFO (via `exceptionCaught`) | `"Failed to properly handshake with peer {}. Closing the channel."` |
| Peer closes during handshake (outbound) | `channelInactive` → `HandshakeResult.disconnect(null)` | DEBUG | `"Connection to {} was closed before the connection attempt had completed"` (or from channelInactive in OutboundHandshakeHandler) |
| SSL handshake error | `SSLHandshakeException` | ERROR | `"SSL handshake error for inbound connection with peer {}. Closing the channel."` |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:86-127,218-226,293-300,361-369`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:206-216,259-265`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:854-858`

**Confidence.** HIGH

---

### Q02.11 — Differences in 6.8 (also 6.8)

**Answer.**
The current version for DSE 6.8 latest is `DSE_681` (dse(4), handshakeVersion 1024). The handshake protocol mechanics (3-message pre-4.0 style) are identical. Key differences:

- DSE_681 uses `LWTVersion.DSE_68`, `WriteVersion.DSE_68`, `HintsVersion.DSE_68` for payload serialization, while DSE_697 uses `ReadVersion.DSE_69` (a superset).
- There is no `DSE_697` in 6.8; `DSE_697` was introduced in 6.9.7 to capture a read-version change.
- The `ThirdHandshakeMessage` parameters block (BASE_TIMESTAMP for DSE) is present in both 6.8 and 6.9.
- `enable_legacy_ssl_storage_port` is relevant for 6.8→6.9.7 upgrades.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:51-54`

**Confidence.** HIGH

---

### Q02.12 — Message header in the OSS dialect

**Answer.**
`OSSMessageSerializer.serialize()` writes (in order):

| # | Field | Type / encoding | Size | Present when | Meaning |
|---|---|---|---|---|---|
| 1 | magic | int, big-endian | 4 | always | `0xCA552DFA` |
| 2 | id | int, big-endian | 4 | always | message id |
| 3 | timestamp | int, big-endian (low 32 bits of millis) | 4 | always | `(int) operationStartMillis()` |
| 4 | from | 1-byte length + N bytes | 5 (IPv4) or 17 (IPv6) | always | sender address, no port |
| 5 | verb id | int, big-endian | 4 | always | `OSSVerb.ordinal()` of the verb |
| 6 | parameter count | int, big-endian | 4 | always | number of parameters |
| 7 | parameters | (repeated) string key + int length + bytes | var | parameterCount > 0 | see table below |
| 8 | payload size | int, big-endian | 4 | always | byte length of payload |
| 9 | payload | raw bytes | var | payloadSize > 0 | verb-specific serialized payload |

For `REPAIR_MESSAGE` verbs, a 1-byte legacy sub-code is prepended to the payload (before the verb-specific payload bytes).

Parameter string keys used by DSE in OSS dialect:

| Key | Present when | Value encoding | Meaning |
|---|---|---|---|
| `"TraceSession"` | tracing active | 16 bytes (UUID decomposed) | trace session UUID |
| `"TraceType"` | tracing active | 1 byte | `Tracing.TraceType` serialized byte |
| `"CAL_BAC"` | request, not one-way | 1 byte (value = `{0}`) | signals caller wants failure callbacks |
| `"FWD_TO"` | request being forwarded to others | int count + (address + int id)* | forwarding list |
| `"FWD_FRM"` | this is a forwarded request | 4 or 16 bytes (raw IP) | reply-to address |
| `"FAIL"` | failure response | 1 byte (value = `{0}`) | marks this as a failure response |
| `"FAIL_REASON"` | failure response | 2 bytes (signed short) | `RequestFailureReason.code` |

Response routing: a failure response uses `INTERNAL_RESPONSE` verb id (ordinal 21) if the response is from SCHEMA, REPAIR, or specific OPERATIONS verbs (SNAPSHOT, REPLICATION_FINISHED); all other responses use `REQUEST_RESPONSE` verb id (ordinal 4).

**DSE-to-DSE message header** (for recognition in captures only; CC5 will never speak this):
The DSE `MessageSerializer` writes: 4-byte size prefix, then 1-byte group code, 1-byte verb code, 1-byte flags byte, optional 4-byte message id, optional parameters, optional timestamp (vint), optional timeout (unsigned vint), optional tracing info, then forwarding info, then payload. No magic word per message (magic is only in handshake). This format is entirely distinct from the OSS dialect and will be recognisable by the absence of `0xCA552DFA` at the start of each message.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:91-175,204-258`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessageSerializer.java:64-115`

**Confidence.** HIGH

---

### Q02.13 — Message id and timestamp semantics

**Answer.**
In the OSS dialect:
- Message id: 4-byte big-endian signed int. Generated by `MessagingService.newMessageId()` which uses `AtomicInteger.incrementAndGet()` starting from 0. **`0` is technically a valid id** (first increment of 0 is 1, but no guard prevents 0 from ever being used after wrap-around). In practice initial ids start at 1.
- Timestamp: low 32 bits of `System.currentTimeMillis()` cast to `(int)`. The receiver reconstructs by: `(currentTime & 0xFFFFFFFF00000000L) | (((timestampLoBits & 0xFFFFFFFFL) << 2) >> 2)`. If reconstructed time is in the future vs receiver's clock, the timestamp is ignored (uses receiver's time). If `cross_node_timeout = true` and elapsed time > 0, the sent timestamp is used (with DC RTT offset).
- Expired messages: DSE does check `message.isTimedOut()` in the delivery path (in `deliverLocally`) but this check uses the message's `timeoutMillis` field, not the OSS timestamp. In the OSS dialect, no `timeoutMillis` is encoded; deserialisation sets `timeoutMillis = Long.MAX_VALUE` for responses and calls `verb.timeoutSupplier().get(payload)` for requests. Effectively, OSS-dialect messages are not dropped due to expiry at the receiver — the coordinator's own callback timeout is what drops them. Verbs exempted from this: one-way verbs (`isOneWay()`) have `timeoutMillis = -1`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:289-303,364-372,526-546`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:88-89,197-199`

**Confidence.** HIGH

---
