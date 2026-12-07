# Answers to Q12 — Handshake: exact bytes and exact state machine

| | |
|---|---|
| Questionnaire | `Q12-handshake-exact-bytes.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` (relative version 4) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | Bob |
| Date | 2025-09-25 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q12.01 — Resolve the bit-position contradiction

**Answer.**
The contradiction is resolved: **the DSE relative version occupies bits 24–31 of the flags word (the high byte of the 32-bit header)**, not bits 16–23. The text in A02.02 saying `(6 << 24)` was correct; the bit table saying bits 16–23 was wrong.

DSE encodes the flags word as follows (big-endian bit numbering, bit 31 = MSB):

| Bits | Width | Name | Value / Meaning |
|---|---|---|---|
| 0–1 | 2 | UNU | Unused (historically "serializer type", always 0) |
| 2 | 1 | CMP | Compression enabled (1 = yes) |
| 3 | 1 | MOD | Connection mode (1 = streaming, 0 = messaging) |
| 4–7 | 4 | — | Unused |
| 8–15 | 8 | OSS version | For DSE this is always **0xFF** (255) to force OSS peers to settle on their own version |
| 16–23 | 8 | — | Unused (reserved for future OSS use) |
| 24–31 | 8 | **DSE relative version** | DSE messaging version (1 = DSE_60, 2 = DSE_603, 3 = DSE_68, 4 = DSE_681, 5 = DSE_69, 6 = DSE_697) |

This is implemented in `ProtocolVersion.dse(int)` (`bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:60-64`):
The factory computes `rawHeader = (version << 24) | (0xFF << 8)` and `handshakeVersion = version << 8`.
The `handshakeVersion` field (used in msg2/msg3) is `version << 8` (i.e., the DSE relative version in the high byte of a 16-bit word). The `rawHeader` is `(version << 24) | (0xFF << 8)`.

**Exact 8-byte hex of the first handshake message (PROTOCOL_MAGIC + flags):**

PROTOCOL_MAGIC is always `0xCA552DFA` (big-endian). The flags word = `rawHeader | (CMP ? 4 : 0) | (MOD ? 8 : 0)`.

| Case | DSE release | Relative version | rawHeader (hex) | Flags no CMP (hex) | Full 8 bytes (hex) |
|---|---|---|---|---|---|
| (a) SMALL_MESSAGE, no compression | 6.8.1+ | 4 | `04 FF 00 00` | `04 FF 00 00` | `CA 55 2D FA 04 FF 00 00` |
| (b) SMALL_MESSAGE, no compression | 6.9.0–6.9.6 | 5 | `05 FF 00 00` | `05 FF 00 00` | `CA 55 2D FA 05 FF 00 00` |
| (c) SMALL_MESSAGE, no compression | 6.9.7+ | 6 | `06 FF 00 00` | `06 FF 00 00` | `CA 55 2D FA 06 FF 00 00` |
| (d) SMALL_MESSAGE, **with** compression | 6.9.7+ | 6 | `06 FF 00 00` | `06 FF 00 04` | `CA 55 2D FA 06 FF 00 04` |
| (e) GOSSIP connection | 6.9.7+ | 6 | `06 FF 00 00` | `06 FF 00 00` | `CA 55 2D FA 06 FF 00 00` |
| (f) LARGE_MESSAGE connection | 6.9.7+ | 6 | `06 FF 00 00` | `06 FF 00 00` | `CA 55 2D FA 06 FF 00 00` |

**Connection type is NOT encoded in the flags.** The three messaging connection types (SMALL_MESSAGE, LARGE_MESSAGE, GOSSIP) are distinguished by **separate Netty channel pools on the outbound side** (`OutboundMessagingPool` manages three connection types per peer, `OutboundConnectionIdentifier.ConnectionType` enum). On the inbound side, all three use the same handshake; the connection type is known from which server socket accepted the connection (all on the same storage port). Streaming connections use `MOD=1` and a different handshake (only msg1).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:60-102`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:61-100`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:131-146`.

**Confidence.** HIGH

**Notes.** The `0xFF` in bits 8–15 ensures any OSS peer (which reads only bits 8–15 as the version) sees version 255, treats DSE as "newer", and settles on its own OSS version. DSE reads the full header via `fromProtocolHeader` which checks `version == 0xFF` then extracts the DSE version from bits 24–31.

---

### Q12.02 — Per-value state machine after msg2 (outbound side)

**Answer.**
DSE outbound handshake (`OutboundHandshakeHandler.decode`, `HandshakeProtocol.SecondHandshakeMessage`) receives msg2 as a 4-byte int = peer's `handshakeVersion`. For each value:

| msg2 value | Meaning | `compatibleVersion` returns | Sends msg3 on same socket? | Stores in version map | Reconnects? Next msg1 flags |
|---|---|---|---|---|---|
| `10` (OSS_30) | Peer is OSS 3.0 | `OSS_30` (peer version) | **Yes** — sends msg3 with `OSS_30`, no parameters block | `OSS_30` | No |
| `11` (OSS_3014) | Peer is OSS 3.0.14 | `OSS_3014` | **Yes** — sends msg3 with `OSS_3014`, no parameters | `OSS_3014` | No |
| `12` (OSS_40) | Peer is OSS 4.0 | `OSS_40` | **Yes** — sends msg3 with `OSS_40`, no parameters | `OSS_40` | No |
| `13` | Unknown OSS (future) | `OSS_40` (previous known) | **Yes** — sends msg3 with `OSS_40` | `OSS_40` | No |
| `110` | DSE relative 110? Not a real DSE version; see notes | `null` (no match in `MessagingVersion.values()`) | **No** — closes socket, result=DISCONNECT | — | **Yes** — retries with DSE_697 msg1 (`06 FF 00 00`) |
| `1024` (4 << 8) | DSE 6.8.1 (relative 4) | `DSE_681` | **Yes** — sends msg3 with `DSE_681`, **with** parameters block | `DSE_681` | No |
| `1280` (5 << 8) | DSE 6.9.0–6.9.6 (relative 5) | `DSE_69` | **Yes** — sends msg3 with `DSE_69`, **with** parameters block | `DSE_69` | No |
| `1536` (6 << 8) | DSE 6.9.7+ (relative 6) | `DSE_697` | **Yes** — sends msg3 with `DSE_697`, **with** parameters block | `DSE_697` | No |
| `0` | Invalid | `null` | **No** — closes, DISCONNECT | — | Yes — retries with DSE_697 |
| Negative | Invalid | `null` | **No** — closes, DISCONNECT | — | Yes — retries with DSE_697 |

**HCD 1.2 interaction explained:** HCD 1.2 (as lab reference) answers `10` (OSS_30) to DSE's first msg1. DSE (outbound) receives `10`, `compatibleVersion` returns `OSS_30`, DSE sends msg3 with `OSS_30` (no parameters). HCD 1.2 then reconnects (because its `Initiate.maybeDecode` expects DSE version in bits 24–31) and sends msg1 with version byte `11` (OSS_3014). DSE receives `11`, `compatibleVersion` returns `OSS_3014`, sends msg3 with `OSS_3014`. HCD 1.2 accepts this and the connection settles on OSS_3014. DSE's second attempt uses msg1 with version byte `10` because HCD 1.2's first reply was `10`; DSE's outbound logic always uses the version it *thinks* the peer supports (from its version map or initial assumption). After the first DISCONNECT/reconnect, DSE learns the peer only speaks OSS and retries with OSS_3014.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:196-237`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`.

**Confidence.** HIGH

**Notes.** DSE never sends msg3 if `compatibleVersion` returns `null` — it immediately closes the channel (`ctx.close()`) and the `HandshakeResult.disconnect` triggers a reconnect via `OutboundMessagingConnection.reconnect()` with exponential backoff (100ms × attempt, capped at 10). The reconnect uses the same `targetProtocolVersion` (DSE_697) unless the peer's version was learned via inbound connection (see `maybeUpdateConnectionId`).

---

### Q12.03 — Inbound: DSE receives a Cassandra 4.0-style Initiate

**Answer.**
A Cassandra 4.0-style Initiate has: version byte (bits 8–15) = 110, bits 16–23 = 12 (min), bits 24–31 = 110 (max), followed by CRC32 (4 bytes) and address.

**What DSE does:**
1. `FirstHandshakeMessage.maybeDecode` reads the 8-byte header (magic + flags). It extracts:
   - `version = ProtocolVersion.fromProtocolHeader(flags)` → sees bits 8–15 = 110 (not 0xFF), so treats it as **OSS version 110**.
   - `mode = MESSAGING` (bit 3 = 0)
   - `compressed = (flags & 4) != 0`
2. `InboundHandshakeHandler.handleStart` receives this `FirstHandshakeMessage` with `version = OSS_110` (handshakeVersion=110).
3. `MessagingVersion.from(OSS_110)` returns `OSS_40` (the highest known OSS version ≤ 110).
4. `localVersion.compatibleVersion(peerVersion)` → `OSS_40.compatibleVersion(OSS_110)` returns `OSS_40` (since 110 > 40, returns local).
5. DSE sends **msg2 = 12** (OSS_40's handshakeVersion) and waits for msg3.
6. The trailing CRC32 + address bytes **remain in the ByteBuf** (not consumed by handshake decoder). When DSE tries to read msg3, those bytes will be interpreted as msg3's version/int, causing a parse error or version mismatch, and the connection will fail.

**If min/max = 0 and version byte = 11 (pre-4.0 retry):**
1. Flags word has bits 8–15 = 11, bits 16–31 = 0.
2. `fromProtocolHeader` → `OSS_11` (handshakeVersion=11).
3. `MessagingVersion.from(OSS_11)` → `OSS_3014` (highest known ≤ 11).
5. DSE sends **msg2 = 11** (OSS_3014).
6. No trailing bytes (pre-4.0 has no CRC/address in msg1), so msg3 is read cleanly.

**Log lines:**
- `"Connection version 110 from <peer>"` (trace)
- `"Peer <peer> wants to use a protocol version (oss(110)) different but compatible with what this node supports (dse(6)). Agreed on version 12."` (info) — for the 4.0-style case
- `"Peer <peer> wants to use a protocol version (oss(11)) different but compatible with what this node supports (dse(6)). Agreed on version 11."` — for the retry case

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:98-102`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:188-260`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139`.

**Confidence.** HIGH

**Notes.** The 4.0-style Initiate with CRC32 will **break DSE's inbound handshake** because the handshake decoder expects exactly 8 bytes for msg1, then 4 bytes for msg2, then msg3. The extra CRC32+address bytes are not skipped and corrupt msg3 parsing. This is why HCD 1.2 must retry with the pre-4.0 style (version byte 11, no CRC).

---

### Q12.04 — Inbound: msg3 handling

**Answer.**
When DSE (inbound) receives msg3 (`ThirdHandshakeMessage.maybeDecode`):
1. Reads `handshakeVersion` (4 bytes) → `peerVersion = ProtocolVersion.fromHandshakeVersion(handshakeVersion)`.
2. Reads address via `CompactEndpointSerializationHelper.deserialize` (5 bytes IPv4, 17 bytes IPv6).
3. **If `version.isDSE` (the version negotiated in msg2)**: reads parameters block via `MessageParameters.serializer().deserialize(in)`. The parameters block contains `BASE_TIMESTAMP` (long).
4. **If `!version.isDSE` (OSS version)**: parameters block is **not read**; `MessageParameters.EMPTY` is used.
5. Calls `version.compatibleVersion(peerVersion)` where `version` is the negotiated version from msg2.
6. **If `peerVersion.equals(compatibleVersion)`**: handshake succeeds, sets peer version in `MessagingService`, proceeds.
7. **If not equal**: logs error, closes connection, handshake fails.

**Re-derives version from msg3?** Yes — `peerVersion` from msg3 is used for the final compatibility check (step 5). The msg2 value is only the provisional negotiated version.

**Msg3 version different from msg2?** Allowed. If peer sends msg3 with a different version, DSE re-checks compatibility. Example: DSE answered msg2=1536 (DSE_697), peer sends msg3 with version=11 (OSS_3014). `DSE_697.compatibleVersion(OSS_11)` returns `OSS_11` (since 11 < 1536). They are **not equal** (1536 vs 11), so DSE **closes the connection** and logs: `"Peer wants to use a protocol version (oss(11)) incompatible with what this node supports (dse(6))"`.

**Parameters block for OSS versions?** Must be absent. If extra bytes follow the address for an OSS version, `maybeDecode` will attempt to read them as the parameters block (since `version.isDSE` is false, it skips deserialization, but the bytes remain in the buffer and will corrupt the next message). The decoder does not validate absence; it simply doesn't read them.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:272-292`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:276-311`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145`.

**Confidence.** HIGH

**Notes.** The msg3 version must match the msg2 negotiated version exactly for the handshake to succeed. This is why HCD 1.2's two-step handshake works: first attempt gets msg2=10, DSE sends msg3=10; HCD reconnects, gets msg2=11, DSE sends msg3=11; both match.

---

### Q12.05 — Compression framing

**Answer.**
When `CMP` bit is set in msg1 flags (both sides agree), compression is enabled **after msg3 is sent/received**.

**Encoder/Decoder classes (Netty):**
- Outbound: `Lz4FrameEncoder` (`io.netty.handler.codec.compression.Lz4FrameEncoder`)
- Inbound: `Lz4FrameDecoder` (`io.netty.handler.codec.compression.Lz4FrameDecoder`)

**Creation (NettyFactory.java:378-409):**
The factory methods construct `Lz4FrameEncoder` and `Lz4FrameDecoder` using `LZ4Factory.fastestInstance()`, the configured block size, and a checksum algorithm selected by protocol version.

**Parameters:**
- Block size: `COMPRESSION_BLOCK_SIZE = 1 << 16` (65,536 bytes = 64 KB)
- Checksum: **CRC32** for negotiated protocol ≥ DSE_68 (handshakeVersion ≥ 3 << 8 = 768); **XXHash32** (seed 0x9747b28c) for older versions (OSS, DSE 5.1/6.0).
- Factory: `LZ4Factory.fastestInstance()` (uses JNI if available, else pure Java)
- Framing: **Netty's LZ4 frame format** (compatible with lz4-java `LZ4BlockOutputStream` frame format), not custom.

**Handshake messages compressed?** **No.** Compression is enabled **after** msg3 is sent (outbound) / received (inbound). See `OutboundHandshakeHandler.setupPipeline` and `InboundHandshakeHandler.setupMessagingPipeline` — the compressor/decompressor is added to the pipeline *after* the handshake completes.

**From which byte does compression start?** The first byte of the **first application message** after msg3.

**`internode_compression: dc` with same DC?** `OutboundMessagingConnection.shouldCompressConnection` returns `true` only for `Config.InternodeCompression.all` OR (`dc` AND different DC). Same DC → **no compression** (returns `false`).

**Peer sends uncompressed after CMP negotiated?** The inbound `Lz4FrameDecoder` will fail to decode (checksum error or frame format error), causing an `IOException`, the channel closes, and the connection is torn down. No graceful fallback.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:378-409`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:254-265`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:239-257`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:314-325`.

**Confidence.** HIGH

**Notes.** The checksum algorithm changed at DSE 6.8 (ProtocolVersion ≥ DSE_68) from XXHash32 to CRC32 for better hardware acceleration. This is negotiated implicitly by the protocol version — both sides use the same rule.

---

### Q12.06 — Which port DSE connects to

**Answer.**
DSE chooses the port via `MessagingService.portFor(InetAddress)` (`MessagingService.java:1209-1226`):

The public `portFor(InetAddress)` delegates to a private `portFor(InetAddress, boolean secure)` which returns:
- `storage_port` (default 7000) if `!secure`
- Otherwise, looks up the peer's `MessagingVersion` from the `versions` map (defaulting to `DSE_697` if unknown):
  - If peer version `< DSE_697`: returns `ssl_storage_port` (default 7001)
  - If peer version `>= DSE_697` or unknown: returns `storage_port` (7000) — DSE 6.9.7+ uses a single port for both plain and TLS

**Rules:**
1. If internode encryption is **not required** for that peer (`!secure`): **storage_port** (default 7000).
2. If encryption **is required**:
   - Peer version **known and < DSE_697** (i.e., ≤ DSE_69): **ssl_storage_port** (default 7001).
   - Peer version **unknown** (not in `versions` map) OR **≥ DSE_697**: **storage_port** (7000) — DSE 6.9.7+ uses a single port for both plain and TLS (TLS negotiated via optional SSL handshake on the same port).
   - The `maybeUpdateConnectionId` in `OutboundMessagingConnection` updates the port after learning the peer's version from an inbound connection.

**Gossip STORAGE_PORT (ordinal 17) / STORAGE_PORT_SSL (ordinal 18) are NOT used for outbound port selection.** They are published for informational purposes (so peers know what ports the node listens on), but the outbound logic uses local config + peer version map.

**If gossip value absent or non-numeric?** Not applicable — outbound doesn't read gossip for port. The `portFor` method only uses local config and the `versions` map.

**Method name:** `MessagingService.portFor(InetAddress)` (public) → `portFor(InetAddress, boolean)` (private).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1209-1226`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-459`.

**Confidence.** HIGH

**Notes.** During a rolling upgrade to 6.9.7+, a 6.9.7 node connecting to a pre-6.9.7 peer (which still listens on separate ports) will initially assume single-port (7000) and fail. The peer will then connect inbound to the 6.9.7 node, which learns the peer's version and updates the port for subsequent reconnects.

---

### Q12.07 — Which address DSE believes we are

**Answer.**
On the **inbound side**, DSE uses the **address from msg3** as the peer's identity:
- `ThirdHandshakeMessage.maybeDecode` deserializes the address from msg3.
- `InboundHandshakeHandler.handleMessagingStartResponse` extracts `msg.address` and calls `MessagingService.instance().setVersion(peer, ...)` and `eventHandler.accepted(ctx.channel(), msg.address)`.
- The socket's remote address is used only for authentication (`authenticator.authenticate(addr.getAddress(), addr.getPort())`) and logging.

**If msg3 address differs from socket address (NAT, broadcast address):**
- The msg3 address **wins** for all subsequent messaging (version map, failure detector, hinted handoff, etc.).
- The socket address is used only for the TCP connection itself.
- No validation that they match; DSE trusts msg3's address. This allows a node behind NAT to advertise its public/broadcast address.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:272-292`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:276-311`; `bdp/dse-db/src/java/org/apache/cassandra/net/CompactEndpointSerializationHelper.java` (serialization format).

**Confidence.** HIGH

---

### Q12.08 — Timeouts and reconnect back-off

**Answer.**

| Timeout / Back-off | Value | Property / Code |
|---|---|---|
| **Outbound wait for msg2** | `DatabaseDescriptor.getRpcTimeout()` (default 10,000 ms) | `InboundHandshakeHandler.handleStart` schedules `handshakeTimeout` with this value (`bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:258`) |
| **Inbound wait for msg3** | Same: `DatabaseDescriptor.getRpcTimeout()` | `InboundHandshakeHandler.handleStart` line 258 |
| **Reconnect delay progression** | `OPEN_RETRY_DELAY_MS * min(10, max(1, connectAttemptCount))` where `OPEN_RETRY_DELAY_MS = 100 ms` | `OutboundMessagingConnection.reconnect()` (`bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:622-636`) |
| **Max connect timeout** | `DatabaseDescriptor.getConnectTimeout()` (default 30,000 ms) converted to nanos | `OutboundMessagingConnection.MAX_CONNECT_TIMEOUT_NS` (`bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:109`) |
| **Max attempts before marking unreachable** | **No fixed maximum** — retries indefinitely while `elapsedTimeout < MAX_CONNECT_TIMEOUT_NS`. After timeout expires, connection attempt stops, but the peer is not marked unreachable in gossip; the Failure Detector handles that independently. | `OutboundMessagingConnection.handleConnectionResult` (`bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:506-513`) |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:258`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:109-113, 506-513, 622-636`.

**Confidence.** HIGH

---

### Q12.09 — Streaming handshake bit

**Answer.**
Streaming connections use `MOD=1` (bit 3 = 1) in the flags word. **Only msg1 is sent**; there is no msg2/msg3.

**Exact flags for DSE 6.9.7+ streaming first message (no compression):**
- rawHeader = `06 FF 00 00`
- MOD bit (8) set → flags = `06 FF 00 08`
- Full 8 bytes: `CA 55 2D FA 06 FF 00 08`

**With compression:** flags = `06 FF 00 0C` (CMP=4 + MOD=8) → `CA 55 2D FA 06 FF 00 0C`

**Version in flags:** For streaming, the VERSION field (bits 8–15 for OSS, bits 24–31 for DSE) encodes the **streaming protocol version** (`StreamMessage.StreamVersion`), not the messaging version. DSE 6.9.7+ uses `StreamMessage.StreamVersion.DSE_68` (value 3).

**If a peer sends a streaming first message with an OSS version:**
- `InboundHandshakeHandler.handleStart` decodes the version via `ProtocolVersion.fromProtocolHeader`.
- If OSS version, `StreamMessage.StreamVersion.of(version)` maps it to an OSS stream version.
- If `StreamMessage.CURRENT_VERSION.compareTo(peerStreamVersion) > 0`: logs warning, allows connection (peer can only stream *to* us).
- If `!equals`: logs warning **"newer versions are not supported, terminating connection"**, closes channel, handshake fails.
- DSE **never** sends a streaming handshake to an OSS peer (streaming requires same version).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:75-78, 198-216`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:188-216`; `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamMessage.java` (StreamVersion enum).

**Confidence.** HIGH

---

### Q12.10 — Tests as executable spec

**Answer.**
**HandshakeProtocolTest** (`bdp/dse-db/test/unit/org/apache/cassandra/net/async/HandshakeProtocolTest.java`):
- Parameterized over: `MessagingService.current_version` (DSE_697), `DSE_60`, `OSS_40`, `OSS_30`.
- `firstMessageTest()`: encodes/decodes msg1 for MESSAGING/STREAMING × compressed/uncompressed. Verifies round-trip equality. No hex fixtures.
- `secondMessageTest()`: encodes/decodes msg2 (4-byte handshakeVersion). Verifies round-trip.
- `thirdMessageTest()`: encodes/decodes msg3 (version + address + parameters for DSE). Verifies round-trip.

**InboundHandshakeHandlerTest** (`bdp/dse-db/test/unit/org/apache/cassandra/net/async/InboundHandshakeHandlerTest.java`):
- `handleAuthenticate_Good/Bad/BadSocketAddr`: auth tests.
- `decode_AlreadyFailed`: state machine.
- `handleStart_NotEnoughInputBytes`: partial msg1.
- `handleStart_BadMagic`: wrong PROTOCOL_MAGIC → IOException.
- `handleStart_VersionTooHigh`: peer version > current → accepts, sends local version in msg2.
- `handleStart_VersionLessThan3_0`: peer version < OSS_30 → HANDSHAKE_FAIL.
- `handleStart_HappyPath_Messaging`: full msg1→msg2→msg3 flow with CURRENT_VERSION.
- `handleMessagingStartResponse_NotEnoughInputBytes`: partial msg3.
- `handleMessagingStartResponse_BadMaxVersion`: msg3 version > current → HANDSHAKE_FAIL.
- `handleMessagingStartResponse_HappyPath`: msg3 with CURRENT_VERSION.
- `setupMessagingPipeline_NoCompression/WithCompression`: pipeline construction.
- `setupStreamingPipeline`: streaming handler setup.
- `failHandshake*`: timeout handling.
- `streaming_FromOlderVersionsIsSupported`: OSS_30 streaming → accepted.
- `streaming_FromNewerVersionsIsNotSupported`: OSS_40 streaming → rejected.
- `shouldNotHandshakeIfInternodeEncryptionAllAndPeerIsNotEncrypted`: TLS required, peer plain → reject.
- `shouldHandshakeIfInternodeEncryptionAllAndPeerIsEncrypted`: TLS both sides → accept.
- `shouldHandshakeIfSameDCAndPeerNotEncrypted`: dc encryption, same DC, peer plain → accept.
- `shouldHandshakeIfDiffDCAndPeerNotEncryptedAndOptionalTrue`: dc encryption, diff DC, optional, peer plain → accept.
- `shouldNotHandshakeIfDiffDCAndPeerNotEncryptedAndOptionalFalse`: dc encryption, diff DC, not optional, peer plain → reject.
- `shouldNotHandshakeIfDifferentDCAndPeerNotEncrypted`: dc encryption, diff DC, peer plain → reject.
- `shouldHandshakeIfDifferentDCAndPeerEncrypted`: dc encryption, diff DC, peer TLS → accept.

**No hex byte fixtures** are used in these tests; they construct messages programmatically via `FirstHandshakeMessage.encode()` and verify via `maybeDecode()`.

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/net/async/HandshakeProtocolTest.java:44-117`; `bdp/dse-db/test/unit/org/apache/cassandra/net/async/InboundHandshakeHandlerTest.java:71-567`.

**Confidence.** HIGH

**Notes.** The tests cover the OSS versions OSS_30, OSS_3014 (via OSS_30 parameter), OSS_40, and DSE versions DSE_60, DSE_697. They do not test the specific DSE 6.8.1 (relative 4) or 6.9.0–6.9.6 (relative 5) handshake bytes, but the parameterized framework makes it trivial to add.

---
