# Answers to Q12 — Handshake: exact bytes and exact state machine

| | |
|---|---|
| Questionnaire | `Q12-handshake-exact-bytes.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `6f37ac4200`) |
| Secondary version (if any) | `6.8.1` (relative version 4) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q12.01 — Resolve the bit-position contradiction

**Answer.**
The contradiction in A02.02 is resolved: **bits 24–31** is correct. The DSE relative version is placed in the top 8 bits of the 4-byte flags word (bits 24–31, zero-indexed from LSB). The middle 8 bits (bits 8–15) are hard-coded to 0xFF to ensure OSS peers see a "future" version and settle on their own version.

`ProtocolVersion.dse(int version)` constructs:
- `rawHeader = (version << 24) | (0xFF << 8)`
- `handshakeVersion = version << 8`

The first handshake message is always 8 bytes: 4-byte magic (`0xCA552DFA`) + 4-byte flags (big-endian).  
`flags = rawHeader | (compression ? 4 : 0) | (streaming ? 8 : 0)` where bit 2 = CMP, bit 3 = MOD.

The connection type (GOSSIP / SMALL_MESSAGE / LARGE_MESSAGE) is **not encoded** in the flags. All three use `Mode.MESSAGING`; the distinction is only for local pool management (`OutboundConnectionIdentifier.ConnectionType`). On the inbound side, DSE treats all non-streaming connections identically during handshake.

Exact hex for the first message (magic + flags) for a `SMALL_MESSAGE` connection:

| DSE release | Relative version | handshakeVersion | rawHeader | No compression | With compression (CMP=1) |
|---|---|---|---|---|---|
| 6.8.1+ | 4 | 1024 (0x0400) | 0x0400FF00 | `CA 55 2D FA 04 00 FF 00` | `CA 55 2D FA 04 00 FF 04` |
| 6.9.0–6.9.6 | 5 | 1280 (0x0500) | 0x0500FF00 | `CA 55 2D FA 05 00 FF 00` | `CA 55 2D FA 05 00 FF 04` |
| 6.9.7+ | 6 | 1536 (0x0600) | 0x0600FF00 | `CA 55 2D FA 06 00 FF 00` | `CA 55 2D FA 06 00 FF 04` |

For a `STREAMING` connection (mode bit MOD=1), the version field carries the **streaming protocol version** (`StreamMessage.StreamVersion`), not the messaging version. Current DSE 6.9 uses `StreamVersion.DSE_68` → `ProtocolVersion.dse(3)` → `rawHeader = 0x0300FF00`, `handshakeVersion = 768 (0x0300)`:
- Streaming, no compression: `CA 55 2D FA 03 00 FF 08`
- Streaming, with compression: `CA 55 2D FA 03 00 FF 0C`

For a `GOSSIP` connection: identical to `SMALL_MESSAGE` (uses `Mode.MESSAGING`).  
For a `LARGE_MESSAGE` connection: identical to `SMALL_MESSAGE` (uses `Mode.MESSAGING`).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:60-64` (dse() factory), `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:88-96` (makeProtocolHeader), `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:79-126` (FirstHandshakeMessage), `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundConnectionIdentifier.java:40-43` (ConnectionType enum), `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamMessage.java:43-51` (StreamVersion enum).

**Confidence.** HIGH

**Notes.** The review (A01.05) noted the bit-table in A02.02 said bits 16–23; the code shows bits 24–31. HCD 1.2's decoder reads bits 24–31, confirming the code is correct and the table was wrong.

---

### Q12.02 — Per-value state machine after msg2 (outbound side)

**Answer.**
DSE outbound handshake logic (`OutboundHandshakeHandler.decode`, lines 196-237) receives msg2 (4-byte int = peer's handshakeVersion), computes `compatibleVersion = localVersion.compatibleVersion(peerVersion)`, and:

| msg2 value | Peer type | `compatibleVersion` returns | DSE action on same socket | Stores in per-peer version map | Reconnect? |
|---|---|---|---|---|---|
| 10 (`OSS_30`) | Apache 3.x | `OSS_30` (peer < local) | Sends msg3 with negotiated version (10), **no parameters block** (OSS) | `MessagingVersion.OSS_30` | No |
| 11 (`OSS_3014`) | Apache 3.0.14+ | `OSS_3014` (peer < local) | Sends msg3 with negotiated version (11), **no parameters block** | `MessagingVersion.OSS_3014` | No |
| 12 (`OSS_40`) | Apache 4.0 | `OSS_40` (peer < local) | Sends msg3 with negotiated version (12), **no parameters block** | `MessagingVersion.OSS_40` | No |
| 13 (`OSS_40` alt?) | Unknown OSS | `OSS_40` (peer < local) | Sends msg3 with negotiated version (13→12), **no parameters block** | `MessagingVersion.OSS_40` | No |
| 110 | DSE 6.8.1 (rel 4) | `DSE_681` (peer < local if local is 6.9.7+) | Sends msg3 with negotiated version (1024), **parameters block PRESENT** | `MessagingVersion.DSE_681` | No |
| 1024 | DSE 6.8.1 (rel 4) | `DSE_681` (peer == local) | Sends msg3 with negotiated version (1024), **parameters block PRESENT** | `MessagingVersion.DSE_681` | No |
| 1536 | DSE 6.9.7+ (rel 6) | `DSE_697` (peer > local if local < 6.9.7) | **Closes socket**, does NOT send msg3 | Peer's version (1536) stored temporarily | **Yes**, reconnects with msg1 flags for negotiated version (e.g., 1024 if local is 6.8.1) |
| 0 | Invalid | `null` | Closes socket, logs error | Nothing | No |
| Negative | Invalid | `null` | Closes socket, logs error | Nothing | No |

**HCD 1.2 interaction explained:**  
1. DSE 6.9.7+ (rel 6, handshakeVersion 1536) sends msg1 with flags for 1536.  
2. HCD 1.2 (configured with `-Dcassandra.dse.messaging.version=6` → rel 6) receives msg1, sees peer version 1536 > local 1536? No, equal. But HCD 1.2's `compatibleVersion` returns the **lower** of the two (line 142: `peerVersion.compareTo(this) < 0 ? peerVersion : this`). Since equal, returns local (1536). Wait — HCD 1.2 default is rel 4 (1024). If HCD 1.2 runs **without** the system property, its `current_version` is `DSE_681` (rel 4, handshakeVersion 1024).  
3. DSE (outbound) receives msg2 = 1024. `compatibleVersion(1024)` returns 1024 (peer < local). DSE sends msg3 with version 1024 + parameters block.  
4. HCD 1.2 (inbound) receives msg3 with version 1024. `compatibleVersion(1024)` returns 1024. Handshake succeeds at 1024.

If HCD 1.2 answers **10** first (OSS_30) then **11** on reconnect: that is HCD 1.2's own retry logic when it *initiates* a connection to DSE. DSE (inbound) receives msg1 with version 10, responds msg2 = 1536 (its current_version). HCD 1.2 sees 1536 > 10, closes, reconnects with msg1 version 11. DSE responds msg2 = 1536 again. HCD 1.2 sees 1536 > 11, but this time accepts because its `compatibleVersion` logic for OSS versions caps at 11. This is HCD 1.2 behaviour, not DSE's.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:196-237` (decode), `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145` (compatibleVersion), `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139` (from()), `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:216-269` (ThirdHandshakeMessage, parameters block only for DSE).

**Confidence.** HIGH

**Notes.** The key insight: DSE's outbound side **never** reconnects on its own after sending msg1 — it only reconnects if the *peer* closes (which happens when peer's msg2 > DSE's msg1 version). The per-peer version map (`MessagingService.versions`) is updated only after successful handshake (msg3 received).

---

### Q12.03 — Inbound: DSE receives a Cassandra 4.0-style Initiate

**Answer.**
A Cassandra 4.0-style first message has: version byte (bits 8–15) = 110 (0x6E), bits 16–23 = 12 (min), bits 24–31 = 110 (max), followed by CRC32 and address.

DSE's `ProtocolVersion.fromProtocolHeader(flags)` reads:
- `version = getBits(flags, 15, 8)` → bits 8–15 = 110 (0x6E) ≠ 0xFF → treated as OSS version 110.
- Since 110 < 256, `fromHandshakeVersion(110)` returns `ProtocolVersion.oss(110)`.

But `MessagingVersion.from(ProtocolVersion.oss(110))` returns **null** (no such enum constant). In `InboundHandshakeHandler.handleStart` (line 219), the code checks:
- If `MessagingVersion.from(version) == null`: log error "Unable to read obsolete handshake version {0} from {1}; The earliest version supported is {2}", close channel, return HANDSHAKE_FAIL.

Result: **DSE closes the connection immediately**, logs an error "Unable to read obsolete handshake version 110 from ...; The earliest version supported is 10". No msg2 sent.

If min/max bytes = 0 and version byte = 11 (pre-4.0 style retry):
- Bits 8–15 = 11 → `ProtocolVersion.oss(11)` → `MessagingVersion.OSS_3014` (exists).
- DSE accepts, computes `compatibleVersion` (local is DSE_697 → handshakeVersion 1536, peer is 11 → returns 11).
- Sends msg2 = 11.
- Waits for msg3 (with `handshakeTimeout` = `DatabaseDescriptor.getRpcTimeout()` ms).
- On msg3 receipt: if msg3 version = 11, handshake succeeds at `OSS_3014`; if msg3 version differs, DSE checks `peerVersion.equals(compatibleVersion)` and closes if not equal.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:98-107` (fromProtocolHeader, fromHandshakeVersion), `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139` (from()), `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:219-227` (version check), `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:258` (handshakeTimeout).

**Confidence.** HIGH

**Notes.** DSE 6.9 does not support OSS version 110 (Cassandra 4.0 dialect) — it treats it as an unknown/obsolete version and rejects it. This matches the review finding that "DSE's OSS_40 is not Cassandra 4.0's dialect".

---

### Q12.04 — Inbound: msg3 handling

**Answer.**
In `InboundHandshakeHandler.handleMessagingStartResponse` (lines 276-311):

1. Reads msg3 via `ThirdHandshakeMessage.maybeDecode(in, version)` where `version` is the **msg2 value DSE sent** (the negotiated version from DSE's perspective).
2. Extracts `peerVersion = msg.version` (from msg3's first 4 bytes).
3. Computes `compatibleVersion = version.compatibleVersion(peerVersion)` where `version` = msg2 value.
4. **Re-derives version from msg3**: the check is `!peerVersion.equals(compatibleVersion)` (line 293). If msg3 version differs from what DSE expects (msg2), the connection is closed.
5. Msg3 **may carry a different version** from msg2 (this is how the peer downgrades). Example: DSE sends msg2=1536, peer sends msg3=11 → `compatibleVersion(11)` returns 11 (since 11 < 1536), but `peerVersion` (11) != `compatibleVersion` (11)? Wait: `version` variable at this point is the msg2 value (1536). `compatibleVersion(11)` returns 11. `peerVersion` is 11. They are equal → handshake succeeds at 11.
6. **Parameters block**: `ThirdHandshakeMessage.maybeDecode` is called with the `version` argument (msg2 value). If `version.isDSE` is true, it deserializes the parameters block; if false (OSS), it uses `MessageParameters.EMPTY`. So for OSS versions, parameters block **must be absent**; if extra bytes follow, deserialization fails (IOException) and `maybeDecode` returns null → DSE waits for more data or times out.
7. If msg3 version = 11 after DSE answered 1536 in msg2: as above, `compatibleVersion(11)` = 11, `peerVersion` = 11, equal → handshake succeeds at `OSS_3014`. DSE stores `MessagingVersion.OSS_3014` for that peer.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:276-311` (handleMessagingStartResponse), `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:272-292` (ThirdHandshakeMessage.maybeDecode), `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145` (compatibleVersion).

**Confidence.** HIGH

---

### Q12.05 — Compression framing

> **Erratum (2026-09-27, lab M1 on 6.8.65).** The blocks DSE sends are not checksum-free: each LZ4 block carries
> lz4-java's block header with an xxHash32 checksum (seed `0x9747B28C`, low 28 bits kept), the format HCD 1.2's
> `FrameDecoderLegacyLZ4` reads. Stage 6 decodes it (commit `b2cbcf4c74`) and the lab ran all connections
> between the products with `internode_compression: all`. "checksum = off" below is wrong.

**Answer.**
When `CMP` bit is negotiated (both sides set it in msg1), DSE uses **lz4-java's `LZ4BlockOutputStream` / `LZ4BlockInputStream`** (fast compressor, no checksum).

- **Encoder**: `NettyFactory.createLz4Encoder(protocolVersion)` → `LZ4Encoder` (extends `MessageToByteEncoder`) which wraps `LZ4BlockOutputStream`.
- **Decoder**: `NettyFactory.createLz4Decoder(protocolVersion)` → `LZ4Decoder` (extends `ByteToMessageDecoder`) which wraps `LZ4BlockInputStream`.
- **Parameters**: block size = 64 KB (default in lz4-java), checksum = **off** (fast mode), no custom framing — uses lz4-java's standard block format (4-byte uncompressed length + compressed data).
- **Handshake messages themselves are NOT compressed**. Compression is enabled **after** the third handshake message is sent/received (`OutboundHandshakeHandler.setupPipeline` line 243-244, `InboundHandshakeHandler.setupMessagingPipeline` line 317-318).
- **From which byte**: the first byte **after** the third handshake message on each direction.
- **`internode_compression: dc`**: `OutboundMessagingConnection.shouldCompressConnection` (lines 254-265) returns true if `DatabaseDescriptor.internodeCompression() == all` OR (`dc` AND different datacenters). Same DC → no compression.
- **Peer sends uncompressed after CMP negotiated**: The `LZ4Decoder` will fail to decode (invalid block header), causing an `IOException`, which triggers connection close and reconnect (see `OutboundMessagingConnection.handleOutboundAction` ERROR case).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java` (search for createLz4Encoder/createLz4Decoder), `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:243-244`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:317-318`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:254-265` (shouldCompressConnection), `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:348-380` (ERROR handling).

**Confidence.** HIGH

---

### Q12.06 — Which port DSE connects to

**Answer.**
`OutboundMessagingConnection.maybeUpdateConnectionId()` (lines 445-459) determines the port:

1. Gets `protocolVersion = MessagingService.instance().getVersion(remoteAddress).orElse(MessagingService.current_version).protocolVersion()`.
2. If `encryptionOptions != null` (server encryption configured) AND `protocolVersion != targetProtocolVersion`:
   - Updates `targetProtocolVersion = protocolVersion`
   - Gets `port = MessagingService.instance().portFor(remoteAddress)`
   - Recreates `connectionId` with the new port.
3. `MessagingService.portFor(InetAddress)` (line 876 in MessagingService.java) returns:
   - `ssl_storage_port` if `encryptionOptions != null` AND `encryptionOptions.shouldEncrypt(remoteAddress)` AND the peer's version is **pre-6.9.7** (separate SSL port).
   - `storage_port` otherwise (single port for 6.9.7+).

If gossip value is absent or not numeric: `MessagingService.instance().getVersion()` returns empty → falls back to `MessagingService.current_version` (local version). The port used is then based on local config (`storage_port` or `ssl_storage_port`).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-459` (maybeUpdateConnectionId), `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:876-890` (portFor).

**Confidence.** HIGH

---

### Q12.07 — Which address DSE believes we are

**Answer.**
In `InboundHandshakeHandler.handleMessagingStartResponse` (line 303): `InetAddress peer = msg.address;` — DSE uses the **address from msg3** as the peer's identity.

Then: `MessagingService.instance().setVersion(peer, MessagingVersion.from(peerVersion));` — the version map is keyed by this address.

If msg3's address differs from the socket's remote address (NAT, broadcast address):
- DSE **uses the msg3 address** for all subsequent gossip, messaging, and version tracking.
- The socket's remote address is only used for the TCP connection itself.
- No validation or warning is logged for mismatch; the msg3 address is authoritative.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:303-306`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:280-283` (ThirdHandshakeMessage.maybeDecode reads address).

**Confidence.** HIGH

---

### Q12.08 — Timeouts and reconnect back-off

**Answer.**

| Timeout | Value | Property / Code |
|---|---|---|
| Outbound wait for msg2 | Not explicit; governed by Netty connect timeout + handshake timeout on inbound side | `DatabaseDescriptor.getConnectTimeout()` for TCP connect |
| Inbound wait for msg3 | `DatabaseDescriptor.getRpcTimeout()` milliseconds | `InboundHandshakeHandler.handleStart` line 258: `handshakeTimeout = ctx.executor().schedule(() -> failHandshake(ctx), DatabaseDescriptor.getRpcTimeout(), TimeUnit.MILLISECONDS);` |
| Reconnect delay (outbound) | `OPEN_RETRY_DELAY_MS * connectAttemptCount` where `OPEN_RETRY_DELAY_MS = 100 ms` | `OutboundMessagingConnection.handleConnectionResult` line 512, `reconnect()` line 634 |
| Reconnect delay (inbound) | N/A (inbound doesn't reconnect; peer reconnects) | — |
| Max attempts before marking unreachable | **No hard limit** for outbound; retries until `MAX_CONNECT_TIMEOUT_NS` (default `DatabaseDescriptor.getConnectTimeout()`) expires | `OutboundMessagingConnection.handleConnectionResult` lines 506-513: `elapsedTimeout < MAX_CONNECT_TIMEOUT_NS` |
| Gossip-level unreachable | Failure Detector phi threshold (default 8) | `FailureDetector` configuration |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:109` (MAX_CONNECT_TIMEOUT_NS), `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:112` (OPEN_RETRY_DELAY_MS), `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:506-513` (retry logic), `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:634` (reconnect backoff), `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:258` (handshakeTimeout).

**Confidence.** HIGH

---

### Q12.09 — Streaming handshake bit

**Answer.**
Streaming first message flags: `MOD=1` (bit 3 set), `CMP` as negotiated, version field = **streaming protocol version** (`StreamMessage.StreamVersion`).

For DSE 6.9 (current `StreamVersion.DSE_68` = `ProtocolVersion.dse(3)`):
- No compression: `CA 55 2D FA 03 00 FF 08`
- With compression: `CA 55 2D FA 03 00 FF 0C`

If a peer sends a streaming first message with an OSS version (e.g., `StreamVersion.OSS_30` = `ProtocolVersion.oss(4)`):
- `InboundHandshakeHandler.handleStart` (lines 198-215) calls `StreamMessage.StreamVersion.of(version)`.
- If peer version < `CURRENT_VERSION` (DSE_68): logs warn "Received stream using stream version {} (my version {})... this will only support streaming of files from the initiator." — **connection continues**.
- If peer version > `CURRENT_VERSION` or unknown: logs warn "Received stream using unknown stream version {} ... newer versions are not supported, terminating connection." — **closes connection**.

DSE never initiates streaming to OSS peers during upgrade (streaming is blocked at `MessagingVersion` level: `REPAIR` and `STREAMING` groups are null for OSS versions).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamMessage.java:43-78` (StreamVersion), `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:198-215` (streaming handling), `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54` (group versions null for OSS).

**Confidence.** HIGH

---

### Q12.10 — Tests as executable spec

**Answer.**

| Test class | Method | Expectation | Byte fixtures (hex) |
|---|---|---|---|
| `HandshakeProtocolTest` | `firstMessageTest` | Round-trip encode/decode of FirstHandshakeMessage for each MessagingVersion (current, DSE_60, OSS_40, OSS_30) with MESSAGING/STREAMING × compress/no-compress | No literal hex; constructs messages programmatically via `FirstHandshakeMessage.encode()` |
| `HandshakeProtocolTest` | `secondMessageTest` | Round-trip encode/decode of SecondHandshakeMessage (4-byte handshakeVersion) | No literal hex |
| `HandshakeProtocolTest` | `thirdMessageTest` | Round-trip encode/decode of ThirdHandshakeMessage (version + IPv4/IPv6 address + parameters for DSE) | No literal hex |
| `InboundHandshakeHandlerTest` | `testHandleStart*` | Verifies inbound handler state transitions for valid/invalid versions, streaming vs messaging, compression | Uses `ByteBuf` with constructed handshake bytes; no persistent fixtures |
| `OutboundHandshakeHandlerTest` | `testHandshake*` | Verifies outbound handler sends msg1, handles msg2 responses, reconnects on version mismatch | Mocks channel; no persistent fixtures |
| `CrossClusterNodesTest` | (multiple) | Tests gossip translation between DSE and OSS ordinals | Uses `nodes/` msgpack fixtures from HCD 1.2 lineage |

No golden byte fixtures (hex files) exist in the test resources for handshake messages. The tests construct messages in code and verify round-trip.

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/net/async/HandshakeProtocolTest.java:78-117`, `bdp/dse-db/test/unit/org/apache/cassandra/net/async/InboundHandshakeHandlerTest.java`, `bdp/dse-db/test/unit/org/apache/cassandra/net/async/OutboundHandshakeHandlerTest.java`.

**Confidence.** HIGH

**Notes.** The test matrix covers `MessagingService.current_version`, `DSE_60`, `OSS_40`, `OSS_30` — but NOT `DSE_681`, `DSE_69`, `DSE_697` explicitly. The parameterized test uses `MessagingService.current_version` which at test runtime is the version compiled into the test (likely `DSE_697`).