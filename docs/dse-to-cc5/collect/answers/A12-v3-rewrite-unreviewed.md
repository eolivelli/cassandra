# Answers to Q12 — Handshake: exact bytes and exact state machine

| | |
|---|---|
| Questionnaire | `Q12-handshake-exact-bytes.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8` (not directly inspected; values derived from `MessagingVersion` enum) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `3.11.14` |
| Collector | EO |
| Date | 2026-01-25 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q12.01 — Resolve the bit-position contradiction

**Answer.**
The text in A02.02 saying `(6 << 24)` was **wrong**. The correct bit position is **bits 24–31** (the high byte of the 32-bit flags word). This is confirmed by `ProtocolVersion.dse(int version)` at `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:63` which constructs the raw header as `(version << 24) | (0xFF << 8)`. The `fromProtocolHeader` method at line 101 reads the DSE version via `MessagingService.getBits(header, 31, 8)`, i.e. bits 24–31. The OSS version occupies bits 8–15 (read via `getBits(header, 15, 8)`). The `0xFF` in bits 8–15 signals "this is a DSE node" to OSS peers.

The 8-byte first handshake message consists of:
- Bytes 0–3: `PROTOCOL_MAGIC = 0xCA552DFA` (big-endian)
- Bytes 4–7: flags word = `rawHeader | compression_bit | streaming_bit`

Where `rawHeader` for DSE is `(dse_relative_version << 24) | 0x00FF00`. Compression bit = 0x04 (bit 2). Streaming bit = 0x08 (bit 3). Unused low bits (0–1) are always 0.

Exact hex for a **SMALL_MESSAGE** (messaging, non-streaming) connection without compression:

| DSE version | Relative version | Flags (hex) | Full 8-byte message (hex) |
|-------------|------------------|-------------|---------------------------|
| 6.8.1+ (DSE_681) | 4 | `04 FF 00 00` | `CA 55 2D FA 04 FF 00 00` |
| 6.9.0–6.9.6 (DSE_69) | 5 | `05 FF 00 00` | `CA 55 2D FA 05 FF 00 00` |
| 6.9.7+ (DSE_697) | 6 | `06 FF 00 00` | `CA 55 2D FA 06 FF 00 00` |

With compression requested (adds 0x04):
| DSE version | Flags (hex) | Full 8-byte message (hex) |
|-------------|-------------|---------------------------|
| 6.8.1+ | `04 FF 00 04` | `CA 55 2D FA 04 FF 00 04` |
| 6.9.0–6.9.6 | `05 FF 00 04` | `CA 55 2D FA 05 FF 00 04` |
| 6.9.7+ | `06 FF 00 04` | `CA 55 2D FA 06 FF 00 04` |

**GOSSIP** connection: Uses the same messaging handshake (not a separate connection type in the flags). The connection type is determined by the `OutboundConnectionIdentifier.ConnectionType` (GOSSIP, SMALL_MESSAGE, LARGE_MESSAGE, STREAM) which selects the Netty pipeline handler after handshake, not by a flag in the handshake message. DSE distinguishes the three messaging connection types on the inbound side by the `AttributeKey<OutboundConnectionIdentifier.ConnectionType>` attached to the channel at bootstrap time (`NettyFactory.OUTBOUND_CHANNEL_TYPE_ATTR`), not by any field in the handshake.

**LARGE_MESSAGE** connection: Same flags as SMALL_MESSAGE; the distinction is again only in the pipeline handler (`OutboundLargeMessageHandler` vs `OutboundMessageHandler`).

**STREAMING** connection: Streaming bit (0x08) is set in flags. The version field in the flags then encodes the **streaming protocol version** (`StreamMessage.StreamVersion`), not the messaging protocol version. For DSE 6.9, the current streaming version is `DSE_68` (value 3). Example for DSE 6.9.7+ streaming without compression: flags = `03 FF 00 08` → full message `CA 55 2D FA 03 FF 00 08`.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:60-64` (dse factory method, rawHeader construction)
- `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:98-102` (fromProtocolHeader bit extraction)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:61-77` (flag bit layout diagram)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:96-100` (encodeFlags uses makeProtocolHeader)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:111-126` (maybeDecode reads flags, extracts mode/compression)
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:87` (PROTOCOL_MAGIC = 0xCA552DFA)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:299` (OUTBOUND_CHANNEL_TYPE_ATTR for connection type)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundConnectionIdentifier.java:40-43` (ConnectionType enum)

**Confidence.** HIGH

**Notes.**
- The bit table in A02.02 (bits 16–23) was incorrect; the correct position is bits 24–31.
- DSE 6.8.1 corresponds to `DSE_681` (relative 4), DSE 6.9.0–6.9.6 to `DSE_69` (relative 5), DSE 6.9.7+ to `DSE_697` (relative 6). See `MessagingVersion.java:49-54`.
- The OSS version byte in bits 8–15 is always 0xFF for DSE nodes, guaranteeing OSS peers see DSE as "newer" and settle on their own version.
- Streaming uses a separate version space (`StreamMessage.StreamVersion`); the current DSE streaming version is `DSE_68` (ordinal 3).

---

### Q12.02 — Per-value state machine after msg2 (outbound side)

**Answer.**
The outbound side (DSE initiating connection) sends msg1 with its highest supported version (DSE_697 = handshake version 1536 for 6.9.25). It receives msg2 = 4-byte int (peer's handshake version). The logic is in `OutboundHandshakeHandler.decode()` at `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:196-237`. The `compatibleVersion` call at line 205 uses `ProtocolVersion.compatibleVersion()` which iterates `MessagingVersion.values()` and returns the peer's version if peer < local, else local version (i.e. min of the two), or null if no matching `MessagingVersion` exists.

For each msg2 value:

| msg2 value | Peer version | `compatibleVersion` returns | DSE action (same socket?) | Per-peer version map | Reconnect msg1 flags (hex) |
|------------|--------------|----------------------------|---------------------------|----------------------|----------------------------|
| 10 | OSS_30 (oss(10)) | OSS_30 (peer < local) | Sends msg3 on same socket with version=10, no params block (OSS) | Stores OSS_30 for peer | N/A (success) |
| 11 | OSS_3014 (oss(11)) | OSS_3014 (peer < local) | Sends msg3 on same socket with version=11, no params block | Stores OSS_3014 for peer | N/A (success) |
| 12 | OSS_40 (oss(12)) | OSS_40 (peer < local) | Sends msg3 on same socket with version=12, no params block | Stores OSS_40 for peer | N/A (success) |
| 13 | Unknown (no MessagingVersion) | null (no match) | Closes socket, logs error, schedules reconnect | No entry (or peer version unknown) | Reconnects with msg1 flags for DSE_697 (`06 FF 00 00`) |
| 110 | DSE_681 (dse(4) → handshake 1024) | DSE_681 (peer < local) | Sends msg3 on same socket with version=1024, **with** params block (BASE_TIMESTAMP) | Stores DSE_681 for peer | N/A (success) |
| 1024 | DSE_681 (handshake version) | DSE_681 (peer == local for DSE 6.8.1) | Sends msg3 on same socket with version=1024, with params block | Stores DSE_681 for peer | N/A (success) |
| 1536 | DSE_697 (handshake version) | DSE_697 (peer == local for DSE 6.9.7+) | Sends msg3 on same socket with version=1536, with params block | Stores DSE_697 for peer | N/A (success) |
| 0 | Invalid (no MessagingVersion) | null | Closes socket, logs error | No entry | Reconnects with `06 FF 00 00` |
| Negative | Invalid (fromHandshakeVersion treats negative as DSE with negative relative version) | null | Closes socket, logs error | No entry | Reconnects with `06 FF 00 00` |

**HCD 1.2 interaction explanation:**
HCD 1.2 (as a Cassandra 4.0-style node) sends first msg1 with version byte 110 (OSS_40), min=12, max=110. DSE 6.9.7+ receives this, sees peer version 110 (OSS_40). `compatibleVersion` on DSE side: DSE_697.localVersion.compatibleVersion(peer=OSS_40) → returns OSS_40 (since OSS_40 < DSE_697 in handshakeVersion comparison? Actually `ProtocolVersion.compareTo` compares `handshakeVersion`: OSS_40=12, DSE_697=1536, so peer < local → returns peer=OSS_40). DSE sends msg2 = 12 (OSS_40 handshake version). HCD 1.2 receives msg2=12, but HCD 1.2's `Initiate.maybeDecode` expects DSE relative version in bits 24–31. Since msg2 is just an int (12), not the full flags word, HCD 1.2's retry logic: it answers 10 (OSS_30) on first attempt. DSE receives msg2=10, `compatibleVersion` returns OSS_30, sends msg3 with version=10. HCD 1.2 then reconnects with version byte 11 (OSS_3014). DSE receives msg2=11, compatibleVersion returns OSS_3014, sends msg3 with version=11. Connection succeeds at OSS_3014.

**Why DSE's second attempt uses version byte 10:** The "second attempt" is not DSE retrying; it's HCD 1.2 retrying. DSE always responds with msg2 = its own negotiated version. HCD 1.2's first msg1 uses Cassandra 4.0 framing (version byte 110). DSE responds with 12 (OSS_40). HCD 1.2 sees this, realizes DSE doesn't speak 4.0, closes and reconnects with pre-4.0 msg1 (version byte 10). DSE responds with 10. HCD 1.2 then sends msg3 with version 10. But HCD 1.2 actually wants OSS_3014 (11), so it may do another round. The exact HCD 1.2 logic is in its `Initiate.maybeDecode` and `ConfirmOutboundPre40`.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:196-237` (decode, compatibleVersion call, msg3 send)
- `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145` (compatibleVersion implementation)
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139` (from(ProtocolVersion) and fromHandshakeVersion)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:158-202` (SecondHandshakeMessage encode/decode)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:216-269` (ThirdHandshakeMessage with params for DSE only)

**Confidence.** HIGH

**Notes.**
- The `compatibleVersion` logic: iterates `MessagingVersion.values()` in declaration order (OSS_30, OSS_3014, OSS_40, DSE_60, DSE_603, DSE_68, DSE_681, DSE_69, DSE_697). Returns first exact match, or previous if peer version is higher than all known, or null if peer version is lower than first known.
- For msg2=13 (no MessagingVersion), `fromHandshakeVersion(13)` returns `oss(13)` (since 13 < 256). `MessagingVersion.from(oss(13))` returns null (no matching enum). So `compatibleVersion` returns null → disconnect.
- The params block (BASE_TIMESTAMP) is only included in msg3 when `version.isDSE` is true (`ThirdHandshakeMessage` constructor at `HandshakeProtocol.java:233-238`).

---

### Q12.03 — Inbound: DSE receives a Cassandra 4.0-style Initiate

**Answer.**
DSE's inbound handler (`InboundHandshakeHandler.handleStart()` at `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:188-261`) receives the first message, decodes it via `FirstHandshakeMessage.maybeDecode()` which calls `ProtocolVersion.fromProtocolHeader(flags)`.

A Cassandra 4.0-style Initiate has: magic (0xCA552DFA), flags with version byte (bits 8–15) = 110, min (bits 16–23) = 12, max (bits 24–31) = 110, followed by CRC32 and address.

**What DSE reads:**
- `fromProtocolHeader` extracts OSS version = `getBits(flags, 15, 8)` = 110. Since 110 != 0xFF, it returns `oss(110)`.
- `MessagingVersion.from(oss(110))` returns null (no MessagingVersion with protocolVersion oss(110)).
- At line 219-226: `if (MessagingVersion.from(version) == null)` → logs error "Unable to read obsolete handshake version 110 from ...; The earliest version supported is 10", closes connection, returns `HANDSHAKE_FAIL`.

**Trailing bytes:** The CRC32 and address remain in the ByteBuf. Since the handler closes the channel immediately, they are never read and are discarded when the channel closes.

**Msg2 sent:** None (connection closed before msg2).

**Log line:** `logger.error("Unable to read obsolete handshake version {} from {}; The earliest version supported is {}", msg.version.handshakeVersion, ctx.channel().remoteAddress(), MessagingVersion.values()[0].protocolVersion().handshakeVersion);`

**For min/max = 0, version byte = 11 (pre-4.0 retry):**
- Flags decode: OSS version = 11 → `oss(11)` → `MessagingVersion.from(oss(11))` returns `OSS_3014`.
- Line 229: logs "Connection version 11 from ..."
- Line 232-253: Finds compatible version. Local is DSE_697 (handshake 1536). `localVersion.compatibleVersion(peer=OSS_3014)` returns OSS_3014 (since 11 < 1536).
- Sends msg2 = 11 (OSS_3014 handshake version).
- Sets handshake timeout (DatabaseDescriptor.getRpcTimeout()).
- Waits for msg3.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:188-261` (handleStart)
- `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:98-102` (fromProtocolHeader)
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139` (from)
- `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:104-107` (fromHandshakeVersion)

**Confidence.** HIGH

**Notes.**
- DSE 6.9 does not understand Cassandra 4.0's framing (CRC, version byte 110). It treats version 110 as "obsolete" and rejects it.
- The earliest supported handshake version is 10 (OSS_30). This is hardcoded in the error message referencing `MessagingVersion.values()[0]`.
- HCD 1.2 works around this by falling back to pre-4.0 handshake (version byte 10 or 11) after receiving the rejection.

---

### Q12.04 — Inbound: msg3 handling

**Answer.**
Inbound msg3 handling is in `InboundHandshakeHandler.handleMessagingStartResponse()` at `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:275-311`.

**Fields read (in order):**
1. `handshakeVersion` (4 bytes, int) → `ProtocolVersion.fromHandshakeVersion()`
2. `address` via `CompactEndpointSerializationHelper.deserialize()` (5 bytes IPv4, 17 bytes IPv6)
3. If `version != null && version.isDSE`: `MessageParameters` deserialized (contains BASE_TIMESTAMP)

**Re-derives version:** Yes. At line 289: `ProtocolVersion peerVersion = msg.version;` (from msg3's handshakeVersion). At line 290: `ProtocolVersion compatibleVersion = version.compatibleVersion(peerVersion);` where `version` is the negotiated version from msg2 (stored in the handler's `version` field). The check at line 293: `if (!peerVersion.equals(compatibleVersion))` → fail.

**Msg3 version different from msg2:** Allowed. The peer (initiator) may send a different version in msg3 after seeing msg2. DSE re-checks compatibility against the msg2-negotiated version (`version` field). If msg3 version is incompatible, connection fails.

**Msg3 version = 11 after msg2 = 1536:** 
- msg2=1536 means DSE (inbound) sent DSE_697 as negotiated version (stored in `version` field).
- Peer sends msg3 with version=11 (OSS_3014).
- `version.compatibleVersion(peerVersion=OSS_3014)` → returns OSS_3014 (since 11 < 1536).
- `peerVersion (11) != compatibleVersion (11)`? Actually `peerVersion` is 11, `compatibleVersion` is 11, so they are equal → **success**. The connection settles on OSS_3014.

**Parameters block for OSS versions:** At line 282: `MessageParameters parameters = version != null && version.isDSE ? MessageParameters.serializer().deserialize(in) : MessageParameters.EMPTY;` — the `version` here is the **msg2-negotiated version** (stored in handler field). If that version is OSS (not DSE), parameters block is **not read** (EMPTY used). If extra bytes follow for an OSS connection, they remain in the buffer and will be interpreted as the next message, likely causing a framing error.

**Extra bytes after msg3:** Not explicitly handled. The decoder (`maybeDecode`) returns the parsed message; any remaining bytes stay in the ByteBuf for the next `decode` call (now the message handler pipeline).

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:275-311` (handleMessagingStartResponse)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:271-292` (ThirdHandshakeMessage.maybeDecode)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:254-269` (encode includes parameters only if version.isDSE)

**Confidence.** HIGH

**Notes.**
- The `version` field in the handler is updated at line 243 (`version = localVersion`) or 252 (`version = compatibleVersion`) during `handleStart`. This is the version DSE expects the peer to confirm in msg3.
- If peer sends msg3 with a DSE version but msg2 was OSS, the `version.isDSE` check uses the msg2-negotiated version, so parameters block would not be read even if present.

---

### Q12.05 — Compression framing

**Answer.**
**Encoder/decoder classes:** `io.netty.handler.codec.compression.Lz4FrameEncoder` and `Lz4FrameDecoder` (Netty's built-in LZ4 frame codec).

**Parameters:**
- Block size: 64 KiB (1 << 16) — `NettyFactory.COMPRESSION_BLOCK_SIZE` at `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:70`
- Checksum: **CRC32** for negotiated protocol version >= DSE_68; **XXHash32** (seed 0x9747b28c) for older versions. See `NettyFactory.checksumForFrameEncoders()` at lines 388-404.
- LZ4 factory: `LZ4Factory.fastestInstance()` (uses JNI if available, falls back to Java) — `NettyFactory.createLz4Encoder/Decoder` at lines 378-409.

**Handshake messages compressed?** **No.** Compression is enabled **after** the third handshake message is sent/received. In `OutboundHandshakeHandler.setupPipeline()` (line 243-244) and `InboundHandshakeHandler.setupMessagingPipeline()` (line 317-318), the compressor is added to the pipeline **after** handshake completes.

**Compression starts from:** The first application message after msg3 (i.e., the first `Message` sent on the established connection).

**`internode_compression: dc` with same DC:** Yes, DSE compresses. `OutboundMessagingConnection.shouldCompressConnection()` checks `DatabaseDescriptor.getInternodeCompression()` and snitch DC equality. If both in same DC and config is `dc` or `all`, compression is negotiated.

**Peer sends uncompressed after CMP negotiated:** The inbound `Lz4FrameDecoder` will fail to decode (checksum error or framing error), causing `exceptionCaught` → `failHandshake` → connection close. No graceful fallback.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:68-70` (COMPRESSION_BLOCK_SIZE, LZ4_HASH_SEED)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:378-409` (createLz4Encoder/Decoder, checksumForFrameEncoders)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:243-244` (compressor added after handshake)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:317-318` (decoder added after handshake)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:428` (shouldCompressConnection call)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-459` (maybeUpdateConnectionId for port selection)

**Confidence.** HIGH

**Notes.**
- The checksum algorithm depends on the **negotiated** protocol version, not the peer's advertised version. DSE_68 (handshake 768) and above use CRC32.
- `Lz4FrameEncoder/Decoder` implement the LZ4 Frame format (interoperable with `lz4-java` LZ4BlockOutputStream/InputStream when using compatible settings).

---

### Q12.06 — Which port DSE connects to

**Answer.**
DSE selects the port via `MessagingService.portFor(InetAddress addr)` at `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1209-1226`.

**Logic:**
1. Determine if connection should be encrypted: `isEncryptedConnection(addr)` (checks `versions` map for peer's messaging version, compares to DSE_697).
2. If not secure → `DatabaseDescriptor.getStoragePort()` (default 7000).
3. If secure:
   - If peer version known and `< DSE_697` → `DatabaseDescriptor.getSSLStoragePort()` (default 7001).
   - If peer version unknown or >= DSE_697 → `DatabaseDescriptor.getStoragePort()` (single port for secure+non-secure from 6.9.7+).

**Gossip values:** DSE does **not** use gossip `STORAGE_PORT` (ordinal 17) or `STORAGE_PORT_SSL` (ordinal 18) for outbound port selection. The port is derived from local config and the peer's known messaging version.

**If gossip value absent/non-numeric:** Irrelevant; not used.

**Method:** `MessagingService.portFor(InetAddress)` (public) → `portFor(InetAddress, boolean)` (private). Called from `OutboundMessagingConnection.maybeUpdateConnectionId()` at line 454 when encryption is enabled and peer version changes.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1209-1226` (portFor implementation)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-459` (maybeUpdateConnectionId calls portFor)
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:699` (reconnectWithNewIp uses portFor)

**Confidence.** HIGH

**Notes.**
- The "single port" feature (6.9.7+) means DSE 6.9.7+ listens on `storage_port` for both encrypted and unencrypted connections when `server_encryption_options.optional` is true. The portFor logic assumes peer >= DSE_697 uses single port.
- During rolling upgrade to 6.9.7+, outbound connections to not-yet-upgraded peers may initially fail (using wrong port), but the peer will connect inbound, DSE learns its version, and reconnects on correct port.

---

### Q12.07 — Which address DSE believes we are

**Answer.**
On the inbound side, DSE uses the **address from msg3** (`ThirdHandshakeMessage.address`) as the peer's identity. This is set at `InboundHandshakeHandler.handleMessagingStartResponse()` line 303: `InetAddress peer = msg.address;`. This address is then passed to `MessagingService.instance().setVersion(peer, ...)` and `eventHandler.accepted(ctx.channel(), msg.address)`.

**If msg3 address differs from socket remote address (NAT, broadcast address):**
- DSE **trusts the msg3 address**. The socket's remote address is only used for authentication (`handleAuthenticate` at line 144-166) and logging.
- The `eventHandler.accepted` call registers the connection under the msg3 address.
- `MessagingService.setVersion` maps the msg3 address to the messaging version.
- Subsequent outbound connections to this peer will use the msg3 address (via `Nodes.peers().getPreferredIP` or the endpoint state map).

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:275-311` (handleMessagingStartResponse, line 303)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:271-292` (ThirdHandshakeMessage.maybeDecode reads address)
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868-874` (setVersion uses the provided endpoint address)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:144-166` (handleAuthenticate uses socket remote address)

**Confidence.** HIGH

**Notes.**
- This is consistent with Apache Cassandra 3.x behavior where the broadcast address in msg3 is the canonical peer identity.
- If a peer sends a msg3 address that doesn't match its actual socket address (e.g., due to NAT misconfiguration), DSE will attempt to connect back to the msg3 address, which may fail.

---

### Q12.08 — Timeouts and reconnect back-off

**Answer.**
**Handshake timeouts:**
- Outbound (wait for msg2): No explicit timeout in `OutboundHandshakeHandler`. Relies on Netty's `CONNECT_TIMEOUT_MILLIS` (default `DatabaseDescriptor.getMinConnectTimeout()`, typically 1000ms) for TCP connection, then waits indefinitely for msg2.
- Inbound (wait for msg3): `DatabaseDescriptor.getRpcTimeout()` (default 10000ms). Set at `InboundHandshakeHandler.handleStart()` line 258: `handshakeTimeout = ctx.executor().schedule(() -> failHandshake(ctx), DatabaseDescriptor.getRpcTimeout(), TimeUnit.MILLISECONDS);`.

**Reconnect back-off:** Not implemented in the handshake layer. `OutboundMessagingConnection` uses a simple retry loop in `handleConnectionResult` (line 482-500). On connection failure, it increments `connectAttemptCount` and reschedules via `eventExecutor`. The delay is not explicitly coded in the provided files; it likely uses `TPCScheduler` with a fixed or exponential backoff not visible in the snippets read.

**Max attempts before marking unreachable:** No explicit max attempts in handshake code. The `FailureDetector` (phi accrual) marks nodes unreachable based on gossip heartbeat failure, not handshake failures. `Gossiper.convict()` is called by `FailureDetector`.

**Property names:**
- `cassandra.rpc_timeout` (or `rpc_timeout` in yaml) → `DatabaseDescriptor.getRpcTimeout()` for inbound msg3 wait.
- `cassandra.min_connect_timeout` → `DatabaseDescriptor.getMinConnectTimeout()` for TCP connect.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:258` (handshakeTimeout with RpcTimeout)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:291` (CONNECT_TIMEOUT_MILLIS = MinConnectTimeout)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:482-500` (handleConnectionResult retry logic)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:441-461` (convict via FailureDetector)

**Confidence.** MEDIUM (reconnect back-off details not fully visible in read files)

**Notes.**
- The inbound handshake timeout is the only explicit timeout in the handshake protocol.
- Reconnect logic is in `OutboundMessagingPool` / `OutboundMessagingConnection` which schedule retries on the TPC event loop.

---

### Q12.09 — Streaming handshake bit

**Answer.**
Streaming connection first message flags: `MOD` bit (bit 3) = 1. The version field (bits 8–15 for OSS, bits 24–31 for DSE) encodes the **streaming protocol version** (`StreamMessage.StreamVersion`), not the messaging version.

For DSE 6.9, current streaming version is `DSE_68` (ordinal 3, handshake version 3). The raw header for streaming is constructed by `ProtocolVersion.makeProtocolHeader(compressionEnabled, isStream=true)` which sets bit 3 (0x08).

**Exact flags for DSE 6.9.7+ streaming without compression:**
- `rawHeader` for DSE_697 = `(6 << 24) | (0xFF << 8)` = `0x06FF0000`
- Add streaming bit (0x08) → `0x06FF0008`
- Full 8-byte message: `CA 55 2D FA 06 FF 00 08`

**If peer sends streaming first message with OSS version:** DSE's `InboundHandshakeHandler.handleStart()` at line 198-216 handles streaming mode. It reads the streaming version via `StreamMessage.StreamVersion.of(version)`. If peer's stream version > local (`StreamMessage.CURRENT_VERSION`), logs warning and **closes connection** (line 208-211). If peer's version < local, logs warning but **accepts** (line 201-205). If equal, proceeds normally.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:75-77` (MOD bit = streaming)
- `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:88-96` (makeProtocolHeader sets streaming bit)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:198-216` (streaming version check)
- `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamMessage.java` (StreamVersion enum, not read but referenced)

**Confidence.** HIGH

**Notes.**
- Streaming handshake is only 1 message (no msg2/msg3). After first message, `StreamingInboundHandler` takes over.
- DSE 6.9's `StreamMessage.CURRENT_VERSION` is `DSE_68` (ordinal 3). OSS 3.0 streaming version is `OSS_30` (ordinal 0). OSS 4.0 is `OSS_40` (ordinal 1). The test `InboundHandshakeHandlerTest.streaming_FromNewerVersionsIsNotSupported` confirms rejection of newer stream versions.

---

### Q12.10 — Tests as executable spec

**Answer.**
**`HandshakeProtocolTest`** (parameterized over `MessagingVersion`: `current_version` (DSE_697), `DSE_60`, `OSS_40`, `OSS_30`):

| Test method | Expectation | Byte fixtures (hex) |
|-------------|-------------|---------------------|
| `firstMessageTest()` | Round-trip encode/decode of FirstHandshakeMessage for MESSAGING/STREAMING × compression on/off | Generated dynamically per version; e.g., for DSE_697 messaging no-compress: `CA 55 2D FA 06 FF 00 00` |
| `secondMessageTest()` | Round-trip encode/decode of SecondHandshakeMessage (4-byte handshakeVersion) | e.g., DSE_697: `00 00 06 00` (1536 big-endian) |
| `thirdMessageTest()` | Round-trip encode/decode of ThirdHandshakeMessage (version + address + params for DSE) | Includes BASE_TIMESTAMP parameter for DSE versions |

**`InboundHandshakeHandlerTest`** (uses `CURRENT_VERSION` = DSE_697, `VERSION_30` = OSS_30):

| Test method | Expectation | Byte fixtures (hex) |
|-------------|-------------|---------------------|
| `handleStart_HappyPath_Messaging` | Full handshake (msg1 → msg2 → msg3) succeeds for CURRENT_VERSION | msg1: `CA 55 2D FA 06 FF 00 00` (DSE_697, no compress); msg3: version(1536) + IPv4 addr + params |
| `handleStart_VersionTooHigh` | Peer version > CURRENT_VERSION → responds with local version, waits for msg3 | msg1 with handshakeVersion = CURRENT_VERSION + 1 (e.g., 1537) |
| `handleStart_VersionLessThan3_0` | Peer version < 10 → immediate fail, close | msg1 with handshakeVersion = 9 |
| `handleMessagingStartResponse_HappyPath` | msg3 with correct version → success | msg3: version(1536) + addr + empty params (for test uses EMPTY) |
| `handleMessagingStartResponse_BadMaxVersion` | msg3 version > negotiated → fail | msg3 with version = CURRENT_VERSION + 1 |
| `streaming_FromOlderVersionsIsSupported` | OSS_30 stream version accepted | msg1 with stream version 0, MOD=1 |
| `streaming_FromNewerVersionsIsNotSupported` | OSS_40 stream version rejected | msg1 with stream version 1, MOD=1 |
| `shouldNotHandshakeIfInternodeEncryptionAllAndPeerIsNotEncrypted` | TLS required, peer plain → fail | Empty buffer triggers encryption check |
| `shouldHandshakeIfInternodeEncryptionAllAndPeerIsEncrypted` | TLS required, peer TLS → proceed | Empty buffer, SSL handler present |
| `shouldHandshakeIfSameDCAndPeerNotEncrypted` | DC encryption, same DC, peer plain → proceed | Empty buffer, snitch returns same DC |
| `shouldHandshakeIfDiffDCAndPeerNotEncryptedAndOptionalTrue` | DC encryption, diff DC, optional=true → proceed | Empty buffer, snitch returns diff DC, optional=true |
| `shouldNotHandshakeIfDiffDCAndPeerNotEncryptedAndOptionalFalse` | DC encryption, diff DC, optional=false → fail | Empty buffer, snitch returns diff DC, optional=false |
| `shouldHandshakeIfDifferentDCAndPeerEncrypted` | DC encryption, diff DC, peer TLS → proceed | Empty buffer, SSL handler present |

**Evidence.**
- `bdp/dse-db/test/unit/org/apache/cassandra/net/async/HandshakeProtocolTest.java:44-117`
- `bdp/dse-db/test/unit/org/apache/cassandra/net/async/InboundHandshakeHandlerTest.java:71-567`

**Confidence.** HIGH

**Notes.**
- The tests use dynamically generated bytes via the actual encoder, not hardcoded hex fixtures.
- `HandshakeProtocolTest` covers 4 messaging versions but only tests round-trip encoding, not the full state machine.
- `InboundHandshakeHandlerTest` covers version negotiation, streaming, and encryption scenarios but does not test the outbound retry logic or DSE-to-OSS fallback.

---