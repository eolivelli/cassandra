# Q12 — Handshake: exact bytes and exact state machine

Round-1 references: A01.05, A02.01–A02.05, A02.07. Read `ProtocolVersion`, `HandshakeProtocol`,
`OutboundHandshakeHandler`, `InboundHandshakeHandler`, `OutboundMessagingConnection` fully before answering.

### Q12.01 — Resolve the bit-position contradiction
A02.02's bit table says the DSE relative version is in bits 16–23; the same answer's text says
`(6 << 24)`. Our HCD 1.2 decoder reads bits 24–31 and compares them to 4. State which is right,
then give the **exact 8-byte hex** of the first handshake message (magic + flags) as sent by:
(a) DSE 6.8.1+ (relative 4), (b) DSE 6.9.0–6.9.6 (relative 5), (c) DSE 6.9.7+ (relative 6), for a
`SMALL_MESSAGE` connection without compression, and (d) the same with compression requested,
(e) a `GOSSIP` connection, (f) a `LARGE_MESSAGE` connection. If connection type is not encoded in
the flags, say so and say how DSE tells the three messaging connections apart on the inbound side.

### Q12.02 — Per-value state machine after msg2 (outbound side)
DSE has sent msg1 and receives msg2 = 4-byte int. For each value `10`, `11`, `12`, `13`, `110`,
`1024`, `1536`, `0`, and a negative number, say exactly, as numbered steps: what `compatibleVersion`
returns, whether DSE sends msg3 **on the same socket** (with which version and whether the
parameters block is present) or closes the socket, what it stores in the per-peer version map, and
if it reconnects, what msg1 it sends next (exact flags hex). HCD 1.2 answers `10` to DSE's first
attempt, then `11` on DSE's second attempt `(10,0,0)`, and DSE settles on 11: explain step by step
why DSE's second attempt is sent with version byte 10 and why 11 is then accepted.

### Q12.03 — Inbound: DSE receives a Cassandra 4.0-style Initiate
Our node's default first message has: version byte (bits 8–15) = 110, bits 16–23 = 12 (min), bits
24–31 = 110 (max), a CRC32 and an address after the flags word. Describe exactly what DSE does with
this message: which fields it reads, whether the trailing bytes confuse it, what msg2 it sends, what
happens next (waits for msg3? closes?), and the log lines. Then the same for min/max bytes = 0 and
version byte = 11 (our pre-4.0 style retry).

### Q12.04 — Inbound: msg3 handling
When DSE (inbound) receives msg3: the exact fields it reads, whether it re-derives the version from
msg3 or keeps the msg2 value, whether msg3 may carry a version different from msg2, and what it
does when the msg3 version is `11` after it answered `1536` in msg2. Also whether DSE reads the
parameters block for OSS versions (must be absent?) and what happens if extra bytes follow.

### Q12.05 — Compression framing
When `CMP` is negotiated: the exact encoder/decoder classes (names) and their parameters (block
size, checksum on/off, `LZ4` factory type: fast/high, `lz4-java` block stream vs custom framing),
whether the handshake messages themselves are compressed (no?), and from which byte compression
starts. Does DSE compress towards a peer with `internode_compression: dc` when both are in the same
DC? What does DSE do if the peer starts sending uncompressed data after CMP was negotiated?

### Q12.06 — Which port DSE connects to
When DSE opens a connection to a peer, how does it choose the port: config `storage_port`, gossip
`STORAGE_PORT` (ordinal 17) of that peer, or `STORAGE_PORT_SSL` (18)? What if the gossip value is
absent or not numeric? Name the method (`maybeUpdateConnectionId`?) and its exact rules.

### Q12.07 — Which address DSE believes we are
On the inbound side, which address does DSE use as the peer's identity: the socket's remote address,
or the address in msg3? If msg3's address differs from the socket address (NAT, broadcast address),
what happens?

### Q12.08 — Timeouts and reconnect back-off
Exact values and property names for: time DSE waits for msg2 (outbound), for msg3 (inbound),
reconnect delay progression after a failed handshake, and the maximum number of attempts before
the peer is marked unreachable (if any).

### Q12.09 — Streaming handshake bit
A02.06 says a streaming connection has `MOD=1` and no msg2/msg3. Give the exact flags for DSE's
streaming first message and what DSE does if a peer sends a streaming first message with an OSS
version (we will never do it; we need to recognise it in captures and refuse it cleanly).

### Q12.10 — Tests as executable spec
List the test methods in `HandshakeProtocolTest` and `InboundHandshakeHandlerTest` that cover an
OSS peer (names and one-line expectation each), and the exact byte fixtures they use (hex), if any.
