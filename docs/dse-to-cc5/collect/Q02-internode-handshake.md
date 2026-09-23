# Q02 — Internode connection handshake and framing

Goal: reproduce, byte for byte, the handshake a DSE 6.9 node performs with a non-DSE peer, in
both directions, including retries and failure handling. This blocks everything else.

Hints: `org.apache.cassandra.net.async.HandshakeProtocol`, `OutboundConnection*`, `InboundConnection*`,
`MessagingService`, `net.ProtocolVersion`, `OSSMessageSerializer`, `MessageSerializer`.

### Q02.01 — Is `OSS_40` real?
The messaging version enum lists an `OSS_40` constant. Answer precisely:
1. Does any code path select `OSS_40` for a live connection, or is it defined only for tests/placeholders?
2. If a peer initiates with the Cassandra 4.0 handshake (flags containing min/max versions, value `12`
   in bits 8-15, CRC framing), what does DSE do, step by step, until the socket is closed or a
   messaging pipeline is established?
3. Is there a 4.0-style frame decoder (CRC24 header + CRC32 payload frames) anywhere in DSE 6.9?
This decides whether we port the 3.0.14 dialect or can use the 4.0 dialect. Be exhaustive.

### Q02.02 — First message sent by DSE (outbound)
When a DSE 6.9 node opens a connection to a peer whose version it does not know yet, describe the
first message it sends: full byte layout (§4 table), the bit layout of the flags word, and the
concrete values for each connection type. Then describe the **sequence of attempts**: what it sends
first, what replies it expects, on which replies it closes and retries with a different first
message, how many times, with what delays, and what it sends on the retry. We were told the
sequence towards a CC4 node looks like an attempt "(255, 0, 4)" followed by "(10, 0, 0)". Confirm
or correct, and explain each number.

### Q02.03 — How DSE learns the peer's version
Where does the outbound side store the peer's negotiated version, and is it per connection, per
peer, or per peer-and-connection-type? Is that version also derived from gossip `NET_VERSION`
before any connection exists? If the two disagree, which wins? What resets it (peer restart,
gossip change, connection failure)?

### Q02.04 — Second message (Accept) as DSE sends it (inbound side)
When DSE receives a first message from a peer, describe step by step how it parses it, how it
decides whether the peer is DSE or OSS, which version it selects, and the exact bytes of the reply
it sends in each of these cases: peer requested `10`, `11`, `12`, `13`, `110`, and a DSE value.
Include what happens if the peer's requested version is higher than DSE's max and if lower than its min.

### Q02.05 — Third message (Confirm) and pipeline setup
Describe the third message of the pre-4.0 handshake as DSE sends it (outbound side) and as it
expects it (inbound side): layout, whether the address includes a port, what version number it
carries, and when the messaging pipeline is considered established. Say what DSE does if the third
message never arrives (timeout value).

### Q02.06 — Connection types
List the connection types/channels DSE opens per peer (e.g. small messages, large messages, gossip,
streaming), the identifier of each in the handshake flags, the size threshold that routes a message
to the large channel, and whether any type is only used between DSE peers.

### Q02.07 — Framing and compression after the handshake
For an established OSS-dialect connection: is the stream raw (message after message with no frame
header) or framed? If the `compression` flag is negotiated, which codec and which framing (LZ4 block
format details: block size, checksum). Give the config key that enables internode compression and
its default. Say whether DSE ever enables compression towards an OSS peer.

### Q02.08 — TLS
Describe how DSE decides to use TLS for an internode connection and which port it connects to for
an OSS peer. Does it try TLS on the plain port (optional/legacy SSL) or only on the SSL port? What
happens if the peer only listens on one port? Are there DSE-only TLS settings (in `dse.yaml`) that
affect internode connections?

### Q02.09 — Keep-alive, timeouts, back-pressure
Give the values and config keys of: connect timeout, handshake timeout, idle timeout, TCP keepalive,
send/receive buffer sizes, per-connection or per-peer back-pressure or queue limits, and the
behaviour when the queue is full (drop, block, disconnect).

### Q02.10 — Failure handling and logging
For each failure case give the exception type, the log level and the exact log message template:
bad magic, unknown version, version too low, version too high, handshake timeout, third message
malformed, peer closes during handshake. We will look for these messages in lab logs.

### Q02.11 — Differences in 6.8 (also 6.8)
Anything in Q02.01–Q02.10 that differs between DSE 6.8 latest and 6.9 latest.

### Q02.12 — Message header in the OSS dialect
Give the §4 table for the header DSE writes for every message on an OSS-dialect connection
(magic, id, timestamp, from, verb id, parameters, payload length), and the encoding of the
parameters map: the exact string keys DSE uses (e.g. for failure responses, failure reason codes,
forwarding lists, tracing session and type, and any DSE-only key), the value encoding of each,
and the order. Then the same header layout for the DSE-to-DSE serializer, so we can recognise it
in captures (we will never speak it).

### Q02.13 — Message id and timestamp semantics
Is the message id a 4-byte int in the OSS dialect? Is `0` a valid id? How is the timestamp
encoded (which bits of the millisecond clock), and how does the receiver reconstruct it? What does
the receiver do with a message whose reconstructed creation time is older than the verb's timeout
(drop before handling? which verbs are exempt)?
