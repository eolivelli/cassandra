# WP2 design: internode handshake with DSE 6.9 peers (CC5 side)

Status: specified 2026-09-24 from A02, A12, A19 and `origin/hcd-1.2.3`. To be validated by lab
captures before M1. All behaviour below is active only in `internode_compatibility_mode: DSE_6`.

## 1. Constants (`net/DseCompat.java`)

| Name | Value | Source |
|---|---|---|
| `DSE_VERSION_BYTE` | 255 (`0xFF` in flags bits 8–15) | A12 Q12.01 |
| `DSE_RELATIVE_MIN`, `DSE_RELATIVE_MAX` | 1, 255 (bits 24–31; 4 = 6.8.1+, 5 = 6.9.0–6.9.6, 6 = 6.9.7+) | A01.05, A12 Q12.01 |
| `DSE_HANDSHAKE_MIN` | 256 (a 4-byte msg2 ≥ 256 is a DSE version `relative << 8`) | A01.05, HCD 1.2 `Accept.maybeDecode` |
| `DSE_DIALECT` | `VERSION_3014` = 11 | HCD-136, A19 Q19.02 |
| `NET_VERSION_PUBLISHED` | `"12"` | §4 |

## 2. Inbound (a DSE node connects to us)

Message 1 decoding (existing `Initiate.maybeDecode`, HCD 1.2 layout): requested = bits 8–15,
min = bits 16–23, max = bits 24–31, framing bits 2 and 4, streaming bit 3.

| Case | Condition | Our reply (msg2) | Then |
|---|---|---|---|
| DSE-flagged | requested == 255, min == 0, 1 ≤ max ≤ 255 | 4-byte int **11** (`Accept.respondPre40(11)`) | wait for msg3 (`ConfirmOutboundPre40`): 4-byte version (must be 11) + address (1-byte length + IP, no port). Set `versions.set(from, 11)`, install the pre-4.0 pipeline at 11 (legacy frame decoder, or `FrameDecoderLegacyLZ4` if the CMP bit was set). A DSE node does not send msg3 after its flagged msg1: it closes the socket and reconnects at 11 on a new one (lab finding below). |
| pre-4.0 style, 10 ≤ requested ≤ 12, min == max == 0 | DSE reconnecting with its stored OSS target (or a real 3.x/HCD peer) | 4-byte int **11** | same msg3 handling; A19 Q19.02 expected DSE with target 12 to accept the lower 11 on the same socket, but the lab shows it reconnects at 11 on a new socket (lab finding below). |
| pre-4.0 style, requested < 10 | | 4-byte int 11, then close ("obsolete message version") | |
| 4.0-style, requested ≥ 12 with min/max set | CC5/HCD peer | unchanged 4.0 negotiation | |
| streaming bit set with requested < 12 or DSE-flagged | DSE streaming attempt | close, WARN "streaming from DSE peers is not supported in DSE_6 mode" | never expected (A07.01) |

Why answer 11 and not 10: DSE sends msg3 on the same socket only when it asked for 11; after a
request at 12 or 255 it gives the socket up and reconnects at 11 (lab findings below); 10 hits the
`select *` column-filter bug (HCD-136). HCD 1.2's 10-then-11 sequence came from its
`setupMessagingPipeline(from, 255, 10)` call installing 4.0 decoders on the first attempt; we do not
reproduce it.

Timeouts: keep the existing handshake timeout for msg3. DSE waits `request_timeout` for msg3 on its
inbound side (A12 Q12.08).

Lab finding (DSE 6.8.65, 2026-09-27, log excerpts in `collect/answers/captures/lab-6865-reconnect-at-12/`), which
corrects row 2 for DSE and supersedes, for a DSE msg1 asking for more than our msg2, rows 10 and 11
of the A12 Q12.02 table (msg3 on the same socket) and its note that DSE "never reconnects on its own
after sending msg1": a DSE node that stored 12 for us sends the plain
pre-4.0 msg1 at 12 on every reconnection, receives our 11, gives that socket up without msg3
(logging `WARN OutboundHandshakeHandler - Seed gossip version is 11; will not connect with that
version` when our node is one of its seeds, as in the lab), then reconnects at 11 on a new socket,
which succeeds. Whether DSE also closes the socket it gave up at 12 is not established: the lab report
says it stays open and A02 Q02.02 reads a disconnect.

Second lab finding (DSE 6.8.65, 2026-09-28): row 1 behaves the same way. After a restart, a DSE node
sends its flagged msg1 (requested 255), receives our 11, closes that socket at once (it never shows in
`ss -tn` on our node) and reconnects at 11 on a new socket about 120 ms later, which succeeds; DSE logs
the reconnection. The upstream inbound handler does not cancel its handshake timeout when the channel
closes, so each of those closed sockets still logged `ERROR Timeout handshaking with …` 30 s later.

In `DSE_6` mode, when the msg1 requested 12 or 255, we answered 11 and no byte arrived after msg1:
if the socket closes, the close cancels our handshake timeout with a DEBUG line (`the connection from
peer … (on …) closed without the third message of the pre-4.0 handshake (requested version …,
answered 11): expected from a DSE 6.8.65 node, …; handshake timeout cancelled`); if it stays open, the
timeout logs a DEBUG line (`peer … did not send the third message of the pre-4.0 handshake (requested
version …, answered 11) within … ms of the connection (on …): expected from a DSE 6.8.65 node, …; closing
the socket`) and closes it. Every other timeout, including one after a request at 10 or 11 or after
a partial msg3 (even if the peer closed the socket since), and every timeout in `NONE` mode, keeps
the upstream `ERROR Timeout handshaking with …`, also on a socket the peer closed.

## 3. Outbound (we connect to a DSE node)

Requested version = `versions.get(peer)` as today. Two paths:

0. **Seeding (added in stage 8, 2026-09-27).** Path 2 below makes DSE log an ERROR stack
   (`IndexOutOfBoundsException` decoding the third message) for every probe. So in `DSE_6`, before the node
   listens, every saved peer (`Nodes.peers()`, imported from DSE's `nodes/peers` on the first start) whose
   `release_version` has the form `4.0.0.<build>` (A01 erratum) and whose version is not already known is
   *assumed* at 11 (`DseDialectVersions.seedFromSavedPeers`, INFO line "stored with a DSE 6 release"). The first
   bytes to it are then `CA 55 2D FA 00 00 0B 12` (path 1). An assumed version is replaced by the first real
   one (handshake or gossip), and it is not written to stage 9's record of DSE peers. A peer upgraded in the
   meantime answers 11 once and is moved to its real version by gossip.

1. **Version already known as 11** (from gossip mapping §4 or a previous inbound handshake): send a
   pre-4.0 Initiate (`flags = 11 << 8` plus framing/streaming bits, no min/max, no CRC, no address).
   DSE replies msg2 = 11 (A19 Q19.01, exact match; *erratum 2026-10-30: that is DSE 6.9.26, DSE 6.8.65 replies with
   its own version, 1024, which maps to 11; either answer is accepted, a well-formed DSE version only at 11, any other
   answer is refused with its raw value, A19 Q19.01's erratum*). Send msg3 `ConfirmOutboundPre40(11, broadcastAddress)`,
   then the pre-4.0 pipeline at 11.
2. **Version unknown or ≥ 12**: send the normal 4.0-style Initiate (requested 110, min 12, max 110).
   DSE answers with a 4-byte msg2 = 1536 (or 1024/1280) and waits for msg3 (A19 Q19.01). We read the
   first 4 bytes: value ≥ 256 → `Result.retry(11)`: close this socket (DSE times out its msg3 wait
   after `request_timeout`, harmless), `versions.set(peer, 11)`, reconnect through path 1.
   Existing HCD 1.2 code: `Accept.maybeDecode` "`256 <= maxMessagingVersion` → `Accept(0, 3014)`" then
   the retry branch in `OutboundConnectionInitiator`.

Edge: msg2 in 13..255 from a real 4.0+ peer is impossible (they answer with 8 bytes and CRC); the
existing decoder's 4-byte peek before reading the full `Accept` stays as in HCD 1.2.

## 4. Gossip `NET_VERSION` (WP5 item, decided here)

* We **publish `12`** in `DSE_6` mode. DSE parses it as `OSS_40` and uses version byte 12 for its
  first outbound attempt; we answer 11 (§2 row 2) and DSE settles on 11 on a new socket (§2, lab finding).
  Reassessed after the lab finding (2026-09-27, `collect/answers/captures/lab-6865-reconnect-at-12/`), the decision stands: the cost is one extra round
  trip per DSE reconnection and connection type, plus, if DSE leaves it open, one abandoned socket
  held until our handshake timeout (closed with a DEBUG line), while publishing 11 would make CC5 nodes open pre-4.0
  connections to each other.
  CC5 peers store 12 for us and send a 4.0-style Initiate (12 ≥ `VERSION_40`), which negotiates up to
  110 through min/max; nothing else changes for CC5 ↔ CC5. Publishing `11` was rejected because
  CC5 peers would open pre-4.0 connections to each other; publishing `110` makes DSE throw
  (A19 Q19.04).
* We **map any peer `NET_VERSION` ≥ 256 to 11** in `updateNetVersion` before storing, so path 3.1
  applies from the first attempt. `StartupClusterConnectivityChecker` skips PING for stored
  versions < 40 (already the case).
* When the flag is dropped, both rules disappear with it.

## 5. Address and identity

msg3 carries our broadcast address without port; DSE keys its version map and gossip on that
address (A12 Q12.07). Peers behind NAT are out of scope (same as DSE ↔ DSE).

## 6. Compression and TLS

* `CMP` bit set by DSE when `internode_compression: all`, or `dc` across DCs. We honour it with
  `FrameDecoderLegacyLZ4`/legacy encoder (lz4-java block stream, 64 KB, no checksum) from the first
  byte after msg3 (A12 Q12.05). Our own outbound pre-4.0 Initiate sets `CMP` under the same rule.
* TLS (revised 2026-10-07, stage 12b `cbca6167c7`, decision 3u; this bullet first said that DSE dials our `storage_port`
  and that the legacy port is needed only when DSE enables `enable_legacy_ssl_storage_port`, which A45 showed
  wrong): every DSE 6 node dials an upgraded node's `ssl_storage_port` for the connections it encrypts, DSE 6.9.7+
  because our version (11 in the dialect, 12 gossiped) is below its `DSE_697` (A45 Q45.2), DSE 6.8 and 6.9.0–6.9.6
  always (the Apache 3.11 rule; A45 Q45.1 item 5, A46 §1). So in `DSE_6` mode with internode encryption on we also
  listen, TLS only, on `ssl_storage_port` whatever `legacy_ssl_storage_port_enabled` (not when it equals
  `storage_port`), and we dial a DSE node with TLS on the port its release listens on: `ssl_storage_port` below
  6.9.7, `storage_port` (which 6.9.7+ serves with TLS: read for `internode_encryption: all`, not for `dc` and
  `rack`) from 6.9.7, the version taken from the gossiped `NET_VERSION` or the stored release; an unknown version
  follows `legacy_ssl_storage_port_enabled` (`DseTlsPorts`). No DSE-side setting is needed; the preflight warns
  `INTERNODE_TLS` with the settings to carry. *2026-10-08 (decisions 3ad and 3am): for the upgrade itself, still none;
  but on DSE 6.9.7+ DSE's `enable_legacy_ssl_storage_port: true` is required so that a node rolled back to DSE is
  reachable, and the preflight blocks without it.*

## 7. Tests

* Unit: encode/decode of every row in §2 and §3 with the exact bytes from A12 Q12.01
  (`CA 55 2D FA 06 00 FF 00`, `…FF 04`, `…03 00 FF 08`) and the msg2/msg3 layouts.
* In-JVM: HCD 1.2 jar with `-Dds.current_messaging_version=11` as the "DSE-like" peer for the
  pre-4.0 pipeline; it does not emit the DSE-flagged msg1, so §2 row 1 is unit- and lab-tested only.
* Lab: capture DSE → CC5 and CC5 → DSE connection setup; expect exactly one socket per connection
  type per direction after the first retry (§3.2).

## 8. Open

* `Q13`/lab: first real message after the handshake (gossip SYN) must decode on both sides.
* Whether DSE reuses the doomed 4.0-style socket's msg3 wait to log an ERROR once per connection
  type; acceptable, but the runbook should list the message text (A12 Q12.10).
* M1 check, DSE's flagged msg1 (§2 row 1): answered by the second lab finding (2026-09-28): DSE closes
  the socket and reconnects at 11; the quiet path of §2 covers it. Still to record: its log excerpts
  under `collect/answers/captures/`, and at M1 the packets of the flagged socket and of its
  reconnection.
* M1 check, the abandoned socket at 12 (§2 lab finding): observe whether DSE closes it (a FIN in a
  capture, `ss -tn` on the CC5 node during the 30 s of the handshake timeout, or which of the two
  DEBUG lines of §2 our node logs for it). If it stays open, when our timeout closes it DSE's
  `system.log` shows no new line about that peer (no exception, no
  ERROR) beyond the WARN of the attempt, and the connection at 11 stays up either way. Capture the
  packets of the abandoned socket and of the reconnection for
  `collect/answers/captures/lab-6865-reconnect-at-12/`.
* Runbook: in `DSE_6` mode every DSE node that has a CC5 node among its seeds logs
  `WARN OutboundHandshakeHandler - Seed gossip version is 11; will not connect with that version`
  once per reconnection and connection type to that CC5 node (after each restart of either node or
  loss of the connection), for the whole mixed period; the runbook lists it as expected.

## Confirmed by capture (2026-09-25, A31 and `captures/hs-6926/`, `captures/hs-6865-lab/`)

Real DSE-to-DSE handshakes on the storage port, taken while a node restarted:

| | DSE 6.9.26 | DSE 6.8.65 |
|---|---|---|
| msg1 | `CA 55 2D FA 06 00 FF 00` | `CA 55 2D FA 04 00 FF 00` |
| msg2 | `00 00 06 00` (1536) | (in the 6.8 files, same layout) |
| msg3 | `00 00 06 00`, `04 C0 A8 39 0B` (address, no port), then the DSE parameters block (`02 00 0E BASE_TIMESTAMP …`) | same layout |

This matches the table in §2 byte for byte for the DSE-flagged msg1 and confirms the msg3 shape we
rely on (4-byte version + 1-byte-length address). The parameters block only appears between DSE
peers; at version 11 DSE sends msg3 without it (A12, A19), so WP2 never parses it. These captures are
the fixtures for the WP2 unit tests (msg1 parsing, msg2 choice, msg3 parsing) and the reference for
the lab's mixed-cluster capture check at M1.
