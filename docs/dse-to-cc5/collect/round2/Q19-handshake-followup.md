# Q19 — Handshake follow-up (after A12/A14)

Read `../REVIEW-ROUND2.md` first: it contains our reconstruction of the DSE ↔ HCD 1.2 sequence.
Confirm or correct it step by step from DSE's code. Each answer needs the file:line you read.

### Q19.01 — `handleStart` check order and the "reply with own version" case
Give the numbered order of checks in `InboundHandshakeHandler.handleStart` for a messaging msg1,
and for each of these version bytes say which check fires and what is sent/closed:
`10`, `11`, `12`, `13`, `100`, `101`, `110`, `255` (DSE marker with relative 6), `255` with relative 9
(unknown future DSE), `0`. A02.04 said "unknown → reply 1536, peer downgrades in msg3"; A12 Q12.03
says "unknown → close without msg2". Both cannot be true; state which round-1 sentence was wrong,
or in which exact case each applies. HCD 1.2 has code for a reply ≥ 256, so somebody observed one.

### Q19.02 — DSE-initiated sequence, per attempt
For a DSE 6.9.7+ node connecting to a peer that answers msg2 = **11** to the DSE-flagged msg1
(`0x0600FF00`): does DSE send msg3 at 11 on the same socket and consider the connection established
at `OSS_3014`? What does it store for the peer, and what msg1 does it use on the next reconnect?
Then the same for msg2 = **10** (the HCD 1.2 behaviour): confirm steps 2–5 of the reconstruction,
in particular step 5 (target `OSS_30`, msg2 = 11): does DSE accept 11 on the same socket or close
and reconnect with 11? Give the `compatibleVersion` result at each step with the actual
`localVersion` value used in that attempt (it is not always `DSE_697`).

### Q19.03 — `MessagingVersion.from(ProtocolVersion)` as numbered steps
Round 1 and 2 gave four different results for OSS values above 12 (`OSS_40`, `null`, `DSE_697`,
`DSE_681`). Describe the algorithm as numbered steps and give the result for `oss(9)`, `oss(10)`,
`oss(11)`, `oss(12)`, `oss(13)`, `oss(101)`, `oss(110)`, `dse(3)`, `dse(6)`, `dse(9)`. State which
earlier statements were wrong.

### Q19.04 — Initial outbound target and gossip `NET_VERSION`
A02.03 says gossip `NET_VERSION` does not pre-populate the version map; A14 Q14.09 says
`updateNetVersion` stores it and the outbound connection uses it as the initial target. Read
`StorageService.updateNetVersion`, `MessagingService.setVersion/getVersion` and the
`OutboundMessagingConnection` constructor again and give: (a) the initial `targetProtocolVersion`
when gossip already delivered `NET_VERSION = 11` for the peer, (b) when it delivered `12`,
(c) when nothing is known, (d) what happens when the handshake later negotiates a different version
than the gossip value (which wins, is the map updated), (e) what happens if a peer's `NET_VERSION`
changes after a connection is established (reconnect? ignored?). Also confirm the `AssertionError`
for an unparseable value: is it caught anywhere, and does it kill only that gossip message or the
gossip stage thread?

### Q19.05 — Schema-incompatible peer: exact operator-visible behaviour
Read `MigrationManager.maybeScheduleSchemaPull` and the push path and quote the exact log message
templates and levels emitted for a peer whose `SCHEMA` differs but whose
`SCHEMA_COMPATIBILITY_VERSION` is absent, how often they repeat, and whether anything else (a
metric, `nodetool describecluster` output, a "schema disagreement" warning at DDL time on DSE)
changes while such a peer exists.

### Q19.06 — `versions.set` on the DSE side after a failed attempt
After the "intentionally failed" first attempt (step 3 of the reconstruction), DSE has stored
`OSS_30` for the peer although no message was ever exchanged. Does anything on DSE's side later
reset that entry (peer marked down, gossip `NET_VERSION` update, explicit `resetVersion`), and
would a stale `OSS_30` entry survive a DSE restart (is the version map persisted in `nodes/`)?
