# DSE 6.8.65 reconnecting to a DSE_6 node: the abandoned socket at 12 (lab, 2026-09-27)

Lab cluster of three DSE 6.8.65 nodes, node 3 (192.168.57.13) upgraded in place to this software with
`internode_compatibility_mode: DSE_6`, gossiping `NET_VERSION` 12 (design §4). The excerpts below
were taken from the logs while the DSE node at 192.168.57.12 reconnected to node 3; they are the
evidence behind the lab finding in `plan/wp2-handshake-design.md` §2. Only the message texts,
the peer and the times are reproduced, not the full log lines.

Node 3 (this software), `debug.log`, same peer socket `/192.168.57.12:45265`:

* 23:46:10,172, DEBUG, `InboundConnectionInitiator`:
  `peer /192.168.57.12:45265 sent a pre-4.0 handshake (requested version 12); answering 11`
* 23:46:40,172, ERROR, `InboundConnectionInitiator.java:303`:
  `Timeout handshaking with /192.168.57.12:45265 (on /192.168.57.13:7000)`

The DSE node, `system.log`, for the same attempt:

* WARN, `OutboundHandshakeHandler`: `Seed gossip version is 11; will not connect with that version`

What happened, per reconnection of a DSE node that stored 12 for us:

1. DSE opens a socket and sends the plain pre-4.0 first message requesting 12 (no DSE marker).
2. We answer 11 at once.
3. DSE logs the WARN above (by its wording, a WARN because node 3 is one of its seeds) and sends no
   third message. The lab report says DSE leaves the socket open; these excerpts cannot tell, since
   our handshake timeout is not cancelled when the peer closes, and A02 Q02.02 reads a disconnect.
4. DSE opens a new socket at 11, which completes the handshake; the connection works (reported by the
   lab, no excerpt here).
5. 30 seconds after the first socket was accepted (our handshake timeout), node 3 logs the ERROR
   above for the abandoned socket and closes it if still open.

One such ERROR per DSE reconnection and connection type, before the stage 6 follow-up that closes that
socket with a DEBUG line instead.

Not captured yet: the packets of the abandoned socket and of the reconnection (whether DSE closes the
socket it gave up), and what DSE logs, if anything, when we close it. Both are M1 checks (`plan/wp2-handshake-design.md` §8).

This contradicts, for a DSE first message asking for more than our answer, rows 10 and 11 of the
A12 Q12.02 table (DSE reconnects instead of sending msg3 on the same socket) and the A12 Q12.02 note
that DSE "never reconnects on its own after sending msg1".
