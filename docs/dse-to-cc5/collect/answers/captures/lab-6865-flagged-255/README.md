# DSE 6.8.65 restarting next to a DSE_6 node: the flagged first message (255) and the lost ECHO (lab, 2026-09-28)

Lab cluster of three DSE 6.8.65 nodes, node 3 (192.168.57.13) upgraded in place to this software with
`internode_compatibility_mode: DSE_6`. The excerpts below were taken while the DSE node at 192.168.57.12 was
restarted. Only message texts, peers and times are reproduced. They are the evidence behind the second stage 6
follow-up (`609884ac9d`) and the stage 8 follow-up on ECHO retries.

## 1. The flagged first message is abandoned too (umbrella `2ba4f8d375`, before the second follow-up)

Node 3, `debug.log`:

* 01:26:26,826 `peer /192.168.57.12:44183 sent a pre-4.0 handshake (requested version 255); answering 11`
* 01:26:26,944 `peer /192.168.57.12:36855 sent a pre-4.0 handshake (requested version 11); answering 11`
  (about 120 ms later, on a new socket; this connection is established and stays up)
* 01:26:56,798 ERROR `Timeout handshaking with /192.168.57.12:44183 (on /192.168.57.13:7000)`
* The same for sockets 36053 and 35247 (requests at 255 at 01:26:48,733, ERRORs at 01:27:18,73x).

DSE node 2, `debug.log`: `Starting handshake with peer ... handshake version: dse(4)`, then
`Reconnecting SMALL_MESSAGE ...`, then `Starting handshake ... handshake version: 11`.

`ss -tn` on node 3, sampled every second from 01:25:58 to 01:28:28, never shows ports 44183, 36053 or 35247,
while the sockets at 11 (36855, 36655, 40909) appear and stay `ESTAB`: DSE closes the abandoned socket at once.
Our handshake timeout still fired 30 s later, because the upstream inbound handler does not cancel it on close.

This contradicts A19 Q19.02 (DSE sends the third message on the same socket after its flagged first message).

## 2. After the second follow-up (umbrella `2e44f72aea`)

Restart of DSE node 2 at 02:30:20. Node 3, `debug.log`, one line per abandoned socket and no ERROR:

* 02:30:49,220 / 02:31:11,140 / 02:31:11,147 DEBUG `the connection from peer /192.168.57.12:<port> (on /192.168.57.13:7000) closed without the third message of the pre-4.0 handshake ... handshake timeout cancelled`

`m1-logs.yml` from 02:28:23: `handshake_errors=0` on the three nodes.

## 3. The lost ECHO (same restart)

Node 3, `debug.log`, for 192.168.57.12:

* 02:30:31,993 `InetAddress /192.168.57.12:7000 is now DOWN`, `state jump to shutdown`
* 02:30:50,318 `Clearing interval times ... due to generation change`
* 02:30:50,319 `Not marking /192.168.57.12:7000 alive due to dead state`, `is now DOWN`
* 02:31:11,731 `Node /192.168.57.12:7000 state jump to NORMAL`, then no `is now UP`; `nodetool status` on node 3
  kept showing node 2 `DN` (generation 1790562650, heartbeat advancing) until node 2 was restarted again.

DSE node 2:

* 02:31:10,281 `Gossiper.java:2365 - No pending echos; proceeding.  Echos failed 0, Echos succeeded 2`
* 02:31:11,128 `StorageService.java:1039 - Sending messages to /192.168.57.13`, then its outbound connections to
  node 3 open with the flagged first message and are reopened at 11 about 120 ms later.

In the successful restarts (Gossiper TRACE on, 2026-09-28 00:02 and 00:04), node 3 logs `Sending ECHO_REQ` at the
change to NORMAL and `is now UP` about 3 ms later. The failure was seen in two of about six DSE restarts.

## 4. With the ECHO retry (umbrella `3addb91870`, stage 8 `e5a6bae330`)

Node 3 redeployed, Gossiper TRACE on, six DSE restarts (nodes 1 and 2 alternately, 04:09 to 04:19). Node 3 marked
the restarted node `UN` every time. The first ECHO was answered in restarts 1, 2, 3 and 6; in restarts 4 and 5 DSE
refused it with a failure response, and the retry marked the node up:

* 04:15:12,478 DEBUG `DSE 6 compatibility mode: DSE node /192.168.57.11:7000 refused (UNKNOWN) the echo request sent 1503 ms ago; sending it again (attempt 2), since it stays down ...`
* 04:15:12,479 INFO `DSE 6 compatibility mode: DSE node /192.168.57.11:7000 answered the echo request sent again (attempt 2); marking it up`
* 04:16:49,942 / 04:16:49,943 the same for /192.168.57.12:7000 (sent 1429 ms before).

So the cause is DSE refusing ECHO while it starts (as A04 Q04.04/Q04.10 read), not a loss on the wire. After the
restarts: `m1-logs.yml` `handshake_errors=0` on every node and no ERROR line on node 3; `m1-views-check.yml` 0
failures; `verify.yml` at ALL green. The DSE nodes logged NodeSync `to legacy node` errors only in the 20 to 30 s
after each of their starts, before NodeSync was disabled again (DSE re-enables it at every start).

