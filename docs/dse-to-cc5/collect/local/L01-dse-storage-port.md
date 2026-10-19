# L01 — DSE 6.9.26 and 6.8.65 on a development machine: `storage_port`, `-Dcassandra.storage_port`, YAML number forms

| | |
|---|---|
| Run by | the upgrade owner's team, on a development machine (not the collector's lab) |
| Date | 2026-10-19, 10:30 to 10:50 (the runs of 10:05 to 10:12 were lost when the nodes were initialized again, and were all run again) |
| DSE | DSE 6.9.26 (`DSE version: 6.9.26-0c77b67` in its log) and DSE 6.8.65 (`DSE version: 6.8.65-4a7b9eb`), each on `JVM vendor/version: OpenJDK 64-Bit Server VM/11.0.32` |
| Nodes | one or two nodes of one release at a time, on loopback addresses (`127.0.0.1`, `127.0.0.2`), seed `127.0.0.1`, one data center (`dc1`, `rack1`); the shipped `cassandra.yaml` with the directories, `listen_address`, `native_transport_address` and `endpoint_snitch` (`GossipingPropertyFileSnitch`) changed, the seeds left as shipped (`127.0.0.1`), `num_tokens: 8` added (the shipped file has none), and `storage_port` set per run; node-local settings besides (the JMX port in `cassandra-env.sh`, `system_key_directory` in `dse.yaml`, a 1 GB heap); a fresh data directory for every run; no internode TLS (below) |
| Answers | in part: A58 follow-up 10 (`collect/REVIEW-ROUND3.md`); `RUNBOOK.md` appendix A.11's "HCD 2.0's; DSE's is not verified" and "DSE's reading is not verified"; `plan/stages.md` stage 14's update of 2026-10-16 ("DSE's is not verified", "Whether DSE honours `-Dcassandra.storage_port` is not verified"); `plan/stage14-multidc-audit.md` §2.15's update of the same day ("DSE's is not verified", "whether DSE honours that property is not verified"); the javadoc of `ClusterAggregate.portNumber` ("DSE's assumed, not verified"). DSE's code behind the results: Q59. The runbook's notes were changed on 2026-10-19 (decision 3bw) |

Decision 3bv: runtime questions on DSE 6.9 are answered by such runs, the collector reads DSE's code. The DSE 6.8.65
runs go beyond 3bv (our extension), on the same machine, with the same steps.

Every run below was made on both releases with the same result; the quoted lines are DSE 6.9.26's, and DSE 6.8.65's
differ only where the text says so. Each run's time is that of node 1's line `StorageService.java:824 - Unable to gossip
with any peers but continuing anyway since node is in its own seed list` (a node alone in its seed list), about 20 ms
after its messaging service started (in the last run, 10:49:04.714 to .737; DSE 6.8.65: 10:42:48.316 to .336). For each
run the node's `system.log` gave the `Starting Messaging Service on <x>` line and the `storage_port=` value of its `Node
configuration:` line, and its `debug.log` the `Fetching property -Dcassandra.storage_port=<x> default=<x>` line; only
the last run of each node keeps its whole logs, which give the other lines quoted here.

## 1. No internode TLS

The last run of node 1 on DSE 6.9.26 (section 3, the last pair) logs, at 10:49:04:
```
NettyFactory.java:142 - Starting Messaging Service on /127.0.0.1:7000  (lo), encryption: enabled (jdk)
MessagingService.java:594 - Listening on storage port /127.0.0.1:7000 security level NONE
```
and node 2, dialing node 1:
```
NettyFactory.java:277 - Creating outbound bootstrap to peer (/127.0.0.2,/127.0.0.1:7020), compression: false, encryption: disabled, coalesce: DISABLED,  protocolVersion: dse(6)
```
`security level NONE` and `encryption: disabled` say that no internode TLS ran; the `enabled (jdk)` of the first line
names the SSL provider, not internode TLS (inferred from the two other lines; its code: Q59.2). DSE 6.8.65 logs
`NettyFactory.java:138 - Starting Messaging Service on /127.0.0.1:7000  (lo), encryption: disabled`, no `Listening on
storage port` line, and the same outbound bootstrap line without `protocolVersion` (`NettyFactory.java:246`).

## 2. One node: `-Dcassandra.storage_port` and the YAML number forms

Node 1 alone. In the first run `cassandra.yaml` has `storage_port: 7000` and the JVM options (`JVM_EXTRA_OPTS`)
`-Dcassandra.storage_port=7010`; in the others the YAML line of the table and no JVM option.

| `cassandra.yaml` | JVM option | Time, 6.9.26 / 6.8.65 | `Starting Messaging Service on` | `Node configuration:` | `Fetching property` (debug) |
|---|---|---|---|---|---|
| `storage_port: 7000` | `-Dcassandra.storage_port=7010` | 10:30:29.464 / 10:34:29.734 | `/127.0.0.1:7010` | `storage_port=7000` | `-Dcassandra.storage_port=7010 default=7000` |
| `storage_port: 07000` | none | 10:31:08.581 / 10:35:09.747 | `/127.0.0.1:3584` | `storage_port=3584` | `-Dcassandra.storage_port=3584 default=3584` |
| `storage_port: '07000'` | none | 10:31:47.398 / 10:35:48.760 | `/127.0.0.1:3584` | `storage_port=3584` | `-Dcassandra.storage_port=3584 default=3584` |
| `storage_port: 0x1B62` | none | 10:32:26.213 / 10:36:27.648 | `/127.0.0.1:7010` | `storage_port=7010` | `-Dcassandra.storage_port=7010 default=7010` |
| `storage_port: '0x1B62'` | none | 10:33:05.154 / 10:37:06.575 | `/127.0.0.1:7010` | `storage_port=7010` | `-Dcassandra.storage_port=7010 default=7010` |
| `storage_port: "7020"` | none | 10:33:44.243 / 10:37:45.497 | `/127.0.0.1:7020` | `storage_port=7020` | `-Dcassandra.storage_port=7020 default=7020` |

In the first run `ss -Htln` showed `127.0.0.1:7010` and nothing else on `127.0.0.1` ports 7000 to 7099: the node listens
on the system property's port, not on the file's.

* **DSE honours `-Dcassandra.storage_port` over `storage_port` of `cassandra.yaml`**, and its `Node configuration:` line
  prints the file's value (`storage_port=7000`), not the port in use. Two other lines show the port in use: the INFO
  line `Starting Messaging Service on <x>:<port>` of `system.log`, whatever set the port, and the DEBUG line `Fetching
  property -Dcassandra.storage_port=<x> default=<x>` of `debug.log`, which gives the property's value next to the file's
  (`default=`); without the property both values are the file's. (The process command line was not captured in these
  runs: see "Not covered".)
* **DSE reads a port as `MIXED_STORAGE_PORTS` assumes:** a leading `0` is octal (`07000` is 3584) and `0x` hexadecimal
  (`0x1B62` is 7010), quoted or not, and a quoted decimal is the number (`"7020"` is 7020).

The logger of the `Fetching property` line is `SubstituteLogger.java:171` on DSE 6.9.26 and `NoSpamLogger.java:92` on
DSE 6.8.65, and the `Node configuration:` line is `Config.java:726` and `Config.java:716`: neither names the code that
reads the property (Q59.2).

## 3. Two nodes: the port a node dials

Node 2 on `127.0.0.2`, seed `127.0.0.1`, started once node 1 listened on its client port. With no internode TLS a node
dials its seed on the node's own `storage_port`, the port it listens on, whatever the peer listens on: shown by the
three pairs below, the third with node 2 on a port that is not 7000, so its own port and the default are told apart.

| Node 1 | Node 2 | Node 2 dials node 1 (debug) | Result |
|---|---|---|---|
| `storage_port: 7000`, `-Dcassandra.storage_port=7010` | the same | `/127.0.0.1:7010` | both join (positive control) |
| `storage_port: 7000`, `-Dcassandra.storage_port=7010` | `storage_port: 7000`, no JVM option | `/127.0.0.1:7000` | node 2 cannot join |
| `storage_port: 7000`, no JVM option | `storage_port: 7020`, no JVM option | `/127.0.0.1:7020` | node 2 cannot join |

**Both with the option** (6.9.26: node 1 at 10:44:41.076; 6.8.65: 10:38:24.538). Node 2 listened on 7010
(`Starting Messaging Service on /127.0.0.2:7010`, `storage_port=7000`, `Fetching property
-Dcassandra.storage_port=7010 default=7000`), and each node dialed the other on 7010:
```
DEBUG [DSE main thread] 2026-10-19 10:45:05,462  MessagingService.java:1155 - Creating messaging pool to /127.0.0.1 (connecting on /127.0.0.1:7010)
DEBUG [GossipStage:1] 2026-10-19 10:45:05,583  MessagingService.java:1155 - Creating messaging pool to /127.0.0.2 (connecting on /127.0.0.2:7010)
```
(the first line node 2's, the second node 1's; DSE 6.8.65: the same lines at 10:38:48,946 and 10:38:49,057, from
`MessagingService.java:1107`). Node 1's `nodetool status` listed both nodes `UN`.

**Node 1 with the option, node 2 without** (6.9.26: node 1 at 10:47:07.084; 6.8.65: 10:40:50.615). Node 2 listened on
7000 (`storage_port=7000`, `Fetching property -Dcassandra.storage_port=7000 default=7000`) and dialed node 1 on 7000,
where nothing listened:
```
DEBUG [DSE main thread] 2026-10-19 10:47:31,570  MessagingService.java:1155 - Creating messaging pool to /127.0.0.1 (connecting on /127.0.0.1:7000)
DEBUG [CoreThread-6] 2026-10-19 10:47:31,612  OutboundMessagingConnection.java:509 - Unable to connect to GOSSIP with id 4 from /127.0.0.2 to /127.0.0.1 via (/127.0.0.2,/127.0.0.1:7000), attempt 0, …
DEBUG [CoreThread-6] 2026-10-19 10:47:31,715  OutboundMessagingConnection.java:509 - Unable to connect to GOSSIP with id 4 from /127.0.0.2 to /127.0.0.1 via (/127.0.0.2,/127.0.0.1:7000), attempt 1, …
```
(DSE 6.8.65: 10:41:15,054, 10:41:15,098 and 10:41:15,200, from `MessagingService.java:1107` and
`OutboundMessagingConnection.java:482`; the lines are cut by us after `attempt <n>,`; the run's summary kept only the
first 230 characters of each). Node 2 never opened its client port, and node 1's `nodetool status` listed node 1 only.

**Neither with the option, node 2 on 7020** (6.9.26: node 1 at 10:49:04.737; 6.8.65: 10:42:48.336). Node 1 listened on
7000, node 2 on 7020 (`storage_port=7020`), and node 2 dialed node 1 on its own port, 7020, not on the default (lines
left out between the second and the third; the second cut by us after `attempt 0,`):
```
DEBUG [DSE main thread] 2026-10-19 10:49:29,636  MessagingService.java:1155 - Creating messaging pool to /127.0.0.1 (connecting on /127.0.0.1:7020)
DEBUG [CoreThread-6] 2026-10-19 10:49:29,683  OutboundMessagingConnection.java:509 - Unable to connect to GOSSIP with id 4 from /127.0.0.2 to /127.0.0.1 via (/127.0.0.2,/127.0.0.1:7020), attempt 0, …
ERROR [DSE main thread] 2026-10-19 10:50:30,657  CassandraDaemon.java:968 - Exception encountered during startup
java.lang.RuntimeException: Unable to gossip with any peers
	at org.apache.cassandra.gms.Gossiper.doShadowRound(Gossiper.java:1815)
```
Node 2 stopped 61 s after its messaging pool to node 1 was created (10:49:29.636 to 10:50:30.657; DSE 6.8.65:
10:43:12.640 to 10:44:13.660, the same `Gossiper.java:1815`), and node 1's `nodetool status` listed node 1 only. This
run is the last of each node, so its logs are whole; the other pairs kept only the summary lines above.

So a DSE node, with no internode TLS, whose `storage_port` (or `-Dcassandra.storage_port`) differs from the others'
cannot join them: it dials its seed on its own port.

## Not covered

* Internode TLS: `ssl_storage_port`, `-Dcassandra.ssl_storage_port`, and the port each release dials with TLS.
* A peer known from gossip or `system.peers` with another port: in the runs above node 2 dialed a seed it had never
  heard of; whether anything known about a peer changes the port a node dials is asked in Q59.2.
* DSE's start scripts setting the property, and where DSE publishes its port: Q59.2.
* The process command line (`/proc/<pid>/cmdline`, which `RUNBOOK.md` appendix A.11's check by hand reads): the option
  was given through `JVM_EXTRA_OPTS`, and the runs did not capture the command line.
* The preflight tool on these nodes (it reads `cassandra.yaml` only, so for node 1 of section 2's first run it reports
  `storage_port` 7000).
* Other DSE releases than 6.9.26 and 6.8.65.
