# L05 — DSE 6.9.26 and 6.8.65 on a development machine: DSE's hints files and stored view updates through the upgrade to HCD 2.0

| | |
|---|---|
| Run by | the upgrade owner's team, on a development machine (not the collector's lab); decision 3bz: what does not need DSE's code runs locally |
| Date | 2026-10-30, 15:00 to 16:06 and 18:00 to 18:12 UTC (DSE logs in local time, UTC+1; HCD 2.0 in UTC; the times below are UTC unless a log line is quoted) |
| DSE | DSE 6.9.26 (`DSE version: 6.9.26 (6.9.26-0c77b67)`) and DSE 6.8.65 (`DSE version: 6.8.65 (6.8.65-4a7b9eb)`), each on `OpenJDK 64-Bit Server VM/11.0.32` |
| Build | `dse-to-cc5-integration` at `f8502591f8` (`ant realclean`, then `ant artifacts -Dno-javadoc=true`, JDK 17.0.19), its tarball `dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`, run on `OpenJDK 64-Bit Server VM/17.0.19`, was used for every upgraded node of sections 1 and 2 and for the failed DSE 6.8.65 tries of section 3. `e3750a9afb`, which changes only the preflight tool and the docs after `f8502591f8`, has the same handshake code; it was read, not run, for section 3. `3feefa9dcc` (the fix of section 3's refusal, built the same way) was used for the DSE 6.8.65 runs of sections 3 and 4 |
| Nodes | one cluster at a time, two or three nodes on `127.0.0.31` to `127.0.0.33`, one data center `dc1`, rack `rack1`, `GossipingPropertyFileSnitch`, 8 tokens each, seed `127.0.0.31`. DSE's shipped `cassandra.yaml` with only the directories, addresses, snitch, seeds, cluster name and `num_tokens` changed, plus node-local settings (JMX port, DSE's internode messaging port, a 1 GB heap). No authentication. On every three-node cluster `system_auth`, `system_distributed`, `system_traces`, `dse_security`, `dse_leases` and `dse_perf` were moved to `NetworkTopologyStrategy` `dc1: 3`, on purpose: `RUNBOOK.md` section 1 item 7 asks it only with several data centers (section 1, "The two-node try") |
| Upgrade of a node | as `RUNBOOK.md` section 3b describes it (steps 0 to 4): `disablebinary`, `flush`, `drain` (or, where stated, `kill -9`), then HCD 2.0 started on DSE's data, commit log, hints, saved caches and metadata directories, with `internode_compatibility_mode: DSE_6`, `storage_compatibility_mode: HCD_1`, `sstable: selected_format: bti`, `uuid_sstable_identifiers_enabled: false`, `paxos_variant: v1`, the SAI pin (`ca` for DSE 6.9, `aa` for DSE 6.8) and `-Dcassandra.trie_index_format_version=bb`. On purpose, step 0's wait for the hints files of DSE nodes was skipped: these checks need such files on the upgraded node. Local stand-ins: no systemd, no snapshot, no preflight before these upgrades (the preflight runs are in L06) |
| Answers | (1) a real DSE hints file, converted by HCD 2.0 at its first start and delivered to a DSE node; (2) the view updates DSE stored in its batchlog, its hints and its commit log, replayed by HCD 2.0 with DSE's hidden view column translated (the patch of the view updates DSE stored, `DseViewWireFormat.resolveStoredHiddenColumn`, `DseViewHiddenColumnCatalog`) |

**Verdict.** On DSE 6.9.26 both paths work. HCD 2.0 converted DSE's hints files at its first start with no hint
dropped and delivered them to the DSE node once it was up. It replayed DSE's batches (messaging version 1536) and
DSE's commit log, and delivered DSE's view hints, translating `.v` each time. The view rows ended up on the DSE view
replica in DSE's own encoding. On DSE 6.8.65 the hints file is the same (layout, header, record count), but HCD 2.0
at `f8502591f8` did not start at all in a DSE 6.8.65 cluster (section 3, a regression of the handshake; `e3750a9afb`
has the same code). With the fix, `3feefa9dcc`, both checks give on DSE 6.8.65 the outcome they give on DSE 6.9.26
(sections 3 and 4; DSE 6.8.65's batches carry messaging version 1024). Two side findings: HCD 2.0 creates the view
batches again when it replays the base table's mutations (section 2, side finding 1), and NodeSync left on keeps
DSE's hint acknowledgements from reaching the upgraded node (section 2, side finding 2).

## Why

HCD 2.0 converts DSE's hints files at its first start (`DseHintsConverter`) and, since the patch of the view updates
DSE stored, translates DSE's hidden view column in the view updates DSE left in its batchlog, hints and commit log.
Until this run both were tested only with files and rows built in DSE's layout by this work's tests, not with ones a
running DSE wrote.

## How

Small scripts, one DSE per loopback address with its own configuration, data and log directories, as in L01 to L04.
Each check started from a fresh cluster, made DSE write the files (a peer stopped, writes at `CONSISTENCY ONE`), read
the files' headers and records with a small reader (the descriptor and the framing `DseHintsConverter` reads), stopped
the node, upgraded it in place and read HCD 2.0's logs, then started the peer and read the rows on it. The file names,
counts and log lines below come from those runs.

## 1. A DSE hints file, converted and delivered (DSE 6.9.26)

**Set-up.** Three DSE 6.9.26 nodes (A `127.0.0.33`, B `127.0.0.32`, C `127.0.0.31`). Keyspace `l05` with
`NetworkTopologyStrategy` `dc1: 3`, tables `l05.t (k int PRIMARY KEY, v text)` and
`l05.w (p int, c int, s set<int>, m map<text,int>, v text, PRIMARY KEY (p, c))`. B stopped (15:15:30), then through A
at `CONSISTENCY ONE` (15:15:47): 200 inserts into `t`, 20 into `w` with a set and a map, one `UPDATE … USING TTL 86400`,
one row delete in `w` and one partition delete in `t` (223 writes). Then A drained and stopped (`DRAINED`, 15:16:46),
and upgraded with B still down. B was started (DSE) at 15:17:25.

**The file DSE wrote** (on A, 15 s after the writes, before the drain):

| File | Size | Header |
|---|---|---|
| `61802018-a3ea-4ff4-8c32-98c2d1a28da9-1793373357388-v1.hints` (`<host id of B>-<ms>-v1.hints`) | 17648 bytes | version field `-1`, timestamp, host id, parameters `{}` (no compression, no encryption); 223 records, framed size / CRC / hint / CRC as `DseHintsConverter` reads them |

The companions `….crc32` and `…-Statistics.hints` (8 bytes each) appeared only at the drain, when DSE closed the
file. A file left by a `kill -9` (section 2) has no companion.

**HCD 2.0's first start** (15:16:49, B down, C up). The DSE file and its two companions were replaced by
`61802018-…-1793373357388-2.hints` (15864 bytes), `….crc32` and `…-2-Statistics.hints`:
```
INFO  [main] 2026-10-30T15:16:54,585 DseHintsConverter.java:336 - DSE 6 compatibility mode: converting 1 hints file(s) written by DataStax Enterprise 6 in …/hints (17648 bytes) before the hints dispatch starts
INFO  [main] 2026-10-30T15:16:54,670 DseHintsConverter.java:530 - DSE 6 compatibility mode: converted the hints file 61802018-a3ea-4ff4-8c32-98c2d1a28da9-1793373357388-v1.hints written by DataStax Enterprise 6 for host 61802018-a3ea-4ff4-8c32-98c2d1a28da9 (/127.0.0.32:7000): 223 hint(s) written to 61802018-a3ea-4ff4-8c32-98c2d1a28da9-1793373357388-2.hints, 0 dropped (0 for a host not in the ring, 0 for an unknown table, 0 for an unknown column, 0 expired); deleted it and its companion files
INFO  [main] 2026-10-30T15:16:54,670 DseHintsConverter.java:354 - DSE 6 compatibility mode: 1 hints file(s) written by DataStax Enterprise 6 found in …/hints, 1 converted and deleted, 0 gone before their conversion, 0 left in place after a failure; 223 hint(s) converted, 0 dropped (0 for a host not in the ring, 0 for an unknown table, 0 for an unknown column, 0 expired)
```
No WARN or ERROR of `DseHintsConverter`. The WARNs of the start are the ones L04 lists (`Running in
internode_compatibility_mode DSE_6`, the commit log segment `written by DataStax Enterprise 6`, the unknown system
directories, the node sync metadata, the guardrail, `Unable to determine block size for commit log directory`,
`StartupClusterConnectivityChecker … waiting for remaining peers`), plus the machine's own (jemalloc, swap, JMX) and
an `ECHO_REQ` dropped towards the stopped B.

**Delivery.** B started at 15:17:25 (DSE); the hints directory of A was empty at 15:18:19:
```
INFO  [HintsDispatcher:1] 2026-10-30T15:18:04,794 HintsStore.java:245 - Deleted hint file 61802018-a3ea-4ff4-8c32-98c2d1a28da9-1793373357388-2.hints
INFO  [HintsDispatcher:1] 2026-10-30T15:18:04,795 HintsDispatchExecutor.java:312 - Finished hinted handoff of file 61802018-a3ea-4ff4-8c32-98c2d1a28da9-1793373357388-2.hints to endpoint /127.0.0.32:7000: 61802018-a3ea-4ff4-8c32-98c2d1a28da9
```
Then A (HCD 2.0) and C were stopped and B was read alone at `CONSISTENCY ONE`: `count(*)` 199 for `t` (200 inserts, one
deleted partition) and 19 for `w` (20, one deleted row). The rows match, collections included. The TTL row had
`ttl(v)` 86212 at the read, 188 s after the write.

**The two-node try.** A first try had two nodes and DSE's default `system_auth` (`SimpleStrategy`, factor 1, its one
replica on B). The converted file was written the same way (223 hints, 0 dropped), then the node refused to start, B
being down: `ERROR … CassandraDaemon.java:932 - internode_compatibility_mode DSE_6 refused: unable to read
system_auth.role_permissions at LOCAL_QUORUM (Cannot achieve consistency level LOCAL_QUORUM) after 24 attempts in
115 s …`. This confirms section 3b, "Starting an upgraded node while other replicas are down": "It reads DSE's access
controls from `system_auth` at `auth_read_consistency_level` (`LOCAL_QUORUM` by default) and waits up to
`dse_restrictions_check_wait_seconds` (120 s) before refusing to start". For the owner: section 1 item 7 ("with one
data center, skip this item") leaves a one-data-center cluster on DSE's default factor 1 for `system_auth`, so there
an upgraded node cannot start while the node holding that one replica is down. The three-node clusters of this
answer had `system_auth` at 3, beyond the runbook, so that a node could start with one peer down.

**Confirms**:
* section 3b step 3b, "Do not delete DSE's hints files: HCD 2.0 converts them at its first start and delivers them";
* section 3b step 4: "`DSE 6 compatibility mode: converting N hints file(s) …`, one `converted the hints file …` line
  per file and a summary ending `0 left in place after a failure; H hint(s) converted, D dropped (…)`" and "Within
  about a minute, `Finished hinted handoff of file <host id>-<ts>-2.hints to endpoint /<peer>`" (here 70 s after HCD
  2.0's conversion, 39 s after B was started);
* `DseHintsConverter`'s Javadoc: DSE's descriptor is the 3.0 layout with version `-1`, framed as this software frames
  its records, and companions `.crc32` and `-Statistics.hints`.

**Differs from the runbook, on purpose.** This check upgraded A with hints for a DSE node still on its disk. Section
3b step 0 says to wait until such files are gone. The outcome shows HCD 2.0 copes with them anyway.

## 2. DSE's stored view updates replayed by HCD 2.0 (DSE 6.9.26)

**Set-up.** A fresh cluster of three DSE 6.9.26 nodes, A, B and C on the same addresses as in section 1. Keyspace
`l05v` with `dc1: 1`, base table `l05v.base (pk int, ck int, v text, a int, PRIMARY KEY (pk, ck))` and view
`l05v.base_by_v … PRIMARY KEY (v, pk, ck)`. DSE's `system_schema.hidden_columns` lists `l05v | base_by_v | .v |
regular | required_for_liveness True | text`. With one replica, each base row has one replica and its view row one
paired view replica. Keys were chosen from their tokens (`token()` of probe rows and `nodetool ring`, checked with
`nodetool getendpoints`):
* set R: 10 rows with base replica A and view replica B;
* set L: 5 rows with base and view replica A;
* set X: 5 rows with base replica C and view replica A.

The value `v` of each row is `'v<pk>'`. Only on A, `write_request_timeout_in_ms: 60000`: DSE replays a batch of its
batchlog only after twice that timeout, so the batches stay long enough to be seen and caught by a `kill -9`.

### Run 1: batches, hints and commit log together (15:21 to 15:29)

B stopped, then through A at `ONE` (15:25:14) the 20 inserts and an `UPDATE … SET a = 100` of one R row and one L
row. Before the stop of A:
* **(a) DSE's batchlog**: `SELECT count(*) FROM system.batches` on A gave 11 (one batch for each write of the R set),
  still 11 at 15:25:39. Each row has `version` 1536 and one mutation, whose bytes name the column `.v` (`…022e76…`).
* **(b) DSE's hints**: `d8c816e6-1c16-4424-a062-c93b2e0f85f3-1793373923554-v1.hints` (1000 bytes, parameters `{}`),
  11 records, each naming `.v`. These are view mutations for B, hinted at once as B was down.
* **(c) DSE's commit log**: `kill -9` of A at 15:25:39, nothing flushed. The segment
  `CommitLog-680-1793373711694.log` (307387 bytes) holds the base writes, the batchlog rows and the view mutations A
  applied as view replica (sets L and X). No companion was written for the hints file.

A was then upgraded and started (B down):
```
INFO  [main] 2026-10-30T15:26:11,580 DseViewHiddenColumnCatalog.java:547 - DSE 6 compatibility mode: DSE's system_schema.hidden_columns lists hidden columns for 1 materialized views: {(l05v,base_by_v)=[.v text (regular, required for liveness)]}
INFO  [main] 2026-10-30T15:26:11,582 DseViewHiddenColumnCatalog.java:440 - DSE 6 compatibility mode: the data of materialized view l05v.base_by_v is exchanged with DSE 6 nodes with DSE's hidden column .v
INFO  [main] 2026-10-30T15:26:12,117 CommitLog.java:281 - Log replay complete, 879 replayed mutations in 510 ms
INFO  [main] 2026-10-30T15:26:13,638 DseHintsConverter.java:530 - DSE 6 compatibility mode: converted the hints file d8c816e6-…-1793373923554-v1.hints written by DataStax Enterprise 6 for host d8c816e6-… (/127.0.0.32:7000): 11 hint(s) written to d8c816e6-…-1793373923554-2.hints, 0 dropped (0 for a host not in the ring, 0 for an unknown table, 0 for an unknown column, 0 expired); deleted it and its companion files
```
The WARN `a view update DSE 6 stored on the disk of this node before the upgrade …` did not appear, nor any ERROR, nor
`Unexpected error deserializing mutation`, nor `cannot be decoded`. The only `Skipped … mutations from unknown CF`
lines are for DSE-only tables: `system_schema.vertices` (2), `system_schema.hidden_columns` (3), `system_schema.edges`
(2) and `system.nodesync_checkpoints` (339). The schema mutations are those of the keyspace's creation, which DSE had
also flushed to sstables; the catalog reads `hidden_columns` from those sstables (the first line above).

* **(c) commit log**: on A, at `ONE`, `SELECT * FROM l05v.base_by_v` for the 10 view rows of L and X returned the 10
  rows, with `a = 100` for the updated L row. A saw the X rows only through its commit log, as no sstable of A held
  them.
* **(b) hints**: the converted file holds the 11 hints with `.v` translated (no record names `.v`).
* **(a) batchlog**: `system.batches` on A was 0 at 15:26:53. At 15:26:43 `BatchlogTasks` replayed the batches and,
  B being down, wrote a hints file `d8c816e6-…-1793374005687-2.hints` with 22 hints (side finding 1 says why 22).
* **Delivery.** B started at 15:28:37 (DSE); both files delivered at 15:29:13 (`Finished hinted handoff of file
  …-1793373923554-2.hints` and `…-1793374005687-2.hints`, no `partially`). On B, the view's only replica, at `ONE`, the
  10 view rows of R: `v1 | 1 | 1 | 100`, `v11 | 11 | 1 | 11` and the rest. After a `nodetool flush` on B,
  `sstabledump -d` shows the rows in DSE's encoding, with the hidden cell, the same as a row DSE wrote itself (`v5`, a
  row whose base replica is C and view replica B, written at 15:29 through C):
  ```
  [v1]@273 Row[info=[ts=1793373915136509] ]: 1, 1 | [.v= ts=1793373915136509], [a=100 ts=1793373915287968]
  [v5]@351 Row[info=[ts=1793374187886253] ]: 5, 1 | [.v= ts=1793374187886253], [a=5 ts=1793374187886253]
  ```

**Side finding 1: HCD 2.0 creates the view batches again when it replays the base table's mutations.** HCD 2.0 flushed
`system.batches` during the commit log replay. That sstable holds DSE's 11 batches (`version=1536`) and 17 new batches
written by HCD 2.0 itself during the replay (`version=12`, `ts=1793373971911000`, that is 15:26:11.9). These are the
view updates of the 17 base writes whose base replica is A (R and L), computed again as the base mutations were
replayed. That is the replay path of the base code: `CommitLogReplayer.java:410` applies each mutation with
`WriteOptions.FOR_COMMITLOG_REPLAY` (`WriteOptions.java:67`, indexes updated, views not forced either way), so
`WriteOptions.requiresViewUpdate` (`WriteOptions.java:157`) is true for a base table with a view, and
`Keyspace.java:707` pushes the view updates again (read in `f8502591f8` and `3feefa9dcc`, identical there). So the 11
view updates for B were stored twice (DSE's batch and HCD 2.0's batch), and the batchlog replay wrote 22 hints: the 11
of DSE's batches in time order, then the 11 of HCD 2.0's batches. The view rows HCD 2.0 computes again come from the
base row read at replay time, whose cells keep their write timestamps, so the second delivery writes the same cells with
the same timestamps: B's rows above carry only the timestamps of the original writes (`ts=1793373915136509` for the
insert of `v1`, `1793373915287968` for its update), not the time of the replay. Run 2 isolates DSE's batches.

### Run 2: DSE's batches alone (15:31 to 15:42)

A fresh cluster, the same schema, an R set chosen again (10 rows, one update). B stopped, the writes through A at
15:34:53. Then `nodetool flush l05v` on A (the base and view tables only, not `system.batches`); `system.batches`: 11.
DSE's hints file was moved out of the hints directory (to isolate the batches), then `kill -9` of A at 15:35:10.
HCD 2.0 started (B down): `Log replay complete, 659 replayed mutations`, `system.batches` flushed with 11 rows, all
`version=1536` (no new batch, as the base mutations were already in sstables). At 15:36 `system.batches` was empty and
a hints file `4b02c15f-…-1793374568804-2.hints` held 11 hints, none naming `.v`. No ERROR, no `Skipped batch replay`,
no `cannot be decoded`. B started (DSE) at 15:37; on B at `ONE` the 10 view rows of the R set, `v12` with `a = 100`;
`sstabledump` of B's view sstable shows them with the hidden cell (`[v85]@0 Row[info=[ts=1793374494709585] ]: 85, 1 |
[.v= ts=1793374494709585], [a=85 ts=1793374494709585]`).

### Side finding 2: NodeSync left on keeps DSE's hint acknowledgements from reaching the upgraded node

In run 2 the hints file was delivered (the rows were on B), but HCD 2.0 logged, every 10 s for 4 minutes:
```
INFO  [HintsDispatcher:1] 2026-10-30T15:37:58,777 HintsDispatchExecutor.java:336 - Finished hinted handoff of file 4b02c15f-5180-4e4f-a774-8393a2645856-1793374568804-2.hints to endpoint /127.0.0.32:7000: 4b02c15f-5180-4e4f-a774-8393a2645856, partially
WARN  [HintsDispatcher:1] 2026-10-30T15:37:58,777 NoSpamLogger.java:153 - DSE 6 compatibility mode: hints not acknowledged by DSE 6 node /127.0.0.32:7000: 11 in file 4b02c15f-…-1793374568804-2.hints; the file stays and is sent again from that page. …
```
NodeSync had not been turned off (section 1 item 3 was not run on the DSE 6.9.26 clusters). B logged 2188 times
`WARN … AbstractOutboundMessageHandler.java:77 - Encountered error on connection SMALL_MESSAGE with id 5 from
/127.0.0.32 to /127.0.0.33 …, the state might be unrecoverable, closing the connection` with
`java.lang.IllegalStateException: Cannot write message READS.NODESYNC (7205): /127.0.0.32 -> /127.0.0.33 to legacy
node` at `OSSMessageSerializer.serializedSize(OSSMessageSerializer.java:264)`. DSE sends its hint acknowledgements on
that connection too, so it kept closing it and the acknowledgements were lost. After `nodetool nodesyncservice
disable` on B and C at 15:41:45, the file was finished at 15:41:56 with no `partially` and the directory was empty.
In section 1 and run 1 the same flood happened (106 WARNs on B in section 1) but the deliveries went through. This
confirms `RUNBOOK.md` section 1 item 3, "while it runs, DSE closes its connections to upgraded nodes (`Cannot write
message READS.NODESYNC ... to legacy node`)". It also shows one more consequence of item 3 not being done, which the
runbook does not name: hints that do not get through, and the WARN `hints not acknowledged` of section 3b, "Hints to
DSE nodes", repeating. The DSE 6.8.65 runs (sections 3 and 4) had NodeSync off and no such line.

**Confirms**:
* the runbook header's "Not validated" list, until now: "The replay of the view updates DSE stored in its batchlog,
  hints and commit log (tests with updates built in DSE's layout only)". Shown here with DSE 6.9.26's own batches
  (version 1536), hints and commit log, and in section 4 with DSE 6.8.65's (version 1024);
* section 6, "`Batch <id> of system.batches, …` … *(the decoding of DSE's batches: not validated on a captured row)*":
  DSE's view batches decode and replay with no ERROR when the catalog lists `.v`;
* `DseViewWireFormat`'s Javadoc: the updates DSE stored are decoded at `VERSION_DSE_68`, `.v` is translated with the
  catalog's column, "the batch is then replayed, the hint delivered and the mutation of the commit log replayed", with
  no WARN on that path.

## 3. DSE 6.8.65: the hints file, an HCD 2.0 that did not start, and the fix

**The file.** A fresh cluster of three DSE 6.8.65 nodes, the same schema and writes as section 1 (NodeSync turned off
this time, `enabled: false` under `nodesync:` and `nodesyncservice disable`). B stopped, 223 writes through A (15:46),
`68d184be-d137-4c5f-ad7d-f4868dfff339-1793375252866-v1.hints`: 17648 bytes, version `-1`, parameters `{}`, 223
records, `.crc32` and `-Statistics.hints` written at the drain (15:48:16). The same as DSE 6.9.26's.

**HCD 2.0 at `f8502591f8` does not start** (15:48:26, B down):
```
DEBUG [Messaging-EventLoop-3-4] 2026-10-30T15:48:29,783 OutboundConnectionInitiator.java:386 - Summary of messaging versions while connecting to /127.0.0.31:7000 peer messaging version 11 request messaging version 11 max accept version 110 min accept version 12
DEBUG [Messaging-EventLoop-3-4] 2026-10-30T15:48:29,783 OutboundConnectionInitiator.java:468 - Result of connection initiation for /127.0.0.31:7000 is INCOMPATIBLE
ERROR [Messaging-EventLoop-3-4] 2026-10-30T15:48:29,783 NoSpamLogger.java:156 - /127.0.0.33:7000->/127.0.0.31:7000-URGENT_MESSAGES-[no-channel] failed to connect
java.io.IOException: Incompatible peer: /127.0.0.31:7000, messaging version: 1024
	at org.apache.cassandra.net.OutboundConnection$1Initiate.onCompletedHandshake(OutboundConnection.java:1261)
…
ERROR [main] 2026-10-30T15:49:30,778 CassandraDaemon.java:932 - Exception encountered during startup
java.lang.RuntimeException: Unable to gossip with any peers
	at org.apache.cassandra.gms.Gossiper.doShadowRound(Gossiper.java:2355)
	at org.apache.cassandra.service.StorageService.checkForEndpointCollision(StorageService.java:894)
```
The DEBUG pair repeats once a second for the 60 s of the shadow round. The connections the other way work:
`/127.0.0.31:7000(/127.0.0.31:34127)->/127.0.0.33:7000-LEGACY_MESSAGES-… messaging connection established, version =
11`. DSE's gossip SYNs are ignored (`Ignoring non-empty GossipDigestSynMessage because currently in gossip shadow
round`). The same outcome four times, all with `f8502591f8`: at 15:48 (B down); at 15:56 after a restart of the seed C
(B down); at 15:59 with every DSE node up; at 16:04 with `internode_compression: all` on every node instead of DSE's
default `dc`. Each try ended with `Unable to gossip with any peers` and no ERROR other than these two. The DSE hints
file and its companions stayed untouched, as the conversion runs only when the hints dispatch starts. On DSE 6.9.26
the same exchange gives `is SUCCESS` (sections 1 and 2).

**Cause, read in the code.** `OutboundConnectionInitiator.java:410` (the same line at `f8502591f8` and
`e3750a9afb`): after the pre-4.0 first message at 11, the node accepts the answer only
`if (msg.pre40PeerVersion == requestMessagingVersion)`, that is only if the peer echoes 11. DSE 6.8.65 answers with
its own version, 1024, and DSE 6.9.26 with 11. The comparison was made on the mapped version
(`peerMessagingVersion`, where 1024 maps to the dialect 11) before `c6debdf154` ("DSE 6 compatibility, split P11:
cleanups and review fixes of the pre-4.0 handshake and legacy framing", 2026-10-29). L04's build, `125c9a2d960`, has
the earlier comparison. That is why M1 passed on DSE 6.8.65 on 2026-10-20. Steps to reproduce: a DSE 6.8.65 cluster,
one node drained and started on HCD 2.0 at `f8502591f8` (or `e3750a9afb`, whose handshake code is the same) in
`DSE_6`. Reported to the upgrade owner on the day. The fix, `3feefa9dcc` ("DSE 6 compatibility, split P11: a DSE
version answering our pre-4.0 first message"), accepts that answer.

**Against the runbook (with `f8502591f8`)**: `RUNBOOK.md` section 3b step 4 expects the node to start with
"`Identified /<ip>:<port> as a DSE 6 node (…)`; `nodetool status` all `UN` here and on a DSE node". With
`f8502591f8` the node refused every connection to a DSE 6.8 node, though it knew the version (`stored with a DSE 6
release (4.0.0.<build>); connecting to them with the pre-4.0 handshake at version 11`), and did not start. The
sentence of the same step on refused connections ("With internode TLS, a few seconds of refused connections to a DSE
6.8 node whose version the node does not know yet are harmless", amended on 2026-10-30) is about TLS and does not
apply to this run, which had none.

**With the fix, `3feefa9dcc`** (18:01 to 18:03, the same cluster, A's hints file still unconverted; B down, C up;
`internode_compression: all` on every node as left by the last try, carried to HCD 2.0's `cassandra.yaml`). HCD 2.0
started, with no `INCOMPATIBLE` line in its debug log:
```
INFO  [main] 2026-10-30T18:01:54,685 DseDialectVersions.java:127 - DSE 6 compatibility mode: [/127.0.0.32:7000, /127.0.0.31:7000] stored with a DSE 6 release (4.0.0.<build>); connecting to them with the pre-4.0 handshake at version 11
INFO  [Messaging-EventLoop-3-3] 2026-10-30T18:01:54,819 DsePeers.java:150 - Identified /127.0.0.31:7000 as a DSE 6 node (pre-4.0 handshake reply with the DSE messaging version 1024): gossip with it uses DSE's application-state ordinals
INFO  [main] 2026-10-30T18:01:56,018 DseHintsConverter.java:530 - DSE 6 compatibility mode: converted the hints file 68d184be-d137-4c5f-ad7d-f4868dfff339-1793375252866-v1.hints written by DataStax Enterprise 6 for host 68d184be-d137-4c5f-ad7d-f4868dfff339 (/127.0.0.32:7000): 223 hint(s) written to 68d184be-d137-4c5f-ad7d-f4868dfff339-1793375252866-2.hints, 0 dropped (0 for a host not in the ring, 0 for an unknown table, 0 for an unknown column, 0 expired); deleted it and its companion files
INFO  [Messaging-EventLoop-3-8] 2026-10-30T18:02:31,146 DsePeers.java:150 - Identified /127.0.0.32:7000 as a DSE 6 node (pre-4.0 handshake reply with the DSE messaging version 1024): gossip with it uses DSE's application-state ordinals
INFO  [HintsDispatcher:1] 2026-10-30T18:02:56,100 HintsDispatchExecutor.java:312 - Finished hinted handoff of file 68d184be-d137-4c5f-ad7d-f4868dfff339-1793375252866-2.hints to endpoint /127.0.0.32:7000: 68d184be-d137-4c5f-ad7d-f4868dfff339
```
The summary line gives `223 hint(s) converted, 0 dropped`. B was started (DSE) at 18:02:23 and the hints directory
of A was empty at 18:03:15. `nodetool status` showed the three nodes `UN`, and HCD 2.0's `system.peers` had both DSE
peers at `4.0.0.6865`. HCD 2.0's WARNs were those of section 1, including the `ECHO_REQ` dropped towards the stopped
B. B read alone at `ONE`: `count(*)` 199 for `t` and 19 for `w`, the TTL row and the deletes as on DSE 6.9.26.

**No gossip errors on the DSE nodes.** From A's start on, neither C nor B logged an ERROR. Their only WARNs other
than the machine's own were the pause of the failure detector and, on the seed C, the one `RUNBOOK.md` section 3b
step 6b names: `WARN  [NonPeriodicTasks:1] 2026-10-30 19:01:56,067  CassandraDaemon.java:822 - Detected DSE version
downgrade of a node to DSE version 6.8.1 (previous minimum DSE version was 6.8.65)`. C's debug log had no failed
connection to A after A's start (only its attempts towards B while B was down), and no `Unexpected error while
negotiating internode protocol handshake`.

## 4. DSE 6.8.65's stored view updates replayed by HCD 2.0 (`3feefa9dcc`)

Run 1 of section 2 again (18:06 to 18:12), on a fresh cluster of three DSE 6.8.65 nodes with NodeSync off (`enabled:
false` under `nodesync:` in each `cassandra.yaml`) and `write_request_timeout_in_ms: 60000` on A. The hidden column
is the same (`l05v | base_by_v | .v | … | regular | -1 | True | text`). The key sets were chosen again from the
tokens: R (base on A, view on B) 9, 14, 21, 28, 31, 39, 42, 56, 75, 81; L (both on A) 6, 26, 33, 35, 54; X (base on C,
view on A) 2, 3, 7, 12, 34. Updates `a = 100` of 9 (R) and 6 (L). B stopped, writes through A at 18:08:43, then on A:
* **(a)** `system.batches`: 11 rows, `version` **1024** (DSE 6.9.26's are 1536);
* **(b)** `474949fc-7859-40c2-97a6-b1a1b48873e8-1793383728299-v1.hints`: 1000 bytes, parameters `{}`, 11 records, each
  naming `.v`;
* **(c)** `kill -9` at 18:09:00: `CommitLog-680-1793383596726.log`, 154440 bytes.

HCD 2.0 started (B down):
```
INFO  [main] 2026-10-30T18:09:40,144 DseViewHiddenColumnCatalog.java:440 - DSE 6 compatibility mode: the data of materialized view l05v.base_by_v is exchanged with DSE 6 nodes with DSE's hidden column .v
INFO  [main] 2026-10-30T18:09:40,503 CommitLog.java:281 - Log replay complete, 271 replayed mutations in 340 ms
INFO  [main] 2026-10-30T18:09:41,847 DseHintsConverter.java:530 - DSE 6 compatibility mode: converted the hints file 474949fc-7859-40c2-97a6-b1a1b48873e8-1793383728299-v1.hints written by DataStax Enterprise 6 for host 474949fc-7859-40c2-97a6-b1a1b48873e8 (/127.0.0.32:7000): 11 hint(s) written to 474949fc-7859-40c2-97a6-b1a1b48873e8-1793383728299-2.hints, 0 dropped (0 for a host not in the ring, 0 for an unknown table, 0 for an unknown column, 0 expired); deleted it and its companion files
```
No ERROR, no WARN `a view update DSE 6 stored …`, no `cannot be decoded`, no `Unexpected error deserializing
mutation`. The only WARNs of the replay are `Skipped … mutations from unknown CF` for `system_schema.vertices` (2),
`system_schema.hidden_columns` (3) and `system_schema.edges` (2), as in section 2. Outcomes, as on DSE 6.9.26:
* **(c)**: the 10 view rows of L and X on A at `ONE`, `v6` with `a = 100`;
* **(a)**: `system.batches` flushed at the replay with 11 rows of `version=1024` (DSE's) and 17 of `version=12`
  (written again by HCD 2.0 from the base mutations, section 2, side finding 1), empty after the batchlog replay. The
  hints file it wrote held 22 hints, none naming `.v`;
* **(b)**: the converted file held 11 hints, none naming `.v`;
* delivery: B started at 18:10:52, both files `Finished hinted handoff` at 18:11:31 with no `partially` and no `hints
  not acknowledged`, as NodeSync was off. On B, the view's only replica, at `ONE`, the 10 view rows of R, `v9` with
  `a = 100`, in DSE's encoding: `[v9]@0 Row[info=[ts=1793383724287491] ]: 9, 1 | [.v= ts=1793383724287491], [a=100
  ts=1793383724409360]`. The DSE nodes logged no ERROR, only the `Detected DSE version downgrade … to DSE version
  6.8.1` WARN on C.

## Not covered

* A view with another hidden column, or one the catalog lists nothing for (the path with the WARN `a view update DSE
  6 stored …`).
* A view update that deletes an old view entry (a change of `v`): no run changed `v`.
* Several data centers; internode TLS; authentication.
* Run 2 (DSE's batches alone) on DSE 6.8.65: only run 1 was repeated there.
* Other DSE releases than 6.9.26 and 6.8.65.

## Confidence

HIGH for both releases: the outcomes come from DSE's own files, HCD 2.0's logs and reads at `ONE` on a single replica.
HIGH for side finding 1: the double batches are counted in the sstable, and their source, the replay of the base
mutations, is the code path cited there. HIGH for the DSE 6.8.65 refusal with `f8502591f8` (four runs and the code
line) and for the DSE 6.8.65 runs with the fix (sections 3 and 4). Small binary captures (the hints files, the batch
rows, the sstable dumps) were kept on the development machine and are not committed.
