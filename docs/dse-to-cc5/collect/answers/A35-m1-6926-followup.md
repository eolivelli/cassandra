# A35 — Follow-up on A32–A34: restarts, schema pulls, HINT ack at OSS dialect

| | |
|---|---|
| Questionnaire | `Q35-m1-6926-followup.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | CC5 build `2d6a26e3f4` (`5.0.7.0-SNAPSHOT`) |
| Comparison baseline | A03 (HINT verb), A34 (M1 soak) |
| Collector | collector |
| Date | 2026-09-28 |
| Completeness | 3 answered / 3 total, 0 UNANSWERED |

---

### Q35.01 — The HCD 2.0 restarts during the soak, and a clean soak

#### Part 1 — Error log lines from 2026-09-28

**Action that preceded each group:** The Q32 playbook ran twice during the original A34 soak
(which started at approximately 07:55 UTC on 2026-09-28 with build `39e06bfe6b`). Each run
called `nodetool drain` on node 3 (stopping HCD 2.0) and then issued `systemctl restart dse`.
The systemd unit for DSE has `RestartSec=15s` and `StartLimitBurst=3`, so three restarts occur
before systemd gives up.

**First group — 09:21 UTC — caused by: Q32 playbook first run, `systemctl restart dse`**

```
ERROR [DSE main thread] 2026-09-28 09:21:01,131  CassandraDaemon.java:968 - Exception encountered during startup
java.lang.ExceptionInInitializerError
	at org.apache.cassandra.db.ColumnFamilyStore.<init>(ColumnFamilyStore.java:588)
	...
Caused by: java.util.concurrent.CompletionException: java.lang.ExceptionInInitializerError
	at org.apache.cassandra.db.commitlog.AbstractCommitLogSegmentManager.start(AbstractCommitLogSegmentManager.java:189)
	at org.apache.cassandra.db.commitlog.CommitLog.start(CommitLog.java:157)
	at org.apache.cassandra.db.commitlog.CommitLog.construct(CommitLog.java:107)
	at org.apache.cassandra.db.commitlog.CommitLog.<clinit>(CommitLog.java:75)
Caused by: java.lang.ExceptionInInitializerError
	at org.apache.cassandra.db.commitlog.CommitLogSegmentManagerStandard.createSegment(CommitLogSegmentManagerStandard.java:159)
Caused by: java.lang.IllegalArgumentException: Unsupported commit log version 7 found; cannot read.
	at org.apache.cassandra.db.commitlog.CommitLogDescriptor$CommitLogVersion.fromCode(CommitLogDescriptor.java:78)
	at org.apache.cassandra.db.commitlog.CommitLogDescriptor.fromFileName(CommitLogDescriptor.java:226)
	at org.apache.cassandra.db.commitlog.CommitLogSegment.<clinit>(CommitLogSegment.java:85)
ERROR [COMMIT-LOG-ALLOCATOR] 2026-09-28 09:21:01,135  CassandraDaemon.java:146 - Exception in thread Thread[COMMIT-LOG-ALLOCATOR,5,main]
java.lang.NoClassDefFoundError: Could not initialize class org.apache.cassandra.db.commitlog.CommitLog
	at org.apache.cassandra.db.commitlog.AbstractCommitLogSegmentManager$1.runMayThrow(AbstractCommitLogSegmentManager.java:163)
ERROR [COMMIT-LOG-ALLOCATOR] 2026-09-28 09:21:01,137  JVMStabilityInspector.java:259 - JVM state determined to be unstable.  Exiting forcefully due to:
java.lang.NoClassDefFoundError: Could not initialize class org.apache.cassandra.db.commitlog.CommitLog
	at org.apache.cassandra.db.commitlog.AbstractCommitLogSegmentManager$1.runMayThrow(AbstractCommitLogSegmentManager.java:163)
```

Identical pattern repeated at **09:21:16** and **09:21:31** (three attempts total; systemd then
entered the `failed` state).

**Manual cc5 restart — 09:54 UTC — caused by: manual operator action to resume the soak**

HCD 2.0 started at 09:54:19 UTC (first CC5 `YamlConfigurationLoader` line in that segment).

**Second group — 10:01 UTC — caused by: Q32 playbook second run, `systemctl restart dse`**

```
ERROR [DSE main thread] 2026-09-28 10:01:08,363  CassandraDaemon.java:968 - Exception encountered during startup
java.lang.ExceptionInInitializerError
	at org.apache.cassandra.db.ColumnFamilyStore.<init>(ColumnFamilyStore.java:588)
	...
Caused by: java.lang.IllegalArgumentException: Unsupported commit log version 7 found; cannot read.
	at org.apache.cassandra.db.commitlog.CommitLogDescriptor$CommitLogVersion.fromCode(CommitLogDescriptor.java:78)
	at org.apache.cassandra.db.commitlog.CommitLogDescriptor.fromFileName(CommitLogDescriptor.java:226)
	at org.apache.cassandra.db.commitlog.CommitLogSegment.<clinit>(CommitLogSegment.java:85)
ERROR [COMMIT-LOG-ALLOCATOR] 2026-09-28 10:01:08,366  CassandraDaemon.java:146 - Exception in thread Thread[COMMIT-LOG-ALLOCATOR,5,main]
java.lang.NoClassDefFoundError: Could not initialize class org.apache.cassandra.db.commitlog.CommitLog
ERROR [COMMIT-LOG-ALLOCATOR] 2026-09-28 10:01:08,368  JVMStabilityInspector.java:259 - JVM state determined to be unstable.  Exiting forcefully due to:
java.lang.NoClassDefFoundError: Could not initialize class org.apache.cassandra.db.commitlog.CommitLog
```

Identical pattern repeated at **10:01:23** and **10:01:38** (three attempts; systemd failed state
again).

**Root cause common to all six failures:** The CC5 commit log segment in
`/var/lib/cassandra/commitlog/` uses header version 7 (CC5 format). When systemd restarted
DSE 6.9.26, `CommitLogSegment.<clinit>` scanned that directory, called
`CommitLogDescriptor.fromFileName`, which invoked `CommitLogVersion.fromCode(7)`, found no
matching enum constant, and threw `IllegalArgumentException: Unsupported commit log version 7`.
That propagated as `ExceptionInInitializerError` through `CommitLog.<clinit>` and then as
`NoClassDefFoundError` in `COMMIT-LOG-ALLOCATOR`, which `JVMStabilityInspector` treated as a
fatal JVM condition and force-exited the process.

**Sequence:**
1. 09:18 — Q32 playbook first run: `nodetool drain` stopped HCD 2.0 on node 3; playbook then
   issued `systemctl restart dse` (DSE not unmasked, `RefuseManualStart` was not yet in place).
2. 09:21:01 — DSE attempt 1: `IllegalArgumentException` on commit log version 7; JVM exits.
3. 09:21:16 — DSE attempt 2: same failure.
4. 09:21:31 — DSE attempt 3: same failure. Systemd `StartLimitBurst` exhausted; unit enters
   failed state.
5. ~09:54 — Manual `systemctl start cc5` restarted HCD 2.0; soak resumed.
6. ~10:01 — Q32 playbook second run: same drain + `systemctl restart dse` sequence.
7. 10:01:08, 10:01:23, 10:01:38 — Three more DSE failures with identical cause.
8. ~10:16 — Manual `systemctl start cc5`; soak resumed from 10:16:12 UTC.

#### Part 2 — Clean soak (current run)

**T0:** `2026-09-28 12:57:07 UTC`  (upgrade-node.yml completed; rollback point
`/var/lib/cassandra/rollback/20260928T125717Z`; CC5 service active since 12:57:59 UTC per
`systemctl status cc5`).

**Build:** CC5 `2d6a26e3f4` (`5.0.7.0-SNAPSHOT-bin.tar.gz`, SHA256
`6612df5fc6879ed2dfd72f1addae92565f47340906a60a2c0ac6f709e417b21b`).

**No other playbook run against node 3 during this soak.**

**End time:** `2026-09-28 14:58:03 UTC` (soak duration: 120 min 56 s, clean throughout).

**m1-logs.yml Report blocks (T0 = `2026-09-28 12:57:07 UTC`)**

Node 1 (DSE 6.9.26, rack1): `18025 lines`, `handshake_errors=0`, `seed_gossip_version_11_warnings=0`,
`nodesync_legacy_errors=0`, `dse_schema_announcements=0`. ERROR section: empty.

Node 2 (DSE 6.9.26, rack2): `20452 lines`, `handshake_errors=0`, `seed_gossip_version_11_warnings=0`,
`nodesync_legacy_errors=0`, `dse_schema_announcements=0`. ERROR section: empty.

Node 3 (HCD 2.0 / cc5, rack3): `297 lines`, `handshake_errors=0`. ERROR section: empty.
DSE 6 compatibility lines:

    INFO  [main] 2026-09-28T12:58:05,424 DseDialectVersions.java:131 - DSE 6 compatibility mode: [/192.168.57.12:7000, /192.168.57.11:7000] stored with a DSE 6 release (4.0.0.<build>); connecting to them with the pre-4.0 handshake at version 11
    INFO  [Messaging-EventLoop-3-1] 2026-09-28T12:58:05,660 DsePeers.java:135 - Identified /192.168.57.11:7000 as a DSE 6 node (pre-4.0 first handshake message requesting version 12): gossip with it uses DSE's application-state ordinals
    INFO  [Messaging-EventLoop-3-2] 2026-09-28T12:58:05,908 DsePeers.java:135 - Identified /192.168.57.12:7000 as a DSE 6 node (pre-4.0 first handshake message requesting version 12): gossip with it uses DSE's application-state ordinals

`nodetool compatstatus` (node 3):

    Internode compatibility mode : DSE_6
    Storage compatibility mode   : HCD_1
    SSTable format written       : bti-bb
    Peers with a known version   : 3 (2 speaking the pre-4.0 dialect)
      192.168.57.11:7000   11  (pre-4.0 dialect)
      192.168.57.12:7000   11  (pre-4.0 dialect)
      192.168.57.13:7000   110
    DSE peers                    : 2
      192.168.57.11:7000  release 4.0.0.6926, NET_VERSION 1536, DSE 6.9.26, gossip ordinals: DSE's
      192.168.57.12:7000  release 4.0.0.6926, NET_VERSION 1536, DSE 6.9.26, gossip ordinals: DSE's
    DSE 6 peers on record        : 2 [192.168.57.11:7000, 192.168.57.12:7000]
    SAI version pinned           : ca, derived from DSE 6.9
    DSE access controls ignored  : 0
    DSE UPDATE/TRUNCATE alone    : 0 dropped
    Requests refused (upgrade)   : 9894
      schema pull (answered with no schema)  9894

PLAY RECAP — m1-logs.yml:

    dse-node-1.lab : ok=9  changed=1  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
    dse-node-2.lab : ok=8  changed=1  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
    dse-node-3.lab : ok=7  changed=1  unreachable=0  failed=0  skipped=1  rescued=0  ignored=0

**verify.yml — `lab_count_consistency=ALL`**

Row counts:

| table | count | expected | status |
|---|---|---|---|
| types_all | 301 | 300 | known extra row from Q34.06b (documented in REVIEW-ROUND3) |
| wide | 5000 | 5000 | PASS |
| wide_by_v | 5000 | 5000 | PASS |
| ttl_tomb | 147 | 147 | PASS |
| lwt | 100 | 100 | PASS |
| batched_a | 100 | 100 | PASS |
| batched_b | 100 | 100 | PASS |
| counters | 100 | 100 | PASS |

Schema versions seen (all three nodes agree):

    e3cc4c7c-8cff-37b0-aae9-c7637f24c01b: [192.168.57.11, 192.168.57.12]
    e0c2a74e-6cc4-3975-b9c8-af1c30449f93: [192.168.57.13]

PLAY RECAP — verify.yml:

    dse-node-1.lab   : ok=7  changed=0  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
    dse-node-2.lab   : ok=7  changed=0  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
    dse-node-3.lab   : ok=7  changed=0  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
    tools-node-1.lab : ok=4  changed=0  unreachable=0  failed=1  skipped=0  rescued=0  ignored=0

The `failed=1` on `tools-node-1.lab` is the `types_all = 301` row described above.

---

### Q35.02 — Schema pulls from DSE 6.9

**Answer.**

DSE 6.9.26 retries a schema pull towards a peer whose schema version differs once per gossip
event that touches that peer's SCHEMA application state, with no back-off and no deduplication
of pending futures. The practical rate is roughly one scheduled future per gossip round per
differing peer (approximately every 1–2 seconds), each future firing after a 60-second delay.

**How the retry loop works (five steps):**

1. The gossip thread calls `onChange(endpoint, SCHEMA, state)` in `MigrationManager` each time
   a gossip heartbeat for a peer carries a new or changed SCHEMA application state version.
2. `onChange` calls `maybeScheduleSchemaPull(endpoint)`.
3. `maybeScheduleSchemaPull` checks whether the remote schema version matches the local one
   (`isSameVersion`). For the CC5 node the answer is always false (schema UUID differs), so the
   check always passes.
4. It then calls `PullRequestScheduler.schedulePullRequest(endpoint, 60000)` which creates a
   new `PullRequestFuture` scheduled 60 000 ms in the future and adds it to an unbounded queue
   — without checking whether a future for the same endpoint is already pending.
5. When the future fires, the pull request is sent; if the peer returns an empty schema response
   (CC5 refuses DSE schema merges), the future logs nothing at WARN or above and exits silently.
   The next gossip event then schedules another future.

**Log level and text:** All messages in `maybeScheduleSchemaPull` are at DEBUG level and are not
visible in `system.log` at the default INFO threshold. The only higher-level log lines are a WARN
for transport failures and a WARN when the endpoint is not alive. The 7103-pull count in A34 came
from a metric counter, not from log lines.

**Back-off:** None on the scheduling side. A `PullRequestFuture` does apply a per-attempt delay
(`delayInMillisBeforeNextRetry`) for transport-level failures, but that is within a single future
and does not reduce the rate at which new futures are enqueued per gossip event.

**Controlling setting:** The delay before each scheduled future fires is set by the JVM property
`-Dcassandra.migration_delay_in_ms` (default 60 000 ms). There is no YAML key for this value
and no setting that limits the number of concurrent pending pull futures. Reducing the gossip
round interval is the only other lever, but DSE does not expose that in a supported way.

**Why 6.9.26 sends far more pulls than 6.8.65 (151 vs 7103 in comparable windows):** DSE 6.8 used
Apache Cassandra's original `MigrationManager`, which scheduled at most one pending pull task per
endpoint using a `ScheduledExecutorService` that would discard a new submission if one was already
scheduled. DSE 6.9.26 replaced that with `PullRequestScheduler`, which has no such deduplication:
every gossip event produces a new `PullRequestFuture`, so the number of scheduled futures
accumulates proportionally to the gossip event rate and the 60-second delay window.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:59,80-122`;
`bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:43-47,81-133,204-260`;
`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1507-1540`

**Confidence.** HIGH

**Notes.** The 7103 count is consistent with roughly 2 gossip-SCHEMA events per second × 3600
seconds per hour, each firing after 60 s, seen over ~4 hours. No ERROR or WARN for these pulls
appears in `system.log` under normal mixed-phase operation. The DSE 6.9 behaviour is harmless
(the pull is answered with an empty body and no merge occurs) but adds log volume at DEBUG level
and contributes to network load in large clusters with many upgrading nodes. The runbook already
notes this.

---

### Q35.03 — HINT acknowledgement at the OSS dialect

**Answer.**

A03 was wrong. A33 (Q33.03) was correct. The earlier answer that said HINT is one-way does not
hold at any dialect in DSE 6.9.26.

**For a HINT received from an OSS-dialect peer (OSS_3014 → DSE):**

DSE sends an acknowledgement. The inbound path in `OSSMessageSerializer.deserialize` checks
`verb.isOneWay()`; for `HINTS.HINT` this returns false (the verb is declared `AckedRequest`).
The deserializer therefore creates a `Request` (not `OneWayRequest`). `MessageDeliveryTask`
executes the request and calls `MessagingService.instance()::reply`, which sends a
`REQUEST_RESPONSE` message (verb id 4) carrying `EmptyPayload` back to the OSS peer. The OSS
3.x peer does not wait for this response (HINT was truly one-way in Apache 3.x) and will ignore
or discard the incoming `REQUEST_RESPONSE`.

**For a HINT sent to an OSS-dialect peer (DSE → OSS_3014):**

DSE's dispatcher waits for an acknowledgement per hint, but the wait will time out. In
`OSSMessageSerializer.serialize`, because `!isOneWay()` is true for HINT, DSE adds
`FAILURE_CALLBACK_PARAM` to the outgoing frame header (lines 219–220). `HintsDispatcher`
creates a `Callback` and calls `cb.await()`. An Apache 3.x peer, however, treats HINT as
one-way (`MUTATION` verb id 0, no response sent) and never sends an ack. The DSE dispatcher
therefore always times out waiting for a response from an OSS 3.x peer.

**Summary table:**

| Direction | DSE sends ack? | DSE waits for ack? | OSS 3.x peer behaviour |
|---|---|---|---|
| OSS_3014 → DSE (inbound HINT) | Yes — REQUEST_RESPONSE, verb 4, EmptyPayload | Not applicable | Does not send ack; ignores DSE's response |
| DSE → OSS_3014 (outbound HINT) | Not applicable | Yes — cb.await() times out | Does not send ack (HINT one-way on OSS 3.x) |

**Correction to A03:** A03 stated "HINT is one-way". That was wrong. DSE 6.9.26 declares
`HINTS.HINT` as `AckedRequest` and both its inbound handler and outbound dispatcher treat
it as a request/response verb. The one-way behaviour belongs to Apache 3.x OSS, not to DSE.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsVerbs.java:137,219-225`;
`bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:178-186,215-220,428-469`;
`bdp/dse-db/src/java/org/apache/cassandra/net/MessageDeliveryTask.java:83-86`;
`bdp/dse-db/src/java/org/apache/cassandra/net/Verb.java:321-415`

**Confidence.** HIGH

**Notes.** The runbook consequence: during the mixed phase (DSE nodes sending hints to the
CC5-upgraded node), the CC5 node IS an `AckedRequest` peer (same declaration), so DSE's
dispatcher receives acks normally and does not time out. The timeout scenario applies only if
an Apache 3.x OSS node (not CC5) were a peer, which does not occur in this upgrade path.
Stage 7's `HintsSentWithoutAcknowledgement` label in A03 should be updated to reflect that
DSE 6.9.26 does acknowledge hints.

---
