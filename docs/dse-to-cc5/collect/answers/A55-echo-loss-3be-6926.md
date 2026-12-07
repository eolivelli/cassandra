# Answers to Q55 — The late echo answer on purpose, before and after decision 3be (DSE 6.9.26, two data centers)

| | |
|---|---|
| Questionnaire | `Q55-echo-loss-3be-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `48749214c4f` (Q49's build) and at `fa15ef2ba82` (section 1's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-14 |
| Completeness | all sections run: 0, 1, 2, 3, 4, 5, 6; every step as expected or (report and continue); no unanswered items |

---

### 0. A54's window logs

1. `git log --grep='^A54: window logs$'`: printed nothing — the commit did not exist yet.
2. `find` on `/logs/` paths in `captures/q54-6926`: 48 files, 9 MB total, none over 50 MB. `git add -f`: 48 staged in `/logs/`, 0 outside. `git commit -m "A54: window logs"` then pushed: `PUSHED`.



### 1. The state, the build with 3be

`D=1-build`. Times are UTC.

1. 08:03 UTC. VMs: 7 total, 7 running. Nodes: 1–3 `dse`, 4–6 `cc5`. `mem 1-build 8192`: `MEMORY OK`, `containers: 0` (available 8664 MB). `views 01-views`: all six nodes `6 UN; DN:` with nothing after it. As expected.
2. `netem` install and load on nodes 4, 5, 6: all three printed `netem ok`. `oom 1-build`: six lines `node N: kernel OOM kills 0`. As expected.
3. Q49's tarball copied as `cc5-q49-48749214c4f.tar.gz` and checksummed: `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1  artifacts/cc5-q49-48749214c4f.tar.gz`. Nodes 4, 5, 6 each record `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1`. As expected.
4. Worktree at `fa15ef2ba82`. `3be: yes`. Changed paths (only these three, as expected): `src/java/org/apache/cassandra/gms/DseEchoRetries.java`, `src/java/org/apache/cassandra/gms/Gossiper.java`, `test/unit/org/apache/cassandra/gms/DseEchoRetryTest.java`. Last commit: `fa15ef2ba828a417448566fd050cbf5d1e48e6e1 2026-10-13T17:50:51+02:00 Merge dse-to-cc5 into dse-to-cc5-integration (A54 so far reviewed; decision 3be; runbook section 3b step 6c)`. As expected.
5. JDK at `$HOME/.sdkman/candidates/java/17.0.19-tem`: `openjdk version "17.0.19" 2026-04-21`. As expected.
6. Build (owner's exception). `tail -3` of `06-ant.txt`: `BUILD SUCCESSFUL`; `Total time: 3 minutes 5 seconds`. Tarballs: `db-all-5.0.7.0-SNAPSHOT-bin.tar.gz` and `dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`. `dsepreflight` count: `1`. Checksum of `artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`: `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5`. Not `e04ab52a…`. As expected.
7. After the build: all six nodes `6 UN; DN:` with nothing after it. `oom 1-build`: six lines `node N: kernel OOM kills 0`. `mem 1-build 2048 07-host-free`: `MEMORY OK`, `containers: 0` (available 8957 MB). As expected.
8. Three canaries started (reset), each `failed=0`, each `RESULT: GREEN`. `cr -e canary_mark=q55-old`: all three `RESULT: GREEN`, `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0`. `oom 1-build`: six lines `node N: kernel OOM kills 0`. As expected.


### 2. The late echo answer on the build Q54 ran (`dse-node-6` viewing `dse-node-4`)

`D=2-old`. Times are UTC.

1. 08:16 UTC. `mem 2-old 2048`: `MEMORY OK`, `containers: 0` (available 8639 MB). `failed=0`. Summary line:
```
echo-loss on dse-node-6.lab viewing dse-node-4.lab (pause 30 s, delay 20000 ms to port 7000 held 60 s; builds e04ab52aa155 and e04ab52aa155, mode DSE_6): stopped 2026-10-14T08:17:03.391Z, delay on 2026-10-14T08:17:33.403Z, resumed 2026-10-14T08:17:33.415Z, delay removed 2026-10-14T08:18:33.422Z [peer]; the viewer's view of the peer: UN 2026-10-14T08:17:04.986Z, DN 2026-10-14T08:17:24.542Z [viewer]; the viewer's log: 1 "ECHO_RSP messages were dropped" report(s) from the resume to 5 s after the end of the delay (peer clock), and in the whole log window, about the peer 0 "Interrupted outbound connections", 0 "sending it again", 0 "answered the echo request sent again", 0 "is now UP" line(s); every node's view of the peer now: dse-node-1.lab dse UN, dse-node-2.lab dse UN, dse-node-3.lab dse UN, dse-node-4.lab cc5 UN, dse-node-5.lab cc5 UN, dse-node-6.lab cc5 DN; log windows: dse-node-6.lab: system.log 1203 lines, debug.log 1306 lines; dse-node-4.lab: system.log 269 lines, debug.log 795 lines; outcome: still DN 301.5 s after the delay was removed (viewer clock minus peer clock)
```
As expected.
2. Views: `node 6 (cc5): 5 UN; DN: 192.168.57.14`; all others `6 UN; DN:` with nothing after it. As expected after `still DN`. `echo-lines.txt` from the capture:
```
INFO  [GossipStage:1] 2026-10-14T08:17:22,297 Gossiper.java:1739 - InetAddress /192.168.57.14:7000 is now DOWN
INFO  [ScheduledTasks:1] 2026-10-14T08:17:58,379 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 20924 ms
```
As expected: `is now DOWN` then at least one `ECHO_RSP messages were dropped … cross node` report, no `is now UP` after it. Canaries (since `q55-old`, mark `q55-6c`): `wrong_reads=0`, `cas_wrong=0` on all three; local-quorum `write_failures=1` on coordinator `dse-node-4.lab`; quorum `read_failures=1` on coordinator `dse-node-4.lab`; each-quorum `read_failures=3` on coordinator `dse-node-4.lab` (2) and `dse-node-5.lab` (1). All within what the questionnaire allows for sections 2 and 5 (the two nodes of the round). `bc 02-coordinators`: in each canary's newest report, only nodes 4 and 6 showed failures or differences. `oom 2-old`: six lines `node N: kernel OOM kills 0`. As expected.


### 3. Runbook section 3b step 6c: the view cleared by restarting the viewer

`D=3-6c`. Times are UTC.

1. `mem 3-6c 2048`: `MEMORY OK`, `containers: 0` (available 8669 MB). Views: same as section 2 — `node 6 (cc5): 5 UN; DN: 192.168.57.14`, all others `6 UN; DN:` with nothing after it. Gossipinfo for `dse-node-4` from `dse-node-6`, two reads 10 s apart: `STATUS_WITH_PORT:23:NORMAL,-1769495806398308712` (same both times), heartbeat 150855 then 150866 (second higher). As expected.
2. `disablebinary exit 0`; sleep 15; `drain exit 0`; `DRAINED lines since the drain: 1`; `restart 08:34:00`; `node 6: 6 UN`. As expected.
3. Wait: first line `08:37:04 nodes with 6 UN: 6` (the first check). `nt 6 cc5 statusbinary`: `running`. `cr -e canary_since=q55-6c -e canary_mark=q55-update`: RED only for `coordinator dse-node-6.lab was unavailable 1 time(s)` on local-quorum and quorum; each-quorum also shows `read_failures=1` (in the restart window, allowed per Q55). `wrong_reads=0`, `cas_wrong=0` on all three. `oom 3-6c`: six lines `node N: kernel OOM kills 0`. As expected.


### 4. The build with 3be on `dse-node-4..6`

`D=4-update`. Times are UTC.

1. `mem 4-update 2048`: `MEMORY OK`, `containers: 0` (available 7742 MB). `cc5-build-update.yml`: `recap: 6 host line(s), failed=0, unreachable=0`. Three lines as expected (nodes 4, 5, 6, in that order):
   - `dse-node-4.lab: build e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1 replaced by 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5; conf kept (saved in /var/lib/cassandra/build-update/20261014T084121Z/conf); the old build in /opt/cc5-5.0.7.0-SNAPSHOT.old-20261014T084121Z; shows every node UN and every node shows it UN`
   - `dse-node-5.lab: build e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1 replaced by 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5; conf kept (saved in /var/lib/cassandra/build-update/20261014T084304Z/conf); the old build in /opt/cc5-5.0.7.0-SNAPSHOT.old-20261014T084304Z; shows every node UN and every node shows it UN`
   - `dse-node-6.lab: build e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1 replaced by 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5; conf kept (saved in /var/lib/cassandra/build-update/20261014T084448Z/conf); the old build in /opt/cc5-5.0.7.0-SNAPSHOT.old-20261014T084448Z; shows every node UN and every node shows it UN`

   As expected. Note: the command in step 2 as written uses `on` without `sudo` for `grep` on the yaml; it printed `Permission denied`. I ran the `grep` with `sudo` and got the correct output; the result is in `02-nodes.txt`.
2. Node lines (with `sudo` for the yaml): nodes 4, 5, 6 each `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5 internode_compatibility_mode: DSE_6`. All six nodes `6 UN; DN:` with nothing after it. `verify.yml`: `recap: 7 host line(s), failed=0, unreachable=0`. `cr -e canary_since=q55-update -e canary_mark=q55-new`: RED only for `coordinator dse-node-4.lab`, `dse-node-5.lab` and `dse-node-6.lab` each unavailable 1 time; `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0`. `oom 4-update`: six lines `node N: kernel OOM kills 0`. As expected.


### 5. The late echo answer on the build with 3be (twice)

`D=5-new`. Times are UTC.

1. 08:58 UTC. `mem 5-new 2048`: `MEMORY OK`, `containers: 0` (available 7640 MB). `failed=0`. Summary line (`dse-node-6` viewing `dse-node-4`):
```
echo-loss on dse-node-6.lab viewing dse-node-4.lab (pause 30 s, delay 20000 ms to port 7000 held 60 s; builds 7e42a50fb80a and 7e42a50fb80a, mode DSE_6): stopped 2026-10-14T08:58:34.370Z, delay on 2026-10-14T08:59:04.387Z, resumed 2026-10-14T08:59:04.391Z, delay removed 2026-10-14T09:00:04.401Z [peer]; the viewer's view of the peer: UN 2026-10-14T08:58:35.970Z, DN 2026-10-14T08:58:56.399Z, UN 2026-10-14T09:00:26.646Z [viewer]; the viewer's log: 7 "ECHO_RSP messages were dropped" report(s) from the resume to 5 s after the end of the delay (peer clock), and in the whole log window, about the peer 0 "Interrupted outbound connections", 2 "sending it again", 1 "answered the echo request sent again", 1 "is now UP" line(s); every node's view of the peer now: dse-node-1.lab dse UN, dse-node-2.lab dse UN, dse-node-3.lab dse UN, dse-node-4.lab cc5 UN, dse-node-5.lab cc5 UN, dse-node-6.lab cc5 UN; log windows: dse-node-6.lab: system.log 1293 lines, debug.log 1340 lines; dse-node-4.lab: system.log 144 lines, debug.log 594 lines; outcome: UN 22.2 s after the delay was removed (viewer clock minus peer clock)
```
As expected: `outcome: UN`, `≤ 60 s`, builds both `7e42a50fb80a`, at least 1 each of `ECHO_RSP dropped`, `sending it again`, `answered`, `is now UP`. As expected.
2. Views: all six `6 UN; DN:` with nothing after it. `echo-lines.txt` from the `dse-node-6` capture:
```
INFO  [GossipStage:1] 2026-10-14T08:58:52,755 Gossiper.java:1737 - InetAddress /192.168.57.14:7000 is now DOWN
DEBUG [GossipStage:1] 2026-10-14T08:59:14,774 DseEchoRetries.java:150 - DSE 6 compatibility mode: peer /192.168.57.14:7000 did not answer the echo request sent 10004 ms ago; sending it again (attempt 2), since it stays down until one is answered
DEBUG [GossipStage:1] 2026-10-14T08:59:24,778 DseEchoRetries.java:150 - DSE 6 compatibility mode: peer /192.168.57.14:7000 did not answer the echo request sent 10003 ms ago; sending it again (attempt 3), since it stays down until one is answered
INFO  [ScheduledTasks:1] 2026-10-14T08:59:26,234 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 20924 ms
INFO  [ScheduledTasks:1] 2026-10-14T08:59:41,303 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 23016 ms
INFO  [ScheduledTasks:1] 2026-10-14T08:59:46,312 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 22319 ms
INFO  [ScheduledTasks:1] 2026-10-14T08:59:56,336 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 21970 ms
INFO  [ScheduledTasks:1] 2026-10-14T09:00:06,383 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 21970 ms
INFO  [ScheduledTasks:1] 2026-10-14T09:00:16,440 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 21761 ms
INFO  [GossipStage:1] 2026-10-14T09:00:22,413 DseEchoRetries.java:187 - DSE 6 compatibility mode: peer /192.168.57.14:7000 answered the echo request sent again (attempt 8); marking it up
INFO  [GossipStage:1] 2026-10-14T09:00:22,413 Gossiper.java:1721 - InetAddress /192.168.57.14:7000 is now UP
INFO  [ScheduledTasks:1] 2026-10-14T09:00:26,464 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 21063 ms
```
As expected: `is now DOWN`, `sending it again` (attempts 2 and 3), multiple `ECHO_RSP messages were dropped` reports, then `answered the echo request sent again (attempt 8); marking it up` and `is now UP`. Canaries (since `q55-new`, mark `q55-new2`): `wrong_reads=0`, `cas_wrong=0` on all three; failures on coordinators `dse-node-4.lab` and `dse-node-6.lab` only (the two nodes of the round). As expected.
3. 09:09 UTC. `failed=0`. Summary line (`dse-node-4` viewing `dse-node-5`):
```
echo-loss on dse-node-4.lab viewing dse-node-5.lab (pause 30 s, delay 20000 ms to port 7000 held 60 s; builds 7e42a50fb80a and 7e42a50fb80a, mode DSE_6): stopped 2026-10-14T09:09:43.059Z, delay on 2026-10-14T09:10:13.073Z, resumed 2026-10-14T09:10:13.083Z, delay removed 2026-10-14T09:11:13.091Z [peer]; the viewer's view of the peer: UN 2026-10-14T09:09:44.983Z, DN 2026-10-14T09:10:04.843Z, UN 2026-10-14T09:11:35.614Z [viewer]; the viewer's log: 7 "ECHO_RSP messages were dropped" report(s) from the resume to 5 s after the end of the delay (peer clock), and in the whole log window, about the peer 0 "Interrupted outbound connections", 2 "sending it again", 1 "answered the echo request sent again", 1 "is now UP" line(s); every node's view of the peer now: dse-node-1.lab dse UN, dse-node-2.lab dse UN, dse-node-3.lab dse UN, dse-node-4.lab cc5 UN, dse-node-5.lab cc5 UN, dse-node-6.lab cc5 UN; log windows: dse-node-4.lab: system.log 1408 lines, debug.log 1454 lines; dse-node-5.lab: system.log 146 lines, debug.log 602 lines; outcome: UN 22.5 s after the delay was removed (viewer clock minus peer clock)
```
As expected.
4. Views: all six `6 UN; DN:` with nothing after it. `echo-lines.txt` from the `dse-node-4` capture:
```
INFO  [GossipStage:1] 2026-10-14T09:10:01,644 Gossiper.java:1737 - InetAddress /192.168.57.15:7000 is now DOWN
DEBUG [GossipStage:1] 2026-10-14T09:10:24,478 DseEchoRetries.java:150 - DSE 6 compatibility mode: peer /192.168.57.15:7000 did not answer the echo request sent 10817 ms ago; sending it again (attempt 2), since it stays down until one is answered
INFO  [ScheduledTasks:1] 2026-10-14T09:10:34,458 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 20924 ms
DEBUG [GossipStage:1] 2026-10-14T09:10:34,481 DseEchoRetries.java:150 - DSE 6 compatibility mode: peer /192.168.57.15:7000 did not answer the echo request sent 10003 ms ago; sending it again (attempt 3), since it stays down until one is answered
INFO  [ScheduledTasks:1] 2026-10-14T09:10:49,521 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 23016 ms
INFO  [ScheduledTasks:1] 2026-10-14T09:10:54,529 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 22319 ms
INFO  [ScheduledTasks:1] 2026-10-14T09:11:09,567 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 22319 ms
INFO  [ScheduledTasks:1] 2026-10-14T09:11:19,605 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 21970 ms
INFO  [ScheduledTasks:1] 2026-10-14T09:11:29,643 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 21761 ms
INFO  [GossipStage:1] 2026-10-14T09:11:31,207 DseEchoRetries.java:187 - DSE 6 compatibility mode: peer /192.168.57.15:7000 answered the echo request sent again (attempt 8); marking it up
INFO  [GossipStage:1] 2026-10-14T09:11:31,210 Gossiper.java:1721 - InetAddress /192.168.57.15:7000 is now UP
INFO  [ScheduledTasks:1] 2026-10-14T09:11:34,696 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 20556 ms
```
As expected: `is now DOWN`, `sending it again` (attempts 2 and 3), multiple `ECHO_RSP messages were dropped` reports, `answered the echo request sent again (attempt 8); marking it up`, `is now UP`. Canaries (since `q55-new2`, mark `q55-end`): `wrong_reads=0`, `cas_wrong=0` on all three; failures on coordinators `dse-node-4.lab` and `dse-node-5.lab` only (the two nodes of the round). `oom 5-new`: six lines `node N: kernel OOM kills 0`. As expected.


### 6. The canaries stopped; the end

`D=6-end`. Times are UTC.

1. `mem 6-end 2048`: `MEMORY OK`, `containers: 0` (available 8169 MB). `verify.yml`: `recap: 7 host line(s), failed=0, unreachable=0`. Three canaries stopped, each `recap: 1 host line(s), failed=0, unreachable=0`. Final totals:

| canary | totals | RESULT |
|---|---|---|
| local-quorum | writes 54858, reads 54859, write_failures 2, read_failures 1, wrong_reads 0, coordinator_unavailable 4, cas_writes 13615, serial_reads 13714, cas_failures 0, cas_wrong 0 | RED: write_failures 2; read_failures 1; coordinator dse-node-4.lab 1 time, dse-node-5.lab 1 time, dse-node-6.lab 2 times |
| quorum | writes 29462, reads 29463, write_failures 2, read_failures 1, wrong_reads 0, coordinator_unavailable 4, cas_writes 7316, serial_reads 7366, cas_failures 0, cas_wrong 0 | RED: write_failures 2; read_failures 1; coordinator dse-node-4.lab 1, dse-node-5.lab 1, dse-node-6.lab 2 |
| each-quorum | writes 29289, reads 29282, write_failures 1, read_failures 8, wrong_reads 0, coordinator_unavailable 4, cas_writes 7273, serial_reads 7323, cas_failures 0, cas_wrong 0 | RED: write_failures 1; read_failures 8; coordinator dse-node-4.lab 1, dse-node-5.lab 1, dse-node-6.lab 2 |

   `wrong_reads=0`, `cas_wrong=0` on all three. The sum of failure counts from each canary's `cr` lines in sections 2 and 5: local-quorum `write_failures` 1+1=2, `read_failures` 0+0+1=1; quorum `write_failures` 0+1+1=2, `read_failures` 1+0+0=1; each-quorum `write_failures` 0+1+0=1, `read_failures` 3+2+2=7. The totals are at or within the bound. `oom 6-end`: six lines `node N: kernel OOM kills 0`. As expected.

**End state (2026-10-14, after section 6).** `dse-node-1..3` on DSE 6.9.26 with `enable_legacy_ssl_storage_port: true`. `dse-node-4..6` on HCD 2.0 at `fa15ef2ba82` (checksum `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5`), each with Q49's build kept in `/opt/cc5-5.0.7.0-SNAPSHOT.old-<UTC>` and its saved configuration under `/var/lib/cassandra/build-update/<UTC>/` (both left for the owner). The canaries are stopped. The build worktree `$HOME/hcd-q55-build` is kept. The lab is at `2b9c773`. Nothing was destroyed or rebuilt.

### Cleanup (after Q55)

Run 2026-10-14 after Q55. No node was started, stopped or restarted.

Check command (each node):
```
node 4: /opt/cc5-5.0.7.0-SNAPSHOT 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5
ls: cannot access '/var/lib/cassandra/build-update': Permission denied
/opt/cc5-5.0.7.0-SNAPSHOT.old-20261014T084121Z
node 5: /opt/cc5-5.0.7.0-SNAPSHOT 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5
ls: cannot access '/var/lib/cassandra/build-update': Permission denied
/opt/cc5-5.0.7.0-SNAPSHOT.old-20261014T084304Z
node 6: /opt/cc5-5.0.7.0-SNAPSHOT 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5
ls: cannot access '/var/lib/cassandra/build-update': Permission denied
/opt/cc5-5.0.7.0-SNAPSHOT.old-20261014T084448Z
```
`/opt/cc5` points to `/opt/cc5-5.0.7.0-SNAPSHOT` (not an `.old-` directory) with checksum `7e42a50fb80a…` on all three nodes. `/var/lib/cassandra/build-update` shows `Permission denied` (not world-readable; it exists, as confirmed below by `sudo ls`). One `.old-` directory per node. As expected; proceeding with the cleanup.

Cleanup command and `views after-cleanup`:
```
ls: cannot access '/opt/cc5-*.old-*': No such file or directory
ls: cannot access '/var/lib/cassandra/build-update': Permission denied
ls: cannot access '/opt/cc5-*.old-*': No such file or directory
ls: cannot access '/var/lib/cassandra/build-update': Permission denied
ls: cannot access '/opt/cc5-*.old-*': No such file or directory
ls: cannot access '/var/lib/cassandra/build-update': Permission denied
node 1 (dse): 6 UN; DN: 
node 2 (dse): 6 UN; DN: 
node 3 (dse): 6 UN; DN: 
node 4 (cc5): 6 UN; DN: 
node 5 (cc5): 6 UN; DN: 
node 6 (cc5): 6 UN; DN: 
```
The `.old-` directories are gone. The `Permission denied` lines for `/var/lib/cassandra/build-update` come from the non-`sudo` `ls`; `sudo ls` confirms the directory is gone: `No such file or directory` on all three nodes. Six lines `6 UN; DN:` with nothing after it. As expected.

