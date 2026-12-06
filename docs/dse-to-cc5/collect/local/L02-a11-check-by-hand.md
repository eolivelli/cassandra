# L02 — DSE 6.9.26 and 6.8.65 on a development machine: `RUNBOOK.md` appendix A.11's check by hand, with internode TLS

| | |
|---|---|
| Run by | the upgrade owner's team, on a development machine (not the collector's lab), at the owner's request ("try it", decision 3by) |
| Date | 2026-10-19, 13:57 to 14:11 |
| DSE | DSE 6.9.26 and DSE 6.8.65, the releases of L01, each on JDK 11 |
| Nodes | one node of one release at a time, on `127.0.0.21`, its own seed, one data center (`dc1`, `rack1`); started as the user who runs DSE (not root, not a systemd install), with `JVM_EXTRA_OPTS` for the JVM option of two runs; the shipped `cassandra.yaml` with the directories, `listen_address` and `endpoint_snitch` (`GossipingPropertyFileSnitch`) changed, the seeds set to `127.0.0.21`, `num_tokens: 8` added, and `native_transport_address` left as shipped (`localhost`); `storage_port` and `ssl_storage_port` as shipped (7000 and 7001); node-local settings besides (the JMX port, 7211, in `cassandra-env.sh`, `system_key_directory` in `dse.yaml`, a 1 GB heap); `internode_encryption` set per run and, in every run of the script (the rotation run excepted), a keystore and a truststore made with `keytool` in place of the shipped ones; on DSE 6.9.26 `enable_legacy_ssl_storage_port` set per run (the shipped file has `false`); the node initialized again before every run, so each run's `system.log` holds that run's start only (the rotation run below excepted). The run's output printed the `internode_encryption` line of each run, and DSE 6.8.65's keystore line; DSE 6.9.26's keystore and legacy TLS port lines are shown by the script's arguments and by the ports DSE listened on |
| Answers | `RUNBOOK.md` appendix A.11's check by hand: check (1) (as the user who runs DSE, not as root), check (2), the rotated archives (DSE 6.9.26 only), DSE 6.8 under `internode_encryption: all`, and A.11's "with `dc` or `rack` DSE 6.8 listens on both ports, and which lines it writes, and in which order, is not verified"; the runbook follow-up R6 and the runtime part of Q59.2's question on the `Starting Messaging Service on` lines with internode TLS (`collect/REVIEW-ROUND3.md`, A58); L01's "Not covered" item on the process command line, and the "(not captured in L01)" of A58 follow-up 18. The runbook's A.11 was changed on 2026-10-19 (decision 3by) |

Decision 3bz: what does not need DSE's code is run locally. A short script ran each case: it set the run's keys in the
node's `cassandra.yaml`, started DSE, waited for its client port (`Starting listening for CQL`), then ran A.11's check
(1) (as the user who runs DSE, below) and check (2) as the runbook writes them, listed the ports DSE listened on at
`127.0.0.21` with `ss -Htln` (the listing filtered on that address), and stopped DSE.

Check (1): `ss -Htlnp 'sport = :9042'` gave the pid of the process on the client port, the same as DSE's pid file in
every run (one DSE ran at a time), then `tr '\0' ' ' < /proc/<pid>/cmdline | grep -o 'cassandra\.storage_port=[^ ]*'`.
The runbook says to run it as root; here the user who runs DSE could read its own process, enough for this run. Check
(2): `grep 'Starting Messaging Service on' system.log`. DSE also listened on 8609 at `127.0.0.21`, its own messaging
port of `dse.yaml`, in every run; its client port was bound at `127.0.0.1` (`native_transport_address: localhost`, as
the owner's team saw; the filtered listing does not show it, nor the JMX port); none of these is part of the check.

## 1. The runs

| Release | `internode_encryption` | Legacy TLS port | JVM option | (1) prints | (2) prints | Listening |
|---|---|---|---|---|---|---|
| 6.9.26 | `none` | as shipped (`false`) | none | nothing | one line, `:7000` | 7000 |
| 6.9.26 | `none` | as shipped (`false`) | `-Dcassandra.storage_port=7010` | `cassandra.storage_port=7010` | one line, `:7010` | 7010 |
| 6.9.26 | `all` | `false` | none | nothing | one line, `:7000` | 7000 |
| 6.9.26 | `all` | `true` | none | nothing | two lines, `:7001` then `:7000` | 7000, 7001 |
| 6.9.26 | `dc` | `true` | none | nothing | two lines, `:7001` then `:7000` | 7000, 7001 |
| 6.9.26 | `rack` | `true` | none | nothing | two lines, `:7001` then `:7000` | 7000, 7001 |
| 6.8.65 | `none` | (no key) | none | nothing | one line, `:7000` | 7000 |
| 6.8.65 | `all` | (no key) | none | nothing | one line, `:7001` | 7001 |
| 6.8.65 | `dc` | (no key) | none | nothing | two lines, `:7001` then `:7000` | 7000, 7001 |
| 6.8.65 | `rack` | (no key) | none | nothing | two lines, `:7001` then `:7000` | 7000, 7001 |
| 6.8.65 | `all` | (no key) | `-Dcassandra.storage_port=7010` | `cassandra.storage_port=7010` | one line, `:7001` | 7001 |

The lines, in the order of the table (DSE 6.9.26's from `NettyFactory.java:142`, DSE 6.8.65's from
`NettyFactory.java:138`, as in L01; `INFO  [DSE main thread] 2026-10-19` cut before each):
```
13:57:05,645  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7000 , encryption: enabled (jdk)
13:58:05,213  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7010 , encryption: enabled (jdk)
13:59:10,318  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7000 , encryption: enabled (jdk)
14:00:11,275  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7001 , encryption: enabled (jdk)
14:00:11,286  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7000 , encryption: enabled (jdk)
14:01:12,134  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7001 , encryption: enabled (jdk)
14:01:12,146  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7000 , encryption: enabled (jdk)
14:02:13,079  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7001 , encryption: enabled (jdk)
14:02:13,091  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7000 , encryption: enabled (jdk)
14:03:14,502  NettyFactory.java:138 - Starting Messaging Service on /127.0.0.21:7000 , encryption: disabled
14:04:15,406  NettyFactory.java:138 - Starting Messaging Service on /127.0.0.21:7001 , encryption: enabled (jdk)
14:05:17,288  NettyFactory.java:138 - Starting Messaging Service on /127.0.0.21:7001 , encryption: enabled (jdk)
14:05:17,299  NettyFactory.java:138 - Starting Messaging Service on /127.0.0.21:7000 , encryption: disabled
14:06:18,991  NettyFactory.java:138 - Starting Messaging Service on /127.0.0.21:7001 , encryption: enabled (jdk)
14:06:19,001  NettyFactory.java:138 - Starting Messaging Service on /127.0.0.21:7000 , encryption: disabled
14:07:31,950  NettyFactory.java:138 - Starting Messaging Service on /127.0.0.21:7001 , encryption: enabled (jdk)
```

* **Check (1)** prints the option when DSE's command line has it, and nothing otherwise, on both releases.
* **Check (2)**: without internode TLS, and on DSE 6.9.26 under `all` with its legacy TLS port off, one line per start,
  `storage_port`'s, with the port in use (7010 with the option, as in L01). On DSE 6.9.26 with its legacy TLS port on
  (`all`, `dc` and `rack` alike), two lines at one start, `ssl_storage_port`'s then `storage_port`'s, 11 to 12 ms
  apart, as A52's captures showed under `dc` (19 ms apart there).
* **DSE 6.8.65 with `dc` or `rack`** listens on both ports and writes two lines at one start, `ssl_storage_port`'s
  (`encryption: enabled (jdk)`) then `storage_port`'s (`encryption: disabled`), 10 to 11 ms apart: the line whose port
  is not `ssl_storage_port` gives the port in use, as A.11 compares it.
* **DSE 6.8.65 with `all`** listens on `ssl_storage_port` only and writes its line only: A45's reading of DSE 6.8.65's
  code, now seen at runtime. With `-Dcassandra.storage_port=7010` it still listened on 7001 only and wrote the 7001 line
  only, while check (1) printed the option: on DSE 6.8 under `all` check (1) is the only check that sees the override,
  as A.11 says.

## 2. The rotated archives

DSE 6.9.26, `internode_encryption: none`, with the `maxFileSize` of the system log's appender lowered to 40KB in the
node's `logback.xml`, two starts (the first at 14:08, the second at 14:09). Then `system.log` (1358 bytes) had no
`Starting Messaging Service on` line, and:
```
$ unzip -p system.log.1.zip | grep 'Starting Messaging Service on'
INFO  [DSE main thread] 2026-10-19 14:09:58,906  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7000 , encryption: enabled (jdk)
$ unzip -p system.log.2.zip | grep 'Starting Messaging Service on'
INFO  [DSE main thread] 2026-10-19 14:08:41,677  NettyFactory.java:142 - Starting Messaging Service on /127.0.0.21:7000 , encryption: enabled (jdk)
```
`system.log.1.zip` gave the second (latest) start's line, `system.log.2.zip` the first's: the newest archive is `.1`,
as A.11 says, and the archives are named `system.log.<n>.zip`, as DSE's shipped `logback.xml` names them on both
releases (`FixedWindowRollingPolicy`, `maxIndex` 20, `maxFileSize` 20MB).

## 3. Side notes

* On DSE 6.9.26 the line says `encryption: enabled (jdk)` even with `internode_encryption: none` (L01, inferred: it
  names the SSL provider, not internode TLS; its code: Q59.2), and on DSE 6.8.65 `storage_port`'s line says `encryption:
  disabled` while `ssl_storage_port`'s says `enabled (jdk)`. The field is not a reliable sign of internode TLS; A.11
  does not ask operators to read it, and should not.

## Not covered

* A root or systemd installation (DSE started as the user who runs it here; check (1) as root, as the runbook writes it,
  did not run).
* A cluster: one node only, so no peer connection was made, and nothing here says which port a node dials with
  internode TLS.
* DSE 6.9.26 with `dc` or `rack` and its legacy TLS port off (the runbook requires the port on DSE 6.9 with internode
  TLS, decision 3ad).
* A start that writes two lines with a `-Dcassandra.storage_port` (DSE 6.9.26 with its legacy TLS port on, DSE 6.8.65
  with `dc` or `rack`): that the line A.11 compares, the one whose port is not `ssl_storage_port`, then gives the
  option's port is not verified.
* A `-Dcassandra.ssl_storage_port`, or an `ssl_storage_port` other than 7001.
* The rotated archives on DSE 6.8.65 (only its shipped `logback.xml` was read), and with internode TLS.
* Other DSE releases than 6.9.26 and 6.8.65, among them DSE 6.9.0 to 6.9.6.
