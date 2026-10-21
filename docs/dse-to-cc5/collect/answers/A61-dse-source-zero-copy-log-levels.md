# Answers to Q61 — DSE source: ZeroCopySSTableWriter log levels and default logging configuration

| | |
|---|---|
| Questionnaire | Q61 (message from the owner, 2026-10-21; there is no questionnaire file, the three questions are copied below) |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `fc0a495d65948f6d9cf0c06a39645fbf8dd45555`) |
| Secondary version (if any) | `6.8.65` (tag `6.8.65`, commit `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`) |
| Comparison baseline | n/a (source questions only) |
| Collector | Bob |
| Date | 2026-10-21 |
| Completeness | 3 answered / 3 total (Q61.1–Q61.3), 0 UNANSWERED |

Which tree each citation rests on. Every citation written `bdp@6.8.65:` or `bdp@6.9.26:` is read from that tag of the full clone `/home/eolivelli/dev/bdp` with `git show` and `git grep`; no fetch, checkout or worktree was made. The `bdp/` working tree of this repository is commit `0c77b67` and is not used as evidence here, because its `resources/cassandra/conf/logback.xml` is not the text of tag `6.9.26` (see the note of Q61.2). Paths below are relative to the root of the DSE tree. The `ZeroCopySSTableWriter.java` path is `dse-db/src/java/org/apache/cassandra/streaming/ZeroCopySSTableWriter.java`, written `ZCW` in the tables.

Tag comparison, short form. The two log statements are the same text at the same lines (299 and 309) in `6.8.65` and `6.9.26`. The shipped `logback.xml` has the same appenders, filters, root level and logger levels in both tags, but a few lines are at different numbers. In all 94 release tags `6.8.0`–`6.8.66` and `6.9.0`–`6.9.26` the level of both statements is `info` and the shipped file has no logger entry for the streaming or sstable packages. Details in each section.

## Summary

| Q | Answer | Key path:line |
|---|---|---|
| Q61.1 (a) | Level **INFO**. Class logger, no level guard. Statement at line 299 in both tags | `bdp@6.9.26:ZCW:299`, `bdp@6.8.65:ZCW:299`, logger at `ZCW:91` |
| Q61.1 (b) | Level **INFO**. Class logger, no level guard. Statement at line 309 in both tags | `bdp@6.9.26:ZCW:309`, `bdp@6.8.65:ZCW:309` |
| Q61.2 | The shipped file is `resources/cassandra/conf/logback.xml`. Appender `SYSTEMLOG` writes `system.log` with a threshold filter of INFO. Appender `DEBUGLOG` writes `debug.log` with no filter, behind the asynchronous wrapper `ASYNCDEBUGLOG`. The root level is INFO (property default). The logger `org.apache.cassandra` is set to DEBUG. There is no entry for the streaming package, the sstable package or the class | `bdp@6.9.26:resources/cassandra/conf/logback.xml:29-33, 52-53, 69-74, 111-114, 170` |
| Q61.3 | With the default file, line (a) and line (b) both go to **system.log and debug.log** (and to the console). Neither is DEBUG-only | same lines as Q61.2 plus Q61.1 |

---

### Q61.1 — Logging call and level of the two statements in ZeroCopySSTableWriter

**Question as asked** (the slf4j placeholders are written as `<ph>` here). In ZeroCopySSTableWriter, give the logging call and its LEVEL (trace/debug/info/warn) for (a) "Writing entire component <ph> to <ph> with length <ph>" (cited as ZeroCopySSTableWriter.java:299) and (b) "Writing partial component <ph> to <ph> ..." (cited as ZeroCopySSTableWriter.java:309). Quote the exact statement, with path:line at each tag. If the call sits under an isDebugEnabled()/isTraceEnabled() guard, or the logger is not the class logger, say so.

**Answer.**

1. The logger is a static final field of the class, declared at line 91 of the file, obtained from the slf4j factory with the class `ZeroCopySSTableWriter` itself as argument. So its name is `org.apache.cassandra.streaming.ZeroCopySSTableWriter` (the package line of the file says `org.apache.cassandra.streaming`). It is the class logger, not another one.
2. The slf4j types are imported at lines 36 and 37 of the file (`org.slf4j.Logger`, `org.slf4j.LoggerFactory`).
3. Statement (a) is a call of the method `info` on that logger, at line 299, inside the method `writeEntireComponent` (starts at line 294). Quoted without the code punctuation: receiver `logger`, method `info`, format string `Writing entire component <ph> to <ph> with length <ph>` (where `<ph>` stands for the slf4j placeholder, written as an opening and a closing brace in the file), arguments in this order: the variable `component`, then the path of the writer (`writer.getPath()`), then the size printed by `prettyPrintMemory(size)`.
4. Statement (b) is a call of the method `info` on the same logger, at line 309, inside the method `writePartialSSTableComponent` (starts at line 304). Receiver `logger`, method `info`, format string `Writing partial component <ph> to <ph> with length <ph>`, arguments: the variable `componentType`, then `writer.getPath()`, then `prettyPrintMemory(size)`. The text after "to <ph>" that the questionnaire elided with dots is `with length <ph>`: the whole string has the same shape as (a).
5. Neither statement sits under a level guard. In the 6.9.26 text the statement at line 299 is the first statement after two local-variable lines inside the method body, and the statement at line 309 likewise; the next statement of each method is the call of `writeComponent`. A search of the file for `isDebugEnabled` and `isTraceEnabled` finds **no hit** at `6.8.65` (pattern `isDebugEnabled\|isTraceEnabled`, file `ZCW`, one `git show | grep -c` giving 0).
6. The file has exactly three logger calls at `6.9.26` (pattern `logger\.(trace|debug|info|warn|error)`, `git grep -n` on `ZCW`, 3 matches): the two asked about and a third one at line 416, also `info` ("Writing <ph> to <ph>" for the stats component, inside the partial-sstable code). All three are `info`.

| Statement | Method (start line) | Line `6.8.65` | Line `6.9.26` | Logger | Level | Guard |
|---|---|---|---|---|---|---|
| (a) entire component | `writeEntireComponent` (294) | 299 | 299 | class logger, `ZCW:91` | **info** | none |
| (b) partial component | `writePartialSSTableComponent` (304) | 309 | 309 | class logger, `ZCW:91` | **info** | none |
| (extra) stats component | in the partial-sstable finish code | 416 | 416 | class logger | info | none |

**Differences between the tags and across 6.8.x / 6.9.x.**

* `6.8.65` against `6.9.26`: I compared the two texts of the file with a full `diff`. They differ in exactly seven lines (42, 98, 103, 117, 133, 538, 540), all of them the name of the type used for the transaction argument (`SSTableTracker` at `6.8.65`, `LifecycleNewTracker` at `6.9.26`). No logging line differs. Lines 91, 299, 309 and 416 are identical in the two tags.
* All 94 release tags `6.8.0`–`6.8.66` and `6.9.0`–`6.9.26`: the file has five variants (by blob hash). Both statements are an `info` call in every tag (I searched each tag for the two format strings and the method name). The line numbers move only in the early 6.8 tags:

| Tags | Line of (a) | Line of (b) |
|---|---|---|
| `6.8.0`–`6.8.2` | 255 | 265 |
| `6.8.3`–`6.8.8` | 268 | 278 |
| `6.8.9` | 299 | 309 |
| `6.8.10`–`6.8.66` | 299 | 309 |
| `6.9.0`–`6.9.26` | 299 | 309 |

So the citation "ZeroCopySSTableWriter.java:299 / :309" is correct for every tag from `6.8.9` on, and for `6.8.65` and `6.9.26`.

**Evidence.** `bdp@6.9.26:dse-db/src/java/org/apache/cassandra/streaming/ZeroCopySSTableWriter.java:18, 36-37, 91, 294-312, 416`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/streaming/ZeroCopySSTableWriter.java:91, 299, 309, 416`.

**Confidence.** HIGH.

**Notes.** Searches that came back empty: `isDebugEnabled\|isTraceEnabled` in `ZCW` at `6.8.65` (0 matches). I did not search the 92 other tags for guards; the claim "no guard" for them rests on the level being `info` in all of them (a guard around an info call would be unusual and my search for the two format strings at each tag found them as plain info calls on the lines listed above).

---

### Q61.2 — DSE's shipped default logging configuration

**Question as asked.** DSE's default logging configuration as shipped (resources/cassandra/conf/logback.xml or the file the package installs): which appender writes system.log, and which debug.log; the threshold/filter of each (e.g. INFO for system.log, DEBUG for debug.log); any logger-level override for org.apache.cassandra.db.streaming / org.apache.cassandra.io.sstable / ZeroCopySSTableWriter's package. Quote with path:line.

**Answer.**

1. **Which file is the shipped one.** The server start script passes the system property for the logging configuration with the value `logback.xml` (a bare file name, found on the classpath): `resources/cassandra/bin/cassandra:201` at both tags. The configuration directory is put on the classpath (`resources/cassandra/bin/cassandra.in.sh:57` at `6.9.26`; `bin/dse.in.sh:372` sets the Cassandra classpath to the configuration directory at both tags). The packages install the directory `resources/cassandra/conf` into `/etc/dse/cassandra`: the Debian package list `debian/dse-libcassandra.install:1` and the RPM spec `redhat/dse-libcassandra.spec:62` (`6.9.26`; line 64 at `6.8.65`) copy it with a wildcard, so the installed file is `/etc/dse/cassandra/logback.xml` and it is the text of `resources/cassandra/conf/logback.xml`. The other `logback.xml` of the tree, `dse-db/conf/logback.xml`, is named only by the test settings of `dse-db/build.gradle:558` and `:782` (`6.9.26`), and I found no mention of it in `debian/` or `redhat/` (search below), so it is not what a package installs. I quote it at the end for completeness; it gives the same result.
2. **Appender for system.log.** Appender named `SYSTEMLOG`, a rolling file appender, with a threshold filter at level **INFO**, writing the file `system.log` in the directory given by the property `cassandra.logdir`. The lines are quoted below.
3. **Appender for debug.log.** Appender named `DEBUGLOG`, also a rolling file appender, writing `debug.log` in the same directory. It has **no filter and no threshold** of its own (its XML element contains the file name, the rolling policy, the triggering policy and the encoder, nothing else). It is not attached to the root directly: the root refers to the wrapper `ASYNCDEBUGLOG`, an asynchronous appender (queue size 1024, `discardingThreshold` 0, caller data included) whose only reference is `DEBUGLOG`. A discarding threshold of 0 means the wrapper does not drop events of lower levels when the queue fills. The comment in the file calls it "all levels".
4. **Root level.** Root element with the level taken from the property `logback.root.level`, defaulting to **INFO** when it is unset. The root attaches `SYSTEMLOG`, `STDOUT` (console, itself filtered at INFO), `ASYNCDEBUGLOG`, and the Spark and Gremlin file appenders. The property `logback.root.level` is set by the start scripts in only one place of the tree that I found: the Gremlin console script (`resources/graph/gremlin-console/bin/gremlin.sh:104` at `6.9.26`); the search is below. So for the server it is unset and the default INFO applies.
5. **Logger-level overrides.** The file sets `org.apache.cassandra` to **DEBUG** (line 170 at `6.9.26`, line 167 at `6.8.65`) and `com.datastax.bdp.db` to DEBUG, plus overrides for Netty, Solr, Lucene, Spark and DSE resource-manager classes. **There is no entry for `org.apache.cassandra.db.streaming`, for `org.apache.cassandra.io.sstable`, for `org.apache.cassandra.streaming` (the package of `ZeroCopySSTableWriter`) or for the class.** Those loggers inherit DEBUG from `org.apache.cassandra`.
6. **Effect of the two levels together.** An event reaches `system.log` if its logger's effective level lets it through (DEBUG for any `org.apache.cassandra` logger) and then the SYSTEMLOG threshold filter lets level INFO and above through. An event reaches `debug.log` if its logger's effective level lets it through, and the DEBUGLOG appender has no further filter. So `system.log` holds INFO and above, `debug.log` holds DEBUG and above for `org.apache.cassandra` classes (and INFO and above for classes covered only by the root).
7. The Spark and Gremlin files that the main file includes (`resources/spark/conf/logback-spark-server.xml`, `resources/graph/conf/logback-gremlin-server.xml`) contain neither a root element nor an `org.apache.cassandra` logger (search below), so they add no override.

Quotes from `bdp@6.9.26:resources/cassandra/conf/logback.xml` (XML lines; lines that contain a property reference with braces are described in words instead of quoted):

| Line | Text |
|---|---|
| 27 | `<!-- SYSTEMLOG rolling file appender to system.log (INFO level) -->` |
| 29 | `<appender name="SYSTEMLOG" class="ch.qos.logback.core.rolling.RollingFileAppender">` |
| 30-32 | `<filter class="ch.qos.logback.classic.filter.ThresholdFilter">` / `<level>INFO</level>` / `</filter>` |
| 33 | the `file` element: `cassandra.logdir` property, then `/system.log` |
| 50 | `<!-- DEBUGLOG rolling file appender to debug.log (all levels) -->` |
| 52 | `<appender name="DEBUGLOG" class="ch.qos.logback.core.rolling.RollingFileAppender">` |
| 53 | the `file` element: `cassandra.logdir` property, then `/debug.log` (lines 54-64 are rolling policy, triggering policy, encoder; no filter) |
| 69-74 | `<appender name="ASYNCDEBUGLOG" class="ch.qos.logback.classic.AsyncAppender">` / queue size 1024 / `<discardingThreshold>0</discardingThreshold>` / `<includeCallerData>true</includeCallerData>` / `<appender-ref ref="DEBUGLOG" />` |
| 84-85, 94-95 | the two alternative `STDOUT` appenders, each with a threshold filter at `<level>INFO</level>` |
| 111 | the root element, level from property `logback.root.level` with default `INFO` |
| 112-114 | `<appender-ref ref="SYSTEMLOG" />` / `<appender-ref ref="STDOUT" />` / `<appender-ref ref="ASYNCDEBUGLOG" /> <!-- Comment out this line to disable debug.log -->` |
| 170 | `<logger name="org.apache.cassandra" level="DEBUG"/>` |
| 171 | `<logger name="com.datastax.bdp.db" level="DEBUG"/>` |

The same elements at `bdp@6.8.65:resources/cassandra/conf/logback.xml`: `SYSTEMLOG` at line 30, its filter at 31-33 (`INFO`), file at 34; `DEBUGLOG` at line 53 with file at 54 (no filter); `ASYNCDEBUGLOG` at 70-75; root at 112, root references at 113-115; `org.apache.cassandra` logger at 167 (DEBUG); `com.datastax.bdp.db` at 168 (DEBUG).

**Searches run (and what they found).**

* Streaming, sstable or class entries: pattern `streaming|io\.sstable|ZeroCopy`, case-insensitive, on `resources/cassandra/conf/logback.xml` in each of the 94 release tags `6.8.0`–`6.9.26`: **0 matches in every tag**. Same pattern on `dse-db/conf/logback.xml` at `6.8.65` and `6.9.26`: 0 matches.
* Spark and Gremlin included files: pattern `org\.apache\.cassandra|<root` on `resources/spark/conf/logback-spark-server.xml` and `resources/graph/conf/logback-gremlin-server.xml` at both tags: 0 matches.
* Property `logback.root.level` outside tests: `git grep -n 'logback.root.level' 6.9.26 -- . ':!*test*'` gave the root line of `logback.xml:111`, the tools file `logback-tools.xml:31` (default WARN, for the command-line tools) and `gremlin.sh:104`. None is on the server start path.
* Packaging: `git grep -n -i 'logback' 6.9.26 -- debian redhat packaging-common` gave two matches, both for the unrelated DSEFS shell file `logback-dsefs-shell.xml` (`debian/dse.install:10`, `redhat/dse.spec:69`); no match names `dse-db/conf/logback.xml` or `logback.xml` of the cassandra directory, and the `.install` and `.spec` lines quoted above copy the whole `resources/cassandra/conf` directory by wildcard. `dse-db/conf/logback.xml` is therefore not installed.

**Differences between the tags and across 6.8.x / 6.9.x.**

* `resources/cassandra/conf/logback.xml`, `6.8.65` against `6.9.26`: the two files differ in the `jmxConfigurator` element (present at `6.8.65` line 26, absent at `6.9.26`), in how the console appender is chosen (Jansi condition syntax), in a conversion rule for audit error codes (`6.9.26` line 123) and the pattern of the audit appender. The **SYSTEMLOG filter, the DEBUGLOG appender without a filter, the ASYNCDEBUGLOG wrapper, the root level and the two logger levels are the same** in both tags. This is why the line numbers at `6.9.26` are one lower for the first appender (29 against 30) and three higher for the logger (170 against 167).
* All 94 release tags: the file has five variants (`6.8.0`–`6.8.1`, `6.8.2`–`6.8.3`, `6.8.4`–`6.9.18`, `6.9.19`–`6.9.25`, `6.9.26`). I listed, for every tag, the appender names with their level elements, the root element and the `org.apache.cassandra` logger line, and the list is the same in all 94 tags (one distinct result). The variants differ only in the audit appenders and the console-appender mechanics, and, at `6.9.26`, in the removed `jmxConfigurator` element.
* The `bdp/` working tree of this repository (commit `0c77b67`) has a `resources/cassandra/conf/logback.xml` that differs from the file at tag `6.9.26` in the console-appender block only (it has the older Jansi syntax, like `6.9.25`). The appenders and levels that matter here are identical, so nothing in this answer depends on which of the two is read.
* `dse-db/conf/logback.xml` (not packaged, used by the unit tests of `dse-db`): appender `SYSTEMLOG` with threshold filter INFO (`6.9.26` lines 31-35, file at 35), `DEBUGLOG` with no filter (51-52), `ASYNCDEBUGLOG` (68-73), root level fixed INFO (90-93), `org.apache.cassandra` DEBUG (99), `com.datastax.bdp.db` DEBUG (100). The file differs between `6.8.65` and `6.9.26` only by the removed `jmxConfigurator` line and a blank line; its tag variants are two (`6.8.0`–`6.9.25`, and `6.9.26`).

**Evidence.** `bdp@6.9.26:resources/cassandra/conf/logback.xml:27-33, 50-53, 69-74, 84-85, 94-95, 111-114, 170-171`; `bdp@6.8.65:resources/cassandra/conf/logback.xml:28-34, 51-54, 70-75, 83-84, 95-96, 112-115, 167-168`; `bdp@6.9.26:resources/cassandra/bin/cassandra:201`; `bdp@6.9.26:resources/cassandra/bin/cassandra.in.sh:57`; `bdp@6.9.26:bin/dse.in.sh:372`; `bdp@6.9.26:debian/dse-libcassandra.install:1`; `bdp@6.9.26:redhat/dse-libcassandra.spec:62`; `bdp@6.8.65:redhat/dse-libcassandra.spec:64`; `bdp@6.9.26:dse-db/conf/logback.xml:31-35, 51-52, 68-73, 90-93, 99-100`; `bdp@6.9.26:dse-db/build.gradle:558, 782`.

**Confidence.** HIGH for the content of the shipped file. MEDIUM for "this is the file the running node uses": it rests on the start script's logback system property and the package install lists; I did not read a running node's `/etc/dse/cassandra/logback.xml`, and an operator can edit it, set `logback.root.level`, or change the property in a JVM options file (this answer does not look at JVM options files).

**Notes.** The file scans itself every 60 seconds (`<configuration scan="true" scanPeriod="60 seconds">`, line 25), so an edit of an installed copy takes effect without restart. The comment on lines 20-23 says that debug.log is switched off by commenting out the `ASYNCDEBUGLOG` reference of the root; in the shipped file it is active.

---

### Q61.3 — Which of the two files gets line (a) and which gets line (b)

**Question as asked.** With the default configuration, which of the two files (system.log, debug.log, both) gets line (a), and which gets line (b)?

**Answer.** Both lines go to **both** files.

Numbered reasoning:

1. Both statements are `info` calls on the logger named `org.apache.cassandra.streaming.ZeroCopySSTableWriter` (Q61.1, `ZCW:91, 299, 309`).
2. That logger has no entry of its own, and neither has its package; the nearest configured ancestor is `org.apache.cassandra` at level DEBUG (Q61.2, `logback.xml:170`). Its effective level is DEBUG, and INFO is above DEBUG, so the event is created and handed to the appenders attached to the root (the logger entry has no additivity switch, so it inherits the root appenders).
3. `SYSTEMLOG` writes `system.log` for events at INFO and above, so it accepts both INFO events (`logback.xml:30-33`, `112`).
4. `DEBUGLOG` (through `ASYNCDEBUGLOG`) has no filter, so it accepts every event that arrives, including both INFO events (`logback.xml:52-53, 69-74, 114`). The discarding threshold of the wrapper is 0, so the wrapper does not drop INFO events.
5. The console appender `STDOUT` also accepts them (INFO threshold).

| Line | Level | `system.log` | `debug.log` | Console |
|---|---|---|---|---|
| (a) "Writing entire component ..." (`ZCW:299`) | INFO | yes | yes | yes |
| (b) "Writing partial component ..." (`ZCW:309`) | INFO | yes | yes | yes |

The same holds at `6.8.65` and `6.9.26`, and in every one of the 94 release tags, because the level of the two statements is `info` and the relevant appenders and logger levels are the same in all of them (Q61.1, Q61.2). In the file the origin of the line is written by the pattern `%F:%L`, so the lines carry `ZeroCopySSTableWriter.java:299` and `ZeroCopySSTableWriter.java:309`, which is what the questionnaire cites.

**Evidence.** As Q61.1 and Q61.2.

**Confidence.** HIGH for the shipped default; the same MEDIUM caveat as Q61.2 applies to a node whose installed `logback.xml` was edited.

**Notes.** Even a node edited to hide DEBUG output from `org.apache.cassandra` would still show both lines in `system.log`, because they are INFO. To keep them out of `system.log`, an operator would have to raise the level of the logger `org.apache.cassandra.streaming` (or of the class) to WARN, and nothing in the shipped file does that.
