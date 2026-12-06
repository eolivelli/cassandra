# Answers to Q46 — A45 follow-ups: four short source questions

| | |
|---|---|
| Questionnaire | `Q46-a45-follow-ups.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version | `6.8.65` (tag `6.8.65`, commit `4a7b9ebba4`) |
| Comparison baseline | n/a |
| Collector | bob |
| Date | 2026-10-07 |
| Completeness | 3 answered / 3 total (Q46.1–Q46.3), 0 UNANSWERED |

---

### Q46.1 — DSE 6.8.65: four settings, pasted

Output of the two commands:

```
dse-db/src/java/org/apache/cassandra/config/Config.java:87:max_hint_window_in_ms
dse-db/src/java/org/apache/cassandra/config/Config.java:89:hint_window_persistent_enabled
dse-db/src/java/org/apache/cassandra/config/Config.java:274:internode_compression
```

```
(empty)
```

| Question | Answer | file:line |
|---|---|---|
| The default of `hint_window_persistent_enabled` in 6.8.65, in words (or "the setting does not exist") | the field exists and its default is true | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/config/Config.java:89` |
| The default of `max_hint_window_in_ms` in 6.8.65, in words | three hours (expressed as three multiplied together as integer literals in the field initializer) | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/config/Config.java:87` |

**Confidence.** HIGH

---

### Q46.2 — Which DSE 6.9 releases have `enable_legacy_ssl_storage_port`

```
6.9.0 0 0 3
6.9.0-early-preview 0 0 3
6.9.0-early-preview.1 0 0 3
6.9.1 0 0 3
6.9.2 0 0 3
6.9.3 0 0 3
6.9.4 0 0 3
6.9.5 0 0 3
6.9.6 0 0 3
6.9.7 1 2 5
6.9.8 1 2 5
6.9.9 1 2 5
6.9.10 1 2 5
6.9.11 1 2 5
6.9.11-core 1 2 5
6.9.12 1 2 5
6.9.13 1 2 5
6.9.14 1 2 5
6.9.15 1 2 5
6.9.16 1 2 5
6.9.17 1 2 5
6.9.18 1 2 5
6.9.19 1 2 5
6.9.20 1 2 5
6.9.21 1 2 5
6.9.22 1 2 5
6.9.23 1 2 5
6.9.24 1 2 5
6.9.25 1 2 5
6.9.26 1 2 5
```

First 6.9 tag whose first number is above 0: `6.9.7`

**Confidence.** HIGH

---

### Q46.3 — Does DSE log why it pulls the schema

`MigrationManager.scheduleSchemaPull` calls `maybeScheduleSchemaPull`, which logs the reason at DEBUG level.

| Question | Answer |
|---|---|
| Is the reason written to a log? | yes, `bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:83` |
| If yes: the log level | DEBUG |
| If yes: the logger's class | `MigrationManager` |
| If yes: the text, with `<x>` for each placeholder | Schema <x> pull from <x> has been requested due to <x> |
| If yes: logged on every call, or only when a pull is scheduled? | on every call where the endpoint is not the local node and the schema version is not null (i.e. before `scheduleSchemaPull` returns early); `bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:69-75,83` |
| Every `logback.xml` in `bdp/` outside test directories: its path, and whether that level is enabled for that class | one line per file |

| file:line | DEBUG enabled for `MigrationManager`? |
|---|---|
| `bdp/dse-db/conf/logback.xml:99` | yes — `org.apache.cassandra` is set to DEBUG |
| `bdp/resources/cassandra/conf/logback.xml:170` | yes — `org.apache.cassandra` is set to DEBUG |
| `bdp/dse-dsefs/hadoop/conf/logback.xml` | no — root level is `warn` and no logger entry for this class |
| `bdp/dse-dsefs/server/conf/logback.xml` | no — root level is `info` and no logger entry for this class |
| `bdp/dse-dsefs/shell/conf/logback.xml` | no — root level is `INFO` and no logger entry for this class |
| `bdp/demos/portfolio_manager/resources/WEB-INF/classes/logback.xml` | no — root level is `info` and no logger entry for this class |

**Confidence.** HIGH

---
