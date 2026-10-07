# Answers to Q45 — A43 follow-ups (version 2: corrections asked by Q46.0)

| | |
|---|---|
| Questionnaire | `Q45-a43-follow-ups.md` (version 2, asked by Q46.0 of `Q46-a45-follow-ups.md`) |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Collector | bob |
| Date | 2026-10-07 |
| Completeness | Q46.0 corrections only |

Only what changes is listed here. Everything else in `A45-a43-follow-ups.md` and `A43-v2-multi-dc-collection.md`
stands.

### Q45.8 item 1 — replaces the pasted output and its caption (A45 lines 224–241; the table after it stands)

The caption "declarations and test files excluded" is withdrawn. Output of the same search, file, line and name only:

```
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:69:scheduleSchemaPull
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:112:submitPullRequest
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:118:schedulePullRequest
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:81:schedulePullRequest
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:84:schedulePullRequest
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:87:schedulePullRequest
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:93:submitPullRequest
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:144:schedulePullRequest
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2890:scheduleSchemaPull
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3812:scheduleSchemaPull
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3817:scheduleSchemaPull
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:47:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:48:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:49:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:78:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:79:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:80:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:81:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:106:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:107:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:130:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:131:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:155:schedulePullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:156:schedulePullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:187:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:188:submitPullRequest
bdp/dse-db/test/unit/org/apache/cassandra/schema/PullRequestSchedulerTest.java:217:submitPullRequest
```

### Q45.1 item 2 — the branch list, as printed (replaces A45 line 42)

```
  remotes/origin/6.8-cndb
  remotes/origin/6.8-cndb-2622
  remotes/origin/6.8-cndb-beta
  remotes/origin/6.8-cndb-mck-hcd-136-net-handshake
  remotes/origin/6.8-cndb-mt-729
  remotes/origin/6.8-dbaas
  remotes/origin/6.8-dev
  remotes/origin/6.8-dev-ERS-check
  remotes/origin/6.8-dev-pk
  remotes/origin/6.8-dev-sai-fixes-for-astra
  remotes/origin/6.8-dev-schema-refactoring
  remotes/origin/6.8-elassandra1
  remotes/origin/6.8-labs2-rel
  remotes/origin/6.8-multiregion
  remotes/origin/6.8-no-trie-index
  remotes/origin/6.8.0-fix-schema-forward-timeout
  remotes/origin/6.8.0-rel
  remotes/origin/6.8.1-TECHNOLOGICAL-APPLICATION-AND-PRODUCTION-ONE-MEMBER-LIMITED-LIABILITY-COMPANY-hotfix
  remotes/origin/6.8.1-rel
  remotes/origin/6.8.10-rel
  remotes/origin/6.8.11-rel
  remotes/origin/6.8.12-rel
  remotes/origin/6.8.13-rel
  remotes/origin/6.8.14-rel
  remotes/origin/6.8.15-rel
  remotes/origin/6.8.16-rel
  remotes/origin/6.8.17-rel
  remotes/origin/6.8.18-rel
  remotes/origin/6.8.19-rel
  remotes/origin/6.8.2-rel
  remotes/origin/6.8.20-rel
  remotes/origin/6.8.21-rel
  remotes/origin/6.8.22-rel
  remotes/origin/6.8.23-rel
  remotes/origin/6.8.24-rel
  remotes/origin/6.8.25-rel
  remotes/origin/6.8.26-rel
  remotes/origin/6.8.27-rel
  remotes/origin/6.8.28-rel
  remotes/origin/6.8.29-rel
  remotes/origin/6.8.3-rel
  remotes/origin/6.8.30-rel
  remotes/origin/6.8.31-astra-deps-fix
  remotes/origin/6.8.31-rel
  remotes/origin/6.8.32-rel
  remotes/origin/6.8.33-ibmpower
  remotes/origin/6.8.33-rel
  remotes/origin/6.8.34-rel
  remotes/origin/6.8.35-rel
  remotes/origin/6.8.36-rel
  remotes/origin/6.8.37-rel
  remotes/origin/6.8.38-rel
  remotes/origin/6.8.39-fedex-hotfix-DSP-24220-6.8
  remotes/origin/6.8.39-fedex-hotfix-DSP-24220-6.8-v2
  remotes/origin/6.8.39-fedex-hotfix-DSP-24617-6.8
  remotes/origin/6.8.39-rel
  remotes/origin/6.8.4-rel
  remotes/origin/6.8.40-rel
  remotes/origin/6.8.41-rel
  remotes/origin/6.8.42-rel
  remotes/origin/6.8.43-rel
  remotes/origin/6.8.44-rel
  remotes/origin/6.8.45-rel
  remotes/origin/6.8.46-rel
  remotes/origin/6.8.47-rel
  remotes/origin/6.8.48-rel
  remotes/origin/6.8.49-fedex-hotfix-DSP-24617-6.8
  remotes/origin/6.8.49-rel
  remotes/origin/6.8.5-rel
  remotes/origin/6.8.50-rel
  remotes/origin/6.8.51-rel
  remotes/origin/6.8.52-rel
  remotes/origin/6.8.53-rel
  remotes/origin/6.8.54-rel
  remotes/origin/6.8.55-rel
  remotes/origin/6.8.56-rel
  remotes/origin/6.8.57-rel
  remotes/origin/6.8.58-rel
  remotes/origin/6.8.59-rel
  remotes/origin/6.8.6-rel
  remotes/origin/6.8.6-ucs-default
  remotes/origin/6.8.60-rel
  remotes/origin/6.8.61-rel
  remotes/origin/6.8.62-rel
  remotes/origin/6.8.63-rel
  remotes/origin/6.8.64-aws-patch-oss-mgmtapi
  remotes/origin/6.8.64-aws-patch-oss-mgmtapi-DSP-25231
  remotes/origin/6.8.64-rel
  remotes/origin/6.8.65-rel
  remotes/origin/6.8.66-oss-mgmtapi
  remotes/origin/6.8.66-rel
  remotes/origin/6.8.7-rel
  remotes/origin/6.8.8-rel
  remotes/origin/6.8.9-rel
  remotes/origin/6.8.9.168
  remotes/origin/6.8.x
  remotes/origin/DAAS-729-6.8-dbaas
  remotes/origin/DB-1548-6.8
  remotes/origin/DB-3894-6.8-dbaas
  remotes/origin/DB-3894-6.8-dev
  remotes/origin/DB-3999-ws-6.8-rel
  remotes/origin/DB-4006-6.8
  remotes/origin/DB-4041-6.8-dev
  remotes/origin/DB-4063-6.8
  remotes/origin/DB-4063-6.8-1
  remotes/origin/DB-4063-6.8-2
  remotes/origin/DB-4372-6.8-no-flush
  remotes/origin/DB-4477-6.8-dev
  remotes/origin/DB-4594-6.8-revert
  remotes/origin/DB-4627-6.8
  remotes/origin/DB-4643-II-6.8.5-rel
  remotes/origin/DB-4667-6.8-new
  remotes/origin/DB-4688-6.8-temp-base
  remotes/origin/DB-4727-6.8-dev
  remotes/origin/DB-4816-6.8
  remotes/origin/DB-4823-6.8-dev
  remotes/origin/DB-4828+4846-6.8.8
  remotes/origin/DB-4828-6.8.6
  remotes/origin/DB-4828-6.8.8
  remotes/origin/DB-4868-6.8
  remotes/origin/DB-4878-6.8.10
  remotes/origin/DB-4918-6.8
  remotes/origin/DB-4919-6.8
  remotes/origin/DB-4940-6.8
  remotes/origin/DB-4992-6.8
  remotes/origin/DB-5011-6.8
  remotes/origin/DB-5018-6.8
  remotes/origin/DB-5022-6.8-Backup
  remotes/origin/DSP-0-6.8
  remotes/origin/DSP-15968-6.8
  remotes/origin/DSP-16939-6.8-dev-revertedinNativeIndexDDLTest
  remotes/origin/DSP-18928-6.8
  remotes/origin/DSP-19648-6.8-dev-test
  remotes/origin/DSP-19917-graphLabs6.8
  remotes/origin/DSP-19984-6.8-dev
  remotes/origin/DSP-19988-6.8
  remotes/origin/DSP-19988-6.8-jason
  remotes/origin/DSP-19988-6.8-without-4070-without-21451
  remotes/origin/DSP-20111-6.8-dev-experimental-rebase
  remotes/origin/DSP-20295-6.8
  remotes/origin/DSP-20567-6.8
  remotes/origin/DSP-20619-6.8-dev
  remotes/origin/DSP-20676-6.8-copy
  remotes/origin/DSP-20726-6.8-21306
  remotes/origin/DSP-20726-6.8-21306-delta-mem-size
  remotes/origin/DSP-20726-dalaro-6.8-dev
  remotes/origin/DSP-20726-dalaro-x5-6.8-dev
  remotes/origin/DSP-21278-6.8-dev
  remotes/origin/DSP-21391-2-6.8
  remotes/origin/DSP-21617-6.8-dev
  remotes/origin/DSP-21672-6.8.8-repro
  remotes/origin/DSP-21902-6.8
  remotes/origin/DSP-21978-6.8
  remotes/origin/DSP-22073-6.8
  remotes/origin/DSP-22148-6.8
  remotes/origin/DSP-22180-6.8-full-copy
  remotes/origin/DSP-22180-6.8-logs
  remotes/origin/DSP-22180-6.8-reusing-log
  remotes/origin/DSP-22180-6.8-v2
  remotes/origin/DSP-22180-6.8-v3
  remotes/origin/DSP-22180-6.8-v4
  remotes/origin/DSP-22180-6.8-with-logs
  remotes/origin/DSP-22182-6.8-logs
  remotes/origin/DSP-22341-6.8
  remotes/origin/DSP-22357-6.8
  remotes/origin/DSP-22357-6.8-2
  remotes/origin/DSP-22357-6.8-tests
  remotes/origin/DSP-22381-6.8-history
  remotes/origin/DSP-22411-6.8
  remotes/origin/DSP-22511-6.8-4.1.37
  remotes/origin/DSP-22603-6.8
  remotes/origin/DSP-22736-6.8
  remotes/origin/DSP-22775-6.8
  remotes/origin/DSP-22907-6.8-hadoop-2.8.5
  remotes/origin/DSP-22922-6.8-publish-test
  remotes/origin/DSP-22922-6.8-without-tinkerpop
  remotes/origin/DSP-22934-6.8
  remotes/origin/DSP-22975-6.8
  remotes/origin/DSP-23129-6.8
  remotes/origin/DSP-23246-6.8
  remotes/origin/DSP-23271-mck-6.8
  remotes/origin/DSP-23280-2-6.8
  remotes/origin/DSP-23280-6.8.29-fedex-hotifx
  remotes/origin/DSP-23322-6.8
  remotes/origin/DSP-23334-6.8-v2
  remotes/origin/DSP-23336-6.8
  remotes/origin/DSP-23380-6.8
  remotes/origin/DSP-23390-6.8-dev
  remotes/origin/DSP-23419-6.8
  remotes/origin/DSP-23435-6.8.29-fedex-hotifx
  remotes/origin/DSP-23439-6.8
  remotes/origin/DSP-23439-6.8-experimental
  remotes/origin/DSP-23439-6.8-up-to-date
  remotes/origin/DSP-23441-6.8
  remotes/origin/DSP-23441-6.8-v2
  remotes/origin/DSP-23453-6.8
  remotes/origin/DSP-23487-6.8
  remotes/origin/DSP-23503-6.8-test
  remotes/origin/DSP-23525-6.8-szymon
  remotes/origin/DSP-23536-6.8
  remotes/origin/DSP-23615-6.8
  remotes/origin/DSP-23685-6.8
  remotes/origin/DSP-23686-6.8
  remotes/origin/DSP-23705-6.8
  remotes/origin/DSP-23710-6.8-test
  remotes/origin/DSP-23725-6.8-http2-exclude
  remotes/origin/DSP-23726-jnr_cve-6.8
  remotes/origin/DSP-23735-cve-jetty-6.8
  remotes/origin/DSP-23774-6.8-v2
  remotes/origin/DSP-23779-tomcat-6.8
  remotes/origin/DSP-23784-json-cve-6.8
  remotes/origin/DSP-23791-protobuf-6.8
  remotes/origin/DSP-23802-protobuf-6.8
  remotes/origin/DSP-23821-6.8-test
  remotes/origin/DSP-23951-6.8-dev-cqlsh-ensure-disconnect-after-timeout-jacek
  remotes/origin/DSP-23984-6.8
  remotes/origin/DSP-23989-6.8
  remotes/origin/DSP-23995-6.8
  remotes/origin/DSP-23995-6.8-dev
  remotes/origin/DSP-23995-6.8.dev
  remotes/origin/DSP-24011-6.8
  remotes/origin/DSP-24016-cve-6.8
  remotes/origin/DSP-24019-6.8
  remotes/origin/DSP-24055-6.8
  remotes/origin/DSP-24057-6.8
  remotes/origin/DSP-24060-6.8
  remotes/origin/DSP-24063-6.8-dev
  remotes/origin/DSP-24113-6.8
  remotes/origin/DSP-24113-6.8-dev
  remotes/origin/DSP-24129-mck-6.8
  remotes/origin/DSP-24150-6.8
  remotes/origin/DSP-24163-6.8
  remotes/origin/DSP-24165-6.8.31
  remotes/origin/DSP-24165-6.8.44
  remotes/origin/DSP-24165-6.8.45
  remotes/origin/DSP-24166-6.8-sm
  remotes/origin/DSP-24174-6.8
  remotes/origin/DSP-24199-6.8-dev
  remotes/origin/DSP-24220-6.8
  remotes/origin/DSP-24220-6.8-test
  remotes/origin/DSP-24297-mck-6.8
  remotes/origin/DSP-24318-bereng-6.8
  remotes/origin/DSP-24318-mck-0-6.8
  remotes/origin/DSP-24336-6.8
  remotes/origin/DSP-24364-6.8
  remotes/origin/DSP-24395-mck1-6.8
  remotes/origin/DSP-24433-6.8
  remotes/origin/DSP-24434-mck-6.8
  remotes/origin/DSP-24487-6.8-dev
  remotes/origin/DSP-24487-6.8-dev-v1
  remotes/origin/DSP-24508-6.8
  remotes/origin/DSP-24513-6.8
  remotes/origin/DSP-24527-6.8
  remotes/origin/DSP-24530-6.8
  remotes/origin/DSP-24567-mck1-6.8
  remotes/origin/DSP-24569-6.8
  remotes/origin/DSP-24581-6.8-dev
  remotes/origin/DSP-24581-6.8-dev-avro-partial
  remotes/origin/DSP-24581-6.8-dev-no-avro
  remotes/origin/DSP-24581-6.8-v1
  remotes/origin/DSP-24581-6.8-v2
  remotes/origin/DSP-24654-6.8
  remotes/origin/DSP-24701-sm-6.8
  remotes/origin/DSP-24746-6.8
  remotes/origin/DSP-24763-6.8-dev-revert
  remotes/origin/DSP-24763-ignore-unknown-flags-6.8
  remotes/origin/DSP-24763-v2-sparkFailures-6.8-dev
  remotes/origin/DSP-24763-v2-sparkFailures-cleanup-6.8-dev
  remotes/origin/DSP-24763-v2-sparkFailures-cmd-conf-6.8-dev
  remotes/origin/DSP-24784-6.8-dev
  remotes/origin/DSP-24801-6.8-dev
  remotes/origin/DSP-24808-6.8-dev
  remotes/origin/DSP-24819-6.8-dev
  remotes/origin/DSP-24826-6.8.54-sstableloader-hotfix
  remotes/origin/DSP-24862-6.8
  remotes/origin/DSP-24871-6.8
  remotes/origin/DSP-24882-6.8
  remotes/origin/DSP-24887-6.8-dev
  remotes/origin/DSP-24887-6.8-dev-take2
  remotes/origin/DSP-24887-6.8-dev-take3
  remotes/origin/DSP-24888-6.8
  remotes/origin/DSP-24935-6.8
  remotes/origin/DSP-24940-as-6.8-dev
  remotes/origin/DSP-24940-sm-6.8
  remotes/origin/DSP-24940-sm-6.8-dev
  remotes/origin/DSP-24940-sm-error-codes-6.8-dev
  remotes/origin/DSP-24957-6.8-dev
  remotes/origin/DSP-24957-6.8-test-changes
  remotes/origin/DSP-24960-6.8
  remotes/origin/DSP-24964-mck-6.8
  remotes/origin/DSP-24998-6.8-dev
  remotes/origin/DSP-25002-6.8
  remotes/origin/DSP-25004-6.8
  remotes/origin/DSP-25005-6.8
  remotes/origin/DSP-25007-6.8-dev
  remotes/origin/DSP-25009-6.8
  remotes/origin/DSP-25009-tomcat-6.8
  remotes/origin/DSP-25009-v113-6.8
  remotes/origin/DSP-25012-6.8
  remotes/origin/DSP-25013-6.8
  remotes/origin/DSP-25026-take2-6.8
  remotes/origin/DSP-25027-6.8
  remotes/origin/DSP-25029-6.8
  remotes/origin/DSP-25038-6.8
  remotes/origin/DSP-25043-6.8-dev
  remotes/origin/DSP-25049-6.8
  remotes/origin/DSP-25062-6.8-dev
  remotes/origin/DSP-25075-6.8-dev
  remotes/origin/DSP-25079-6.8-dev
  remotes/origin/DSP-25080-6.8
  remotes/origin/DSP-25082-6.8-dev
  remotes/origin/DSP-25082-6.8-dev-take3
  remotes/origin/DSP-25082-6.8-dev-v2
  remotes/origin/DSP-25085-47-6.8
  remotes/origin/DSP-25097-6.8-dev
  remotes/origin/DSP-25098-6.8-dev
  remotes/origin/DSP-25113-v2-test-port-6.8-dev
  remotes/origin/DSP-25116-6.8
  remotes/origin/DSP-25120-6.8
  remotes/origin/DSP-25126-6.8
  remotes/origin/DSP-25130-6861-6.8
  remotes/origin/DSP-25140-6.8
  remotes/origin/DSP-25140-buffer-rewind-fix-6.8-dev
  remotes/origin/DSP-25140-only-tinkerpop-bump-revert-6.8-dev
  remotes/origin/DSP-25140-tinkerpop-always-casting-to-buffer-6.8-dev
  remotes/origin/DSP-25140-tinkerpop-bump-revert-6.8-dev
  remotes/origin/DSP-25158-6.8-dev
  remotes/origin/DSP-25162-6.8-dev
  remotes/origin/DSP-25181-ignore-unknown-flags-6.8
  remotes/origin/DSP-25186-6.8-dev
  remotes/origin/DSP-25187-6.8-dev
  remotes/origin/DSP-25196-6.8-dev
  remotes/origin/DSP-25198-6.8-dev
  remotes/origin/DSP-25205-jm-6.8-dev
  remotes/origin/DSP-25205-test-improvement-6.8-dev
  remotes/origin/DSP-25210-6.8
  remotes/origin/DSP-25212-6.8
  remotes/origin/DSP-25213-6.8-dev
  remotes/origin/DSP-25214-6.8
  remotes/origin/DSP-25225-investigation-6.8.61-rel
  remotes/origin/DSP-25226-6.8
  remotes/origin/DSP-25227-6.8
  remotes/origin/DSP-25228-6.8
  remotes/origin/DSP-25228-missing-spark-dependency-6.8
  remotes/origin/DSP-25228-missing-spark-upgrade-6.8
  remotes/origin/DSP-25231-6.8
  remotes/origin/DSP-25237-6.8
  remotes/origin/DSP-25238-6.8
  remotes/origin/DSP-25242-6.8-dev
  remotes/origin/DSP-25242-6.8-dev-take2
  remotes/origin/DSP-25254-6.8-dev
  remotes/origin/DSP-25260-6.8
  remotes/origin/DSP-25261-6.8-dev
  remotes/origin/DSP-25264-6.8
  remotes/origin/DSP-25277-6.8-dev
  remotes/origin/DSP-25293-6.8-dev
  remotes/origin/TESTINF-1899-6.8
  remotes/origin/TESTINF-1916-6.8
  remotes/origin/accor-related-tests-6.8
  remotes/origin/accor-related-tests-6.8-cndb
  remotes/origin/accor-related-tests-6.8-cndb-DSP-23340
  remotes/origin/baseline-DSP-20676-6.8
  remotes/origin/ci-failures-test-6.8
  remotes/origin/cndb-mck-hcd-136-net-handshake-6.8-cndb
  remotes/origin/dsp-23920-6.8
  remotes/origin/experimental-6.8.0-rc3-plus-db-4063
  remotes/origin/hcd-136-mck-6.8
  remotes/origin/hcd-160-6.8-dev
  remotes/origin/jdk8u332-6.8.22
  remotes/origin/mck-hcd-136-net-handshake-6.8-cndb
  remotes/origin/mck/DSP-24437_nodesync_fixes/6.8
  remotes/origin/oss-mgmtapi-6.8
  remotes/origin/oss-mgmtapi-6.8-6.8.61
  remotes/origin/oss-mgmtapi-6.8-experimental
  remotes/origin/oss-mgmtapi-6.8.64
  remotes/origin/phil/DSP-24940-6.8-dev
  remotes/origin/sai-or-on-6.8-dev
```

### The code, rewritten in words

| # | Line | A45 or A43-v2 place | What is removed | New text (words only, with file:line) |
|---|---|---|---|---|
| 0 | A45 84 | Q45.1 item 5, row (c) | the call with its argument | the port that DSE 6.8.65 connects to for a peer with stored version 11 is the only TLS port (`ssl_storage_port`), returned by `portFor` when the secure flag is true; `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1166-1169` |
| 1 | A45 106 | Q45.2 row (a) | the comparison with `DSE_697` | for a peer with no stored version the default is `DSE_697`; that default version is not below `DSE_697`, so DSE chooses `storage_port`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1220-1225` |
| 2 | A45 107 | Q45.2 row (b) | the comparison with `DSE_697` | stored version 11 is below `DSE_697`, so DSE chooses `ssl_storage_port`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225` |
| 3 | A45 108 | Q45.2 row (c) | the comparison with `DSE_697` | any DSE 6.8 messaging version is below `DSE_697`, so DSE chooses `ssl_storage_port`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225` |
| 4 | A45 109 | Q45.2 row (d) | the comparison with `DSE_697` | a DSE 6.9.7 or later version is not below `DSE_697`, so DSE chooses `storage_port`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225` |
| 5 | A45 132 | Q45.3 item 1 | the call of the inbound check with its argument, and the assignment of the address | the inbound handler reads the local broadcast address from `FBUtilities`, then calls `isEncryptionRequired` with that address to decide whether the incoming channel must be encrypted; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:85-86` |
| 6 | A45 134 | Q45.3 item 2 | the call of the channel check with its argument | the handler calls `isChannelEncrypted` with the channel context to test whether TLS has been established on the channel; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:86` |
| 7 | A45 144 | Q45.4 item 1 | the call chain with its argument | the address DSE dials is taken from the peers store (via `Nodes.peers`) by calling `getPreferredIP` with the peer address; this is done inside `MessagingService.getMessagingConnection`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1152`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:871-875` |
| 8 | A45 150 | Q45.4 row (a) | the field `preferLocal` written as an assignment (keep `prefer_local=false`) | with `prefer_local=false` the reconnect helper registered by `GossipingPropertyFileSnitch` never fires, so the broadcast address is dialed; `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:92,98,104` |
| 9 | A45 152 | Q45.4 row (c) | the equality test | the reconnect helper compares the peer's data center with the local data center; for a peer in another DC the comparison finds them unequal and the reconnect is skipped, regardless of the value of `prefer_local`; `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:76` |
| 10 | A45 153 | Q45.4 row (d) | the field `preferLocal` written as an assignment | `Ec2MultiRegionSnitch` registers the reconnect helper with the local-preference flag hardcoded to true, so the reconnect fires for same-DC peers; `bdp/dse-db/src/java/org/apache/cassandra/locator/Ec2MultiRegionSnitch.java:85-86` |
| 11 | A45 192 | Q45.6 item 1, check 3 | the comparison and the assignments | check 3 compares the endpoint's downtime against the maximum hint window; if the downtime exceeds the window the expired flag is set to true and the persistent-window check is skipped; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1812-1814` |
| 12 | A45 193 | Q45.6 item 1, check 4 | the formula and the assignment | check 4 fetches the earliest hint for the host and marks the window expired when the current time minus the maximum window exceeds the earliest hint's timestamp; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1816-1828` |
| 13 | A45 196 | Q45.6 item 2 | the assignments and the comparisons with true or false | with the setting `hint_window_persistent_enabled` true and the peer alive, the downtime is zero so check 3 does not set the expired flag, and check 4 then runs and may set it based on the oldest stored hint; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1816-1828` |
| 14 | A45 202 | Q45.6 item 5 | the setting written as an assignment (write "with the setting `hint_window_persistent_enabled` true") | A43 Q43.10.4 was wrong: it stated that with a live peer, `shouldHint` returns true without considering the persistent window's oldest-hint check. In fact, with the setting `hint_window_persistent_enabled` true, check 4 does run for a live peer and can stop new hints once the oldest stored hint is older than the window; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1816-1828` |
| 15 | A45 210 | Q45.7 item 1 | the call chain | the write endpoints for the Paxos commit are computed for the proposal's partition key across all data centers, without restriction to the local DC; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:573-576` |
| 16 | A45 274 | Q45.9 item 2 | the call and the assignment | once the set of seeds-in-shadow-round contains all seeds, the shadow-round flag is cleared and the set is emptied; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2090-2097` |
| 17 | A45 290 | Q45.10 item 2 | the call that writes the id | the wire id is written by serializing the verb's enum ordinal as a 32-bit integer; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:141` |
| 18 | A45 319 | Q45.12 item 2 | the array access | for each participant the corresponding entry in the repair array is checked; only participants with a non-null repair entry receive a repair mutation; `bdp/dse-db/src/java/org/apache/cassandra/service/reads/repair/BlockingPartitionRepair.java:78-93` |
| 19 | A43-v2 row 22 | Q43.03.1 (A43 line 198) | nothing: the row left out a case | the snitch's `getDatacenter` is called for the local address and for the remote address to obtain their respective data centers; when a peer's data center is not yet known, the peer is treated as being in the local data center and no compression is applied for that connection; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:254-265` |
| 20 | A43-v2 row 32 | Q43.10.5 (A43 line 644) | nothing: the row described A43 line 642 | with the setting `hint_window_persistent_enabled` false, the hint window is measured from the endpoint's downtime; when the node is alive its downtime is zero, so the window never expires and hints are always written for it; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1812-1814` |

### Q45.1 item 0

The sentence "not present" was in Q43.04.6 and Q43.08.7, not in the A43 header.

### Q45.3 item 3, Q45.8 item 4, Q45.9 item 3: the log texts (read the source again)

| Item | Level | Text, with `<x>` for each placeholder | file:line |
|---|---|---|---|
| Q45.3 item 3 | WARN | peer <x> attempted to establish an unencrypted connection (broadcast address <x>) | `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:87-88` |
| Q45.8 item 4, first text | DEBUG | Got schema migration response from <x> | `bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:251` |
| Q45.8 item 4, second text | DEBUG | Merged schema migration response from <x> | `bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:253` |
| Q45.9 item 3 | WARN | Received an ack from <x>, who isn't a seed. Ensure your seed list includes a live node. Exiting shadow round | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2076-2078` |

### Q45.4 item 3

The answer is "A14 Q14.07 was wrong". The sentence after it ("neither was complete") is withdrawn.

### Q45.5 item 2 (read the source again)

| Method asked | Exists in DSE 6.9.26? | If not: the method that does the same, and its class | file:line |
|---|---|---|---|
| `NodeInfo.setInternalIP` | no | `PeerInfo.setPreferredIp` in class `PeerInfo` | `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/PeerInfo.java:38-44` |
| `getPreferredIP` | yes, in `Nodes.Peers` | n/a | `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:871-875` |

### Q45.5 item 3

The sentence about which class serves `system.peers` and the `nodes/peers` files is withdrawn. The column facts stand.

### Q45.8 item 3

Withdrawn: it rests on a statement about the upgraded nodes (their `SCHEMA` version rises every round) that is wrong.

### Q45.12 item 1 (read the source again)

| The table option or setting that sets the delay | file:line |
|---|---|
| `additional_write_policy` table option | `bdp/dse-db/src/java/org/apache/cassandra/schema/TableParams.java:23-24` |
