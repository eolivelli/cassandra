# Answers to Q59 — DSE source: ports, YAML loader, versions map

| | |
|---|---|
| Questionnaire | `Q59-dse-source-ports-versions.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (tag `6.8.65`, commit `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`) |
| Comparison baseline | n/a (source questions only) |
| Collector | Bob |
| Date | 2026-10-20 |
| Completeness | 5 answered / 5 total (Q59.1–Q59.5), 0 UNANSWERED |

Deviation from Q59 rule 7, approved: DSE 6.8.65 read from the full clone /home/eolivelli/dev/bdp by its tag (the bdp/ tree is a shallow clone without it).

DSE 6.9.26 is commit 0c77b67 (the released build's version string), not the full clone's tag 6.9.26 (fc0a495); see the note.

Note. Read-only commands run in the full clone /home/eolivelli/dev/bdp, output as printed:
```
$ git -C /home/eolivelli/dev/bdp merge-base --is-ancestor fc0a495 0c77b67 && echo "fc0a495 is an ancestor of 0c77b67"
$ git -C /home/eolivelli/dev/bdp merge-base --is-ancestor 0c77b67 fc0a495 && echo "0c77b67 is an ancestor of fc0a495"
0c77b67 is an ancestor of fc0a495
$ git -C /home/eolivelli/dev/bdp log -1 --format='%h %ci %s' fc0a495
fc0a495d659 2026-10-01 01:38:42 +0000 Merge branch '6.8-dev' into 6.9-dev
$ git -C /home/eolivelli/dev/bdp log -1 --format='%h %ci %s' 0c77b67
0c77b67c4e2 2026-09-23 12:03:41 -0500 Merge pull request #21799 from riptano/6.9.26-revert
$ git -C /home/eolivelli/dev/bdp for-each-ref --format='%(refname:short) %(taggerdate:iso)' refs/tags/6.9.26
6.9.26 2026-10-05 17:07:33 +0000
$ git -C /home/eolivelli/dev/bdp diff --stat fc0a495 0c77b67 | tail -1
 168 files changed, 732 insertions(+), 2575 deletions(-)
```

Which commit each citation rests on (review fix). Every `bdp/` citation of DSE 6.9.26 is read from the working tree of the `bdp/` clone, which is commit `0c77b67`; none is read from the full clone's tag `6.9.26` (`fc0a495`), which was used only for the comparison below. Every `bdp@6.8.65:` citation is read from the tag `6.8.65` of the full clone with `git show` or `git grep`. The statement "`Gossiper.java` and `GossipVerbs.java` are byte-identical in the two tags" (Q59.4 (c)) was checked by comparing the output of `git show` for the tag 6.8.65 with the file in `bdp/` (commit `0c77b67`) with `cmp`, which printed "identical" for both; it does not rest on `fc0a495`. The `bdp/` working tree has no change in the paths I cite. The files that differ between `0c77b67` and `fc0a495` and that this answer also cites are `StreamSession.java` (changes before and after the cited line 259; the line cited is the one in `0c77b67`), `NodeProbe.java` (hunks at the lines 1847 and 1849 only, shown below; the cited lines 1306-1308 are not among them), `MessagingService.java` (hunks at the lines 1243 and 1245 only, shown below, the result type of `reloadSslCertificates`), `build.properties` (cited at line 169 for the SnakeYAML version), `bin/dse-client-tool` (searched in Q59.2 row 6), `dse-db/conf/jvm-dependent.sh` (searched in Q59.2 row 6) and `gradle/dependencies.gradle`; every line cited from them is read in `0c77b67`. In `build.properties` the later commit adds a 6-line copyright header at the top, two lines for the jansi library, a comment line, and new values for the Hadoop, py4j and Spark versions; the declaration of SnakeYAML is the same, `snakeyamlVersion` with the value 2.0, at line 169 in `0c77b67` and at line 178 in `fc0a495`. In `bin/dse-client-tool` and in `dse-db/conf/jvm-dependent.sh` the only change is a 5-line copyright header at the top, and in `gradle/dependencies.gradle` an 8-line header; neither text mentions a port (a search of the diff for the two port names finds nothing), so the searched content is the same in both commits. The gossip, versions-map, port and configuration chain (`Gossiper`, `GossipVerbs`, `StorageService`, `ProtocolVersion`, `net/async`, `Config`, `DatabaseDescriptor`, `PropertyConfiguration`) is not in the list. Commands run, output as printed (the file names are shortened by git in the second output):
```
$ git -C bdp rev-parse --short HEAD
0c77b67
$ git -C bdp status --porcelain -- dse-db/src dse-core/src bin dse-db/conf build.properties dse-db/build.gradle gradle/dependencies.gradle
$ git -C /home/eolivelli/dev/bdp diff --stat 0c77b67 fc0a495 -- dse-db/src dse-core/src bin dse-db/conf build.properties dse-db/build.gradle gradle/dependencies.gradle
 bin/dse-client-tool                                |   5 +
 build.properties                                   |  15 +-
 .../bdp/cassandra/audit/DseAuditableEventType.java |   8 +-
 .../audit/logcodes/CodeMappingService.java         |   6 +-
 .../cassandra/audit/logcodes/LogCodeConverter.java |   6 +-
 .../bdp/cassandra/cql3/BaseQueryOperation.java     |   7 +-
 .../bdp/cassandra/cql3/DseQueryHandler.java        |   6 +-
 dse-core/src/main/resources/logcodes.yaml          |   6 +-
 .../audit/logcodes/CodeMappingServiceTest.java     |   6 +-
 .../audit/logcodes/LogCodeConverterTest.java       |   6 +-
 .../db/audit/RowsReturnedCountQueryAuditTest.java  |   6 +-
 .../bdp/logback/LogbackConsoleConfigTest.java      | 267 ++++++++++++++++++++
 .../reporting/unit/StubMessagingServiceMBean.java  |   2 +-
 .../bdp/util/schema/CqlKeyspaceManagerTest.java    |   7 +-
 .../cassandra/db/filter/LargeRowFilterTest.java    |   7 +
 dse-db/conf/jvm-dependent.sh                       |   5 +
 .../com/datastax/bdp/db/audit/AuditLogger.java     |   8 +-
 .../datastax/bdp/db/audit/AuditLoggingOptions.java |   6 +-
 .../com/datastax/bdp/db/audit/AuditableEvent.java  |   8 +-
 .../com/datastax/bdp/db/audit/IAuditLogger.java    |   8 +-
 .../destinations/BackupDestinationMetadata.java    |   7 +-
 .../bdp/db/backups/destinations/S3BlobStore.java   |   7 +-
 .../backups/destinations/S3BlobStoreFactory.java   |   7 +-
 .../destinations/S3DestinationSettings.java        |   7 +-
 .../db/backups/executor/tasks/BackupArtifact.java  |  44 +++-
 .../db/backups/executor/tasks/BackupArtifacts.java |  32 ++-
 .../bdp/db/backups/executor/tasks/BackupTask.java  |  41 ++-
 .../statements/CreateBackupStoreStatement.java     |   7 +-
 .../statements/ListBackupStoresStatement.java      |   7 +-
 .../cassandra/config/BackupServiceConfig.java      |   7 +-
 .../apache/cassandra/io/sstable/SSTableLoader.java | 279 ++++++++++++++++++++-
 .../org/apache/cassandra/net/MessagingService.java |   5 +-
 .../cassandra/net/MessagingServiceMBean.java       |  10 +-
 .../org/apache/cassandra/security/SSLFactory.java  |  42 +++-
 .../cassandra/streaming/StreamCoordinator.java     |  14 +-
 .../cassandra/streaming/StreamParameters.java      |  18 +-
 .../org/apache/cassandra/streaming/StreamPlan.java |  13 +
 .../apache/cassandra/streaming/StreamSession.java  |  29 +++
 .../streaming/messages/OutgoingFileMessage.java    | 154 +++++++++++-
 .../streaming/messages/StreamInitMessage.java      |   3 +-
 .../org/apache/cassandra/tools/BulkLoader.java     |   3 +-
 .../org/apache/cassandra/tools/LoaderOptions.java  |  10 +
 .../java/org/apache/cassandra/tools/NodeProbe.java |   4 +-
 .../cassandra/tools/ReloadSslCertificates.java     |   5 +-
 .../stress/settings/SettingsTransport.java         |   5 +-
 .../stress/settings/SettingsTransportTest.java     |  21 +-
 gradle/dependencies.gradle                         |   8 +
 47 files changed, 1075 insertions(+), 109 deletions(-)
```
The first status command printed nothing: the `bdp/` working tree equals `0c77b67` for those paths. The jar `bdp/dse-db/lib/snakeyaml-2.0.jar` that I disassembled for Q59.3 is a build output and not part of `0c77b67`: it is ignored by `bdp/dse-db/.gitignore:63` (the pattern for jars under `lib/`), and `git -C bdp ls-tree -r 0c77b67 --name-only` filtered for the name `snakeyaml` finds no file (count 0). The SnakeYAML version 2.0 itself is declared in `bdp/build.properties:169`, which is in `0c77b67`.

Second check (the other paths that Q59.2 row 6 cites), commands run and output as printed, then the hunk headers of the two files named above (git prints after each header the text of the class declaration that contains the hunk; I cut that text, because the answer carries no DSE code, and kept the line numbers):
```
$ git -C bdp status --porcelain -- resources/cassandra/conf resources/dse/conf resources/dse-multi-instance dse-db/tools/metadata/nodefiles.py .gitignore dse-db/.gitignore
$ git -C /home/eolivelli/dev/bdp diff --stat 0c77b67 fc0a495 -- resources/cassandra/conf resources/dse/conf resources/dse-multi-instance dse-db/tools/metadata/nodefiles.py .gitignore dse-db/.gitignore
 .gitignore                           |  1 +
 resources/cassandra/conf/logback.xml | 14 +++++++-------
 2 files changed, 8 insertions(+), 7 deletions(-)
$ git -C /home/eolivelli/dev/bdp diff -U0 0c77b67 fc0a495 -- dse-db/src/java/org/apache/cassandra/net/MessagingService.java | grep '^@@'
@@ -1243 +1243 @@
@@ -1245 +1245,2 @@
$ git -C /home/eolivelli/dev/bdp diff -U0 0c77b67 fc0a495 -- dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java | grep '^@@'
@@ -1847 +1847 @@
@@ -1849 +1849 @@
```
The status command printed nothing, so those paths of the `bdp/` working tree equal `0c77b67`, for the tracked files. The stat shows that, of those paths, `fc0a495` differs from `0c77b67` in `.gitignore` (one added line, at line 135, for a folder named `.bob`; lines 15 and 16, which row 6 cites, are unchanged) and in `resources/cassandra/conf/logback.xml` (not cited, and the diff names no port). Files cited in row 6 that are ignored by git, and so are not part of `0c77b67` (they are present in the `bdp/` working tree and not tracked): `bdp/resources/cassandra/conf/jvm-server.options` (the lines 87 and 90 quoted in row 6), the other `bdp/resources/cassandra/conf/jvm*.options` files, and `bdp/resources/cassandra/conf/jvm-dependent.sh`, by `bdp/.gitignore:15` and `bdp/.gitignore:16`; a listing of the tree of `0c77b67` has no file `resources/cassandra/conf/jvm*` (count 0). `bdp/resources/cassandra/conf/cassandra.yaml` and `cassandra-env.sh` are tracked and in `0c77b67`. The tracked files that row 6 cites in `bdp/dse-db/conf`, `bdp/bin`, `bdp/resources/dse/conf` and `bdp/resources/dse-multi-instance` are in `0c77b67`.


---

### Q59.1 — Where the code is

Output of Q59's block, run from the repository root as written, except that the two reads of DSE 6.8.65 and the tag read of 6.9.26 use `git -C /home/eolivelli/dev/bdp` (approved deviation); the first line is from `git -C bdp` (commit `0c77b67`), the second is the tag `6.8.65` and the third is the tag `6.9.26`, both in the full clone:
```
0c77b67
4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5
fc0a495d65948f6d9cf0c06a39645fbf8dd45555
== Node configuration:
bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:726:Node configuration:
6.8.65:dse-db/src/java/org/apache/cassandra/config/Config.java:716:Node configuration:
== Starting Messaging Service on
bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:142:Starting Messaging Service on
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:138:Starting Messaging Service on
== Listening on storage port
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:594:Listening on storage port
== Creating messaging pool to
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1155:Creating messaging pool to
6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1107:Creating messaging pool to
== Unable to connect to
bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:120:Unable to connect to
bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:124:Unable to connect to
bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:183:Unable to connect to
bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:189:Unable to connect to
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:423:Unable to connect to
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:509:Unable to connect to
6.8.65:dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:120:Unable to connect to
6.8.65:dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:124:Unable to connect to
6.8.65:dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:183:Unable to connect to
6.8.65:dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:189:Unable to connect to
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:423:Unable to connect to
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:482:Unable to connect to
== Failed to receive echo reply
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1282:Failed to receive echo reply
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1282:Failed to receive echo reply
== due to dead state
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1368:due to dead state
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1368:due to dead state
== Clearing interval times
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1201:Clearing interval times
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1201:Clearing interval times
== Fetching property
bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:156:Fetching property
6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:156:Fetching property
== cassandra.storage_port
== cassandra.ssl_storage_port
== getStoragePort
bdp/dse-db/src/java/com/datastax/bdp/db/nodes/NodeInfo.java:205:getStoragePort
bdp/dse-db/src/java/com/datastax/bdp/db/nodes/NodeInfo.java:219:getStoragePort
bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:947:getStoragePort
bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodeSystemView.java:54:getStoragePort
bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodeSystemView.java:56:getStoragePort
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2186:getStoragePort
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:586:getStoragePort
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1218:getStoragePort
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225:getStoragePort
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1223:getStoragePort
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/NodeInfo.java:205:getStoragePort
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/NodeInfo.java:219:getStoragePort
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:947:getStoragePort
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodeSystemView.java:54:getStoragePort
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodeSystemView.java:56:getStoragePort
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2179:getStoragePort
6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1169:getStoragePort
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1223:getStoragePort
== getSSLStoragePort
bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:948:getSSLStoragePort
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2191:getSSLStoragePort
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:575:getSSLStoragePort
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225:getSSLStoragePort
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1224:getSSLStoragePort
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:948:getSSLStoragePort
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2184:getSSLStoragePort
6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1169:getSSLStoragePort
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1224:getSSLStoragePort
== PropertyConfiguration
bdp/dse-core/src/main/java/com/datastax/bdp/insights/reporting/CompactionInformationReporter.java:14:PropertyConfiguration
bdp/dse-core/src/main/java/com/datastax/bdp/insights/reporting/CompactionInformationReporter.java:46:PropertyConfiguration
bdp/dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:88:PropertyConfiguration
bdp/dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:200:PropertyConfiguration
bdp/dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:838:PropertyConfiguration
bdp/dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:839:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:26:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:49:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:50:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:92:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/audit/IAuditLogger.java:16:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/audit/IAuditLogger.java:154:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/BackupService.java:48:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/BackupService.java:87:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/destinations/GoogleCloudBlobStore.java:54:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/destinations/GoogleCloudBlobStore.java:302:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/destinations/GoogleCloudBlobStore.java:454:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/executor/retry/BackOffStrategy.java:11:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/executor/retry/BackOffStrategy.java:16:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/executor/retry/BackOffStrategy.java:19:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/executor/tasks/CleaningTask.java:29:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/backups/executor/tasks/CleaningTask.java:50:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/index/IndexGuardrail.java:13:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/index/IndexGuardrail.java:21:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ContinuousValidationProposer.java:17:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ContinuousValidationProposer.java:37:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncHelpers.java:16:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncHelpers.java:57:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:21:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:36:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:37:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:38:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:41:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:92:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:95:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/SegmentState.java:10:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/SegmentState.java:50:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/SegmentState.java:60:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationExecutor.java:24:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationExecutor.java:61:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationLifecycle.java:11:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationLifecycle.java:32:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:18:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:39:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductType.java:7:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductType.java:32:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:12:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:32:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:33:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:34:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:35:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/schema/forwarding/SchemaLeaderManager.java:18:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/schema/forwarding/SchemaLeaderManager.java:70:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/schema/forwarding/SchemaLeaderManager.java:76:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:15:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:19:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:20:PropertyConfiguration
bdp/dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:21:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:43:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:205:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:219:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:233:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:247:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:308:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/CassandraRoleManager.java:42:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/CassandraRoleManager.java:121:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/CassandraRoleManager.java:498:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/user/UserRolesAndPermissions.java:17:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/user/UserRolesAndPermissions.java:42:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/auth/user/UserRolesAndPermissions.java:44:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:39:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:75:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:76:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:77:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:78:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:79:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:83:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:85:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cache/ChunkCache.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cache/ChunkCache.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cache/ChunkCacheImpl.java:48:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cache/ChunkCacheImpl.java:87:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:24:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:63:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:69:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:71:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:56:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:76:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:91:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:98:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:104:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:114:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:115:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:116:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:119:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:120:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:122:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:123:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:139:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:140:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:141:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:142:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:153:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:154:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:281:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:282:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:283:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:284:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:286:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:71:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:74:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:77:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:50:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:70:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:72:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:37:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:67:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:71:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:73:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:78:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:79:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:82:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:84:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:86:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:88:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:90:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:97:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:37:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:187:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:189:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:190:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:647:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:648:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:689:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1217:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1218:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1340:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1554:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1565:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1786:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2116:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2121:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2126:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2151:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2152:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2167:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2174:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2213:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2704:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2878:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3640:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3668:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3719:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3804:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/GuardrailsConfig.java:201:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/GuardrailsConfig.java:207:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:18:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:19:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:21:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:23:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:25:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:61:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cql3/functions/UDFExecutorService.java:25:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cql3/functions/UDFExecutorService.java:35:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cql3/functions/UDFQuotaState.java:14:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cql3/functions/UDFQuotaState.java:29:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cql3/functions/UDFunction.java:31:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/cql3/functions/UDFunction.java:427:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/ConsistencyLevel.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/ConsistencyLevel.java:59:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/CounterMutation.java:44:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/CounterMutation.java:102:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/DiskBoundaryManager.java:30:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/DiskBoundaryManager.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/ExpirationDateOverflowHandling.java:28:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/ExpirationDateOverflowHandling.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/ExpirationDateOverflowHandling.java:52:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/Keyspace.java:39:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/Keyspace.java:78:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/Mutation.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/Mutation.java:94:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/RangeTombstoneList.java:27:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/RangeTombstoneList.java:65:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/StorageHook.java:21:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/StorageHook.java:35:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLog.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLog.java:116:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:70:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:75:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:405:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:535:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionController.java:23:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionController.java:51:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionLogger.java:42:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionLogger.java:362:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionManager.java:81:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionManager.java:156:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionManager.java:169:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionTask.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionTask.java:71:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/CompactionTask.java:75:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/LeveledCompactionStrategy.java:36:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/LeveledCompactionStrategy.java:55:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:18:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:43:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:51:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:55:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:59:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:64:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:26:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:71:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:90:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:111:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:128:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:135:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:142:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:155:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:20:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:39:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:44:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:45:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/Environment.java:13:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/StaticController.java:14:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/compaction/unified/StaticController.java:30:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/marshal/CollectionType.java:25:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/marshal/CollectionType.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/marshal/CollectionType.java:49:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/memtable/Memtable.java:149:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/monitoring/Monitor.java:21:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/monitoring/Monitor.java:27:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/monitoring/MonitoringTask.java:31:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/monitoring/MonitoringTask.java:53:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/monitoring/MonitoringTask.java:61:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:122:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/TableViews.java:28:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/TableViews.java:56:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/View.java:24:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/View.java:261:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewFeature.java:13:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewFeature.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewFeature.java:68:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewManager.java:37:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewManager.java:69:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewManager.java:73:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:8:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:50:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:53:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:56:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/dht/StreamingOptions.java:15:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/dht/StreamingOptions.java:540:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:36:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:68:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:70:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:105:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:429:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:50:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:100:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:545:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2022:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2231:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2236:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2238:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2240:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/hints/Hint.java:30:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/hints/Hint.java:68:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/hints/HintsBufferPool.java:26:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/hints/HintsBufferPool.java:39:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/hints/HintsService.java:45:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/hints/HintsService.java:71:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/index/SecondaryIndexManager.java:46:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/index/SecondaryIndexManager.java:126:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/index/SecondaryIndexManager.java:1124:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/index/internal/CassandraIndex.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/index/internal/CassandraIndex.java:86:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/index/sai/plan/IndexSearchProcessor.java:19:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/index/sai/plan/IndexSearchProcessor.java:27:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/Descriptor.java:35:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/Descriptor.java:103:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/SSTable.java:34:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/SSTable.java:66:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/SSTableRewriter.java:36:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/SSTableRewriter.java:68:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableFormat.java:22:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableFormat.java:31:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableReader.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableReader.java:145:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/IndexSummaryBuilder.java:30:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/IndexSummaryBuilder.java:48:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/AsynchronousChannelProxy.java:51:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/AsynchronousChannelProxy.java:65:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/BufferedDataOutputStreamPlus.java:34:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/BufferedDataOutputStreamPlus.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DataOutputBuffer.java:30:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DataOutputBuffer.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DataOutputBuffer.java:52:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DataOutputStreamPlus.java:26:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DataOutputStreamPlus.java:53:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DiskOptimizationStrategy.java:25:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DiskOptimizationStrategy.java:34:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/DiskOptimizationStrategy.java:35:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:43:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:693:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:694:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:876:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:53:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:59:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:60:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/Rebufferer.java:45:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/io/util/Rebufferer.java:121:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/locator/DynamicEndpointSnitch.java:40:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/locator/DynamicEndpointSnitch.java:62:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java:28:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java:46:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/locator/SnitchProperties.java:24:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/locator/SnitchProperties.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundLargeMessageHandler.java:35:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundLargeMessageHandler.java:51:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundMessageHandler.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundMessageHandler.java:70:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:49:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:77:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:48:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:106:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:115:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:116:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingPool.java:37:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingPool.java:53:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingPool.java:54:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/interceptors/AbstractInterceptor.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/interceptors/AbstractInterceptor.java:244:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/interceptors/AbstractInterceptor.java:249:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/interceptors/Interceptors.java:32:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/net/interceptors/Interceptors.java:62:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:56:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:125:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:132:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:139:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:145:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/repair/messages/RepairVerbs.java:30:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/repair/messages/RepairVerbs.java:59:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:28:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:70:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:74:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:86:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:39:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:61:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:37:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:153:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:154:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:38:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:59:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:60:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:39:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:72:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:73:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:85:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:15:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:43:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:44:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:45:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:46:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:51:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:91:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:92:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/SpeculativeRetryParam.java:29:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/schema/SpeculativeRetryParam.java:56:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/security/SSLFactory.java:62:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/security/SSLFactory.java:77:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/serializers/DecimalSerializer.java:20:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/serializers/DecimalSerializer.java:29:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/ActiveRepairService.java:43:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/ActiveRepairService.java:151:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/ActiveRepairService.java:156:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:59:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:183:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:396:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:401:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:648:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:651:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:788:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:795:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/ClientState.java:32:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/ClientState.java:62:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/LoadBroadcaster.java:26:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/LoadBroadcaster.java:36:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:55:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:160:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:490:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:512:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:587:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:607:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:125:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:279:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:457:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:487:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:490:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:491:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:777:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:814:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:883:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:950:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1009:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1082:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1106:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1161:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1536:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2287:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/disk/usage/DiskUsageMonitor.java:35:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/disk/usage/DiskUsageMonitor.java:53:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/paxos/PaxosState.java:30:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/service/paxos/PaxosState.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamHook.java:21:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamHook.java:38:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamReceiveTaskConfiguration.java:9:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamReceiveTaskConfiguration.java:57:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamReceiveTaskConfiguration.java:58:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/async/StreamingMessageSender.java:51:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/async/StreamingMessageSender.java:93:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/streaming/async/StreamingMessageSender.java:94:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java:69:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java:120:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/tracing/TraceStateImpl.java:32:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/tracing/TraceStateImpl.java:52:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/tracing/Tracing.java:37:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/tracing/Tracing.java:115:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/transport/CBUtil.java:28:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/transport/CBUtil.java:45:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/transport/Frame.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/transport/Frame.java:52:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/Clock.java:23:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/Clock.java:47:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:52:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:80:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:104:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:306:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:308:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:340:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:60:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:127:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:216:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:230:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:237:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:257:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:268:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:280:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:282:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:284:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:292:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JVMStabilityInspector.java:37:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/JVMStabilityInspector.java:184:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/MapsFactory.java:9:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/MapsFactory.java:19:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/SetsFactory.java:15:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/SetsFactory.java:20:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/SyncUtil.java:38:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/SyncUtil.java:51:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/btree/BTree.java:31:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/btree/BTree.java:64:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/concurrent/Ref.java:38:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/concurrent/Ref.java:86:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/concurrent/Ref.java:370:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/flow/Flow.java:55:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/flow/Flow.java:112:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:17:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:29:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:35:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:41:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:46:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/obs/OffHeapBitSet.java:26:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/obs/OffHeapBitSet.java:44:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/ApolloTime.java:13:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/ApolloTime.java:32:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/ApolloTime.java:33:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:25:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:60:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:62:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:64:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:69:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:71:PropertyConfiguration
bdp/dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:72:PropertyConfiguration
bdp/dse-search/src/main/java/com/datastax/bdp/search/solr/dht/ShardRouterConstants.java:9:PropertyConfiguration
bdp/dse-search/src/main/java/com/datastax/bdp/search/solr/dht/ShardRouterConstants.java:29:PropertyConfiguration
bdp/dse-search/src/main/java/com/datastax/bdp/search/solr/dht/ShardRouterConstants.java:35:PropertyConfiguration
6.8.65:dse-core/src/main/java/com/datastax/bdp/insights/reporting/CompactionInformationReporter.java:14:PropertyConfiguration
6.8.65:dse-core/src/main/java/com/datastax/bdp/insights/reporting/CompactionInformationReporter.java:46:PropertyConfiguration
6.8.65:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:88:PropertyConfiguration
6.8.65:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:200:PropertyConfiguration
6.8.65:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:838:PropertyConfiguration
6.8.65:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:839:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:26:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:49:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:50:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/audit/AuditLogger.java:92:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/audit/IAuditLogger.java:16:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/audit/IAuditLogger.java:134:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/BackupService.java:48:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/BackupService.java:87:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/destinations/GoogleCloudBlobStore.java:53:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/destinations/GoogleCloudBlobStore.java:411:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/executor/retry/BackOffStrategy.java:11:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/executor/retry/BackOffStrategy.java:16:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/executor/retry/BackOffStrategy.java:19:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/executor/tasks/CleaningTask.java:29:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/executor/tasks/CleaningTask.java:50:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/index/IndexGuardrail.java:13:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/index/IndexGuardrail.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/ContinuousValidationProposer.java:17:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/ContinuousValidationProposer.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncHelpers.java:16:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncHelpers.java:57:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:36:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncMaintenanceTasks.java:38:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:92:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:95:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/SegmentState.java:10:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/SegmentState.java:50:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/SegmentState.java:60:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationExecutor.java:24:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationExecutor.java:61:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationLifecycle.java:11:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationLifecycle.java:32:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/tries/MemtableTrie.java:18:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/tries/MemtableTrie.java:51:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:18:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/util/ProductType.java:7:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/util/ProductType.java:32:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:12:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:32:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:34:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/db/utils/leaks/detection/LeaksDetectionParams.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/schema/forwarding/SchemaLeaderManager.java:18:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/schema/forwarding/SchemaLeaderManager.java:70:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/schema/forwarding/SchemaLeaderManager.java:76:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:15:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:19:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:20:PropertyConfiguration
6.8.65:dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:43:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:205:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:219:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:233:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:247:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/AuthCache.java:308:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/CassandraRoleManager.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/CassandraRoleManager.java:121:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/CassandraRoleManager.java:136:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/CassandraRoleManager.java:496:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/user/UserRolesAndPermissions.java:17:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/user/UserRolesAndPermissions.java:42:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/auth/user/UserRolesAndPermissions.java:44:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:75:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:76:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:77:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:78:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:79:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:83:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:85:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cache/ChunkCache.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cache/ChunkCache.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cache/ChunkCacheImpl.java:45:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cache/ChunkCacheImpl.java:84:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:24:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:63:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:69:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/DefaultTPCBackpressureController.java:71:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:56:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:76:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:91:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:98:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:104:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:114:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:115:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:116:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:119:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:120:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:122:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:123:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:139:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:140:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:141:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:142:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:153:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:154:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:281:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:282:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:283:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:284:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/EpollTPCEventLoopGroup.java:286:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:71:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:74:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/IOScheduler.java:77:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:50:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:70:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/ParkedThreadsMonitor.java:72:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:67:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:71:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:73:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:78:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:79:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:82:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:84:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:86:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:88:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:90:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/concurrent/TPC.java:97:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:185:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:187:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:188:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:645:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:646:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:687:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1210:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1211:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1333:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1547:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1558:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1779:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2109:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2114:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2119:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2144:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2145:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2160:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2167:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2206:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2697:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2871:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3627:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3655:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3706:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:3787:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/GuardrailsConfig.java:199:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/GuardrailsConfig.java:205:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:18:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:19:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:23:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:25:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:61:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cql3/functions/UDFExecutorService.java:25:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cql3/functions/UDFExecutorService.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cql3/functions/UDFQuotaState.java:14:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cql3/functions/UDFQuotaState.java:29:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cql3/functions/UDFunction.java:31:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/cql3/functions/UDFunction.java:427:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/ConsistencyLevel.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/ConsistencyLevel.java:59:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/CounterMutation.java:44:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/CounterMutation.java:102:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/DiskBoundaryManager.java:30:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/DiskBoundaryManager.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/ExpirationDateOverflowHandling.java:28:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/ExpirationDateOverflowHandling.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/ExpirationDateOverflowHandling.java:52:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/Keyspace.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/Keyspace.java:77:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/Memtable.java:132:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/Mutation.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/Mutation.java:94:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/RangeTombstoneList.java:27:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/RangeTombstoneList.java:65:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/StorageHook.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/StorageHook.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLog.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLog.java:116:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:70:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:75:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:405:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:535:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionController.java:23:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionController.java:51:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionLogger.java:42:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionLogger.java:362:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionManager.java:81:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionManager.java:156:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionManager.java:169:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionTask.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionTask.java:71:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionTask.java:75:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/LeveledCompactionStrategy.java:36:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/LeveledCompactionStrategy.java:55:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:18:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:43:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:51:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:55:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:59:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/AdaptiveController.java:64:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:26:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:71:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:90:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:111:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:128:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:135:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:142:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Controller.java:155:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:20:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:44:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/CostsCalculator.java:45:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/Environment.java:13:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/StaticController.java:14:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/unified/StaticController.java:30:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/marshal/CollectionType.java:25:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/marshal/CollectionType.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/marshal/CollectionType.java:49:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/monitoring/Monitor.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/monitoring/Monitor.java:27:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/monitoring/MonitoringTask.java:31:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/monitoring/MonitoringTask.java:53:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/monitoring/MonitoringTask.java:61:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:122:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/TableViews.java:28:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/TableViews.java:56:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/View.java:24:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/View.java:260:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/ViewFeature.java:13:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/ViewFeature.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/ViewFeature.java:68:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/ViewManager.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/ViewManager.java:69:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/db/view/ViewManager.java:73:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:8:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:50:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:53:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/dht/RepairRangeStreamer.java:56:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/dht/StreamingOptions.java:15:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/dht/StreamingOptions.java:540:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:36:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:68:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:70:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:105:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:429:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:50:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:100:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:545:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2022:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2231:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2236:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2238:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2240:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/hints/Hint.java:30:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/hints/Hint.java:68:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/hints/HintsBufferPool.java:26:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/hints/HintsBufferPool.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/hints/HintsService.java:45:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/hints/HintsService.java:71:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/SecondaryIndexManager.java:46:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/SecondaryIndexManager.java:125:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/SecondaryIndexManager.java:1119:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/internal/CassandraIndex.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/internal/CassandraIndex.java:84:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/ColumnContext.java:44:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/ColumnContext.java:92:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/StorageAttachedIndex.java:42:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/StorageAttachedIndex.java:102:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/disk/SSTableIndexWriter.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/disk/SSTableIndexWriter.java:48:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/disk/SSTableIndexWriter.java:50:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/plan/IndexSearchProcessor.java:19:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/plan/IndexSearchProcessor.java:27:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/utils/RangeIntersectionIterator.java:20:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/utils/RangeIntersectionIterator.java:38:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/SSTable.java:34:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/SSTable.java:66:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/SSTableRewriter.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/SSTableRewriter.java:64:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableFormat.java:22:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableFormat.java:31:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableReader.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableReader.java:145:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/big/IndexSummaryBuilder.java:30:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/big/IndexSummaryBuilder.java:48:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/AsynchronousChannelProxy.java:51:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/AsynchronousChannelProxy.java:65:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/BufferedDataOutputStreamPlus.java:34:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/BufferedDataOutputStreamPlus.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DataOutputBuffer.java:30:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DataOutputBuffer.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DataOutputBuffer.java:52:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DataOutputStreamPlus.java:26:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DataOutputStreamPlus.java:53:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DiskOptimizationStrategy.java:25:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DiskOptimizationStrategy.java:34:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/DiskOptimizationStrategy.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:42:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:692:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:693:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/FileUtils.java:875:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:53:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:59:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/PrefetchingRebufferer.java:60:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/Rebufferer.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/io/util/Rebufferer.java:117:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/locator/DynamicEndpointSnitch.java:40:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/locator/DynamicEndpointSnitch.java:62:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java:28:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java:46:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/locator/SnitchProperties.java:24:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/locator/SnitchProperties.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/metrics/TableMetrics.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/metrics/TableMetrics.java:67:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/metrics/TableMetrics.java:70:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/InboundLargeMessageHandler.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/InboundLargeMessageHandler.java:51:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/InboundMessageHandler.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/InboundMessageHandler.java:70:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:48:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:75:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:48:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:106:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:115:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:116:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingPool.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingPool.java:53:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingPool.java:54:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/interceptors/AbstractInterceptor.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/interceptors/AbstractInterceptor.java:244:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/interceptors/AbstractInterceptor.java:249:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/interceptors/Interceptors.java:32:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/net/interceptors/Interceptors.java:62:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:56:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:124:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:131:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:138:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/repair/consistent/LocalSessions.java:144:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/repair/messages/RepairVerbs.java:30:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/repair/messages/RepairVerbs.java:59:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:28:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:70:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:74:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/CompactionParams.java:86:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:61:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:153:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:154:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:38:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:59:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:60:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:39:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:72:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:73:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:85:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:15:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:43:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:44:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:45:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:46:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/PullRequestScheduler.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:45:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:85:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:86:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/SpeculativeRetryParam.java:29:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/schema/SpeculativeRetryParam.java:56:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/security/SSLFactory.java:62:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/security/SSLFactory.java:77:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/serializers/DecimalSerializer.java:20:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/serializers/DecimalSerializer.java:29:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/ActiveRepairService.java:43:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/ActiveRepairService.java:151:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/ActiveRepairService.java:156:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:59:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:183:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:396:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:401:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:648:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:651:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:788:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:795:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/ClientState.java:32:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/ClientState.java:62:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/LoadBroadcaster.java:26:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/LoadBroadcaster.java:36:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:55:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:160:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:488:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:510:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:585:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:605:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:1154:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:125:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:279:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:457:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:487:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:490:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:491:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:777:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:814:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:883:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:950:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1009:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1082:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1106:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1161:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1536:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2279:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/disk/usage/DiskUsageMonitor.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/disk/usage/DiskUsageMonitor.java:53:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/paxos/PaxosState.java:30:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/service/paxos/PaxosState.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/StreamHook.java:21:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/StreamHook.java:38:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/StreamReceiveTaskConfiguration.java:9:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/StreamReceiveTaskConfiguration.java:57:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/StreamReceiveTaskConfiguration.java:58:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/async/StreamingMessageSender.java:51:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/async/StreamingMessageSender.java:93:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/streaming/async/StreamingMessageSender.java:94:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java:69:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java:119:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/tracing/TraceStateImpl.java:32:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/tracing/TraceStateImpl.java:52:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/tracing/Tracing.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/tracing/Tracing.java:109:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/transport/CBUtil.java:28:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/transport/CBUtil.java:45:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/transport/Frame.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/transport/Frame.java:52:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/Clock.java:23:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/Clock.java:47:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:48:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:76:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:87:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:289:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:291:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:323:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:59:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:123:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:210:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:224:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:231:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:251:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:262:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:274:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:276:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:278:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JMXServerUtils.java:286:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JVMStabilityInspector.java:37:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/JVMStabilityInspector.java:184:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/MapsFactory.java:9:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/MapsFactory.java:18:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/SetsFactory.java:14:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/SetsFactory.java:19:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/SyncUtil.java:38:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/SyncUtil.java:51:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/btree/BTree.java:31:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/btree/BTree.java:64:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/concurrent/Ref.java:38:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/concurrent/Ref.java:86:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/concurrent/Ref.java:370:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/flow/Flow.java:55:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/flow/Flow.java:112:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:17:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:29:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:35:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:41:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/memory/buffers/BufferPool.java:46:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/obs/OffHeapBitSet.java:26:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/obs/OffHeapBitSet.java:44:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/ApolloTime.java:13:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/ApolloTime.java:32:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/ApolloTime.java:33:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:25:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:60:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:62:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:64:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:69:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:71:PropertyConfiguration
6.8.65:dse-db/src/java/org/apache/cassandra/utils/time/HistogramReporter.java:72:PropertyConfiguration
6.8.65:dse-search/src/main/java/com/datastax/bdp/search/solr/dht/ShardRouterConstants.java:9:PropertyConfiguration
6.8.65:dse-search/src/main/java/com/datastax/bdp/search/solr/dht/ShardRouterConstants.java:29:PropertyConfiguration
6.8.65:dse-search/src/main/java/com/datastax/bdp/search/solr/dht/ShardRouterConstants.java:35:PropertyConfiguration
== DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/DseCoreClientModule.java:13:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/DseCoreClientModule.java:72:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:1480:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:44:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:63:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:37:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:39:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:68:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/InternalClientConfiguration.java:146:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/YamlClientConfiguration.java:46:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/YamlClientConfiguration.java:72:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/YamlClientConfiguration.java:275:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/config/YamlLocation.java:33:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/plugin/ThreadPoolPluginBean.java:16:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/transport/common/DseClientReloadableKeymanagerFactorySpi.java:18:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/transport/common/DseClientReloadableKeymanagerFactorySpi.java:26:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/transport/common/DseReloadableTrustManager.java:13:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/transport/common/DseReloadableTrustManager.java:53:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/transport/common/DseReloadableTrustManager.java:63:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/transport/common/DseServerReloadableKeymanagerFactorySpi.java:18:DseConfigurationLoader
bdp/dse-core/src/main/java/com/datastax/bdp/transport/common/DseServerReloadableKeymanagerFactorySpi.java:26:DseConfigurationLoader
bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:100:DseConfigurationLoader
bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:101:DseConfigurationLoader
bdp/dse-search/src/main/java/com/datastax/bdp/tools/local/LocalIndexTools.java:29:DseConfigurationLoader
bdp/dse-search/src/main/java/com/datastax/bdp/tools/local/LocalIndexTools.java:296:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/DseCoreClientModule.java:13:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/DseCoreClientModule.java:72:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:1466:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:44:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:63:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:37:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:39:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:68:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/InternalClientConfiguration.java:146:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/YamlClientConfiguration.java:46:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/YamlClientConfiguration.java:72:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/YamlClientConfiguration.java:275:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/YamlLocation.java:33:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/plugin/ThreadPoolPluginBean.java:16:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/transport/common/DseClientReloadableKeymanagerFactorySpi.java:18:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/transport/common/DseClientReloadableKeymanagerFactorySpi.java:26:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/transport/common/DseReloadableTrustManager.java:13:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/transport/common/DseReloadableTrustManager.java:53:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/transport/common/DseReloadableTrustManager.java:63:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/transport/common/DseServerReloadableKeymanagerFactorySpi.java:18:DseConfigurationLoader
6.8.65:dse-core/src/main/java/com/datastax/bdp/transport/common/DseServerReloadableKeymanagerFactorySpi.java:26:DseConfigurationLoader
6.8.65:dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:100:DseConfigurationLoader
6.8.65:dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:101:DseConfigurationLoader
6.8.65:dse-search/src/main/java/com/datastax/bdp/tools/local/LocalIndexTools.java:29:DseConfigurationLoader
6.8.65:dse-search/src/main/java/com/datastax/bdp/tools/local/LocalIndexTools.java:296:DseConfigurationLoader
== cassandra.config.loader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:43:cassandra.config.loader
bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:47:cassandra.config.loader
bdp/dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:27:cassandra.config.loader
bdp/dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:30:cassandra.config.loader
bdp/dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:31:cassandra.config.loader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:43:cassandra.config.loader
6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:47:cassandra.config.loader
6.8.65:dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:27:cassandra.config.loader
6.8.65:dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:30:cassandra.config.loader
6.8.65:dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:31:cassandra.config.loader
== updateNetVersion
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2899:updateNetVersion
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2934:updateNetVersion
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3846:updateNetVersion
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2891:updateNetVersion
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2926:updateNetVersion
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3838:updateNetVersion
== NET_VERSION
bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:33:NET_VERSION
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2123:NET_VERSION
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:872:NET_VERSION
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1211:NET_VERSION
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2898:NET_VERSION
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2943:NET_VERSION
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3844:NET_VERSION
6.8.65:dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:33:NET_VERSION
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2123:NET_VERSION
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:872:NET_VERSION
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1211:NET_VERSION
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2890:NET_VERSION
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2935:NET_VERSION
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3836:NET_VERSION
== setVersion
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529:setVersion
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868:setVersion
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:876:setVersion
bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304:setVersion
bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:544:setVersion
bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2939:setVersion
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529:setVersion
6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:820:setVersion
6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:828:setVersion
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:289:setVersion
6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:517:setVersion
6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2931:setVersion
== resetVersion
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529:resetVersion
bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:876:resetVersion
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529:resetVersion
6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:828:resetVersion
== getStateForVersionBiggerThan
bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:275:getStateForVersionBiggerThan
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1115:getStateForVersionBiggerThan
bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1554:getStateForVersionBiggerThan
6.8.65:dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:275:getStateForVersionBiggerThan
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1115:getStateForVersionBiggerThan
6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1554:getStateForVersionBiggerThan
== snakeyaml
bdp/build.properties:169:snakeyamlVersion = 2.0
bdp/demos/portfolio_manager/build.gradle:76:        include "snakeyaml-*.jar"
bdp/dse-analytics/core/build/reports/license/dependency-license.xml:851:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-analytics/core/build/reports/license/dependency-license.xml:852:    <file>snakeyaml-2.0.jar</file>
bdp/dse-analytics/core/build/reports/license/license-dependency.xml:527:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-core/build/reports/license/cassandra-dependency-license.xml:22:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-core/build/reports/license/cassandra-dependency-license.xml:23:    <file>snakeyaml-2.0.jar</file>
bdp/dse-core/build/reports/license/cassandra-license-dependency.xml:282:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-db/build.gradle:219:    compile ("org.yaml:snakeyaml:${snakeyamlVersion}") {
bdp/dse-db/build/dist/licenses/license-report.xml:107:    <dependency jar='snakeyaml-2.0.jar' group='org.yaml' module='snakeyaml' version='2.0' />
bdp/dse-db/build/reports/license/lib-dependency-license.xml:22:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-db/build/reports/license/lib-dependency-license.xml:23:    <file>snakeyaml-2.0.jar</file>
bdp/dse-db/build/reports/license/lib-license-dependency.xml:285:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-dsefs/plugin/build/reports/license/dependency-license.xml:836:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-dsefs/plugin/build/reports/license/dependency-license.xml:837:    <file>snakeyaml-2.0.jar</file>
bdp/dse-dsefs/plugin/build/reports/license/license-dependency.xml:519:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-dsefs/shell/build/reports/license/dependency-license.xml:842:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-dsefs/shell/build/reports/license/dependency-license.xml:843:    <file>snakeyaml-2.0.jar</file>
bdp/dse-dsefs/shell/build/reports/license/license-dependency.xml:516:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-graph-olap/build/reports/license/dependency-license.xml:1421:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-graph-olap/build/reports/license/dependency-license.xml:1422:    <file>snakeyaml-2.0.jar</file>
bdp/dse-graph-olap/build/reports/license/license-dependency.xml:980:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-graph-server/build/reports/license/dependency-license.xml:1291:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-graph-server/build/reports/license/dependency-license.xml:1292:    <file>snakeyaml-2.0.jar</file>
bdp/dse-graph-server/build/reports/license/license-dependency.xml:919:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-graph/build/reports/license/gremlinConsole-dependency-license.xml:14:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-graph/build/reports/license/gremlinConsole-dependency-license.xml:15:    <file>snakeyaml-2.0.jar</file>
bdp/dse-graph/build/reports/license/gremlinConsole-license-dependency.xml:395:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-graph/build/reports/license/dependency-license.xml:1335:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-graph/build/reports/license/dependency-license.xml:1336:    <file>snakeyaml-2.0.jar</file>
bdp/dse-graph/build/reports/license/license-dependency.xml:937:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/dse-spark/build/reports/license/dependency-license.xml:1215:  <dependency name='org.yaml:snakeyaml:2.0'>
bdp/dse-spark/build/reports/license/dependency-license.xml:1216:    <file>snakeyaml-2.0.jar</file>
bdp/dse-spark/build/reports/license/license-dependency.xml:807:    <dependency>snakeyaml-2.0.jar</dependency>
bdp/gradle/dependencies.gradle:257:        'org.yaml:snakeyaml': snakeyamlVersion,
bdp/build/dist/licenses/license-report.xml:152:    <dependency jar='snakeyaml-2.0.jar' group='org.yaml' module='snakeyaml' version='2.0' />
6.8.65:build.properties:157:snakeyamlVersion = 2.0
6.8.65:demos/portfolio_manager/build.gradle:76:        include "snakeyaml-*.jar"
6.8.65:dse-db/build.gradle:207:    compile ("org.yaml:snakeyaml:${snakeyamlVersion}") {
6.8.65:gradle/dependencies.gradle:257:        'org.yaml:snakeyaml': snakeyamlVersion,
```

cassandra.storage_port, 6.9.26: none
cassandra.storage_port, 6.8.65: none
cassandra.ssl_storage_port, 6.9.26: none
cassandra.ssl_storage_port, 6.8.65: none

All eight log texts are found at the expected files and lines (the expected line itself in each case); `Listening on storage port` has no line in DSE 6.8.65, as expected. The tag `6.9.26` of the full clone prints `fc0a495…`, not `0c77b67`; see the note under the header.

### Q59.2 — `storage_port` and `-Dcassandra.storage_port`

| Question | DSE 6.9.26 (in words) | file:line | DSE 6.8.65 (in words, or "same") | file:line |
|---|---|---|---|---|
| Where the listening port is set from `cassandra.storage_port`, default `storage_port` of the file, and why `Node configuration:` prints the file's value | `DatabaseDescriptor.applySimpleConfig` reads the integer system property `cassandra.storage_port` through the `PUBLIC` category of `PropertyConfiguration`, with the `storage_port` field of the already loaded `Config` object as the default, and keeps the result in its own static field `storagePort`, which `getStoragePort` returns. The category's `get` reads the system property; if it is null it returns the default, otherwise it converts the text with the integer converter (a plain integer parse). Because the category is `PUBLIC`, every read logs at DEBUG, rate-limited to one line a minute per property, a line that starts with the words `Fetching property -D`, followed by the property name, its value, the word default and an equals sign, the default and the description, where the shown value is the property if set, else the default. `Node configuration:` is written by `Config.log` from `DatabaseDescriptor.loadConfig`, right after the loader returned the `Config` object and before `applySimpleConfig` runs (daemon start: `loadConfig` then `applyAll`, which calls `applySimpleConfig` first). `Config.log` prints the fields of the `Config` object, and `applySimpleConfig` never writes back into those fields, so it prints the file value in both orders. The literal text `cassandra.storage_port` is in no Java source because the property name is built when the call runs: the constant `Config.PROPERTY_PREFIX`, whose value is `cassandra.`, is joined to the text `storage_port` in the call, so a text search for the whole name finds only the commented lines of `jvm-server.options` (row 6) | bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:645-648; bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2186-2189; bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:152-157; bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:336-343; bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:368-381; bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:412; bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:439-451; bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:235-236; bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:579-581; bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:55; bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:715-726 | same; only the line numbers differ | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:643-646; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:437-448; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:233-234; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:577-579; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:152-157; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:336-344; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:368-381; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:412; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/Config.java:55; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/Config.java:705-716 |
| The same for `ssl_storage_port` and `cassandra.ssl_storage_port` | Read on the next line of `applySimpleConfig`, the same way, into the static field `sslStoragePort` that `getSSLStoragePort` returns. Each of the two settings is read independently of the other. When both the system property and the file setting are set, the system property wins, since the category's `get` returns the default only when the property is null. The value is used for the legacy encrypted listening socket (only when internode encryption is enabled and `enable_legacy_ssl_storage_port` is on) and for dialing a peer whose version is below `DSE_697` over TLS | bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:648; bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2191-2194; bdp/dse-db/src/java/org/apache/cassandra/config/PropertyConfiguration.java:336-343; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:570-577; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1225 | Read the same way (property wins). It is used for every TLS socket and every TLS dial: the listening port of the secure socket and the dial port when the peer is to be reached over TLS are both the SSL storage port; there is no legacy flag and no version test | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:646; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2184; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:568-581; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1167-1170 |
| Where the dial port towards a peer without internode TLS is chosen, and whether anything known about the peer can change it | `getMessagingConnection` decides whether the peer is reached over TLS (`isEncryptedConnection`, from the server encryption options and the snitch) and asks the two-argument `portFor`. When the connection is not encrypted, `portFor` returns the node's own `storage_port` (the value of `getStoragePort`), whatever is known about the peer. The address comes from the peer's preferred IP in `Nodes.peers`, which changes the address only, not the port. For an encrypted connection the port also depends on the versions map (default `DSE_697` when no entry), see Q59.4; it is chosen again before each connection attempt by `OutboundMessagingConnection.maybeUpdateConnectionId`, which tests the connection's own field of encryption options, not the node's server encryption options of row 4: the field is set in the connection's constructor from the pool, and `getMessagingConnection` gives the pool the server encryption options only when `isEncryptedConnection` is true and nothing otherwise, so for an unencrypted connection the field is empty and the method does nothing. The `STORAGE_PORT` and `STORAGE_PORT_SSL` states a peer gossips are stored into its `Nodes` record only (`system.peers` columns `storage_port`, `storage_port_ssl`); no dial path reads them. Streaming and `reconnectWithNewIp` use the same `portFor` | bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1148-1155; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1209-1226; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1237-1240; bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:420-429; bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:178; bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:229; bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-459; bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingPool.java:96-103; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:692-703; bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java:259; bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:871-874; bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2907-2912 | Same result by a simpler path: a static `portFor` that returns the SSL storage port when the connection is encrypted and the node's own `storage_port` otherwise, with no versions map and no second choice before a connection attempt (there is no `maybeUpdateConnectionId` in this release). Gossiped ports are stored in the same way and not read by a dial path | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1100-1104; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1161-1170; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:650-661; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java:259; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2899-2904 |
| What `encryption: enabled (jdk)` names on a node whose `internode_encryption` is `none` | It names the TLS provider that is available in the JVM (OpenSSL when the Netty OpenSSL binding is available, else the JDK provider); it does not say that the socket uses TLS. `encryptionLogStatement` prints `disabled` only when the options object is null. In 6.9.26 the plain-or-TLS socket on `storage_port` is always created with the node's server encryption options, which are never null, even with `none` (the options object that `MessagingService.listen` gives to the socket's initializer and tests for the security level, a different object from the per-connection field that row 3 tests); the log line thus says `enabled (jdk)`, and the real state is in the later DEBUG line `Listening on storage port <x> security level <x>`, where the level is NONE when internode encryption is `none`, OPTIONAL when optional (always for `dc` and `rack`) and REQUIRED otherwise | bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:141-143; bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:261-268; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:540-543; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:585-594; bdp/dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:379-384; bdp/dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:396-399 | Different: the listener passes the encryption options only to the secure socket and null to the plain one, and the plain socket is the only one opened when the mode is `none`; so the line says `disabled` for it and `enabled (jdk)` or `enabled (openssl)` only for a TLS socket. The `Listening on storage port` line does not exist in this release | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:556-571; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:138-139; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:230-237 |
| Which `Starting Messaging Service on <x>` lines a node writes at one start, and in which order | The line is written once per call of `createInboundChannel`, before the bind. `MessagingService.listen` (with the options) opens, in this order: (1) a legacy socket on `ssl_storage_port` only if internode encryption is not `none` and `enable_legacy_ssl_storage_port` is on (this socket always requires TLS, also for `dc` and `rack`); (2) the socket on `storage_port`, always. Result: `none` (flag ignored): one line, `storage_port`. `all`, flag off: one line, `storage_port`. `all`, flag on: two lines, `ssl_storage_port` first, then `storage_port`. `dc` or `rack`, flag off: one line, `storage_port` (optional TLS); flag on: two lines, `ssl_storage_port` first. When the node also listens on its broadcast address (it differs from the listen address and the setting asks for it), the whole sequence is repeated for the broadcast address, after the sequence for the listen address. Every line prints `enabled (jdk)` (or openssl) in 6.9.26, as in the previous row | bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:545-557; bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:564-595; bdp/dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:379-403; bdp/dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:139-143 | No legacy flag. `MessagingService.listen` opens first the TLS socket on `ssl_storage_port` if the mode is not `none`, then the plain socket on `storage_port` if the mode is not `all`. Result: `none`: one line, `storage_port`, `disabled`. `all`: one line, `ssl_storage_port`, `enabled (jdk)`. `dc` or `rack`: two lines, `ssl_storage_port` (`enabled`) first, then `storage_port` (`disabled`). The broadcast-address repetition is the same | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:537-549; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:556-581; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/async/NettyFactory.java:138-139 |
| Does anything in DSE's start scripts or shipped configuration set `-Dcassandra.storage_port` or `-Dcassandra.ssl_storage_port` | None sets it. The only places that name the two properties are two comment lines (not active) in `bdp/dse-db/conf/jvm-server.options`, at `bdp/dse-db/conf/jvm-server.options:87` (ssl_storage_port) and `bdp/dse-db/conf/jvm-server.options:90` (storage_port); the file `bdp/resources/cassandra/conf/jvm-server.options` carries the same two lines at 87 and 90, but that path is excluded by line 15 of `bdp/.gitignore`, so it is not a tracked file of the repository. Files searched with a text search for `storage_port`, all in the `bdp/` working tree: every file of `bdp/bin` (`cqlsh`, `dse`, `dse-client-tool`, `dse_daemon`, `dse-env.sh`, `dse.init`, `dse.init.systemd`, `dse.in.sh`, `dserc-env.sh`, `dsetool`, `make-dse-demos.sh`, `nodetool`, `switch_snappy`); every file of `bdp/resources/dse/conf` (the tracked source folder of the DSE configuration files: `collectd.conf.tmpl`, `dse.default`, `dse.yaml`, `logback-dsefs-shell.xml`, `scribe.conf.tmpl`); in `bdp/dse-db/conf` and in `bdp/resources/cassandra/conf`, `cassandra-env.sh`, `jvm-dependent.sh` and all the `jvm*.options` files (`jvm.options`, `jvm-server.options`, `jvm-clients.options`, `jvm-dbaas-light.options`, `jvm11-server.options`, `jvm11-clients.options`, `jvm11-dbaas-light.options`); and `bdp/resources/dse-multi-instance`. The only other hit in `bdp/` outside the Java sources is `bdp/dse-db/tools/metadata/nodefiles.py:196-197`, a template of node data that holds the values `storage_port: 7000` and `storage_port_ssl: 7001`, not a JVM option. The shipped yaml files carry the file settings `storage_port: 7000` and `ssl_storage_port: 7001` (bdp/dse-db/conf/cassandra.yaml:551 and :557; bdp/dse-db/conf/cassandra-dbaas-light.yaml:554 and :560; bdp/resources/cassandra/conf/cassandra.yaml:573 and :579) | bdp/dse-db/conf/jvm-server.options:86-90; bdp/resources/cassandra/conf/jvm-server.options:86-90; bdp/.gitignore:15; bdp/dse-db/conf/cassandra.yaml:551; bdp/dse-db/conf/cassandra.yaml:557; bdp/dse-db/conf/cassandra-dbaas-light.yaml:554; bdp/dse-db/conf/cassandra-dbaas-light.yaml:560; bdp/resources/cassandra/conf/cassandra.yaml:573; bdp/resources/cassandra/conf/cassandra.yaml:579; bdp/dse-db/tools/metadata/nodefiles.py:196-197 | same: only the two commented lines of jvm-server.options (the second path is not in the tag); none elsewhere. The file settings are the same, at other lines | bdp@6.8.65:dse-db/conf/jvm-server.options:88; bdp@6.8.65:dse-db/conf/jvm-server.options:91; bdp@6.8.65:dse-db/conf/cassandra.yaml:551; bdp@6.8.65:dse-db/conf/cassandra.yaml:556; bdp@6.8.65:dse-db/conf/cassandra-dbaas-light.yaml:554; bdp@6.8.65:dse-db/conf/cassandra-dbaas-light.yaml:559; bdp@6.8.65:resources/cassandra/conf/cassandra.yaml:573; bdp@6.8.65:resources/cassandra/conf/cassandra.yaml:578 |
| Does DSE write the port it listens on anywhere a peer or a tool can read it | Yes, in two places, both written from `getStoragePort` and `getSSLStoragePort`, so with the system property's value when it is set. (1) Gossip: the local endpoint state gets `STORAGE_PORT` and `STORAGE_PORT_SSL` (the number as text) at start; a peer stores them in its record of the node (`system.peers` columns `storage_port` and `storage_port_ssl`). (2) The local record: `Nodes.persistLocalMetadata` stores both numbers in the local node record (`system.local`, columns `storage_port` and `storage_port_ssl`, which DSE maps to virtual views of `system_views`). (3) JMX: no MBean interface has a getter of either port; I searched for the two port names in every Java file under `bdp/` (outside `build/` and the test folders) whose name contains MBean or MXBean (88 files, in `dse-db`, `dse-core`, `dse-advrep`, `dse-search` and `demos`) and in the 66 files that register an MBean: no hit, except `MessagingService.java` and `StorageService.java` in their ordinary use, not as an MBean attribute. The ports are however readable through JMX in the text of path (1): the failure-detector MBean returns, for one endpoint or for all, every application state except the token list (`STORAGE_PORT` and `STORAGE_PORT_SSL` among them), and `nodetool gossipinfo` prints it (lab output: `STORAGE_PORT:11:7000` and `STORAGE_PORT_SSL:12:7001` in `docs/dse-to-cc5/collect/answers/captures/q52-6926/gossipinfo-node1.txt:18-19, 40-41`) | bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1223-1224; bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:292-300; bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2907-2912; bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3001-3006; bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:117-126; bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:191-215; bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetectorMBean.java:34-36; bdp/dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java:1306-1308; docs/dse-to-cc5/collect/answers/captures/q52-6926/gossipinfo-node1.txt:18-19, 40-41; bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:947-948; bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodeSystemView.java:53-56; bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:58-59; bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:125-140 | same, including the failure-detector path (for the tag I searched the 74 Java files whose name contains MBean or MXBean, outside `build/` and the test folders, and the 66 Java files that register an MBean: no hit in the first group, and in the second only `net/MessagingService.java` and `service/StorageService.java` in their ordinary use, as for 6.9.26) | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:117-126; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:191-216; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/FailureDetectorMBean.java:34-36; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/tools/NodeProbe.java:1300; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1223-1224; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2899-2904; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2993-2998; bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:947-948; bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodeSystemView.java:54-56 |

### Q59.3 — The YAML loader

| Question | DSE 6.9.26 (in words) | file:line | DSE 6.8.65 (in words, or "same") | file:line |
|---|---|---|---|---|
| Which class loads `cassandra.yaml`, and which YAML library and version | `DatabaseDescriptor.loadConfig` asks `ConfigurationLoader.create`, which reads the system property named by the constant `cassandra.config.loader`: when it is absent it builds `YamlConfigurationLoader`, otherwise it builds the class named. On a DSE node the start script `dse.in.sh` adds `-Dcassandra.config.loader=com.datastax.bdp.config.DseConfigurationLoader` to the JVM options unless `DSE_CONFIG_LOADER` is already set. `DseConfigurationLoader` extends `YamlConfigurationLoader`; its `loadConfig` for a URL calls the parent and then applies DSE settings to the result. The parent builds a SnakeYAML `Yaml` object over a `CustomConstructor` (a subclass of SnakeYAML's `Constructor`, root class `Config`) with a `PropertiesChecker`, and reads the file with `loadAs` into `Config`. Library: SnakeYAML, version 2.0, declared as the property `snakeyamlVersion`, value 2.0, in the root `build.properties` and used by the `dse-db` compile dependency on `org.yaml:snakeyaml` (the jar `dse-db/lib/snakeyaml-2.0.jar` found in the `bdp/` working tree is a build output, ignored by git and not part of `0c77b67`; the version is evidenced by `bdp/build.properties:169`, see the note under the header) | bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:439-442; bdp/dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:27; bdp/dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:35-40; bdp/bin/dse.in.sh:465-470; bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:37; bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:90-96; bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:95-103; bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:122-126; bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:137-141; bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:167-169; bdp/build.properties:169; bdp/dse-db/build.gradle:219; bdp/gradle/dependencies.gradle:257 | same classes and same SnakeYAML version 2.0; only the line numbers differ | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:437-440; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:27; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/ConfigurationLoader.java:35-40; bdp@6.8.65:bin/dse.in.sh:446-450; bdp@6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:37; bdp@6.8.65:dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java:90-96; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:122-125; bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:169; bdp@6.8.65:build.properties:157; bdp@6.8.65:dse-db/build.gradle:207; bdp@6.8.65:gradle/dependencies.gradle:257 |
| How an integer setting such as `storage_port` is read, including quoted values, `07000` and `0x1B62` | The setting is a plain integer field of `Config` (`storage_port`, default 7000; `ssl_storage_port`, default 7001). DSE has no code of its own for it: the typed reading is SnakeYAML's. For a property whose Java type is a primitive or boxed integer, SnakeYAML's `Constructor.ConstructScalar` (method `constructStandardJavaInstance`) does not use the text as it is: it fetches the registered construct for the integer tag and runs it on the node, whatever tag the node carries, and then converts the number to the field type. That is why a quoted value, whose node would otherwise be a string, goes through the same reading as an unquoted one (L01: `'07000'` is 3584 and `'0x1B62'` is 7010). The integer construct is `SafeConstructor.ConstructYamlInt`: it removes every underscore, takes an optional sign, then (1) the text `0` alone is zero; (2) a prefix `0b` is read in base 2; (3) a prefix `0x` in base 16; (4) any other text that starts with `0` in base 8; (5) a text with a colon as base 60 groups; (6) anything else in base 10. So `07000` in base 8 is 3584, `0x1B62` in base 16 is 7010, and `"7020"` in base 10 is 7020, as L01 showed. An empty value is refused with the message `found empty value`. These readings are in the jar (class files); the library's source is not in `bdp/`, so the steps come from the disassembly of the two classes in `snakeyaml-2.0.jar` (method `constructStandardJavaInstance` of `Constructor$ConstructScalar`, and `construct` of `SafeConstructor$ConstructYamlInt`); the cited lines for the field are in `Config.java`. The system property `-Dcassandra.storage_port` takes another path (plain base-10 parse, Q59.2) | bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:154-155; bdp/dse-db/lib/snakeyaml-2.0.jar (a build output, not in `0c77b67`; classes `org/yaml/snakeyaml/constructor/Constructor$ConstructScalar` and `org/yaml/snakeyaml/constructor/SafeConstructor$ConstructYamlInt`, read by disassembly); bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:169 | same code of DSE (the field and its default); the library is the same declared version 2.0, but its jar is not part of the tag, so its behaviour in 6.8.65 is taken from the version declaration and from L01 (same results on both releases), not from a disassembly of that release's jar | bdp@6.8.65:dse-db/src/java/org/apache/cassandra/config/Config.java:154-155; bdp@6.8.65:build.properties:157 |


### Q59.4 — Who writes DSE's versions map, and when gossip changes it

The map is the field `versions` of `MessagingService` (a non-blocking hash map, bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:112-113; 6.8.65: bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:109-110).

| Question | DSE 6.9.26 (in words) | file:line | DSE 6.8.65 (in words, or "same") | file:line |
|---|---|---|---|---|
| Every caller of `MessagingService.setVersion` and of `MessagingService.resetVersion`, and any other place that writes or removes a peer's entry in the versions map: list each, with what triggers it | `setVersion` is a plain put that logs at trace level `Setting version <x> for <x>`. Four writers in all. (1) The constructor puts the local node with `current_version`, which is `DSE_697`. (2) `InboundHandshakeHandler`, when the third handshake message arrives: it stores the version the peer announced, only after the compatible version of the local and the peer version has been checked to be the peer's own; otherwise the handshake fails and the channel closes. (3) `OutboundMessagingConnection.handleHandshakeResult`, whenever the handshake result carries a negotiated version and the connection is still being created, before the outcome is looked at: it stores the negotiated version, and for a refused handshake (no common version, `OutboundHandshakeHandler`) it stores the peer's own announced version. (4) `StorageService.updateNetVersion`, from gossip (next row). `resetVersion` has one caller, `Gossiper.removeEndpoint`, after the conviction and the removal from the live and unreachable sets; it removes the entry and never removes the local node's entry. `removeEndpoint` is reached from `Gossiper.replacedEndpoint`, from the fat-client clean-up in the gossip status check, and from `StorageService`'s helper `removeEndpoint` when its flag to notify gossip is on (callers: the one-argument overload, used at the lines 3431, 3571 and 3588; the calls with the flag off, at 1092 and 2282, do not reach gossip). No other code puts into or removes from the map (a search of all of `bdp/` for the two method names found only these) | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:142, 868-874, 876-887`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:289-304`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:540-545`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:204-216`; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2939`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:513-535, 598-606, 1050-1057`; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3605-3616`; the callers of the helper `removeEndpoint` in `StorageService`: the one-argument calls `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3431`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3571` and `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3588`, and the calls with the flag off, which do not reach gossip, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:1092` and `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2282` | Same writers and the same single remover, with older bodies: the inbound handler stores the highest version it saw, converted to a messaging version, not a version agreed with the local one (6.8.65 has no compatible-version step); the local version is `DSE_681` | `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:139, 820-826, 828-839`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:289`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:517`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2931`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529`; the callers of the helper `removeEndpoint` in the tag: the one-argument calls `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3423`, `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3563` and `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3580`, and the calls with the flag off `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:1092` and `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2274` |
| `updateNetVersion`: from which gossip callbacks it is called (`onJoin`, `onChange`, `onAlive`, `onRestart`, other), and what it stores | Called from two places only. `onChange`, in the case for the `NET_VERSION` state, and `onRestart`. `onJoin` reaches it through `onChange`, which it calls for every state of the endpoint. `onAlive`, `onDead` and `onRemove` do not call it. It reads the state's text as a decimal integer (anything else raises an assertion error), turns it into a protocol version with `fromHandshakeVersion` (below 256 is an OSS version, otherwise the value shifted right by 8 bits is a DSE version), maps that to the biggest `MessagingVersion` at or below it (`MessagingVersion.from`; an exact match when there is one), and stores that in the map. A value of 1536 therefore stores `DSE_697` and a value of 12 stores `OSS_40`. `onChange` only gets there if the state is not a status state, the endpoint has a state that is not a dead state, and the endpoint is a token-ring member; `onRestart` has none of those tests | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2850-2860 (dead-state test), 2862 (ring-member test), 2898-2899, 2934-2945, 3806-3812, 3815, 3836-3847`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-131`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:104-107` | Same; only the line numbers differ (the dead-state test and the ring-member test are at the same places) | `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2842-2852 (dead-state test), 2854 (ring-member test), 2890-2891, 2926-2937, 3798, 3828-3839` |
| (a) Does `onChange` skip `NET_VERSION` (or every state but the status states) for an endpoint in a dead state such as `hibernate` or `shutdown`? yes/no | Yes for `hibernate`, and for removing, removed and left: every state other than `STATUS` is dropped for an endpoint that has no state or is in one of those four, with the log text `Ignoring state change for dead or unknown endpoint: <x>`; only `DSE_GOSSIP_STATE` is still kept in memory. No for `shutdown`: it is not among the four dead states, so `NET_VERSION` of a peer in `shutdown` is stored (if it is a ring member). Seen in the A52 logs as the many such lines at 20:48:29.032 on node 1 | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2850-2860`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:83-84, 1392-1399` | Same | `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2842-2852`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:83-84, 1392-1399` |
| (b) Does `onRestart` store the `NET_VERSION` of the peer's previous state, at a generation change? yes/no | Yes. At a generation change the gossiper puts the new state in its map and then calls `onRestart` with the state it held before (captured before the put), so `onRestart` stores the `NET_VERSION` of the previous generation, if that state has one (a state made from the saved ring, which has only a heartbeat, has none). It does this whether or not the new state is a dead state, and before the peer is marked alive or dead. Then `onJoin` runs with the new state; through `onChange` it stores the new `NET_VERSION` only if the new state is not a dead state and the peer is a ring member. For a new state that is a dead state, the previous generation's value therefore stays in the map. If the previous state was alive, `onRestart` first calls `onDead` | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1339-1378` (previous state captured at 1343, put at 1353, `onRestart` at 1358-1361, mark alive or dead at 1363-1370, `onJoin` at 1373-1374); `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3836-3847`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1913-1936` | Same | `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1339-1378`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3828-3839` |
| (c) Within one generation, does gossip leave out of the states it sends an unchanged `NET_VERSION` once the receiver's digest advertises a version at or above it; and at a generation change, does it send the whole state? A38 Q38.03 says the first, without the generation (`getStateForVersionBiggerThan`, `Gossiper.java:1115`): confirm or correct it | Confirmed for the first part. `getStateForVersionBiggerThan` takes the endpoint and a version, no generation: it copies only the application states whose own version is above the given one, plus the heartbeat if its version is above it, and returns nothing when none qualifies. The digest of an endpoint advertises its highest version over heartbeat and all states, so a `NET_VERSION` whose version is at or below the advertised one is left out. The generation is compared before that, in `examineGossiper`: if the remote generation is higher, the node asks for everything (a request with version 0); if the remote generation is lower, it sends all of its states for that endpoint (a send with version 0); only if both generations are equal are the max versions compared, then it requests or sends the states above the other side's max. So yes, at a generation change the whole state is sent (all versions above 0), including `NET_VERSION`. Corrects A38 Q38.03 only by adding the generation step. The second path that calls the function, the acknowledgement handler, does the same with the version of the requester's digest and tests no generation itself: it relies on the requester having asked with version 0 after a generation change | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1115-1161, 1543-1560, 1563-1631` (generation tests at 1596-1603, equal-generation branch at 1605-1622); `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:268-278` | Same (`Gossiper.java` and `GossipVerbs.java` of the tag 6.8.65 are byte-identical, by `cmp`, to the files of `bdp/` at commit `0c77b67`; see the note under the header) | `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1115-1161, 1563-1631`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:268-278` |
| Does marking a peer down, convicting it (`markDead`, `convict`) or removing it change its entry in the versions map? | Marking down and convicting do not: `Gossiper.convict` only returns for a missing or not alive endpoint and otherwise calls `markDead` or the shutdown marking; `markDead` marks the state dead, moves the address from the live to the unreachable set and notifies every `onDead` listener; `StorageService.onDead` calls `MessagingService.convict`, which removes the outbound pool and closes it, and then reports the node down to its own listeners. None of these touches `versions`. `destroyConnectionPool` does not either. Removing does: `Gossiper.removeEndpoint` calls `resetVersion`, which deletes the entry, except for the local node's | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:441-461, 1319-1331, 513-535`; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3830-3834`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:533-538, 675-681, 876-887` | Same | `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:441-461, 1319-1331, 513-535`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3822-3826`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:530-535, 633-639, 828-839` |

### Q59.5 — The rest of A53's follow-up 3

Every DSE citation is a full `bdp/` path (DSE 6.9.26). Log lines of the lab are cited by full path, that is `docs/dse-to-cc5/collect/answers/captures/q52-6926/` followed by the file name, a colon and the line; they are lab evidence, not DSE evidence.

| Question | Answer (in words, DSE 6.9.26) | file:line |
|---|---|---|
| Which listener closes the outbound pool towards a peer at its generation change when the new state is a dead state (A52: node 1 towards node 5, 20:48:29.0, right after `Clearing interval times <x> due to generation change` and the `due to dead state` line, a second before `Creating messaging pool to <x>`). The A44 review inferred, from the Apache lineage, that `markDead` convicts the peer and `onDead` drops its pool, against A53 Q53.4 (which says that neither touches the pool): confirm or refute it | Confirmed in its second half and corrected in its first. The listener is `StorageService`, through its `onDead` callback. At a generation change with a dead new state, `handleMajorStateChange` calls `onRestart` on every subscriber and then `markDead`; `markDead` notifies every subscriber's `onDead`, and `StorageService.onDead` calls `MessagingService.convict`, which removes the peer's pool from `channelManagers` and closes it softly (queued messages are drained); it then reports the node down to the storage listeners. The pool is built again by `getMessagingConnection` at the next send, which logs `Creating messaging pool to <x> (connecting on <x>)`; in A52 that send came from the gossip task 1.0 s later. If the previous state of the peer was still alive, `StorageService.onRestart` calls `onDead` first and the pool is closed there; `markDead` then calls it again and finds no pool. It is not `Gossiper.convict`: that method only decides whether to call `markDead` or the shutdown marking and touches no pool; `markDead` itself touches no pool, it only notifies. No other subscriber closes the pool: the only callers of `MessagingService.convict` and `destroyConnectionPool` in all of `bdp/` are `StorageService.onDead`, three places in `Gossiper` (removal and the echo reset) and one authentication failure in `OutboundMessagingConnection`; `ReconnectableSnitchHelper.onDead` does nothing. **Correction of A53 Q53.4**: its first row says that `markDead` does not touch the pool and that the pool is kept after `Forcing conviction` and `Not marking <x> alive due to dead state`; that sentence was wrong, because `markDead` notifies `onDead` and `StorageService.onDead` closes the pool. Its second row ("the existing pool remains in `channelManagers` and keeps retrying") is wrong for the same reason, and its statement that only `destroyConnectionPool` removes a pool misses `MessagingService.convict`. Seen in A52 on node 1: `Not marking <x> alive due to dead state` and `InetAddress <x> is now DOWN` at 20:48:29.029, the three `Closing connection` lines at 20:48:29.032, `Creating messaging pool` at 20:48:30.027 | `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1339-1378` (`onRestart` 1358-1361, `markDead` at 1368), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1319-1331` (`onDead` notified at 1327-1328); `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3830-3834, 3836-3847`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:533-538, 1142-1160`; `bdp/dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:108-111`; `docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node1.txt:9803-9806, 9813, 9819-9820, 9829` |
| (i) On a node that sees a peer restart on DSE 6.9.26 (A52: node 1 for node 5, between 20:48:28.2 and 20:48:30.0): what can store a version below `DSE_697` for that peer, besides a handshake from it | Four things. (1) `StorageService.onRestart`, which at the generation change stores the `NET_VERSION` of the peer's previous generation (the state held before the new one was put); if that generation was a CC5 node, its `NET_VERSION` is 12, and 12 becomes `OSS_40`. It runs before the peer is marked alive or dead and without any dead-state or ring test, so it also runs when the new generation is a dead state. (2) `StorageService.onJoin`, through `onChange`, with the `NET_VERSION` of the new state, but only if the new state is not a dead state and the peer is a ring member; for a new state that is a dead state it stores nothing, so the value stored by (1) stays. (3) `StorageService.onChange` for a later gossiped `NET_VERSION`, under the same two conditions. (4) The outbound handshake of this node: `handleHandshakeResult` stores the negotiated version, which is the lower of the two versions, so a peer that offers a lower version lowers the entry. In every case the stored value is the biggest known `MessagingVersion` at or below the number. For A52 node 1 for node 5, the one that fits is (1): the new generation was a dead state (`Not marking <x> alive due to dead state`, 20:48:29.029), so (2) stored nothing, and the pool created at 20:48:30.027 dialled `7001` at protocol version 12, the value of the previous CC5 generation (inferred: the previous generation's `NET_VERSION` is not in the captures; its 12 is the value the CC5 nodes gossip, `docs/dse-to-cc5/collect/answers/captures/q52-6926/gossipinfo-node1.txt:79, 97, 115`). Before it, node 5's inbound handshake on node 1, established at 20:48:26.897 (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node1.txt:9796`), had stored `dse(6)`; node 1's own outbound connection then switched to `7000` at 20:48:28.168 because of that stored version (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node1.txt:9799`, bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:456) | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3836-3847, 2850-2860, 2862, 2898-2899, 2934-2945, 3806-3812`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1343, 1353, 1358-1370, 1373-1374`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:540-545`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:48, 113-131`; `docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node1.txt:9796, 9799-9800, 9805, 9829-9831` |
| (ii) On a node just restarted on DSE 6.9.26 (A52, the first rollback: node 5 for node 3, which did not restart, after node 5's start, 20:08:02.678): what can store 12 for a peer that did not restart; in particular, does an inbound handshake at 12 on `ssl_storage_port` store it | Yes, an inbound handshake at 12 stores it. On the legacy listener, which has TLS required and the same handshake handler, the first message announces version 12; `MessagingVersion.from` finds `OSS_40` for it, so the message is not refused as obsolete; the local version `DSE_697` and 12 give 12 as the compatible version (the lower of the two, because 12 is a known version), so there is no log line about a different version and the second message answers 12; when the third message announces 12 again, the compatible version equals it and the handshake code stores `OSS_40` for the address in the message. The other ways to store 12 are a gossiped `NET_VERSION` of 12 through `onChange`, `onJoin` or `onRestart` (the node would have to gossip 12, which a DSE 6.9 node does not: node 3 gossiped 1536, `docs/dse-to-cc5/collect/answers/captures/q52-6926/gossipinfo-node5.txt:75`), and an outbound handshake whose negotiated version is 12 (only if the peer's listener answers with a version below `DSE_697`). In A52 it is the inbound handshake, and node 3 did not keep 12 for node 5 from the CC5 time. All times are 2026-10-09 20:07. Node 5's inbound channel on node 3 was established at 43.901 (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node3.txt:1478`), so node 3 then held a version of at least `DSE_697` for node 5, which is why its GOSSIP connection to node 5 moved to `7000` at 43.943 (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node3.txt:1479-1480`); that connection completed its handshake at `dse(6)` at 43.997 (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node3.txt:1481-1486`), and node 5 logged the matching inbound channel from node 3 at 43.999 (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node5.txt:1829`), which stored `dse(6)` for node 3 on node 5. At 44.007 node 5's new generation reached node 3 with a dead state (`Clearing interval times <x> due to generation change`, `Clearing interval times` at 44.007 and `Not marking <x> alive due to dead state` at 44.008, `docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node3.txt:1488` and `docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node3.txt:1490`): 12 was stored for node 5 again by `onRestart`, mechanism (1) of Q59.5 (i), as the `NET_VERSION` of its previous CC5 generation (inferred: the `Setting version` trace line is not in the debug logs). Node 3's new pool to node 5, created at 44.043, therefore dialled `7001` at protocol version 12 (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node3.txt:1515-1521`, 44.043-44.093). Node 5 logged the TLS connection from node 3 at 44.100 and `Established inbound channel for peer <x>` at 44.105, which the handler writes right after storing the version; that inbound handshake at 12 replaced the `dse(6)` stored at 43.999, and 18 s later node 5's own outbound pool to node 3 logged the `because peer version is 12` line (20:08:02.678). The node had been restarted without setting a version for node 3 from the saved ring: `addSavedEndpoint` gives a state with a heartbeat only, so `onRestart` at 20:07:43.338 (`docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node5.txt:1773`, the line `Node <x> has restarted, now UP`) found no `NET_VERSION` to store | `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:196-262, 273-322` (obsolete test at 219, compatible version at 234, storing at 304, `Established inbound channel` at 320); `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:134-145`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:48, 113-131`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:566-581, 1215-1225`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1913-1936`; `docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node5.txt:1823-1829, 1835-1837, 1880-1882`; `docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node3.txt:1478-1490, 1515-1521` |
| What sets the 11 s between two echo attempts (`Failed to receive echo reply from <x>`): the constant or setting, its name and value, and how 11 s comes out of it | Two things add up. The echo request has a timeout of `request_timeout_in_ms`, default 10000 ms (shipped file 10000 too), so a lost reply is reported as failed 10 s after the send. The next attempt is made when `markAlive` is called again, and that call is in `applyStateLocally`, which runs when the peer's state arrives by gossip (the acknowledgement and second acknowledgement handlers of `GossipVerbs`), and not from the local timer directly: its test for a peer that is not alive and not in a dead state sits outside the test for a higher remote version, so it fires even when the state has not changed. The local timer is the gossip task, every `Gossiper.intervalInMillis`, 1000 ms by default (system property `cassandra.gossip_interval_ms`); it only starts a round, by sending a digest to a live peer, to an unreachable peer with a probability and sometimes to a seed, and the peer's reply carries the state. A new echo is not sent while the previous one is still in flight, so the rounds during the 10 s wait do nothing, and the next one after the failure is about 1 s later (the interval plus a round trip, inferred from the timestamps, not measured): 10 s plus 1 s is 11 s. The A52 failures on node 1 for node 5 are at 20:49:05.0, 20:49:16.2 and 20:49:27.2, 11.2 s and 11.0 s apart. The pool reset needs more failures than `echo_attempts_before_reset` (default 10), so it fires at the 11th failure, about 2 minutes after the first. A53 Q53.5 gave the gossip interval alone as the time between attempts; that was incomplete, the 10 s timeout is the larger part | `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:77-79`; `bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:115, 144`; `bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:2196-2199, 2351-2354`; `bdp/dse-db/conf/cassandra.yaml:877`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:100, 1233-1255, 1275-1292, 925-940; bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1486-1490 (the test and the `markAlive` call inside `applyStateLocally`, the call at line 1490); bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1725-1728 (the scheduling of the gossip task in the method that starts gossip, every `intervalInMillis`: the local timer, not a `markAlive` call)`; `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:262-267, 300-307`; `docs/dse-to-cc5/collect/answers/captures/q52-6926/debug-node1.txt:10046, 10096, 10329` |

**Confidence.** HIGH for Q59.1 (output pasted as printed, every expected file and line matches), for Q59.2 and Q59.3 (the loader chain, the version and every row read from the lines cited), for the writers, callbacks and (a) to (c) of Q59.4 in both releases (every cited body read, callers searched in all of `bdp/` and in all Java sources of the 6.8.65 tag), and for the listener that closes the pool, its callers and the 10 s plus 1 s of Q59.5. MEDIUM for the SnakeYAML integer reading, which rests on the disassembly of a build-output jar not in `0c77b67` (and, for 6.8.65, on L01 and the version declaration); for Q59.5 (i) and (ii), where the previous generation's `NET_VERSION` and the `Setting version` trace lines are not in the captures and are inferred from the code and the timestamps; for the moment of the next echo attempt (timing inferred, not measured); and for the JMX answer in Q59.2 row 7, a negative result of a text search over file names that contain MBean or MXBean and over the files that register an MBean.

A peer's entry in a DSE 6.9.26 node's versions map changes when: (1) the peer's inbound messaging handshake completes, which stores the version the peer announced in its third message (`bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:289-304`); (2) this node's outbound handshake towards the peer returns a negotiated version, which is stored before the outcome is examined, also when the handshake is refused (`bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:540-545`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:204-216`); (3) a gossiped `NET_VERSION` of the peer arrives through `onChange` or `onJoin`, for a peer that is a ring member and not in a dead state (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2850-2860, 2862, 2898-2899, 2934-2945, 3806-3812`); (4) the peer's generation changes and `onRestart` stores the `NET_VERSION` of its previous generation, whatever the new state is (`bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3836-3847`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1358-1361`); (5) the peer is removed from gossip, and `Gossiper.removeEndpoint` deletes the entry (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:529`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:876-887`). Marking the peer down, convicting it and destroying its pool change nothing (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1319-1331`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3830-3834`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:533-538, 675-681`).

---

## Addendum: DSE 6.9.0 to 6.9.6 (A58 follow-up 17)

Source only, read from the full clone `/home/eolivelli/dev/bdp` by tag, with no checkout; the rule 7 deviation stays approved. Citations are written `bdp@` followed by the tag, the path and the line; paths are under `dse-db/src/java/org/apache/cassandra/`. The lab pointer is unchanged (174b2c9).

Output of `git -C /home/eolivelli/dev/bdp tag -l '6.9.[0-6]'`:

```
6.9.0
6.9.1
6.9.2
6.9.3
6.9.4
6.9.5
6.9.6
```

All seven tags are present. For each, the grep of the questionnaire (the four patterns, limited to the `net` and `config` directories) printed the same four kinds of hit and no other: the default of `ssl_storage_port` in `config/Config.java`, its reading in `config/DatabaseDescriptor.java`, the definition of `getSSLStoragePort` in the same file, and its single use in `net/MessagingService.java`. None printed `enable_legacy_ssl_storage_port` or `DSE_697`. The lines are in the table. The unchanged-file statements come from `git diff --stat` between consecutive tags on the same two directories, and from comparing the blob of `net/MessagingService.java`, which has the same object name in all seven tags.

| Tag | Does the node dial `ssl_storage_port` on every encrypted connection, or only to a peer below some version? | Does `enable_legacy_ssl_storage_port` exist? | Does it listen on `ssl_storage_port` under `all`? | Files read, or "identical to the tag before" |
|---|---|---|---|---|
| 6.9.0 | On every encrypted connection, as 6.8.65. The port of a pool is chosen by `portFor`, which has one argument telling whether the connection is encrypted; when it is, the answer is the value of `getSSLStoragePort`, otherwise `getStoragePort`; the peer's version is not consulted, and no `DSE_697` exists in this tag. The pool creation takes the flag from `isEncryptedConnection` (the encryption option `shouldEncrypt` for the peer) and the port from `portFor` | No. The name is absent from `Config.java`, `EncryptionOptions.java` and `MessagingService.java`; the server encryption options have no legacy flag, and `listen` writes no `Listening on legacy ssl storage port` line | Yes, and only on it. `listen` opens the encrypted listener on the `ssl_storage_port` unless the option is `none`, and opens the plain listener on `storage_port` unless the option is `all`; under `all` only the first is opened, so nothing listens on `storage_port` | `bdp@6.9.0:net/MessagingService.java:1166-1168` (port by flag), `1099-1100` (pool creation), `1160-1163`, `1180-1183` (`isEncryptedConnection`), `557-561` and `567-569` (listeners), `77` (local version `DSE_69`); `bdp@6.9.0:config/Config.java:154` (default 7001); `bdp@6.9.0:config/DatabaseDescriptor.java:636, 2166`; `bdp@6.9.0:config/EncryptionOptions.java:347-370` (`shouldEncrypt`, the case `all` encrypts everything); `bdp@6.9.0:net/MessagingVersion.java:53` (`DSE_69` is the last version) |
| 6.9.1 | Same as 6.9.0 | Same: no | Same: yes, only on `ssl_storage_port` | `net/MessagingService.java` is identical to 6.9.0. Between 6.9.0 and 6.9.1 the diff of the two directories touches only `DatabaseDescriptor.java` (a removed index-summary capacity field and its getter, which moves the lines of the port reading to `bdp@6.9.1:config/DatabaseDescriptor.java:635, 2165`) and `GuardrailsConfig.java`; `Config.java:154` unchanged |
| 6.9.2 | Same as 6.9.1 | Same: no | Same: yes | Identical to 6.9.1 for everything about ports. The diff 6.9.1 to 6.9.2 on the two directories touches only `net/async/NettyFactory.java` (the choice of the checksum for a negotiated version); `bdp@6.9.2:net/MessagingService.java:1168`, `config/Config.java:154`, `config/DatabaseDescriptor.java:635, 2165` |
| 6.9.3 | Same | Same: no | Same: yes | The diff 6.9.2 to 6.9.3 on the two directories touches only `config/GuardrailsConfig.java`; the port lines are those of 6.9.2 (`bdp@6.9.3:net/MessagingService.java:1168`, `config/Config.java:154`, `config/DatabaseDescriptor.java:635, 2165`) |
| 6.9.4 | Same | Same: no | Same: yes | Identical to 6.9.3: the diff 6.9.3 to 6.9.4 on the two directories prints nothing |
| 6.9.5 | Same | Same: no | Same: yes | The diff 6.9.4 to 6.9.5 on the two directories touches `config/Config.java` (two switches about out-of-token-range requests), `config/DatabaseDescriptor.java` (their accessors, which move `getSSLStoragePort` to line 2168 and leave the reading at 635), `net/async/ChannelWriter.java` and `net/async/OutboundMessagingConnection.java` (clean-up of the backlog on a closed writer, and log text); nothing about ports. `bdp@6.9.5:net/MessagingService.java:1168`, `config/Config.java:154`, `config/DatabaseDescriptor.java:635, 2168` |
| 6.9.6 | Same | Same: no | Same: yes | Identical to 6.9.5: the diff 6.9.5 to 6.9.6 on the two directories prints nothing. `bdp@6.9.6:net/MessagingService.java:1168` (and 1099-1100, 557-561, 567-569, 77), `config/Config.java:154`, `config/DatabaseDescriptor.java:635, 2168`, `config/EncryptionOptions.java:347-370`; `net/MessagingVersion.java:53` |

Between 6.9.0 and 6.9.6 the diff of `net/MessagingService.java`, `net/MessagingVersion.java`, `net/ProtocolVersion.java` and `config/EncryptionOptions.java` prints nothing, so the port reading above is that of the four files in all seven tags.

Where the change comes. The next tag, 6.9.7, is the first of the `6.9.*` tags where the two patterns appear in `net/MessagingService.java`: the local version is `DSE_697` (`bdp@6.9.7:net/MessagingService.java:71, 80`), the dial port is chosen by comparing the peer's stored version with `DSE_697` (`bdp@6.9.7:net/MessagingService.java:1219-1224`, the same lines as in 6.9.26), and `listen` opens a legacy listener on `ssl_storage_port` when the server encryption options are enabled and `enable_legacy_ssl_storage_port` is on (`bdp@6.9.7:net/MessagingService.java:569-579`; the option is declared at `bdp@6.9.7:config/EncryptionOptions.java:222`, default off). 6.9.6 has none of it, so a node of 6.9.0 to 6.9.6 dials `ssl_storage_port` on every encrypted connection and never `storage_port`, whatever the peer's version, and it does not accept an encrypted connection on `storage_port` when the option is `all`.

**Confidence.** HIGH for 6.9.0 and 6.9.6, read in full for the four files; HIGH for 6.9.1 to 6.9.5 on the identical-blob and empty-diff statements, which are exact, and on the listed diffs of the two directories, which I read for the port-related hunks (none touch ports). The statement that `EncryptionOptions.java` has no legacy flag in 6.9.0 to 6.9.6 rests on the empty diff of that file between 6.9.0 and 6.9.6 and on a search of both tags that found no match.
