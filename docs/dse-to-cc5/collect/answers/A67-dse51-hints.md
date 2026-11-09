# Answers to Q67 — DSE 5.1: the hints files a rolled-back node must deliver

| | |
|---|---|
| Questionnaire | `Q67-dse51-hints.md` |
| DSE version inspected | `5.1.51`: tag `5.1.51`, commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba` |
| Secondary versions | none |
| Comparison baseline | Apache Cassandra 3.11.3 (tag `cassandra-3.11.3`) |
| Collector | Bob |
| Date | 2026-11-09 |
| Completeness | 7 answered / 7 total, 0 UNANSWERED |

Citation forms: DSE 5.1.51 is cited as `bdp@5.1.51:` followed by the path and the line range; Apache Cassandra 3.11.3 as
`apache@3.11.3:` followed by the path and the line range. DSE paths of the main tree start with
`dse-db/src/java/org/apache/cassandra/`; DSE core paths start with `dse-core/src/main/java/`; Apache paths start with
`src/java/org/apache/cassandra/`. Where an answer says "equal by blob id", the blob ids of the two files at the two tags
were equal, so the files are the same text and no line is cited. Nothing in this file comes from a running node, and no
DSE code is quoted: differences are described in words. In the sentences of an answer, a bare file name is the file of
the path cited in the Evidence part of the same section. Log texts are written with `<x>` for each placeholder.

---

## A. The hints path against Apache Cassandra 3.11.3 (Q67.1–Q67.3)

### Q67.1 — The hints package and the hint path, file by file

**Answer.**

1. **The hints package (item 1).** The directory `dse-db/src/java/org/apache/cassandra/hints/` of DSE 5.1.51 holds 27
   Java files. Apache 3.11.3 holds the same 27 names, so there is no file that only Apache has. `HintsCleanupTrigger`
   exists in neither tree. 17 files have equal blob ids and 10 differ.

   | File | In DSE 5.1.51 | In Apache 3.11.3 | Blob ids equal | What differs, in words (or "same") |
   |---|---|---|---|---|
   | `ChecksumMismatchException` | yes | yes | yes | same |
   | `ChecksummedDataInput` | yes | yes | yes | same |
   | `CompressedChecksummedDataInput` | yes | yes | yes | same |
   | `CompressedHintsWriter` | yes | yes | yes | same |
   | `EncodedHintMessage` | yes | yes | yes | same |
   | `EncryptedChecksummedDataInput` | yes | yes | yes | same |
   | `EncryptedHintsWriter` | yes | yes | yes | same |
   | `Hint` | yes | yes | yes | same |
   | `HintMessage` | yes | yes | yes | same |
   | `HintResponse` | yes | yes | yes | same |
   | `HintsBuffer` | yes | yes | yes | same |
   | `HintsBufferPool` | yes | yes | yes | same |
   | `HintsCatalog` | yes | yes | yes | same |
   | `HintsDispatcher` | yes | yes | yes | same |
   | `HintsWriteExecutor` | yes | yes | yes | same |
   | `InputPosition` | yes | yes | yes | same |
   | `package-info` | yes | yes | yes | same |
   | `HintVerbHandler` | yes | yes | no | After the reply in the apply path, DSE adds an increment of the metric `StorageMetrics.totalHintsReplayed` |
   | `HintsDescriptor` | yes | yes | no | 88 changed lines. A volatile `statistics` field with getter and setter, an empty-statistics constant and a nested `Statistics` class that holds one long, `totalCount` (serialized as that long, serialized size 8). A new file name `HOSTID-TIMESTAMP-VERSION-Statistics.hints`. A new `loadStatsComponent` that reads the companion file. `readFromFile` (used by tests only) loads the statistics and adds the count to the metric `hintsOnDisk`; `readFromFileQuietly` (used by the catalog at start) does not. The parameter map holds objects instead of strings |
   | `HintsWriter` | yes | yes | no | 27 changed lines. A new `writeStatistics` step in `close`: after the fsync and the close of the channel it writes the statistics companion, then the checksum companion. A per-session counter of hints written, added to the store total and to `hintsOnDisk` at session close. The checksum writer is the same |
   | `HintsReader` | yes | yes | no | One line: the `open` method calls `loadStatsComponent` on its own descriptor |
   | `HintsStore` | yes | yes | no | 58 changed lines. A dispatch back-off (minimum the write RPC timeout, maximum 10 minutes, doubled by each failure, reset by a success). `isLive` is replaced by `isReadyToDispatchHints` (address mapped, failure detector alive, last failure older than the back-off). New `getHintsInfo` for JMX and a `descriptors` accessor. `delete` decrements `hintsOnDisk` and also deletes the statistics file |
   | `HintsDispatchTrigger` | yes | yes | no | Filters stores on `isReadyToDispatchHints` instead of `isLive`. It has no logger |
   | `HintsDispatchExecutor` | yes | yes | no | 43 changed lines. The node count comes from `getSizeOfAllEndpoints`. The corrupted-file log carries the exception message. `deliver` records a success, and on a failed page, or an AssertionError (comment DB-2560: an interrupt wrapped in an AssertionError), calls a new `handleDispatchFailure`. That method records the failure, marks the dispatch offset, puts the descriptor back at the front and logs the info "Finished hinted handoff of file `<x>` to endpoint `<x>`: `<x>`, partially" |
   | `HintsService` | yes | yes | no | `MBEAN_NAME` is visible to other classes, and a new `listEndpointsPendingHints` |
   | `HintsServiceMBean` | yes | yes | no | The new `listEndpointsPendingHints` |
   | `LegacyHintsMigrator` | yes | yes | no | One name: the mean-cells accessor of the table metrics has another name |

2. **Files outside the package (item 2).** I compared the listed files by blob id, then read the differences on the hint
   path. No other file of the DSE tree writes or reads a hint, a hints file or the mutation in it, apart from the
   listed ones and the metrics classes below.

   | File (under `org/apache/cassandra/`) | In DSE 5.1.51 | In Apache 3.11.3 | Blob ids equal | What differs on the hint path, in words (or "same") |
   |---|---|---|---|---|
   | `db/Mutation.java` | yes | yes | no | A comment only. Serializer text compared in full: same |
   | `db/partitions/PartitionUpdate.java` | yes | yes | no | The two-row form of the single-row update factory is absent in DSE. The data-size method also counts static cells. The branches on the messaging version are unchanged (DSE lines 256, 801, 815, 830 and 888; Apache lines 272, 808, 822, 837 and 895) |
   | `db/rows/UnfilteredRowIteratorSerializer.java` | yes | yes | no | Three places: the has-static flag comes from the emptiness of the static row (DSE lines 116 and 160), and the deserialized iterator tolerates a null static row (214). The wire bytes are the same |
   | `db/rows/UnfilteredSerializer.java` | yes | yes | yes | same |
   | `db/rows/Cell.java` | yes | yes | no | A method that builds a cell with a skipped value (DB-1980) and a method that updates a deletion time. The cell serializer text is equal |
   | `db/rows/BufferCell.java` | yes | yes | no | Same additions as `Cell`. Nothing changes in the serialization of a hint |
   | `db/rows/AbstractCell.java` | yes | yes | no | Trace logging and a safe string method. `validate` is the same text (DSE 163-177, Apache 140-154) |
   | `db/rows/AbstractRow.java` | yes | yes | no | `validateData` wraps exceptions and names the table in its message (DSE 84-116). Not on the hint path (see Q67.3 item 3) |
   | `db/rows/ColumnData.java`, `Row.java`, `BTreeRow.java`, `ComplexColumnData.java`, `Rows.java` | yes | yes | no | The same additions as `Cell` (skipped value, update of a deletion time); `Rows` uses a column-definition version comparator; the `ComplexColumnData` builders give back the builder. Nothing changes in the serialization of a hint |
   | `db/rows/EncodingStats.java` | yes | yes | no | A new `Merger` class. The serializer is the same text (DSE 264-287, Apache 229-251) |
   | `db/rows/SerializationHelper.java` | yes | yes | no | The constructor verifies the column filter against the partition columns (DSE 61). `isDropped` returns early when the table has no dropped column (133). `isDroppedComplexDeletion` is the same |
   | `db/SerializationHeader.java` | yes | yes | no | `make` does not order the sstables by descending generation and does not use their headers (DSE 88-97). A new header builder for tools (278-289). The header component builds its columns without the dropped-column lookup and without the "Unknown column `<x>` during deserialization" error (302-307). The messaging methods are the same (DSE 384-404) |
   | `db/DeletionTime.java`, `db/LivenessInfo.java`, `db/Columns.java` | yes | yes | yes | same |
   | `db/filter/ColumnFilter.java` | yes | yes | no | 133 changed lines. A check that logs "Columns mismatch: `<x>` does not include `<x>`, falling back to the original set of columns." (DSE 135). A `ColumnFilter30` class (583), used when the daemon is initialised and any node is on 3.0 (625). The serializer branches on the 3.0.14 messaging version at DSE 478, 510 and 548 (Apache 435, 467 and 505). It is on the read-command path, not on the mutation path |
   | `net/MessagingService.java` | yes | yes | no | The version constants and the property are the same: `VERSION_12` is 6, `VERSION_20` 7, `VERSION_21` 8, `VERSION_22` 9, `VERSION_30` 10, `VERSION_3014` 11, with `current_version` and `FORCE_3_0_PROTOCOL_VERSION` (DSE 94 and 101-107; Apache 91 and 96-102). `getVersion` (DSE 1195-1206, Apache 1136-1147) and `setVersion` (DSE 1144-1160, Apache 1085-1101) have the same bodies. DSE adds dropped-message subscribers, a callback timeout with a cross-datacenter round-trip time, a valid-incoming-connections check and an SSL reload, all off the hint path |
   | `service/StorageProxy.java` | yes | yes | no | The hint methods are the same as Apache: `shouldHint`, `checkHintOverload`, both `submitHint` forms, `HintRunnable`, `hintMutation` and the hint parts of `sendToHintedEndpoints`. DSE lines: `submitHint` 3082-3126, `HintRunnable` 3014-3042, `shouldHint` 2812-2838, `checkHintOverload` 1433-1447, `sendToHintedEndpoints` 1331-1415. Apache lines: 2734-2772, 2666, 2464 and 1327. The hint is created with the current time in milliseconds (DSE 3109). The rest of the 574 changed lines is off the hint path |
   | `db/HintedHandOffManager.java` | yes | yes | yes | same |
   | `db/BatchlogManager.java` | yes | yes | no | Metrics and trace changes; it flushes hints only when the set of hinted nodes is not empty |
   | `db/ExpirationDateOverflowHandling.java` | yes | yes | no | Two places that treat the maximum expiration differently; see Q67.3 item 3 |
   | `db/rows/RangeTombstoneBoundMarker.java`, `RangeTombstoneMarker.java`, `db/ClusteringBoundOrBoundary.java`, `utils/UUIDSerializer.java` | yes | yes | yes | same |
   | `db/rows/RangeTombstoneBoundaryMarker.java` | yes | yes | no | Different helpers for the close and open deletion times; same bytes |
   | `db/Clustering.java`, `db/ClusteringPrefix.java` | yes | yes | no | A binary-string method and an on-heap-and-minimal method; nothing in the serialization |
   | `db/TypeSizes.java`, `utils/vint/VIntCoding.java` | yes | yes | no | A size helper for booleans; documentation changes and a new unsigned-vint reader for byte buffers. The encoding is the same |
   | `io/compress/LZ4Compressor.java`, `SnappyCompressor.java`, `DeflateCompressor.java`, `ICompressor.java` | yes | yes | yes | same |
   | `schema/CompressionParams.java`, `config/ParameterizedClass.java` | yes | yes | no | Parameter values are objects, converted to strings by a new `asStringMap` method |
   | `hints/ChecksummedDataInput.java` (Apache's path) | yes | yes | yes | same. The questionnaire's `io/util/ChecksummedDataInput.java` exists in neither tree |
   | `metrics/StorageMetrics.java` | yes | yes | no | DSE adds `totalHintsReplayed`, `batchlogReplays`, `hintedBatchlogReplays` and `hintsOnDisk` (DSE 35-40) |
   | `metrics/HintedHandoffMetrics.java`, `HintsServiceMetrics.java` | yes | yes | no | Differ in the list of imports or a blank line only |
   | `config/CFMetaData.java`, `io/util/FileUtils.java`, `db/Slice.java`, `db/rows/Unfiltered.java`, `db/ColumnFamilyStore.java`, `db/SystemKeyspace.java` | yes | yes | no | Differ off the hint path |
   | `service/StorageService.java`, `tools/NodeProbe.java` | yes | yes | no | Metrics and JMX only, apart from the hints calls listed below |

   The `StorageService` calls to the hints service are: start of dispatch (DSE 997, Apache 831), the excise scheduled
   at 2784-2795, the transfer of hints at 4382-4384, the pause at 4845 and the shutdown at 4924.
3. **DSE layers outside `dse-db` (item 3).** Two classes touch hints; the others only report a column or test:
   * `bdp@5.1.51:dse-core/src/main/java/org/apache/cassandra/hints/HintsAccessor.java:14-22` returns the compressor class
     of the writer parameters of the hints service.
   * `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:434-459` is `maybeEncryptHints`, called at
     706 after the commit-log encryption. It changes the hints settings at start; see Q67.4 item 3 for what it does.
   * Reporting only: the column `hinted_handoff_pending` in `ClusterInfoWriter`, `DatacenterInfoWriter`, `NodeInfo`,
     `NodeInfoWriter` and `PerformanceObjectsKeyspace`.
   * Search: the text `HintsService`, `HintedHandOff`, `getHintsDirectory` and `hints_compression` in
     `dse-core/src/main` found only `HintsAccessor`, and `DseDaemon` for the encryption.

**Evidence.**
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:219-227,255-307,457-488`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsWriter.java:108-144,285-292`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsStore.java:53-54,64,103-129,162-179,264-273`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatchExecutor.java:208,243,267-312`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatchTrigger.java:66`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintVerbHandler.java:96-99`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsService.java:70,271-277`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/LegacyHintsMigrator.java:72`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:94-107,1144-1160,1195-1206` and
  `apache@3.11.3:src/java/org/apache/cassandra/net/MessagingService.java:91-102,1085-1101,1136-1147`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1331-1447,2812-2838,3014-3126` and
  `apache@3.11.3:src/java/org/apache/cassandra/service/StorageProxy.java:1327,2464,2666,2734-2772`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/filter/ColumnFilter.java:135,478,510,548,583,625` and
  `apache@3.11.3:src/java/org/apache/cassandra/db/filter/ColumnFilter.java:435,467,505`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:88-97,278-289,302-307,384-404`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredRowIteratorSerializer.java:116,160,214`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/partitions/PartitionUpdate.java:256,801,815,830,888` and
  `apache@3.11.3:src/java/org/apache/cassandra/db/partitions/PartitionUpdate.java:272,808,822,837,895`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/EncodingStats.java:264-287` and
  `apache@3.11.3:src/java/org/apache/cassandra/db/rows/EncodingStats.java:229-251`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/AbstractCell.java:163-177` and
  `apache@3.11.3:src/java/org/apache/cassandra/db/rows/AbstractCell.java:140-154`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/SerializationHelper.java:61,126-138`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/metrics/StorageMetrics.java:35-40`
* `bdp@5.1.51:dse-core/src/main/java/org/apache/cassandra/hints/HintsAccessor.java:14-22`
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:434-459,706`

**Confidence.** HIGH for the blob-id table and for the differences read; MEDIUM for the claim that no other file of the
DSE tree writes or reads a hint (it rests on searches by name and concept).

**Notes.**
* The 17 equal files include the whole write buffer, the file reader of the compressed and encrypted forms, the message
  classes and the catalog, so the format of an entry, of the descriptor header and of the file CRC is Apache's. The
  DSE-only parts are the statistics companion, the dispatch back-off, the readiness test, the failure handler and the
  metrics.
* A64 (Q64.27 and Q64.28) read these files without comparing them with Apache; this section is that comparison.

**A64 correction found while answering this question (Q64.27, item 3.3).** A64 says that no setting of 5.1.51 makes the
writer produce an encrypted hints file and that "a DSE core class that sets the parameters differently was not found".
That is wrong. `DseDaemon.maybeEncryptHints` does it when `system_info_encryption` is enabled; the facts are in Q67.4
item 3.

---

### Q67.2 — A mutation at messaging versions 10 and 11

**Answer.**

1. **Branches on the version (item 1).** None of them tells 10 and 11 apart on the serialization of a mutation. Result:
   **versions 10 and 11 give a mutation the same bytes in DSE 5.1.51**, as in Apache 3.11.3. The places that depend on
   the version are:

   | Place | Version it tests | Effect |
   |---|---|---|
   | `Mutation.MutationSerializer` (DSE 373-460, lines 377, 383, 400, 405, 443, 446) | `VERSION_20` and `VERSION_30` | before 2.0 the keyspace name is written; before 3.0 the key length is a short and the serialized size an int, from 3.0 on an unsigned vint. Versions 10 and 11 take the same path |
   | `PartitionUpdate.PartitionUpdateSerializer` (DSE 793-895) | `VERSION_30` | the legacy layout against the 3.0 layout. 10 and 11 take the same path |
   | `UnfilteredDeserializer` (67) and `UnfilteredRowIterators` (180) | `VERSION_30` | legacy against 3.0 row layout. Same path for 10 and 11 |
   | `ColumnFilter` serializer (DSE 478, 510, 548) | `VERSION_3014` | the only 10-against-11 branch on the serialization side. It is on the read-command path; no mutation carries a column filter |
   | `HintsDescriptor` messaging-version method (DSE 244) and `CommitLogDescriptor` (225) | `VERSION_3014` | choose the version of a file; not a serialization branch |
   | `RepairMessageVerbHandler` (50) and `MigrationManager` (184) | compare versions | decide on a message; no mutation bytes |

   Classes with no branch that tells 10 from 11, where the version is only passed down: `CFMetaData.Serializer` (it
   writes only the table id and ignores the version), `UnfilteredRowIteratorSerializer`, `UnfilteredSerializer`, `Cell`,
   `SerializationHeader` (messaging methods), `EncodingStats`, `DeletionTime`, `Clustering`, `ClusteringPrefix`,
   `ClusteringBoundOrBoundary` and `Slice`.
   Searches: every use of `VERSION_30`, `VERSION_3014`, `VERSION_20` and `current_version` in `db/`, `db/rows/`,
   `db/partitions/` and `db/filter/` of the DSE tree.
2. **The read of a hints file (item 2).** As numbered steps:
   1. The messaging version of a version-1 file comes from `HintsDescriptor.messagingVersion` (DSE 234-248): 10 when
      `FORCE_3_0_PROTOCOL_VERSION` is true, else 11. Any other hints version throws an AssertionError with no text.
   2. Every reader of a file uses that function: `HintsReader` (233), the `HintsWriter` append path (253 and 270), and the
      dispatcher's comparison (`HintsDispatcher` 127). No reader decodes at another version.
   3. The live buffer is serialized and sized at `MessagingService.current_version` (`HintsBuffer` 250,
      `HintsBufferPool` 58). Function and `current_version` agree whenever the property is the same, so a file is read at
      the version it was written at.
   4. There is no tool reader: `HintsReader` is used only inside the hints package.
   5. The two versions the dispatcher compares come from: the file's version (the descriptor, through the function above)
      and the peer's version. `HintsDispatcher.create` (70-74) takes the peer's version from
      `MessagingService.getVersion`, which is the smaller of the stored value for the peer and `current_version`.
   6. The receiver's `HintMessage.Serializer.deserialize` reads at the version of the connection.
   7. `EncodedHintMessage` (49-88) refuses to serialize at a version other than the one it was built with. The texts
      are "serialize called with non-matching version `<x>`" and "serializedSize called with non-matching version
      `<x>`" (IllegalArgumentException; in the source each method name is followed by an empty pair of parentheses). It has no deserializer.
3. **A DSE node sending to an HCD 2.0 peer (item 3).** As numbered steps:
   1. The stored version of a peer follows Q66.5. It is 11 after a handshake (`OutboundTcpConnection` connect, about
      479-580 with the store at 538; `IncomingTcpConnection` 157), and 12 after a gossip round
      (`StorageService.updateNetVersion` 2298-2302).
   2. `getVersion` caps it at `current_version`. So the peer version the dispatcher uses is 11 for a stored 11 and for a
      stored 12; it is 10 when the sending node has the property set.
   3. The file's version is 11, or 10 with the property.
   4. With default settings the two are 11 and 11, so a hint of a version-1 file goes as the stored bytes in an
      `EncodedHintMessage` at 11. For stored 12 the form is the same, because the cap makes it 11.
   5. With the property set on the sender, file 10 and peer 10 also match: stored bytes, version 10.
   6. A mismatch (not reachable with the values above, except when the peer's stored version is lower than the file's)
      takes the decode-and-re-encode path in `HintMessage`.
   7. `OutboundTcpConnection` takes its target version from `getVersion` at each connect (487) and serializes messages at
      it (427).

   Whether an HCD 2.0 node accepts the bytes is not examined here.

**Evidence.**
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/Mutation.java:373-460`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/partitions/PartitionUpdate.java:793-895`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredDeserializer.java:67`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredRowIterators.java:180`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/filter/ColumnFilter.java:478,510,548`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:234-248`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsReader.java:233`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsWriter.java:253,270`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatcher.java:70-74,127`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsBuffer.java:250` and `HintsBufferPool.java:58`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/EncodedHintMessage.java:49-88`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1144-1160,1195-1206`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/OutboundTcpConnection.java:427,479-580`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/IncomingTcpConnection.java:157`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2298-2302`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/commitlog/CommitLogDescriptor.java:225`
* `apache@3.11.3:src/java/org/apache/cassandra/net/MessagingService.java:1085-1101,1136-1147`

**Confidence.** HIGH for item 1 and for the file-read function; MEDIUM for the exact flow of the stored version in
item 3 (it relies on Q66.5 and on the connect code read, not on a running node).

**Notes.**
* The versions of Apache 3.11.3 are the same as DSE's (`VERSION_30` is 10, `VERSION_3014` is 11), so the Apache
  statement quoted in the questionnaire is confirmed for DSE 5.1.51 as well.
* The `ColumnFilter` branch matters for a read command sent at 10 against 11, never for a hint.

---

### Q67.3 — Deletion times and expiration in the mutation of a hint

**Answer.**

1. **The encoding (item 1).** DSE 5.1.51 reads all of these as unsigned vints. Each is a delta from a minimum, and the
   reader adds the minimum back after a cast of the vint to a 32-bit integer where the value is an int, so a wrap is
   silent (`SerializationHeader` 151-213, reads at 177-185).

   | Value | Field and type | Delta from which minimum | Size |
   |---|---|---|---|
   | Timestamp of a deletion, of a cell, of row liveness | unsigned vint | minimum timestamp of the header | 1 to 9 bytes |
   | Local deletion time of a deletion or of a deleted cell | unsigned vint | minimum local deletion time of the header | 1 to 5 bytes in practice |
   | TTL of an expiring cell or of row liveness | unsigned vint | minimum TTL of the header | 1 to 5 bytes in practice |
   | Local expiration time of an expiring cell, of row liveness | unsigned vint, same field as the local deletion time | minimum local deletion time | same |
   | Minimum timestamp (header) | unsigned vint | the timestamp epoch, 2015-09-22 00:00:00 GMT in microseconds (1442880000000000) | 1 to 9 bytes |
   | Minimum local deletion time (header) | unsigned vint | the deletion-time epoch, the same instant in seconds (1442880000) | 1 to 5 bytes |
   | Minimum TTL (header) | unsigned vint | epoch 0 | 1 to 5 bytes |

   * A deletion time is the timestamp delta, then the local-deletion delta. A row deletion, a marker deletion and a
     complex-column deletion are such pairs.
   * Header (`EncodingStats.serializer`, 264-287): three unsigned vints, each its value minus the epoch. The
     `EncodingStats` constructor (74-86) maps the no-timestamp value (`Long.MIN_VALUE`) to the timestamp epoch and the
     no-expiration value (`Integer.MAX_VALUE`) to the deletion epoch.
   * Cell (`Cell.java` 196-274): a flags byte (empty value, deleted, expiring, use row timestamp, use row TTL); the
     timestamp as a delta unless the row timestamp is used; for a deleted or expiring cell the local deletion time as a
     delta unless the row TTL is used; the TTL as a delta for an expiring cell; the cell path for complex columns; then
     the value.
   * Row liveness (`UnfilteredSerializer` 219-225 and 587-594): the timestamp, then, if the row has a TTL, the TTL and the
     local expiration time.
   * Equal to Apache by blob id or by text: `UnfilteredSerializer`, `DeletionTime`, `LivenessInfo`, the `EncodingStats`
     serializer and the `Cell` serializer. Apache lines: `Cell.java` 184 and 223, `SerializationHeader` 165-201,
     `EncodingStats` 44 and 229-251. The Apache statement of the questionnaire is confirmed.
2. **A live deletion (item 2).**
   * The live value is the pair timestamp `Long.MIN_VALUE` and local deletion time `Integer.MAX_VALUE`
     (`DeletionTime.java` 43); `isLive` needs both (78-81).
   * Row deletion: written only when the flag for a row deletion is set; otherwise the reader takes the live row
     deletion (`UnfilteredSerializer` 597).
   * Partition deletion: written only when the partition-deletion flag is set; otherwise the live value
     (`UnfilteredRowIteratorSerializer` 197).
   * Complex column deletion: written for every complex column of a row with the complex-deletion flag
     (`writeComplexColumn`, 267-276). The reader (`readComplexColumn`, 654-681) skips one that
     `isDroppedComplexDeletion` says is dropped; otherwise it adds it.
   * A complex deletion that is not live but has no cells is **stored**: the builder returns nothing only when the
     deletion is live and there are no cells (`ComplexColumnData` 278-283). A live one with no cells decodes to nothing
     and has no effect.
   * This matches the Apache statement: live only for `Integer.MAX_VALUE` as the local deletion time and
     `Long.MIN_VALUE` as the timestamp.
3. **Past 2038 (item 3).**
   * **Reader of a hints file:** no range check and no validation of the decoded times. A negative or large value is
     taken as decoded, because the cast wraps silently.
   * **Receiver** (`HintVerbHandler` 67-77): it validates every partition update. A MarshalException logs the warning
     "Failed to validate a hint for `<x>`: `<x>` - skipped" and the node **replies**, so the hint is acknowledged and
     dropped.
   * What the validation checks (`PartitionUpdate.validate`, 464-472): each row's clustering against the comparator, and
     each column data. It does not call the row-level data validation of `AbstractRow` (84-116), so the wrapped messages
     of that method are not on the hint path. It does not validate row liveness, a row deletion or range tombstone
     markers.
   * Cell-level texts on this path (`AbstractCell.validate`, 163-177):
     * "A TTL should not be negative",
     * "A local deletion time should not be negative",
     * "Shoud not have a TTL without an associated local deletion time" (an expiring cell whose deletion time is
       `Integer.MAX_VALUE`; the typo is in the source),
     * then the column definition's cell validation (a tombstone with a value, a bad path, and so on).
   * `ComplexColumnData.validate` validates its cells only.
   * **Setting:** the system property `cassandra.expiration_date_overflow_policy`, default `REJECT`. Values are `REJECT`,
     `CAP_NOWARN` and `CAP`. An invalid value logs "Invalid expiration date overflow policy: `<x>`. Using default:
     REJECT" (`ExpirationDateOverflowHandling` 36-61). It applies on the client write path (`Attributes` 107 and 137,
     `ThriftValidation`), not on the read of a hint.
   * **Limits:** the maximum representable expiration is `Cell.MAX_DELETION_TIME`, `Integer.MAX_VALUE` minus 1
     (`Cell.java` 52), that is 2038-01-19T03:14:06Z. `MAX_TTL` is 20 years (`Attributes.java` 45).
   * **DSE differs from Apache** in `ExpirationDateOverflowHandling`: it also treats a sum of now and the TTL equal to
     `Integer.MAX_VALUE` as an overflow (DSE 80), and it caps a stored expiration equal to `Integer.MAX_VALUE` (119).
     Apache 3.11.3 checks only for a negative value.
4. **The hint's own expiry (item 4).** As numbered steps (`Hint.java` 88-125):
   1. `isLive` takes the smaller of the hint's recorded `gc_grace_seconds` and the mutation's current smallest
      `gc_grace_seconds` (the smallest of the tables in the mutation, from the current schema; `Mutation.java` 266-272).
   2. The expiry time is the creation time plus that many seconds, in milliseconds.
   3. The hint is live when that time is later than the current time.
   4. `applyFuture` applies only a live hint. It first removes each table whose truncation time
      (`SystemKeyspace` 697) is at or after the hint's creation time. If nothing is left, nothing is applied.
   5. An expired hint is silently not applied: no log. The caller still replies (`HintVerbHandler` 96-99), so the hint
      counts as acknowledged and `totalHintsReplayed` is still incremented.
   6. The reader and the dispatcher do **not** check expiry; the check is at the apply time only.
   7. `max_hint_window_in_ms` (default 3 hours, `Config.java` 69) applies only at creation, in `StorageProxy.shouldHint`.
      It plays no role when a file is read or a hint received.
   8. The recorded `gc_grace_seconds` is read as an unsigned vint cast to an int (`Hint.java` 147); the creation time is a
      long (146). `LegacyHintsMigrator` takes the creation time from `write_time` in milliseconds (197).

**Evidence.**
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:151-213`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/EncodingStats.java:74-86,264-287`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/Cell.java:52,196-274`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:219-225,267-276,587-597,645-681`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredRowIteratorSerializer.java:197`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/DeletionTime.java:43,78-81`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/ComplexColumnData.java:278-283`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/AbstractCell.java:163-177`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/partitions/PartitionUpdate.java:464-472`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/ExpirationDateOverflowHandling.java:36-61,80,119`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintVerbHandler.java:67-77,96-99`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/Hint.java:88-125,146-147`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/Mutation.java:266-272`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:697`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/Config.java:69`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/cql3/Attributes.java:45,107,137`
* `apache@3.11.3:src/java/org/apache/cassandra/db/rows/Cell.java:184,223`
* `apache@3.11.3:src/java/org/apache/cassandra/db/SerializationHeader.java:165-201`
* `apache@3.11.3:src/java/org/apache/cassandra/db/rows/EncodingStats.java:44,229-251`

**Confidence.** HIGH for the encoding and the live values; MEDIUM for the effect of a wrapped value at the reader (it
follows from reading the cast, with no run).

**Notes.**
* The unit tests of Apache were not compared.

---

## B. Parameters, files and what DSE 5.1.51 cannot place (Q67.4–Q67.7)

### Q67.4 — The parameters of the descriptor

**Answer.**

1. **Keys (item 1).**
   * `HintsDescriptor.createCompressionConfig` reads only the key `compression` (DSE 125-137), and `createEncryption`
     reads only the key `encryption` (150-188). Any other key is ignored, silently: nothing is logged and nothing is
     refused. It stays in the parameter map, which is kept for equality, hash code and serialization.
   * An empty map means no compression and no encryption: a plain file.
   * The JSON of the map is decoded at 440-443 into an immutable map. Text that is not JSON gives a null from the parser
     and then a NullPointerException; this is inferred and was not traced.
   * A descriptor with both keys throws an IllegalStateException with the text "a hints file cannot be configured for
     both compression and encryption" (105). `readFromFileQuietly` catches only IOException, so the exception leaves the
     catalog load at start (inferred).
2. **Compression (item 2).**
   * **Keys of the map:** `class_name` and `parameters` (`ParameterizedClass` 29-30), as in Apache.
   * **Resolution of a class name:** the hints path uses `CompressionParams.createCompressor` for a `ParameterizedClass`
     (`CompressionParams` 268-271). It resolves the name through `parseCompressorClass` (190-204), the same way as for
     `CompressionInfo.db` (A64 Q64.9): a null or empty name gives no compressor; a name without a dot gets the prefix
     `org.apache.cassandra.io.compress.`; a lookup failure throws a ConfigurationException "Could not create Compression
     for type `<x>`". The only difference from Apache is that DSE converts the parameter values to strings (a null stays
     null), where Apache copies the map.
   * **When the class is created:** lazily. `HintsReader.open` (87) and the `CompressedHintsWriter` constructor (43,
     followed by an assertion that the compressor is not null) create it.
   * **Classes that can be named:** `LZ4Compressor`, `SnappyCompressor` and `DeflateCompressor` (`dse-db`, equal to
     Apache), and, from `dse-core`, `EncryptingLZ4Compressor`, `EncryptingSnappyCompressor`,
     `EncryptingDeflateCompressor` and `Encryptor`. Any class with a static factory taking a map would resolve.
     `ChainedCompressor` is abstract with no factory, so it gives "create method not found". Zstd is absent (A64 Q64.9).
   * **Parameters and defaults:**

     | Class | Parameter | Default and range | Source |
     |---|---|---|---|
     | `LZ4Compressor` | `lz4_compressor_type` | `fast`; also `high` | `LZ4Compressor` 55-72, 177-215 |
     | `LZ4Compressor` | `lz4_high_compressor_level` | 9, range 1 to 17; ignored with a warning when the type is `fast` | same |
     | `SnappyCompressor` | none (`supportedOptions` is empty) | creating it uses the native library; a missing library gives NoClassDefFoundError or UnsatisfiedLinkError | `SnappyCompressor` 72-75 |
     | `DeflateCompressor` | none | | `DeflateCompressor` 53-57, 79-82 |
     | `Encryptor` and the encrypting chains | `cipher_algorithm`, `secret_key_strength`, `iv_length`, `key_provider`, `secret_key_provider_factory_class`, plus the options of the key provider factory | `AES/CBC/PKCS5Padding` and 128 | `Encryptor` 156-165, `EncryptionConfig` 20-27 |

   * **Texts:** "'`<x>`' parameter is ignored when '`<x>`' is '`<x>`'" for the level with the fast type; "Invalid compressor
     type '`<x>`' specified for LZ4 parameter '`<x>`'. Valid options are `<x>`." and "Invalid value [`<x>`] for
     parameter '`<x>`'. Value must be between 1 and 17.".
   * **An option `crc_check_chance`** is removed with the warning "The option crc_check_chance was deprecated as a
     compression option. You should specify it as a top-level table option instead" (`CompressionParams` 215-223).
   * **Unknown options:** after creation every provided option is checked against `supportedOptions`. An unknown one
     throws a ConfigurationException "Unknown compression options `<x>`" (230-232); with no class and options present:
     "Unknown compression options (`<x>`) since no compression class found". So `chunk_length_in_kb` in a hints
     compression is refused as unknown.
   * **When the class cannot be loaded or a parameter is unknown, reading a file.** As numbered steps:
     1. `HintsReader.open` (75-98) catches only IOException. The ConfigurationException is a RuntimeException
        (`ConfigurationException`, `RequestValidationException`, `CassandraException`) and leaves `HintsDispatcher.create`.
     2. `DispatchHintsTask.dispatch` (`HintsDispatchExecutor` 225-249) catches only FSReadError. The exception leaves the
        task, and the `finally` removes the scheduled-dispatch entry.
     3. The descriptor was taken from the queue and is not offered again; no failure is recorded and nothing is
        blacklisted. **The file stays on disk but outside the dispatch queue until the next restart**, when the catalog
        loads it again.
     4. The executor's `afterExecute` finds the hidden throwable and passes it to the default uncaught exception handler,
        which `CassandraDaemon` sets (226-252). It logs the error "Exception in thread `<x>`" with the stack and counts the
        exception. For an error that is not a file-system error nothing more happens.
     5. The pool thread survives. The next trigger (10 seconds) tries the other files of the same host, which are
        unaffected unless they have the same parameters; files of other hosts are not affected.
     The file is therefore kept, never skipped for good and never deleted.
3. **Encryption (item 3).** A descriptor without the key `encryption` gives no cipher (`createEncryption` returns null,
   `HintsDescriptor` 184-187), so the file is read as unencrypted whatever `system_info_encryption` or
   `transparent_data_encryption_options` say. File and line: `HintsDescriptor` 150-188.

   For the correction of A64: `DseDaemon.maybeEncryptHints` (`DseDaemon` 434-459, called at 706 after the commit-log
   encryption) acts when `system_info_encryption` is enabled. It sets the hints compression to
   `EncryptingLZ4Compressor` (`systemEncryptorClass`, 112) through `DatabaseDescriptor.setHintsCompression` (444), with
   options from `getCompressionOpts` (313-338): the cipher algorithm, the secret key strength, the key provider, and the
   KMIP host name or the key file in the system key directory under the key name. It then checks the class through
   `HintsAccessor.getCompressorClass` (`HintsAccessor` 14-22). A mismatch throws "Couldn't set hints compressor class to
   `<x>`"; other failures log the error "Error setting encryption on hints" and throw "Unable to set encryption
   settings"; success logs "Hints encryption configured". The writer builds only a `compression` key
   (`HintsService.createDescriptorParams`, 117-135), so a file written with `system_info_encryption` enabled carries
   `compression` with `EncryptingLZ4Compressor`, a chain of `LZ4Compressor` then `Encryptor`
   (`EncryptingLZ4Compressor` 12-25), and the key options are in the file's parameters. The key `encryption` stays
   unused. `SystemTableEncryptionOptions` defaults (12-18): disabled, AES, 128, chunk 64 KB, key name
   `system_table_keytab`.

   **Correction of A64 Q64.27 item 3.3:** the sentence "no setting of 5.1.51 makes the writer produce an encrypted
   hints file" is wrong. With `system_info_encryption` enabled, DSE 5.1.51 writes hints files whose `compression` class
   is an encrypting chain. A node that reads such a file needs the same class and the same keys.

**Evidence.**
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:105,125-188,440-443`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsReader.java:75-98`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/CompressedHintsWriter.java:43`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatchExecutor.java:225-249`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsService.java:117-135`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/ParameterizedClass.java:29-30`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:190-232,268-271`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/compress/LZ4Compressor.java:55-72,177-215`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/compress/SnappyCompressor.java:72-75`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/compress/DeflateCompressor.java:53-57,79-82`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:226-252`
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:112,313-338,434-459,706`
* `bdp@5.1.51:dse-core/src/main/java/org/apache/cassandra/hints/HintsAccessor.java:14-22`
* `bdp@5.1.51:dse-core/src/main/java/org/apache/cassandra/io/compress/EncryptingLZ4Compressor.java:12-25`
* `bdp@5.1.51:dse-core/src/main/java/org/apache/cassandra/io/compress/Encryptor.java:156-165`
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/SystemTableEncryptionOptions.java:12-18`

**Confidence.** HIGH for items 1 (keys) and 3 and for the resolution of the class name; MEDIUM for the effects of a
bad descriptor (non-JSON text, both keys), which are inferred from the exception types.

**Notes.**
* The statement that the file is kept outside the queue "until the next restart" follows from the catalog being read
  only at start and from the descriptor not being offered again.
* The `Encryptor` options were read from its supported-options list; the key provider factory was not read further.

---

### Q67.5 — File names, checksums and companions

**Answer.**

1. **The name and the descriptor (item 1).**
   * The name pattern is the host id as a UUID, a dash, a decimal timestamp, a dash, a decimal version and the suffix
     `.hints` (`HintsDescriptor` 74-75; `isHintFileName` 250-253).
   * `HintsCatalog.load` (58-75) lists the directory, keeps the names that match, reads each descriptor with
     `readFromFileQuietly` and groups by the **descriptor's** host id (68). The version, the host id and the timestamp of
     the name are **not** compared with the descriptor's.
   * Later code rebuilds the file name from the descriptor (`fileName`, 214-217). A file whose name differs from its
     descriptor is therefore looked up under a name that does not exist; `ChannelProxy.openChannel` wraps the missing
     file in a RuntimeException (47-57). It then fails like the ConfigurationException of Q67.4 item 2 (inferred).
   * **A file that does not match the name pattern**, including every `.crc32` and `-Statistics.hints` companion, is
     silently left alone: not logged and not deleted.
   * A descriptor that cannot be read for an IOException reason (a short file, EOF) logs the error "Failed to
     deserialize hints descriptor `<x>`" and the file is ignored (left on disk).
   * A descriptor CRC mismatch throws `ChecksumMismatchException`; `readFromFileQuietly` turns it into an FSReadError
     (261-264). The catalog catches only IOException (71), so the error leaves the static initialisation of
     `HintsService` (`HintsService` 68, then `StorageProxy` 131) and stops the start (inferred; the disk failure policy is
     not applied at that point).
2. **The `.crc32` companion (item 2).**
   * **Form:** the CRC32 of everything written to the file as a Java hexadecimal string of the 32-bit value: lowercase,
     no leading zeros, no sign (a value with the high bit set prints as 8 digits), UTF-8, no line end
     (`HintsWriter.writeChecksum`, 125-136).
   * The CRC covers the descriptor bytes (`create`, 87) and every buffer written (`writeBuffer`, 172-176). For a
     compressed file those are the compressed bytes.
   * **When written:** at close, after the fsync, the channel close and `writeStatistics`.
   * **When read:** never. `checksumFileName` is used only by the writer and by `HintsStore.delete` (176), and a search for
     `.crc32` found no reader.
   * **A missing companion, or a value that does not match the file:** as numbered steps:
     1. The catalog does not look for it at start.
     2. The reader does not open it at dispatch.
     3. Nothing is logged and the file is dispatched normally.
     4. The companion, if present, is deleted together with the file.
3. **The `-Statistics.hints` companion (item 3).**
   * **When read:** by `HintsReader.open` (82) into the reader's own descriptor, at every dispatch of the file; and by
     `readFromFile`, which only tests use.
   * **What the count is for:** the metric `hintsOnDisk` (incremented at session close, decremented at delete,
     `HintsStore` 167) and the JMX information from `getHintsInfo`. It is never compared with the hints in the file, so a
     count that does not match changes only the metric and the JMX total.
   * A missing file logs the warning at every open. Extra bytes after the long are ignored.
4. **Padding and size (item 4).**
   * The writer does not pad. `Session.close` (285-292) flushes the buffer, may fsync, and may drop the cached pages at
     a multiple of 4096 bytes (`PAGE_SIZE`, 49; 312-320). A comment calls it "page aligning", but nothing is written to
     align the file.
   * **Zero bytes after the last entry are not accepted.** The reader reads a size of 0, whose CRC is 0x2144df1c, and
     compares it with the next int, which is 0. The mismatch throws "Digest mismatch exception" and takes the
     damaged-entry path of Q67.6 item 5.
   * **A partial entry at the end** (EOF inside the size, the hint or a CRC) throws an EOFException. `computeNext` logs
     the warning "Unexpected EOF replaying hints (`<x>`), likely due to unflushed hint file on shutdown; continuing"
     and ends the file as read. The dispatch then completes and the file is deleted, so the tail is silently lost.
   * **Largest file:** `max_hints_file_size_in_mb`, default 128 (`Config` 254). The writer checks after each append
     (`HintsWriteExecutor` 214-234, 226) and then closes the file and opens a new one, so a file can exceed the limit by
     one hint. The reader checks no file size.
   * **Largest hint:** `HintsBuffer.allocate` (146-167) refuses a hint above half the buffer with an
     IllegalArgumentException "Hint of `<x>` bytes is too large - the maximum size is `<x>`". The buffer is the larger of
     twice `max_mutation_size_in_kb` and 32 MB (`HintsService` 102). `max_mutation_size_in_kb` defaults to half of the
     commit log segment size (`DatabaseDescriptor` 689-690). The reader checks no hint size; the size CRC protects it.
     Dispatch reads pages of at most 512 KB (`HintsReader` 57).
5. **Order (item 5).**
   * `HintsStore.create` (86-90) sorts the descriptors by the descriptor's timestamp, ascending. A new file is added at
     the end when its writer closes (251). A file that failed is put back at the front.
   * The timestamp in the name is not used. A timestamp in the future matters only for numbering: `openWriter` (231-244)
     names a new file with the larger of the clock and the last used timestamp plus 1.
   * No expiry is based on the file timestamp; the expiry of a hint uses its own creation time (Q67.3 item 4).

**Evidence.**
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:74-75,214-217,250-264`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsCatalog.java:58-75`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsWriter.java:49,87,125-136,172-176,285-292,312-320`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsReader.java:57,82,200-219`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsStore.java:86-90,167,176,251`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsWriteExecutor.java:214-244`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsBuffer.java:146-167`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsService.java:68,102`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/util/ChannelProxy.java:47-57`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/Config.java:254`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:689-690`
* `apache@3.11.3:src/java/org/apache/cassandra/hints/HintsWriter.java`: equal by the nature of the question, since the
  checksum writer is the same text in both trees (Q67.1 item 1).

**Confidence.** HIGH for the form of the `.crc32` text, the absence of a reader, the order and the padding; MEDIUM for
the effect of a name that differs from its descriptor and for the failure of the catalog on a descriptor CRC mismatch.

**Notes.**
* The `.crc32` text is written by the writer that is the same in Apache, so a file of HCD 2.0 has the same companion.
* A64 left the page alignment `UNANSWERED` (Q64.27.1); the answer is that the writer does not align or pad.

---

### Q67.6 — Files and hints DSE 5.1.51 cannot place

**Answer.**

1. **The host id (item 1).**
   * *A host id that never was a member.* As numbered steps:
     1. At start the catalog makes a store for every host id found in a valid descriptor, with no membership check.
     2. At each trigger, `isReadyToDispatchHints` needs the host id mapped to an address in the token metadata
        (`StorageService.getEndpointForHostId`, 3074-3077), so the store is never ready.
     3. The task, and so the conversion of A64 Q64.28.2.4, never runs. The file stays on disk until an operator deletes it,
        or until a decommission transfer; the excise (2784-2795) runs only for a removed member.
   * *The node's own host id.* As numbered steps:
     1. No code in the hints package treats it specially (the only comparison is `HintVerbHandler` 79).
     2. The failure detector says alive for the local address (`FailureDetector` 247), and the schema check compares the
        node's schema with itself.
     3. So the file is dispatched to the node itself over the messaging service (a trace line says the message to self
        goes over `MessagingService`, 1014-1015), and `HintVerbHandler` applies it. Inferred from the code.
   * **Refinement of A64 Q64.28 item 2.4:** a file whose host id is unmapped is converted only if the address vanishes
     between the trigger check and the dispatch. The trigger requires a mapped address, so a file of a host id that has no
     address is simply never scheduled. Apache's `isLive` has the same address check.
2. **An unexpected version (item 2; closes the `UNANSWERED` of A64 Q64.27 item 4).** As numbered steps:
   1. The catalog loads the file. It does not test the version (`HintsDescriptor.deserialize`, 410-437).
   2. `HintsReader.open` does not test it either.
   3. At the first page, `HintsDispatcher` 127 asks for the messaging version. Any hints version other than 1 throws an
      AssertionError.
   4. `deliver` catches it (`HintsDispatchExecutor` 298-302). `handleDispatchFailure` records the failure, which doubles
      the back-off from the write RPC timeout up to 10 minutes, marks the dispatch offset, puts the descriptor back at
      the front and logs the info "Finished hinted handoff of file `<x>` to endpoint `<x>`: `<x>`, partially". The
      AssertionError is then rethrown.
   5. `dispatch` catches only FSReadError, so the error leaves the task. The `finally` removes the scheduled-dispatch
      entry.
   6. The executor's `afterExecute` passes it to the default uncaught exception handler: the error "Exception in thread
      `<x>`" with the stack (`DebuggableThreadPoolExecutor` 185-239). `JVMStabilityInspector.inspectThrowable` does not
      stop the JVM for an AssertionError.
   7. **The dispatch thread survives** (the task is a future that captured the throwable) and goes on serving other hosts.
   8. **The other files of the same host are blocked:** the bad file is back at the front of its host's queue, so no later
      file of that host is delivered. It is retried at each trigger after the back-off, and the error repeats every
      back-off period, up to 10 minutes, for that host.
   9. **Files of other hosts are not affected.**
   * A file of an unknown version with no entries (EOF right after the descriptor) has no page, so the dispatch completes
     and the file is deleted without error.
3. **A hint of an unknown table, read from a file (item 3).** As numbered steps (`HintsReader.HintsIterator.readHint`,
   224-258):
   1. The deserializer throws `UnknownColumnFamilyException`: "Couldn't find table for cfId `<x>`. If a table was just
      created, this is likely due to the schema not being fully propagated.  Please wait for schema agreement on table
      creation.".
   2. `readHint` logs the warning "Failed to read a hint for `<x>`: `<x>` - table with id `<x>` is unknown in file `<x>`".
   3. It skips the rest of the hint's bytes and checks the hint CRC. If the CRC is good, the iterator returns nothing for
      that hint and `computeNext` goes on to the next entry. **The file is not abandoned.** If the CRC is bad, a second
      warning for the digest mismatch is logged.
   4. A mutation that has several tables is skipped as a whole if any of its tables is unknown.
   * **The stored-bytes path (A64 Q64.28.1.2).** The answer is different. `BuffersIterator` never decodes, so the sender
     neither skips nor logs. The receiver (`HintMessage.Serializer.deserialize`, 115-130) catches the exception, skips
     the bytes and builds a message that carries only the table id. `HintVerbHandler` (57-65) logs at trace "Failed to
     decode and apply a hint for `<x>`: `<x>` - table with id `<x>` is unknown" and replies. The hint is acknowledged and
     dropped, with no warning on either side.
4. **A hint naming an unknown column (item 4).**
   * *A column that is neither in the table nor among its dropped columns.* `Columns.Serializer.deserialize` (435-457,
     the file equals Apache's) asks the table for the column and then for the dropped column (`CFMetaData` 822-847), and
     throws a RuntimeException "Unknown column `<x>` during deserialization". The call comes from
     `SerializationHeader.deserializeForMessaging` (384-404) when the selection is null, as it is for a mutation.
   * *Reading from a file (the decode path).* `readHint` catches only the unknown-table exception, and `computeNext`
     catches only EOF and IO errors, so the RuntimeException leaves the iterator and the task. The effects are those of
     Q67.4 item 2 steps 1 to 5: the file stays on disk but leaves the queue until restart, an error is logged, no failure
     is recorded.
   * *Receiving.* `HintMessage.Serializer.deserialize` does not catch it, and `MessageIn.read` (149-160) lets
     non-recoverable errors through. `IncomingTcpConnection.run` (100-104) logs at trace and closes the connection. There
     is no reply, so the sender times out, treats the page as a failure and records a failure. The hint is retried after
     the back-off with the same result, so the file is stuck, and each try drops the connection (other messages on it
     are lost). Inferred from the code.
   * *A column among the dropped columns.* The fake definition (the dropped type, or the bytes type if unknown) lets the
     bytes be read. `SerializationHelper.isDropped` (126-138) then skips a cell whose timestamp is at or before the drop
     time, and `isDroppedComplexDeletion` does the same for a complex deletion (`UnfilteredSerializer` 645, 663, 671). A
     cell newer than the drop time is kept.
5. **A damaged entry (item 5).** As numbered steps:
   1. *Size CRC mismatch.* `computeNextInternal` throws an IOException "Digest mismatch exception". The size cannot be
      trusted, so the rest of the file is unreadable. The iterator turns it into an FSReadError (`HintsReader` 200-203,
      215-219; the buffers iterator the same at 297-300 and 307-319).
   2. `DispatchHintsTask.dispatch` (241-247) logs the error "Failed to dispatch hints file `<x>`: file is corrupted
      (`<x>`)", drops the dispatch position, **blacklists the descriptor** and rethrows. The file stays on disk, in the
      blacklist, until an operator deletes hints. The later files of the same host are tried at the next trigger; no
      failure is recorded, so there is no back-off.
   3. The FSReadError reaches the default uncaught exception handler: the error "Exception in thread `<x>`", then
      `JVMStabilityInspector.inspectThrowable`, then `FileUtils.handleFSError` and `DefaultFSErrorHandler.handleFSError`
      (56-86). With `disk_failure_policy` `die` the JVM is killed. With `stop` or `stop_paranoid` the node stops its
      transports. With `best_effort` the path is marked. With `ignore` nothing more happens. The default in the code is
      `ignore` (`Config` 75), but the shipped `dse-db/conf/cassandra.yaml` sets `stop` (229). **With the shipped yaml, one
      bad size CRC stops the node's transports.** This closes the "disk failure policy not traced" part of A64 Q64.27
      item 4.
   4. *Hint CRC mismatch.* `readHint` (248-257) logs the warning "Failed to read a hint for `<x>`: `<x>` - digest mismatch
      for hint at position `<x>` in file `<x>`" and returns nothing, so the iterator goes on. The buffers iterator
      (321-337) logs "Failed to read a hint for `<x>` - digest mismatch for hint at position `<x>` in file `<x>`" and also
      skips.
   5. In the decode path, a damaged hint body that reads past its limit makes the limit check throw "Digest mismatch
      exception" (`ChecksummedDataInput` 153-157), which takes the route of step 1. An overread at EOF takes the EOF route
      of Q67.5 item 4.
   6. A skipped hint is dropped when the dispatch of the file completes and the file is deleted.

**Evidence.**
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsCatalog.java:58-75`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsStore.java:121-129`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:410-437`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatcher.java:127`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatchExecutor.java:225-312`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsReader.java:200-258,297-337`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintMessage.java:115-130`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintVerbHandler.java:57-65,79`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/ChecksummedDataInput.java:153-157`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/Columns.java:435-457`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:384-404`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/SerializationHelper.java:126-138`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:645,663,671`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/CFMetaData.java:822-847`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessageIn.java:149-160`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/IncomingTcpConnection.java:100-104`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1014-1015`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2784-2795,3074-3077`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/DefaultFSErrorHandler.java:56-86`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/concurrent/DebuggableThreadPoolExecutor.java:185-239`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:247`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/Config.java:75`
* `bdp@5.1.51:dse-db/conf/cassandra.yaml:229`

**Confidence.** HIGH for items 2, 3 (decode path) and 5; MEDIUM for the node's own host id, for the receiving side of
an unknown column, and for the stuck-file consequences, all inferred from the code.

**Notes.**
* A damaged size CRC is the one case in this question that can stop a node under the shipped yaml.
* A file of an unknown version blocks its host until an operator removes it.

---

### Q67.7 — The dispatch conditions

**Answer.**

1. **The schema check (item 1).** As numbered steps, at each run of `HintsDispatchTrigger` (59-70), for each store:
   1. the store is not already scheduled,
   2. `isReadyToDispatchHints` holds: the address is mapped, the failure detector says alive, and the last failure is
      older than the back-off,
   3. the store has a writer or files,
   4. the schema check: the peer's gossiped `SCHEMA` application state is parsed as a UUID
      (`EndpointState.getSchemaVersion`, 165-171; none if absent, `Gossiper.getSchemaVersion`, 2025-2029) and compared by
      `Schema.isSameVersion` (574-578). It holds if the value is present and equals the local real version **or** the
      local alternative version.
   * The alternative version is a second digest that leaves out the `cdc` column (DB-1477, `Schema.updateVersion`,
     595-601). `Schema.getVersion` (546-551) announces the alternative one while any node is on 3.0 (DSE 5.0). Apache's
     `Schema.java` was not compared.
   * **When:** once per trigger and store, not per page. A running dispatch aborts only on liveness or pause
     (`HintsDispatchExecutor` 272).
   * **Settings:** none turns it off. The hints package reads only the maximum number of hint buffers
     (`HintsBufferPool` 38) among its system properties.
   * **Log:** nothing is logged when a store is held back; the trigger has no logger.
2. **Afterwards (item 2).** The next trigger offers the file again. `HintsService.startDispatch` (207-218) schedules the
   trigger at a fixed delay of 10 seconds, with an initial delay of 10 seconds. No event (restart, gossip change) is
   needed. The back-off also applies after any earlier failure.
3. **Liveness (item 3).** From `FailureDetector.isAlive` only (245-257): true for the local address, otherwise
   `EndpointState.isAlive`. The native transport, `STATUS`, `RPC_READY` and other states are not looked at. The same
   check is the abort condition during a dispatch (`HintsService` 106, `HintsDispatchExecutor` 272). The address comes
   from the token metadata, so a peer not yet mapped is not ready.

**Evidence.**
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatchTrigger.java:59-70`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsStore.java:121-129`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsService.java:106,207-218`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsDispatchExecutor.java:272`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hints/HintsBufferPool.java:38`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:165-171`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2025-2029`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java:245-257`
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/Schema.java:546-551,574-578,595-601`

**Confidence.** HIGH.

**Notes.**
* After a rollback, hints for a target with another schema version wait without any log line until the versions match.
* The DB-1477 alternative digest matters only while a node is on 3.0.
