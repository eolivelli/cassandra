# Answers to Q67 — DSE 5.1: the hints files a rolled-back node must deliver

| | |
|---|---|
| Questionnaire | `Q67-dse51-hints.md` |
| DSE version inspected | `5.1.51`: tag `5.1.51`, commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba` |
| Secondary versions | none |
| Comparison baseline | Apache Cassandra 3.11.3 (tag `cassandra-3.11.3`) |
| Collector | Bob |
| Date | 2026-11-09 |
| Completeness | 3 answered / 7 total, 0 UNANSWERED |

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
