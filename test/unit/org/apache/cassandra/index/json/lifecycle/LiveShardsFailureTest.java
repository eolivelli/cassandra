/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.json.lifecycle;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import com.google.common.collect.Sets;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.ReadFailureException;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;

import org.apache.cassandra.concurrent.ExecutorFactory;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.EngineProbe;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.NodeJournals;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.write.QueueSpace;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.SSTableAddingNotification;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.Ref;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What fails or waits while the shards of an index open or close: a shard that cannot be created, a drop during the
 * opening, a write that started before the opening, and a batch that still runs when the shards close.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "creation of the second shard",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                           targetMethod = "createShard",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$3.shard() == 1",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.SECOND_SHARD + "\")"),
                   @BMRule(name = "a shard created",
                           targetClass = "org.apache.cassandra.index.json.shard.IndexShard",
                           targetMethod = "create",
                           targetLocation = FaultPointRule.AT_EXIT,
                           action = "org.apache.cassandra.index.json.lifecycle.LiveShardsFailureTest.created($!)"),
                   @BMRule(name = "opening of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.Journal",
                           targetMethod = "open",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.OPEN_JOURNAL + "\")"),
                   @BMRule(name = "a file of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "writeFile",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.WRITE_JOURNAL + "\")"),
                   @BMRule(name = "creation of the queues",
                           targetClass = "org.apache.cassandra.index.json.write.TableQueues",
                           targetMethod = "of",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.CREATE_QUEUES + "\")"),
                   @BMRule(name = "put of a row of the test keyspace",
                           targetClass = "^org.apache.cassandra.db.memtable.Memtable",
                           isInterface = true,
                           targetMethod = "put",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$1.metadata().keyspace.equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.PUT + "\")"),
                   @BMRule(name = "wait for the writes without an indexer",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
                           targetMethod = "checkWritesWithoutIndexer",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.WRITE_BARRIER + "\")"),
                   @BMRule(name = "a check that has looked at the rows of the table",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle$WritesCheck",
                           targetMethod = "run",
                           targetLocation = "AT INVOKE earlierWritesEnded" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.CHECKED + "\")"),
                   @BMRule(name = "deletion of the files of an index without shards",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                           targetMethod = "deleteFiles(org.apache.cassandra.db.ColumnFamilyStore, java.lang.String)",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.DELETE_FILES + "\")"),
                   @BMRule(name = "the publication of the shards that opened",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
                           targetMethod = "openUnderLock",
                           targetLocation = "AT INVOKE publish" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.PUBLISH + "\")"),
                   @BMRule(name = "a truncate of the open shards",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                           targetMethod = "truncate",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.EMPTY_SHARDS + "\")"),
                   @BMRule(name = "a truncate given to its thread",
                           targetClass = "org.apache.cassandra.concurrent.ThreadPoolExecutorPlus",
                           targetMethod = "submit(java.util.concurrent.Callable)",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "callerEquals(\"org.apache.cassandra.index.json.lifecycle." +
                                       "LiveShards$Truncates.submit\", true, true)",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.START_TRUNCATE + "\")"),
                   @BMRule(name = "the documents of a shard deleted by a truncate",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "truncate",
                           targetLocation = "AT INVOKE deleteAll" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.DELETE_ALL + "\")"),
                   @BMRule(name = "the commit of a truncate",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "truncate",
                           targetLocation = "AT INVOKE commit" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.TRUNCATE_COMMIT + "\")"),
                   @BMRule(name = "a read that has taken the ranges to report",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                           targetMethod = "unbuilt",
                           targetLocation = FaultPointRule.AT_EXIT,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.TAKE_REPORT + "\")"),
                   @BMRule(name = "a row read by a build",
                           targetClass = "org.apache.cassandra.index.json.write.TableQueues",
                           targetMethod = "enqueueBuild",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.BUILD_ROW + "\")"),
                   @BMRule(name = "the close of the shards of a dropped index",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                           targetMethod = "close",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$3",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.CLOSE_DROPPED + "\")"),
                   @BMRule(name = "a keyspace without tables that is still in the schema",
                           targetClass = "org.apache.cassandra.schema.Schema",
                           targetMethod = "unload",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.UNLOAD_KEYSPACE + "\")"),
                   @BMRule(name = "a flush of the test keyspace",
                           targetClass = "org.apache.cassandra.db.memtable.Flushing",
                           targetMethod = "createFlushWriter",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$1.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.FLUSH + "\")"),
                   @BMRule(name = "the refresh at the end of the build of the last shard",
                           targetClass = "org.apache.cassandra.index.json.builds.TableBuilds$Build$Scan",
                           targetMethod = "showApplied",
                           targetLocation = "AT INVOKE refresh" + FaultPointRule.COMPILE,
                           condition = "$0.shard.slice().right.isMinimum()",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.BUILD_REFRESH + "\")"),
                   @BMRule(name = "the record of the sstables received",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.SSTableRecords",
                           targetMethod = "recordReceived",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.RECORD_RECEIVED + "\")"),
                   @BMRule(name = "the sstables recorded in the shards that a transaction found",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = "AT INVOKE sstablesCommitting" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.RECORDED + "\")"),
                   @BMRule(name = "the record of a slice built whole",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.SSTableRecords",
                           targetMethod = "recordRangeBuilt",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.RECORD_RANGE_BUILT + "\")"),
                   @BMRule(name = "the incremental backup of sstables",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "maybeIncrementallyBackup",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.BACKUP + "\")"),
                   @BMRule(name = "a batch applied to a shard",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "apply",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.APPLY + "\")"),
                   @BMRule(name = "charges of entries given back",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "uncharge",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "!$1.isEmpty()",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.UNCHARGE + "\")"),
                   @BMRule(name = "a read of a row of the table for a refresh entry",
                           targetClass = "org.apache.cassandra.index.json.write.TableRows",
                           targetMethod = "read",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.BASE_READ + "\")"),
                   @BMRule(name = "a compaction that has chosen the sstables it checks before it purges",
                           targetClass = "org.apache.cassandra.db.compaction.CompactionTask",
                           targetMethod = "createCompactionOperation",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$1.realm.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.COMPACTION + "\")"),
                   @BMRule(name = "the check of a document that a shard is given",
                           targetClass = "org.apache.cassandra.index.json.engine.ShardFields",
                           targetMethod = "check",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.CHECK_DOCUMENT + "\")") })
public class LiveShardsFailureTest extends CQLTester
{
    static final String SECOND_SHARD = "creation of the second shard";
    static final String OPEN_JOURNAL = "opening of the journal";
    static final String WRITE_JOURNAL = "file of the journal";
    static final String CREATE_QUEUES = "creation of the queues";
    static final String PUT = "put of a row";
    static final String WRITE_BARRIER = "wait for the writes without an indexer";
    static final String CHECKED = "check that looked at the rows";
    static final String DELETE_FILES = "deletion of the files";
    static final String PUBLISH = "publication of the shards";
    static final String EMPTY_SHARDS = "truncate of the open shards";
    static final String START_TRUNCATE = "start of a truncate";
    static final String DELETE_ALL = "deletion of every document";
    static final String TRUNCATE_COMMIT = "commit of a truncate";
    static final String TAKE_REPORT = "ranges to report taken by a read";
    static final String BUILD_ROW = "row read by a build";
    static final String FLUSH = "flush of the test keyspace";
    static final String CLOSE_DROPPED = "close of the shards of a dropped index";
    static final String UNLOAD_KEYSPACE = "removal of a keyspace from the schema";
    static final String RECORD_RECEIVED = "record of the sstables received";
    static final String RECORDED = "sstables recorded";
    static final String RECORD_RANGE_BUILT = "record of a slice built whole";
    static final String BACKUP = "incremental backup of sstables";
    static final String BUILD_REFRESH = "refresh at the end of the build of the last shard";
    static final String APPLY = "apply of a batch";
    static final String UNCHARGE = "charges given back";
    static final String BASE_READ = "read of a row for a refresh entry";
    static final String COMPACTION = "start of a compaction";
    static final String CHECK_DOCUMENT = "check of a document";

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
    }

    /** The tables of the test before are dropped in the background, while the tests count what is open. */
    @Before
    public void awaitEarlierDrops()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> NodeShards.node().openShards() == 0 && NodeJournals.disks().journals().isEmpty());
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    @Test
    public void testFailureToCreateAShard() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        int open = NodeShards.node().openShards();
        long used = QueueSpace.writes().used();
        JsonIndex index;
        try (Fault fault = FaultPoints.fail(SECOND_SHARD, () -> new IOException("broken disk")))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> index.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class)
            .hasRootCauseMessage("broken disk");
            assertThat(fault.hits()).isEqualTo(1);
        }
        assertThat(index.status().failure()).isEqualTo("The initialization of the index failed: " +
                                                       "java.io.IOException: broken disk");
        assertThat(IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE,
                                                              "docs"))
        .isEqualTo(Index.Status.BUILD_FAILED);

        // nothing is open, and the first shard was closed and deleted
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(index.writes().queues()).isNull();
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(QueueSpace.writes().used()).isEqualTo(used);
        assertThat(RefreshScheduler.node().tables()).doesNotContain(currentTableMetadata().toString());
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
        {
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), data);
            assertThat(ShardPaths.indexDirectory(tableDirectory, index.lifecycle().view().nonce())).doesNotExist();
        }
        // the writes go on without the index
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        assertThat(execute("SELECT doc FROM %s WHERE k = 1").size()).isEqualTo(1);

        // an initialization that succeeds opens the shards, and the row is built
        index.lifecycle().getInitializationTask().call();
        assertThat(index.lifecycle().shards()).isNotNull();
        assertThat(index.status().failure()).isNull();
        assertThat(index.writes().queues()).isNotNull();
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(isStored(index, 1)).isTrue();
    }

    private static void awaitStatus(String index, Index.Status status)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status(index) == status);
    }

    /** @return whether the readers of the shards see a document of the key */
    private static boolean isStored(JsonIndex index, int key) throws IOException
    {
        ByteBuffer partitionKey = Int32Type.instance.decompose(key);
        long token = DatabaseDescriptor.getPartitioner().getToken(partitionKey).getLongValue();
        for (IndexShard shard : index.lifecycle().shards().shards())
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                if (reader.lookup(DocumentBuilder.key(partitionKey, token)) != null)
                    return true;
            }
        }
        return false;
    }

    /**
     * The journal cannot be written: no queue opens, and the shards are closed and deleted.
     */
    @Test
    public void testFailureToOpenTheJournal() throws Throwable
    {
        testFailedOpening(OPEN_JOURNAL);
    }

    /**
     * No copy of the journal can be written: the status gives the reason of the disk.
     */
    @Test
    public void testFailureToWriteTheJournal() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        Set<Journal> journals = NodeJournals.disks().journals();
        JsonIndex index;
        try (Fault fault = FaultPoints.fail(WRITE_JOURNAL, () -> new IOException("No space left on device")))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> index.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class)
            .hasRootCauseMessage("No space left on device");
        }
        assertThat(index.status().failure()).contains("No copy of the journal of ")
                                            .endsWith("java.io.IOException: No space left on device");
        assertThat(NodeJournals.disks().journals()).isEqualTo(journals);
        assertNoFiles(index);
    }

    /**
     * A failure once the journal is open closes and deletes it too.
     */
    @Test
    public void testFailureAfterTheJournalIsOpen() throws Throwable
    {
        testFailedOpening(CREATE_QUEUES);
    }

    /** The shards that {@link #testFailedOpening} finds created. */
    private static final Queue<IndexShard> created = new ConcurrentLinkedQueue<>();

    /** Called by a rule. */
    public static void created(IndexShard shard)
    {
        created.add(shard);
    }

    private void testFailedOpening(String point) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        int open = NodeShards.node().openShards();
        Set<Journal> journals = NodeJournals.disks().journals();
        Set<Journal> opened = ConcurrentHashMap.newKeySet();
        created.clear();
        JsonIndex index;
        try (Fault fault = FaultPoints.fail(point, () -> {
            opened.addAll(NodeJournals.disks().journals());
            return new IllegalStateException("broken disk");
        }))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> index.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class)
            .hasRootCauseMessage("broken disk");
            assertThat(fault.hits()).isEqualTo(1);
        }
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(index.writes().queues()).isNull();
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(NodeJournals.disks().journals()).isEqualTo(journals);
        opened.removeAll(journals);
        assertThat(opened).hasSize(point.equals(CREATE_QUEUES) ? 1 : 0);
        for (Journal journal : opened)
            assertThat(journal.awaitClosed(0)).as("The files of the journal are closed").isTrue();
        assertThat(created).isNotEmpty();
        for (IndexShard shard : created)
            assertThat(EngineProbe.openViews(shard.engineBehindTheQueue())).as(shard.toString()).isZero();
        assertNoFiles(index);
    }

    private static Index.Status status(String index)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index);
    }

    /**
     * A drop of the index while its shards open returns at once, on the thread that applies the schema; what the
     * opening creates is closed and deleted once it ends.
     */
    @Test
    public void testDropDuringTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        int open = NodeShards.node().openShards();
        Set<Journal> journals = NodeJournals.disks().journals();
        JsonIndex index;
        try (Fault fault = FaultPoints.stop(SECOND_SHARD))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            fault.awaitHit();
            assertReturns(fault, () -> dropIndex("DROP INDEX %s.docs"));
            assertThat(index.lifecycle().initialization().isDone()).isFalse();
            // what deletes the files waits for the opening, which would create some again behind it
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> isAnyClosingShards() || isAnyDeletingFiles());
            assertThat(isAnyDeletingFiles()).isFalse();
            assertThat(index.lifecycle().closing().isDone()).isFalse();
        }
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);

        assertThat(index.lifecycle().shards()).isNull();
        assertThat(index.writes().queues()).isNull();
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(QueueSpace.writes().used()).isZero();
        assertThat(RefreshScheduler.node().tables()).doesNotContain(currentTableMetadata().toString());
        assertThat(NodeJournals.disks().journals()).isEqualTo(journals);
        assertNoFiles(index);
    }

    /**
     * A drop of an index whose opening failed returns while the deletion of its files is held by the disk.
     */
    @Test
    public void testDropAfterAFailedOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index;
        try (Fault fault = FaultPoints.fail(SECOND_SHARD, () -> new IOException("broken disk")))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> index.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class);
        }
        try (Fault delete = FaultPoints.stop(DELETE_FILES))
        {
            assertReturns(delete, () -> dropIndex("DROP INDEX %s.docs"));
            delete.awaitHit();
            assertThat(index.lifecycle().closing().isDone()).isFalse();
        }
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertNoFiles(index);
    }

    /**
     * The shards close while the keyspace is dropped: its tables are closed, but the schema still has them. The read
     * that waits fails as one of an unknown table, and everything that the index held is given back.
     */
    @Test
    public void testDropOfTheKeyspace() throws Throwable
    {
        long writes = QueueSpace.writes().used();
        long refreshes = QueueSpace.refreshes().used();
        long uncaught = StorageMetrics.uncaughtExceptions.getCount();
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                         "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        String name = keyspace + '.' + createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndex(keyspace, "CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        ColumnFamilyStore table = getColumnFamilyStore(keyspace, currentTable());
        JsonIndex index = (JsonIndex) table.indexManager.getIndexByName("docs");
        LiveShards shards = index.lifecycle().shards();
        String nonce = index.lifecycle().view().nonce();
        assertThat(NodeShards.node().openShards()).isPositive();

        try (Fault unload = FaultPoints.stop(UNLOAD_KEYSPACE);
             Fault close = FaultPoints.stop(CLOSE_DROPPED))
        {
            execute("INSERT INTO " + name + " (k, doc) VALUES (1, '{\"a\":1}')");
            // for the writes until a time to come, so that no refresh ends the wait
            long future = nanoTime() + TimeUnit.HOURS.toNanos(1);
            Future<?> read = shards.awaitVisible(shard -> true, future, Long.MAX_VALUE);
            assertThat(read).isNotNull();
            assertThat(read.isDone()).isFalse();

            Thread drop = new Thread(() -> schemaChange("DROP KEYSPACE " + keyspace));
            drop.start();
            close.awaitHit();
            unload.awaitHit();
            assertThat(Schema.instance.getTableMetadata(table.metadata.id)).isNotNull();
            assertThatThrownBy(() -> read.get(1, TimeUnit.MINUTES))
            .hasRootCauseInstanceOf(TableNotFoundException.class);

            // the close does not wait for the end of the drop
            close.close();
            index.lifecycle().closing().get(1, TimeUnit.MINUTES);
            assertThat(NodeShards.node().openShards()).isZero();
            assertThat(NodeJournals.disks().journals()).isEmpty();
            for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
                assertThat(ShardPaths.indexDirectory(ShardPaths.tableDirectory(table.getDirectories(), data), nonce))
                .doesNotExist();
            unload.close();
            drop.join(TimeUnit.MINUTES.toMillis(1));
            assertThat(drop.isAlive()).isFalse();
        }
        assertThat(QueueSpace.writes().used()).isEqualTo(writes);
        assertThat(QueueSpace.refreshes().used()).isEqualTo(refreshes);
        assertThat(RefreshScheduler.node().waits()).isZero();
        assertThat(RefreshScheduler.node().tables()).noneMatch(open -> open.contains(keyspace));
        assertThat(StorageMetrics.uncaughtExceptions.getCount()).isEqualTo(uncaught);
    }

    /**
     * A drop held by the disk does not hold the close of an index of another table dropped later.
     */
    @Test
    public void testCloseDoesNotWaitForAnotherOne() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX held ON %s (doc) USING 'JsonIndex'");
        JsonIndex held = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("held");
        held.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            dropIndex("DROP INDEX %s.held");

            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
            dropIndex("DROP INDEX %s.docs");
            index.lifecycle().closing().get(1, TimeUnit.MINUTES);
            assertThat(held.lifecycle().closing().isDone()).isFalse();
            assertNoFiles(index);
        }
        held.lifecycle().closing().get(1, TimeUnit.MINUTES);
    }

    /**
     * The close of a dropped index waits for the shard that another index of the table creates before it deletes the
     * directory that they share, if it is empty.
     */
    @Test
    public void testDeletionWaitsForACreation() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex first = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        first.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        JsonIndex second;
        try (Fault apply = FaultPoints.stop(APPLY); Fault create = FaultPoints.stop(SECOND_SHARD))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            dropIndex("DROP INDEX %s.docs");
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            second = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            create.awaitHit();
            apply.close();
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> first.lifecycle().closing().isDone() || isAnyDeletingFiles());
            assertThat(first.lifecycle().closing().isDone()).isFalse();
        }
        first.lifecycle().closing().get(1, TimeUnit.MINUTES);
        second.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertNoFiles(first);
        for (Path directory : second.lifecycle().shards().indexDirectories())
            assertThat(directory).isDirectory();
    }

    private interface Statement
    {
        void run() throws Throwable;
    }

    /**
     * Runs a statement that must not wait for what the fault holds, which is released when it does.
     */
    private static void assertReturns(Fault held, Statement statement) throws Throwable
    {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try
            {
                statement.run();
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "statement");
        thread.start();
        thread.join(TimeUnit.SECONDS.toMillis(30));
        if (thread.isAlive())
        {
            held.close();
            throw new AssertionError("The statement waits for the held step: " + held);
        }
        if (failure.get() != null)
            throw failure.get();
    }

    /** @return whether a thread waits for a lock in the deletion of the files of an index */
    private static boolean isAnyDeletingFiles()
    {
        return isAny(Thread.State.WAITING, LiveShards.class, "deleteFiles");
    }

    /** @return whether a thread waits for an opening to close the shards of an index */
    private static boolean isAnyClosingShards()
    {
        return isAny(Thread.State.BLOCKED, IndexLifecycle.class, "closeUnpublished");
    }

    private static boolean isAny(Thread.State state, Class<?> in, String method)
    {
        for (Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet())
        {
            if (thread.getKey().getState() != state)
                continue;
            for (StackTraceElement frame : thread.getValue())
            {
                if (frame.getClassName().equals(in.getName()) && frame.getMethodName().equals(method))
                    return true;
            }
        }
        return false;
    }

    /**
     * A check that looked at the rows before a truncate, which then drops a queued write whose row stays, does not
     * report the index as built.
     */
    @Test
    public void testTruncateDuringTheCheckOfTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index;
        try (Fault checked = FaultPoints.stop(CHECKED))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            checked.awaitHit();
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            index.getTruncateTask(0).call();
            // the check that the truncate started, which comes to the same end, is held
            try (Fault next = FaultPoints.stop(WRITE_BARRIER))
            {
                checked.close();
                next.awaitHit();
                assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            }
        }
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(isStored(index, 1)).isTrue();
    }

    private void assertNoFiles(JsonIndex index)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
        {
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), data);
            assertThat(ShardPaths.indexDirectory(tableDirectory, index.lifecycle().view().nonce())).doesNotExist();
        }
    }

    /**
     * A write that took no indexer before the shards opened, and puts its row while they open, is waited for: the
     * index then finds the row in the memtable and builds it before it claims it.
     */
    @Test
    public void testWriteRacingTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        AtomicReference<Throwable> writeFailure = new AtomicReference<>();
        Thread write;
        JsonIndex index;
        try (Fault put = FaultPoints.stop(PUT); Fault barrier = FaultPoints.delay(WRITE_BARRIER, 0))
        {
            write = new Thread(() -> {
                try
                {
                    execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
                }
                catch (Throwable t)
                {
                    writeFailure.set(t);
                }
            });
            write.start();
            // the write holds no indexer, as the table has no index yet, and has not put its row
            put.awaitHit();
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            // the shards are open, and the opening waits for the writes that started before
            barrier.awaitHit();
            assertThat(index.lifecycle().initialization().isDone()).isFalse();
        }
        write.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(writeFailure.get()).isNull();
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);

        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isTrue();
        assertThat(isStored(index, 1)).isTrue();
    }

    /** Creates a table with rows of the keys from 1 on in an sstable, and its index. */
    private JsonIndex createIndexOfRows(int rows) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        for (int key = 1; key <= rows; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":1}");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        return (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
    }

    /**
     * A truncate while a build has read a row does not wait for the build, whose row is refused: the index is built at
     * once, without the row, and with those written afterwards.
     */
    @Test
    public void testTruncateDuringABuild() throws Throwable
    {
        JsonIndex index;
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            index = createIndexOfRows(1);
            read.awaitHit();
            assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            assertReturns(read, () -> execute("TRUNCATE %s"));
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        }
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"a\":2}");
        // the next build waits for the end of the one that was held
        index.getTruncateTask(0).call();
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(isStored(index, 1)).isFalse();
        assertThat(isStored(index, 2)).isTrue();
        assertThat(QueueSpace.builds().used()).isZero();
    }

    /**
     * Creates a table with an sstable of 1000 rows and others of 200 rows, and its index, which has only the rows of
     * the first one.
     */
    private JsonIndex createIndexOfSSTables(int others) throws Throwable
    {
        // one sstable is added again and again, and can be backed up once
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH incremental_backups = false");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        for (int key = 1; key <= 1000; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":1}");
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        for (int i = 0; i < others; i++)
        {
            for (int key = 1; key <= 200; key++)
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 10_000 * (i + 1) + key, "{\"a\":1}");
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }
        Set<SSTableReader> small = new HashSet<>();
        for (Set<SSTableReader> sstable : smallSSTables())
            small.addAll(sstable);
        JsonIndex index = createIndexWithout(small);
        table.getTracker().addInitialSSTablesWithoutUpdatingSize(small);
        return index;
    }

    /** Takes the sstables from the table before its index is created, which so has none of their rows. */
    private JsonIndex createIndexWithout(Set<SSTableReader> sstables) throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.getTracker().removeUnsafe(sstables);
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        return (JsonIndex) table.indexManager.getIndexByName("docs");
    }

    /** The index lacks rows that the table has: only the build under test can bring them to it. */
    private void assertMissesRows() throws Throwable
    {
        assertThat(Sets.difference(keys(executeNet("SELECT k FROM %s")), keys(executeNet(QUERY)))).isNotEmpty();
    }

    /** @return the sstables of 200 rows, one in each set */
    private List<Set<SSTableReader>> smallSSTables()
    {
        List<Set<SSTableReader>> small = new ArrayList<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            if (sstable.getTotalRows() == 200)
                small.add(Set.of(sstable));
        }
        return small;
    }

    /** The table gets sstables that it had, as from a stream, or as from an import when that is null. */
    private void add(StreamOperation stream, Set<SSTableReader> sstables)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        if (stream != null)
            committing(stream, sstables);
        table.addSSTables(sstables, stream == null ? OperationType.UNKNOWN : OperationType.STREAM);
    }

    private TimeUUID committing(StreamOperation stream, Set<SSTableReader> sstables)
    {
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        OperationType operation = stream == null ? OperationType.UNKNOWN : OperationType.STREAM;
        getCurrentColumnFamilyStore().indexManager.onSSTablesCommitting(transaction, operation, stream, List.of(),
                                                                        sstables, null);
        return transaction;
    }

    private static void awaitEndOfBuilds()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> CompactionManager.instance.active.getTableOperations().isEmpty());
    }

    private static final String QUERY = "SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}}')";

    /**
     * Asserts which tokens the index reports, and what its queries answer: they are refused in each range that is not
     * indexed, have a warning in each one that is incomplete, where they can miss rows, and find every row without a
     * warning in the others. All the documents of the table match.
     */
    private void assertReported(JsonIndex index, TokenIntervals notIndexed, TokenIntervals incomplete)
    throws Throwable
    {
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(unbuilt(index)).isEqualTo(notIndexed);
        assertThat(incomplete(index)).isEqualTo(TokenIntervals.difference(incomplete, notIndexed));
        for (TokenIntervals.Interval interval : notIndexed.intervals())
            assertRefused(QUERY + " AND " + tokens(interval), RequestFailureReason.INDEX_NOT_AVAILABLE);
        for (TokenIntervals.Interval interval : TokenIntervals.difference(incomplete, notIndexed).intervals())
            assertThat(answer(interval, false))
            .containsExactly("The answer of the JSON index docs can miss rows received by an import or a repair " +
                             "until they are indexed");
        TokenIntervals reported = TokenIntervals.union(notIndexed, incomplete);
        TokenIntervals others = TokenIntervals.difference(TokenIntervals.ALL, reported);
        for (TokenIntervals.Interval interval : others.intervals())
            assertThat(answer(interval, true)).isEmpty();
        long rows = 0;
        for (TokenIntervals.Interval interval : others.intervals())
            rows += executeNet("SELECT k FROM %s WHERE " + tokens(interval)).all().size();
        assertThat(rows).isPositive();
    }

    /**
     * Asserts that the index finds only rows of the table in these tokens, or all of them.
     *
     * @return the warnings of the answer
     */
    private List<String> answer(TokenIntervals.Interval interval, boolean isWhole) throws Throwable
    {
        ResultSet answer = executeNet(QUERY + " AND " + tokens(interval));
        Set<Integer> found = keys(answer);
        Set<Integer> expected = keys(executeNet("SELECT k FROM %s WHERE " + tokens(interval)));
        assertThat(Sets.difference(found, expected)).as("not in the table").isEmpty();
        if (isWhole)
            assertThat(Sets.difference(expected, found)).as("missed").isEmpty();
        return answer.getExecutionInfo().getWarnings();
    }

    private static String tokens(TokenIntervals.Interval interval)
    {
        return "token(k) >= " + interval.first() + " AND token(k) <= " + interval.last();
    }

    private static Set<Integer> keys(ResultSet rows)
    {
        Set<Integer> keys = new HashSet<>();
        for (Row row : rows)
            keys.add(row.getInt("k"));
        return keys;
    }

    /** The streams of a node that leaves or moves, and those of {@code nodetool rebuild}. */
    private static final Set<StreamOperation> BY_RANGE = Set.of(StreamOperation.DECOMMISSION,
                                                                StreamOperation.REGION_DECOMMISSION,
                                                                StreamOperation.RESTORE_REPLICA_COUNT,
                                                                StreamOperation.RELOCATION,
                                                                StreamOperation.REBUILD);

    private static TokenIntervals unbuilt(JsonIndex index)
    {
        return index.lifecycle().shards().unbuilt().notIndexed();
    }

    private static TokenIntervals incomplete(JsonIndex index)
    {
        return index.lifecycle().shards().unbuilt().incomplete();
    }

    /** @return the tokens from the first to the last key of each sstable, in which the ring has no bound */
    private static TokenIntervals tokens(Set<SSTableReader> sstables)
    {
        List<TokenIntervals.Interval> tokens = new ArrayList<>();
        for (SSTableReader sstable : sstables)
            tokens.add(new TokenIntervals.Interval(sstable.getFirst().getToken().getLongValue(),
                                                   sstable.getLast().getToken().getLongValue()));
        return TokenIntervals.of(tokens);
    }

    /**
     * From the commit of a stream or an import until its rows are built only the ranges of its sstables are reported:
     * as incomplete for a small repair and a small import, as not indexed for a node that leaves or moves and for
     * {@code nodetool rebuild}. A bootstrap makes the index refuse every query.
     */
    @Test
    public void testStatusWhileStreamedSSTablesAreBuilt() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        int repairPercent = settings.large_repair_percent;
        int importPercent = settings.large_import_percent;
        settings.large_repair_percent = 25;
        settings.large_import_percent = 25;
        List<StreamOperation> streams = new ArrayList<>(List.of(StreamOperation.values()));
        // an import
        streams.add(null);
        try
        {
            for (StreamOperation stream : streams)
            {
                dropIndex("DROP INDEX %s.docs");
                index = createIndexWithout(sstables);
                if (stream != null)
                {
                    TimeUUID aborted = committing(stream, sstables);
                    assertReportedFor(stream, index, sstables);
                    table.indexManager.onTransactionAborted(aborted);
                    assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
                }
                try (Fault read = FaultPoints.stop(BUILD_ROW))
                {
                    add(stream, sstables);
                    read.awaitHit();
                    assertReportedFor(stream, index, sstables);
                    if (!incomplete(index).intervals().isEmpty())
                        assertMissesRows();
                }
                awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
                // the end of a build that the index does not wait for
                awaitEndOfBuilds();
                awaitNothingUnbuilt(index);
                assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
            }
        }
        finally
        {
            settings.large_repair_percent = repairPercent;
            settings.large_import_percent = importPercent;
        }
        assertThat(isStored(index, 10_001)).isTrue();
        assertThat(QueueSpace.builds().used()).isZero();
    }

    private void assertReportedFor(StreamOperation stream, JsonIndex index, Set<SSTableReader> sstables)
    throws Throwable
    {
        if (stream == StreamOperation.BOOTSTRAP)
            assertEveryQueryRefused();
        else if (stream != null && BY_RANGE.contains(stream))
            assertReported(index, tokens(sstables), TokenIntervals.NONE);
        else
            assertReported(index, TokenIntervals.NONE, tokens(sstables));
    }

    private void assertEveryQueryRefused()
    {
        assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        assertRefused(QUERY, RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        for (String part : new String[]{ "token(k) < 0", "token(k) >= 0" })
            assertRefused(QUERY + " AND " + part, RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
    }

    private static void awaitNothingUnbuilt(JsonIndex index)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> unbuilt(index).equals(TokenIntervals.NONE)
                                                                   && incomplete(index).equals(TokenIntervals.NONE));
    }

    /**
     * The tokens of the slice of a shard stay not indexed until the rows are visible there, not only queued. Those of
     * the other slices are answered for already.
     */
    @Test
    public void testEndOfTheBuildOfADecommission() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        assertThat(index.lifecycle().shards().shards().size()).isGreaterThan(1);
        Set<SSTableReader> sstables = smallSSTables().get(0);
        SSTableReader sstable = sstables.iterator().next();
        Range<Token> last = null;
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
        {
            if (queue.slice().right.isMinimum())
                last = queue.slice();
        }
        // the sstable has rows in more than one slice
        assertThat(last.left).isBetween(sstable.getFirst().getToken(), sstable.getLast().getToken().prevValidToken());
        long bound = last.left.getLongValue();
        String query = "SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}}')";
        getCurrentColumnFamilyStore().getTracker().removeUnsafe(sstables);
        try (Fault refresh = FaultPoints.stop(BUILD_REFRESH))
        {
            add(StreamOperation.DECOMMISSION, sstables);
            refresh.awaitHit();
            // the scans of the other shards end
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> CompactionManager.instance.active.getTableOperations().size() == 1);
            assertThat(unbuilt(index)).isEqualTo(TokenIntervals.intersection(tokens(sstables),
                                                                             UnbuiltRanges.tokensOf(List.of(last))));
            assertThat(index.lifecycle().shards().unindexedRanges()).isEqualTo(1);
            assertRefused(query, RequestFailureReason.INDEX_NOT_AVAILABLE);
            assertRefused(query + " AND token(k) > " + bound, RequestFailureReason.INDEX_NOT_AVAILABLE);
            int others = executeNet("SELECT k FROM %s WHERE token(k) <= " + bound).all().size();
            assertThat(executeNet(query + " AND token(k) <= " + bound).all()).hasSize(others);
        }
        awaitNothingUnbuilt(index);
        assertThat(index.lifecycle().shards().unindexedRanges()).isZero();
        assertThat(executeNet(query).all()).hasSize(1200);
    }

    /**
     * A stream that fails once the table has its sstables, as when they cannot be backed up, leaves their tokens not
     * indexed until a rebuild or a truncate, also when a compaction has replaced them.
     */
    @Test
    public void testStreamThatFailsAfterItsSSTablesAreLive() throws Throwable
    {
        JsonIndex index = createIndexOfSSTables(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<Set<SSTableReader>> small = smallSSTables();
        alterTable("ALTER TABLE %s WITH incremental_backups = true");
        // so that the next backup fails
        table.getTracker().maybeIncrementallyBackup(small.get(0));
        failAfterLive(index, small.get(0));
        // one that still runs, whose sstables the table does not have, is not lifted by the build
        table.getTracker().removeUnsafe(small.get(1));
        TimeUUID running = committing(StreamOperation.RELOCATION, small.get(1));
        ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, currentTable(), "docs");
        assertThat(unbuilt(index)).isEqualTo(tokens(small.get(1)));
        assertThat(index.lifecycle().shards().hasRangesWithoutABuild()).isFalse();
        table.indexManager.onTransactionAborted(running);
        assertThat(unbuilt(index)).isEqualTo(TokenIntervals.NONE);

        failAfterLive(index, small.get(0));
        // the history of the compactions has the columns of the mode that the node started with
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        table.forceMajorCompaction();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        Set<SSTableReader> compacted = Set.copyOf(table.getLiveSSTables());
        assertThat(compacted).doesNotContainAnyElementsOf(small.get(0));
        assertThat(index.lifecycle().shards().hasRangesWithoutABuild()).isTrue();
        for (int key = 1; key <= 200; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":1}");
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        Set<SSTableReader> other = Sets.difference(table.getLiveSSTables(), compacted).immutableCopy();
        // the build of other sstables does not read the rows
        alterTable("ALTER TABLE %s WITH incremental_backups = false");
        table.getTracker().removeUnsafe(other);
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            add(StreamOperation.DECOMMISSION, other);
            read.awaitHit();
        }
        awaitEndOfBuilds();
        assertThat(unbuilt(index)).isEqualTo(tokens(small.get(0)));
        ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, currentTable(), "docs");
        assertThat(unbuilt(index)).isEqualTo(TokenIntervals.NONE);

        // its flush backed it up
        alterTable("ALTER TABLE %s WITH incremental_backups = true");
        failAfterLive(index, other);
        execute("TRUNCATE %s");
        assertThat(unbuilt(index)).isEqualTo(TokenIntervals.NONE);
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
    }

    /**
     * The tokens of an sstable that a compaction replaces before the end of its build are answered for again at that
     * end, without a rebuild by the user, whether the build reads the sstable or the whole table. The sstable is too
     * large to be referenced by what is recorded of it.
     */
    @Test
    public void testCompactionBeforeTheEndOfTheBuild() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        long window = settings.build_window_bytes;
        try
        {
            long bytes = sstables.iterator().next().onDiskLength();
            assertThat(settings.build_threads).isGreaterThan(1);
            settings.build_window_bytes = bytes - 1;
            compactDuringBuild(index, sstables);

            // one that is built with the whole table, as it takes too much space
            for (int key = 1; key <= 200; key++)
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 20_000 + key, "{\"a\":1}");
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            settings.build_window_bytes = 1;
            compactDuringBuild(index, smallSSTables().get(0));
        }
        finally
        {
            settings.build_window_bytes = window;
        }
        assertThat(executeNet("SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}}')").all()).hasSize(1400);
    }

    private void compactDuringBuild(JsonIndex index, Set<SSTableReader> sstables)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.getTracker().removeUnsafe(sstables);
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            add(StreamOperation.DECOMMISSION, sstables);
            read.awaitHit();
            assertThat(index.lifecycle().shards().sstableRecords().referenced()).isEmpty();
            // the history of the compactions has the columns of the mode that the node started with
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            table.forceMajorCompaction();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertThat(table.getLiveSSTables()).doesNotContainAnyElementsOf(sstables);
            assertThat(unbuilt(index)).isNotEqualTo(TokenIntervals.NONE);
        }
        awaitNothingUnbuilt(index);
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
    }

    /**
     * An sstable that no build was given, as its stream failed once the table had it, and that a compaction replaces
     * during a build of the whole table: its tokens are answered for again only when that build began after the table
     * had it.
     */
    @Test
    public void testFailedStreamCompactedDuringABuildOfTheTable() throws Throwable
    {
        int percent = DatabaseDescriptor.getRawConfig().json_index.large_repair_percent;
        DatabaseDescriptor.getRawConfig().json_index.large_repair_percent = 25;
        try
        {
            for (StreamOperation stream : List.of(StreamOperation.DECOMMISSION, StreamOperation.REPAIR))
            {
                for (boolean isBefore : new boolean[]{ false, true })
                    compactDuringABuildOfTheTable(stream, isBefore);
            }
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().json_index.large_repair_percent = percent;
        }
    }

    /**
     * @param isBefore whether the table has the sstable before the build begins
     */
    private void compactDuringABuildOfTheTable(StreamOperation stream, boolean isBefore) throws Throwable
    {
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        TokenIntervals tokens = tokens(sstables);
        // committing() alone is a stream that fails after its sstables are live
        if (!isBefore)
            table.getTracker().removeUnsafe(sstables);
        else
            committing(stream, sstables);
        Supplier<TokenIntervals> reported = () -> stream == StreamOperation.REPAIR ? incomplete(index)
                                                                                   : unbuilt(index);
        Future<?> rebuild;
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            rebuild = index.rebuild();
            // the scans that run have chosen their sstables
            read.awaitHits(Math.min(index.lifecycle().shards().shards().size(),
                                    DatabaseDescriptor.getRawConfig().json_index.build_threads));
            if (!isBefore)
            {
                committing(stream, sstables);
                table.getTracker().addInitialSSTablesWithoutUpdatingSize(sstables);
            }
            assertThat(reported.get()).as("%s %s", stream, isBefore).isEqualTo(tokens);
            // the history of the compactions has the columns of the mode that the node started with
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            table.forceMajorCompaction();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertThat(table.getLiveSSTables()).doesNotContainAnyElementsOf(sstables);
        }
        rebuild.get(1, TimeUnit.MINUTES);
        assertThat(reported.get()).as("%s %s", stream, isBefore).isEqualTo(isBefore ? TokenIntervals.NONE : tokens);
        index.rebuild().get(1, TimeUnit.MINUTES);
        assertThat(reported.get()).as("%s %s", stream, isBefore).isEqualTo(TokenIntervals.NONE);
        dropTable("DROP TABLE %s");
    }

    /**
     * The queries do not find the tokens of sstables whose record cannot be written: the index refuses all of them,
     * from before the table has the sstables until they are built, or until their stream is aborted.
     */
    @Test
    public void testStreamThatCannotBeRecorded() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        int percent = DatabaseDescriptor.getRawConfig().json_index.large_repair_percent;
        DatabaseDescriptor.getRawConfig().json_index.large_repair_percent = 25;
        try
        {
            // the last one is an import
            for (StreamOperation stream : new StreamOperation[]{ StreamOperation.DECOMMISSION, StreamOperation.REPAIR,
                                                                 null })
            {
                table.getTracker().removeUnsafe(sstables);
                table.indexManager.onTransactionAborted(committingWithoutARecord(stream, sstables));
                assertThat(status("docs")).as("%s", stream).isEqualTo(Index.Status.BUILD_SUCCEEDED);

                committingWithoutARecord(stream, sstables);
                try (Fault read = FaultPoints.stop(BUILD_ROW))
                {
                    table.addSSTables(sstables, OperationType.STREAM);
                    read.awaitHit();
                    assertEveryQueryRefused();
                }
                awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
                awaitEndOfBuilds();
                assertThat(index.lifecycle().shards().pending()).as("%s", stream).isEmpty();
            }
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().json_index.large_repair_percent = percent;
        }
    }

    private TimeUUID committingWithoutARecord(StreamOperation stream, Set<SSTableReader> sstables)
    {
        TimeUUID transaction;
        try (Fault record = FaultPoints.fail(RECORD_RECEIVED, () -> new IllegalStateException("no record")))
        {
            transaction = committing(stream, sstables);
        }
        assertThat(status("docs")).as("%s", stream).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        return transaction;
    }

    /** A truncate leaves nothing to report of an sstable that a build reads, or that something else still holds. */
    @Test
    public void testTruncateOfReceivedSSTablesThatAreHeld() throws Throwable
    {
        JsonIndex index = createIndexOfSSTables(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> built = smallSSTables().get(0);
        Set<SSTableReader> failed = smallSSTables().get(1);
        committing(StreamOperation.DECOMMISSION, failed);
        table.getTracker().removeUnsafe(built);
        Ref<SSTableReader> held = failed.iterator().next().ref();
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            add(StreamOperation.DECOMMISSION, built);
            read.awaitHit();
            execute("TRUNCATE %s");
            assertThat(table.getLiveSSTables()).isEmpty();
            assertThat(unbuilt(index)).isEqualTo(TokenIntervals.NONE);
        }
        finally
        {
            held.release();
        }
        awaitEndOfBuilds();
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertThat(unbuilt(index)).isEqualTo(TokenIntervals.NONE);
        assertThat(index.lifecycle().shards().pending()).isEmpty();
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
    }

    /**
     * The table was found without a row at the opening, and before that is recorded a stream comes and a compaction
     * replaces its sstable: its tokens are not indexed until the end of its build.
     */
    @Test
    public void testStreamAfterTheTableWasFoundEmpty() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH incremental_backups = false");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        for (int key = 1; key <= 200; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":1}");
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        Set<SSTableReader> sstables = Set.copyOf(table.getLiveSSTables());
        TokenIntervals tokens = tokens(sstables);
        table.getTracker().removeUnsafe(sstables);
        JsonIndex index;
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            try (Fault checked = FaultPoints.stop(CHECKED))
            {
                createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
                index = (JsonIndex) table.indexManager.getIndexByName("docs");
                checked.awaitHit();
                add(StreamOperation.DECOMMISSION, sstables);
                read.awaitHit();
                // the history of the compactions has the columns of the mode that the node started with
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                table.forceMajorCompaction();
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                assertThat(table.getLiveSSTables()).isNotEmpty().doesNotContainAnyElementsOf(sstables);
                assertThat(unbuilt(index)).isEqualTo(tokens);
            }
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            assertThat(unbuilt(index)).isEqualTo(tokens);
        }
        awaitNothingUnbuilt(index);
        for (int key = 1; key <= 200; key++)
            assertThat(isStored(index, key)).as("%s", key).isTrue();
    }

    /**
     * A stream is recorded in shards that the index closes, as another index gets the documents, before the index has
     * them back: the new shards have no record of it, and the index refuses every query until they have its rows.
     */
    @Test
    public void testStreamRecordedInShardsThatWereReplaced() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH incremental_backups = false");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        Set<SSTableReader> sstables = Set.copyOf(table.getLiveSSTables());
        table.getTracker().removeUnsafe(sstables);
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        JsonIndex index = (JsonIndex) table.indexManager.getIndexByName("docs");
        LiveShards replaced = index.lifecycle().shards();
        Thread stream = new Thread(() -> committing(StreamOperation.DECOMMISSION, sstables));
        try (Fault recorded = FaultPoints.stop(RECORDED))
        {
            stream.start();
            recorded.awaitHit();
            String other = createIndexWithTheDocumentsOf("docs");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.lifecycle().shards() == null);
            dropIndex("DROP INDEX %s." + other);
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            assertThat(index.lifecycle().shards()).isNotNull().isNotSameAs(replaced);
        }
        stream.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(stream.isAlive()).isFalse();
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            table.addSSTables(sstables, OperationType.STREAM);
            read.awaitHit();
            assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        }
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(isStored(index, 1)).isTrue();
    }

    /** @return the name of a new index that has the documents instead of this one, as when two are created at once */
    private String createIndexWithTheDocumentsOf(String name)
    {
        UUID id = UUID.nameUUIDFromBytes(name.getBytes());
        int suffix = 0;
        while (UUID.nameUUIDFromBytes((name + '_' + suffix).getBytes()).compareTo(id) > 0)
            suffix++;
        TableMetadata table = currentTableMetadata();
        Map<String, String> options =
            new HashMap<>(IndexOptions.complete(Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "JsonIndex"),
                                                TableIndexes.of(table).documentLimits(), Integer.MAX_VALUE));
        options.put(IndexTarget.TARGET_OPTION_NAME, "doc");
        IndexMetadata index = IndexMetadata.fromSchemaMetadata(name + '_' + suffix, IndexMetadata.Kind.CUSTOM, options);
        replaceTable(table.unbuild().indexes(table.indexes.with(index)).build());
        return index.name;
    }

    /** A failure halfway through the record of a build leaves its tokens refused until the next change only. */
    @Test
    public void testFailureToRecordASliceBuilt() throws Throwable
    {
        JsonIndex index = createIndexOfSSTables(1);
        Set<SSTableReader> sstables = smallSSTables().get(0);
        // alone, it is a stream that fails after its sstables are live
        committing(StreamOperation.DECOMMISSION, sstables);
        try (Fault record = FaultPoints.fail(RECORD_RANGE_BUILT, () -> new IllegalStateException("no record")))
        {
            // the build alone: a rebuild of the user looks at the changes again
            index.lifecycle().shards().builds().rebuild(false, () -> {}).get(1, TimeUnit.MINUTES);
            assertThat(record.hits()).isPositive();
        }
        assertThat(index.lifecycle().shards().pending()).isEmpty();
        assertThat(unbuilt(index)).isEqualTo(tokens(sstables));
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        awaitNothingUnbuilt(index);
    }

    /** The answers of the index are incomplete until a rebuild or a truncate when a small repair fails like that. */
    @Test
    public void testRepairThatFailsAfterItsSSTablesAreLive() throws Throwable
    {
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        int percent = settings.large_repair_percent;
        settings.large_repair_percent = 25;
        try
        {
            committing(StreamOperation.REPAIR, sstables);
            assertThat(table.getLiveSSTables()).containsAll(sstables);
            assertThat(incomplete(index)).isEqualTo(tokens(sstables));
            ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, currentTable(), "docs");
            assertThat(incomplete(index)).isEqualTo(TokenIntervals.NONE);

            committing(StreamOperation.REPAIR, sstables);
            assertThat(incomplete(index)).isEqualTo(tokens(sstables));
            execute("TRUNCATE %s");
            assertThat(incomplete(index)).isEqualTo(TokenIntervals.NONE);
        }
        finally
        {
            settings.large_repair_percent = percent;
        }
    }

    private void failAfterLive(JsonIndex index, Set<SSTableReader> sstables)
    {
        getCurrentColumnFamilyStore().getTracker().removeUnsafe(sstables);
        assertThatThrownBy(() -> add(StreamOperation.DECOMMISSION, sstables)).hasMessageContaining("backups");
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).containsAll(sstables);
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(unbuilt(index)).isEqualTo(tokens(sstables));
    }

    /** The tokens of sstables whose build fails stay not indexed, and the index does not refuse the others. */
    @Test
    public void testFailedBuildOfADecommission() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        Set<SSTableReader> sstables = smallSSTables().get(0);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound backoff = settings.shard_rebuild_backoff;
        settings.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("10ms");
        try
        {
            getCurrentColumnFamilyStore().getTracker().removeUnsafe(sstables);
            try (Fault read = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("broken sstable")))
            {
                add(StreamOperation.DECOMMISSION, sstables);
                read.awaitHits(3);
                assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
                assertThat(unbuilt(index)).isEqualTo(tokens(sstables));
                assertRefused("SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}}')",
                              RequestFailureReason.INDEX_NOT_AVAILABLE);
            }
            awaitNothingUnbuilt(index);
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        }
        finally
        {
            settings.shard_rebuild_backoff = backoff;
        }
    }

    /**
     * The tokens of sstables whose build is stopped stay not indexed until the user asks for a build or truncates the
     * table. A small repair that comes meanwhile is not built either: its tokens stay incomplete.
     */
    @Test
    public void testStoppedBuildOfADecommission() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<Set<SSTableReader>> small = smallSSTables();
        table.getTracker().removeUnsafe(Sets.union(small.get(0), small.get(1)).immutableCopy());
        stopBuildOfADecommission(index, small.get(0));
        ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, currentTable(), "docs");
        assertThat(unbuilt(index)).isEqualTo(TokenIntervals.NONE);
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);

        table.getTracker().removeUnsafe(small.get(0));
        stopBuildOfADecommission(index, small.get(0));
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        int percent = settings.large_repair_percent;
        settings.large_repair_percent = 50;
        try
        {
            add(StreamOperation.REPAIR, small.get(1));
        }
        finally
        {
            settings.large_repair_percent = percent;
        }
        assertReported(index, tokens(small.get(0)), tokens(small.get(1)));
        ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, currentTable(), "docs");
        assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);

        table.getTracker().removeUnsafe(small.get(0));
        stopBuildOfADecommission(index, small.get(0));
        // one whose sstables come after the truncate
        table.getTracker().removeUnsafe(small.get(1));
        TimeUUID open = committing(StreamOperation.RELOCATION, small.get(1));
        execute("TRUNCATE %s");
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(unbuilt(index)).isEqualTo(tokens(small.get(1)));
        table.indexManager.onTransactionAborted(open);
        assertThat(unbuilt(index)).isEqualTo(TokenIntervals.NONE);
    }

    private void stopBuildOfADecommission(JsonIndex index, Set<SSTableReader> sstables) throws Throwable
    {
        stopBuild(index, StreamOperation.DECOMMISSION, sstables);
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(unbuilt(index)).isEqualTo(tokens(sstables));
    }

    private void stopBuild(JsonIndex index, StreamOperation stream, Set<SSTableReader> sstables) throws Throwable
    {
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            add(stream, sstables);
            // a scan that starts after the stop can end before the others see it
            assertThat(index.lifecycle().shards().shards()).hasSize(2);
            assertThat(DatabaseDescriptor.getRawConfig().json_index.build_threads).isGreaterThan(1);
            read.awaitHits(2);
            CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
        }
        awaitEndOfBuilds();
    }

    /** The ranges of repairs that bring many rows, together or in one stream, are not indexed until they are built. */
    @Test
    public void testLargeRepairs() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<Set<SSTableReader>> small = smallSSTables();
        Set<SSTableReader> both = Sets.union(small.get(0), small.get(1)).immutableCopy();
        // the size counts in each part of the ring, and the bound of the parts, the token of the node, is a random one
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        Collection<Token> nodeTokens = ring.getTokens(node);
        ring.updateNormalToken(new Murmur3Partitioner.LongToken(0), node);
        int percent = DatabaseDescriptor.getRawConfig().json_index.large_repair_percent;
        DatabaseDescriptor.getRawConfig().json_index.large_repair_percent = 25;
        try
        {
            table.getTracker().removeUnsafe(both);
            try (Fault read = FaultPoints.stop(BUILD_ROW))
            {
                add(StreamOperation.REPAIR, small.get(0));
                read.awaitHit();
                assertReported(index, TokenIntervals.NONE, tokens(small.get(0)));
                assertMissesRows();
                add(StreamOperation.REPAIR, small.get(1));
                assertReported(index, tokens(both), TokenIntervals.NONE);
            }
            awaitNothingUnbuilt(index);

            table.getTracker().removeUnsafe(both);
            committing(StreamOperation.REPAIR, both);
            assertReported(index, tokens(both), TokenIntervals.NONE);
            table.addSSTables(both, OperationType.STREAM);
            awaitNothingUnbuilt(index);
            assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().json_index.large_repair_percent = percent;
            ring.updateNormalTokens(nodeTokens, node);
        }
    }

    /**
     * An import makes the ranges of an earlier one not indexed while a query runs: rows that were in the table before
     * the query are not missed without a warning.
     */
    @Test
    public void testRangeThatIsNoLongerIncompleteDuringAQuery() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(2);
        List<Set<SSTableReader>> small = smallSSTables();
        Set<SSTableReader> both = Sets.union(small.get(0), small.get(1)).immutableCopy();
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        Collection<Token> nodeTokens = ring.getTokens(node);
        ring.updateNormalToken(new Murmur3Partitioner.LongToken(0), node);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        int percent = settings.large_import_percent;
        settings.large_import_percent = 25;
        ExecutorPlus reader = ExecutorFactory.Global.executorFactory().sequential("reader");
        try
        {
            for (String query : new String[]{ QUERY.replace("SELECT k", "SELECT count(*)"), QUERY })
            {
                getCurrentColumnFamilyStore().getTracker().removeUnsafe(both);
                Future<ResultSet> answer;
                try (Fault build = FaultPoints.stop(BUILD_ROW))
                {
                    add(null, small.get(0));
                    build.awaitHit();
                    try (Fault read = FaultPoints.stop(TAKE_REPORT))
                    {
                        answer = reader.submit(() -> executeNet(query));
                        read.awaitHit();
                        add(null, small.get(1));
                    }
                    assertThat(answer.get(1, TimeUnit.MINUTES).getExecutionInfo().getWarnings())
                    .anyMatch(warning -> warning.contains("can miss rows received by an import"));
                    assertReported(index, tokens(both), TokenIntervals.NONE);
                }
                awaitNothingUnbuilt(index);
            }
        }
        finally
        {
            reader.shutdownNow();
            settings.large_import_percent = percent;
            ring.updateNormalTokens(nodeTokens, node);
        }
    }

    /**
     * Nothing builds the rows of a small repair whose build was stopped, nor those that come after it: their ranges
     * stay incomplete, and are counted, until the user asks for a build.
     */
    @Test
    public void testStoppedBuildOfFewRows() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(2);
        LiveShards shards = index.lifecycle().shards();
        List<Set<SSTableReader>> small = smallSSTables();
        Set<SSTableReader> both = Sets.union(small.get(0), small.get(1)).immutableCopy();
        getCurrentColumnFamilyStore().getTracker().removeUnsafe(both);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        int repairPercent = settings.large_repair_percent;
        DurationSpec.LongMillisecondsBound backoff = settings.shard_rebuild_backoff;
        settings.large_repair_percent = 100;
        settings.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("1ms");
        try
        {
            stopBuild(index, StreamOperation.REPAIR, small.get(0));
            assertReported(index, TokenIntervals.NONE, tokens(small.get(0)));
            assertThat(shards.incompleteRanges()).isEqualTo(1);
            add(StreamOperation.REPAIR, small.get(1));
            // no build starts for them
            assertThat(shards.builds().progress().isStopped()).isTrue();
            assertThat(shards.builds().progress().percent()).isNull();
            assertReported(index, TokenIntervals.NONE, tokens(both));
            assertMissesRows();
            assertThat(shards.incompleteRanges()).isEqualTo(1);
            // the build that the user asks for is stopped too
            Future<?> rebuild;
            try (Fault read = FaultPoints.stop(BUILD_ROW))
            {
                rebuild = index.rebuild();
                read.awaitHits(2);
                CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
            }
            assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).hasMessageContaining("The build was stopped");
            assertReported(index, TokenIntervals.NONE, tokens(both));
            ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, currentTable(), "docs");
            assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
            assertThat(shards.incompleteRanges()).isZero();
        }
        finally
        {
            settings.large_repair_percent = repairPercent;
            settings.shard_rebuild_backoff = backoff;
        }
    }

    /** The answers have a warning until the rows of a small repair or import are built, also after a failure. */
    @Test
    public void testFailedBuildOfFewRows() throws Throwable
    {
        requireNetwork();
        createIndexOfSSTables(1);
        Set<SSTableReader> sstables = smallSSTables().get(0);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        int repairPercent = settings.large_repair_percent;
        int importPercent = settings.large_import_percent;
        DurationSpec.LongMillisecondsBound backoff = settings.shard_rebuild_backoff;
        settings.large_repair_percent = 25;
        settings.large_import_percent = 25;
        settings.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("10ms");
        try
        {
            for (StreamOperation stream : new StreamOperation[]{ StreamOperation.REPAIR, null })
            {
                dropIndex("DROP INDEX %s.docs");
                JsonIndex index = createIndexWithout(sstables);
                try (Fault read = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("broken sstable")))
                {
                    add(stream, sstables);
                    Awaitility.await().atMost(1, TimeUnit.MINUTES)
                              .until(() -> index.lifecycle().shards().failedBuilds() > 1);
                    assertReported(index, TokenIntervals.NONE, tokens(sstables));
                    assertMissesRows();
                    assertThat(index.lifecycle().shards().incompleteRanges()).isEqualTo(1);
                    // the user asks for the build, which fails too
                    assertThatThrownBy(() -> index.rebuild().get(1, TimeUnit.MINUTES))
                    .hasStackTraceContaining("broken sstable");
                    assertReported(index, TokenIntervals.NONE, tokens(sstables));
                }
                awaitNothingUnbuilt(index);
                assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
                assertThat(index.lifecycle().shards().incompleteRanges()).isZero();
            }
        }
        finally
        {
            settings.large_repair_percent = repairPercent;
            settings.large_import_percent = importPercent;
            settings.shard_rebuild_backoff = backoff;
        }
    }

    /** A build that fails leaves the index building, and is tried again. */
    @Test
    public void testFailedBuildIsTriedAgain() throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound backoff = settings.shard_rebuild_backoff;
        settings.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("10ms");
        try
        {
            JsonIndex index;
            try (Fault read = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("broken sstable")))
            {
                index = createIndexOfRows(1);
                read.awaitHits(3);
                assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            }
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            assertThat(isStored(index, 1)).isTrue();
            assertThat(index.status().failure()).isNull();
        }
        finally
        {
            settings.shard_rebuild_backoff = backoff;
        }
    }

    /** The memtable of a flush that failed keeps its rows, which no build can read from the sstables. */
    @Test
    public void testBuildAfterAFailedFlush() throws Throwable
    {
        assertNotBuiltWithoutTheRowsOfAFlush(false);
    }

    @Test
    public void testBuildWhoseFlushFails() throws Throwable
    {
        assertNotBuiltWithoutTheRowsOfAFlush(true);
    }

    private void assertNotBuiltWithoutTheRowsOfAFlush(boolean duringTheBuild) throws Throwable
    {
        requireNetwork();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound backoff = settings.shard_rebuild_backoff;
        settings.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("10ms");
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\":1}')");
            LiveShards shards;
            try (Fault flush = FaultPoints.fail(FLUSH, () -> new IllegalStateException("disk full")))
            {
                if (!duringTheBuild)
                {
                    assertThatThrownBy(() -> table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS))
                    .hasStackTraceContaining("disk full");
                    flush.close();
                }
                shards = createIndexThatIsNotBuilt();
                flush.awaitHit();
            }

            // the flushes work again, but none writes that memtable
            long failed = shards.failedBuilds();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.failedBuilds() >= failed + 3);
            JsonIndex index = (JsonIndex) table.indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> index.rebuild().get(1, TimeUnit.MINUTES))
            .hasStackTraceContaining("left rows in its memtables");
            assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            assertRefused("SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}}')",
                          RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
            assertThat(execute("SELECT k FROM %s")).hasSize(2);
        }
        finally
        {
            settings.shard_rebuild_backoff = backoff;
        }
    }

    /** @return the shards of the new index, one build of which has failed */
    private LiveShards createIndexThatIsNotBuilt() throws Throwable
    {
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        LiveShards shards = Awaitility.await().atMost(1, TimeUnit.MINUTES)
                                      .until(() -> index.lifecycle().shards(), Objects::nonNull);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.failedBuilds() > 0);
        return shards;
    }

    /** A build that the user stops is not tried again: the index stays building, until a truncate. */
    @Test
    public void testStoppedBuild() throws Throwable
    {
        JsonIndex index;
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            index = createIndexOfRows(200);
            read.awaitHit();
            CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
        }
        awaitEndOfBuilds();
        assertThat(index.lifecycle().shards().builds().isDone()).isFalse();
        assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        execute("TRUNCATE %s");
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
    }

    /** The user asks for the build of what a stopped one left, and waits for it. */
    @Test
    public void testRebuildAfterAStoppedBuild() throws Throwable
    {
        JsonIndex index;
        Future<?> waiting;
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            index = createIndexOfRows(200);
            read.awaitHit();
            // it waits for the build that is stopped
            waiting = index.rebuild();
            CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
        }
        assertThatThrownBy(() -> waiting.get(1, TimeUnit.MINUTES)).hasMessageContaining("The build was stopped");
        assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, currentTable(), "docs");
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        for (int key = 1; key <= 200; key++)
            assertThat(isStored(index, key)).isTrue();

        // an index that misses nothing goes on answering
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            Future<?> rebuild = index.rebuild();
            read.awaitHit();
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
            assertThat(rebuild.isDone()).isFalse();
            read.close();
            rebuild.get(1, TimeUnit.MINUTES);
        }
        dropIndex("DROP INDEX %s.docs");
        assertThatThrownBy(() -> index.rebuild().get(1, TimeUnit.MINUTES)).hasMessageContaining("no open shard");
    }

    /** The same for the record of a table that was found without a row. */
    @Test
    public void testFailureToRecordATableFoundEmpty() throws Throwable
    {
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        committing(StreamOperation.DECOMMISSION, sstables);
        SSTableRecords records = index.lifecycle().shards().sstableRecords();
        // the table is found to have the sstable, then not to have it any more
        records.begin();
        table.getTracker().removeUnsafe(sstables);
        try (Fault record = FaultPoints.fail(RECORD_RANGE_BUILT, () -> new IllegalStateException("no record")))
        {
            records.tableIsEmpty(records.look());
            assertThat(record.hits()).isEqualTo(1);
        }
        assertThat(unbuilt(index)).isEqualTo(tokens(sstables));
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        awaitNothingUnbuilt(index);
    }

    /** An import that fails before the table has its sstables leaves nothing to wait for, and can be made again. */
    @Test
    public void testImportThatDoesNotReachTheTable() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        table.getTracker().removeUnsafe(sstables);
        AtomicReference<TokenIntervals> told = new AtomicReference<>();
        INotificationConsumer failure = (notification, sender) -> {
            if (!(notification instanceof SSTableAddingNotification))
                return;
            told.set(unbuilt(index));
            throw new IllegalStateException("not added");
        };
        table.getTracker().subscribe(failure);
        try
        {
            assertThatThrownBy(() -> add(null, sstables)).hasStackTraceContaining("not added");
        }
        finally
        {
            table.getTracker().unsubscribe(failure);
        }
        // the index was told of the import, and then of its end
        assertThat(told.get()).isEqualTo(tokens(sstables));
        assertThat(table.getLiveSSTables()).doesNotContainAnyElementsOf(sstables);
        assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
        assertThat(index.lifecycle().shards().pending()).isEmpty();
        assertThat(index.lifecycle().shards().sstableRecords().arriving()).isEmpty();

        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            add(null, sstables);
            read.awaitHit();
            assertReported(index, tokens(sstables), TokenIntervals.NONE);
        }
        awaitNothingUnbuilt(index);
        assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
    }

    /**
     * An import that fails while a compaction commits its sstables: they are in the table, though not live for now, so
     * the index does not forget that it lacks their rows.
     */
    @Test
    public void testImportThatFailsWhileACompactionCommits() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = smallSSTables().get(0);
        table.getTracker().removeUnsafe(sstables);
        AtomicReference<LifecycleTransaction> compaction = new AtomicReference<>();
        try (Fault backup = FaultPoints.fail(BACKUP, () -> {
            LifecycleTransaction transaction = table.getTracker().tryModify(sstables, OperationType.COMPACTION);
            compaction.set(transaction);
            transaction.obsoleteOriginals();
            transaction.checkpoint();
            return new IllegalStateException("no backup");
        }))
        {
            assertThatThrownBy(() -> add(null, sstables)).hasStackTraceContaining("no backup");
            assertThat(backup.hits()).isEqualTo(1);
        }
        finally
        {
            // the compaction gives up
            if (compaction.get() != null)
                compaction.get().close();
        }
        assertThat(table.getLiveSSTables()).containsAll(sstables);
        assertReported(index, tokens(sstables), TokenIntervals.NONE);
    }

    /** The ranges of a failed import that left its rows in the table are reported until the user asks for a build. */
    @Test
    public void testRebuildAfterAFailedImport() throws Throwable
    {
        requireNetwork();
        JsonIndex index = createIndexOfSSTables(1);
        Set<SSTableReader> sstables = smallSSTables().get(0);
        // its notification never comes
        getCurrentColumnFamilyStore().indexManager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(),
                                                                        OperationType.UNKNOWN, null, List.of(),
                                                                        sstables, null);
        assertReported(index, tokens(sstables), TokenIntervals.NONE);
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            Future<?> rebuild = index.rebuild();
            read.awaitHit();
            assertReported(index, tokens(sstables), TokenIntervals.NONE);
            read.close();
            rebuild.get(1, TimeUnit.MINUTES);
        }
        assertReported(index, TokenIntervals.NONE, TokenIntervals.NONE);
    }

    /**
     * Rows that come to the table while a compaction runs which purges their newer deletions, without a look at the new
     * sstable: they are back in the table once it ends, and the index finds them.
     */
    @Test
    public void testOldRowsDuringTheCompactionOfTheirDeletions() throws Throwable
    {
        for (StreamOperation stream : new StreamOperation[]{ null, StreamOperation.REBUILD })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH gc_grace_seconds = 0 AND " +
                        "incremental_backups = false");
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            table.disableAutoCompaction();
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            for (int key = 0; key < 10; key++)
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":1}");
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            Set<SSTableReader> old = Set.copyOf(table.getLiveSSTables());
            for (int key = 0; key < 5; key++)
                execute("DELETE FROM %s WHERE k = ?", key);
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            long deleted = FBUtilities.nowInSeconds();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> FBUtilities.nowInSeconds() > deleted);
            table.getTracker().removeUnsafe(old);

            Thread compaction = new Thread(() -> table.forceMajorCompaction());
            try (Fault held = FaultPoints.stop(COMPACTION))
            {
                compaction.start();
                held.awaitHit();
                add(stream, old);
                awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
                // the status does not wait for the rows of a rebuild
                awaitNothingUnbuilt((JsonIndex) table.indexManager.getIndexByName("docs"));
                assertThat(execute("SELECT k FROM %s").size()).isEqualTo(5);
                // the history of the compactions has the columns of the mode that the node started with
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
            }
            compaction.join(TimeUnit.MINUTES.toMillis(1));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertThat(compaction.isAlive()).isFalse();
            assertThat(execute("SELECT k FROM %s").size()).isEqualTo(10);
            assertThat(execute("SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}}')").size())
            .as("%s", stream).isEqualTo(10);
            dropTable("DROP TABLE %s");
        }
    }

    /**
     * A query that waits for the writes before it does not wait for the rows that a build has queued: it is answered as
     * any other query, with the writes made during the build, and refused only while the index is not built.
     */
    @Test
    public void testQueryThatWaitsDuringABuild() throws Throwable
    {
        requireNetwork();
        String query = "SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}";
        JsonIndex index;
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            index = createIndexOfRows(10);
            read.awaitHit();
            assertRefused(query + ", \"refresh\": \"wait_for\"}')", RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        }
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        String insert = "INSERT INTO %s (k, doc) VALUES (?, '{\"a\":1}')";
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            Future<?> rebuild = index.rebuild();
            read.awaitHit();
            execute(insert, 11);
            assertThat(executeNet(query + ", \"refresh\": \"wait_for\"}')").all()).hasSize(11);
            assertThat(rebuild.isDone()).isFalse();
            read.close();
            rebuild.get(1, TimeUnit.MINUTES);
        }
        // with rows of the build queued
        try (Fault batch = FaultPoints.stop(APPLY))
        {
            Future<?> rebuild = index.rebuild();
            batch.awaitHit();
            assertThat(executeNet(query + "}')").all()).hasSize(11);
            assertThat(executeNet(query + ", \"refresh\": \"wait_for\"}')").all()).hasSize(11);
            execute(insert, 12);
            batch.close();
            assertThat(executeNet(query + ", \"refresh\": \"wait_for\"}')").all()).hasSize(12);
            rebuild.get(1, TimeUnit.MINUTES);
        }
        assertThat(executeNet(query + ", \"refresh\": \"wait_for\"}')").all()).hasSize(12);
    }

    private void assertRefused(String query, RequestFailureReason reason)
    {
        assertThatThrownBy(() -> executeNet(query))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.getFailuresMap().values())
                                     .containsOnly(reason.codeForNativeProtocol()));
    }

    /** A truncate, and a request of the user, do not wait for the next try of a build that failed. */
    @Test
    public void testBuildThatDoesNotWaitForTheBackoff() throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound backoff = settings.shard_rebuild_backoff;
        settings.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("1h");
        try
        {
            JsonIndex index;
            try (Fault read = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("broken sstable")))
            {
                index = createIndexOfRows(1);
                LiveShards shards = Awaitility.await().atMost(1, TimeUnit.MINUTES)
                                              .until(() -> index.lifecycle().shards(), Objects::nonNull);
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.failedBuilds() == 1);
                assertThatThrownBy(() -> index.rebuild().get(1, TimeUnit.MINUTES))
                .hasRootCauseMessage("broken sstable");
                assertThat(shards.failedBuilds()).isEqualTo(2);
            }
            assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            // the row stays in the table
            index.getTruncateTask(0).call();
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            assertThat(isStored(index, 1)).isTrue();
        }
        finally
        {
            settings.shard_rebuild_backoff = backoff;
        }
    }

    /** A check of the rows that the shards miss is made again when it fails. */
    @Test
    public void testFailedCheckOfTheOpening() throws Throwable
    {
        JsonIndex index;
        try (Fault check = FaultPoints.fail(WRITE_BARRIER, () -> new IllegalStateException("cannot check")))
        {
            index = createIndexOfRows(1);
            check.awaitHits(2);
            assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        }
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(isStored(index, 1)).isTrue();
    }

    /** A drop during a build waits for nothing, and gives back what the build holds. */
    @Test
    public void testDropDuringABuild() throws Throwable
    {
        ColumnFamilyStore table;
        JsonIndex index;
        try (Fault read = FaultPoints.stop(BUILD_ROW))
        {
            index = createIndexOfRows(200);
            table = getCurrentColumnFamilyStore();
            read.awaitHit();
            assertReturns(read, () -> dropIndex("DROP INDEX %s.docs"));
        }
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertNoFiles(index);
        assertThat(QueueSpace.builds().used()).isZero();
        SSTableReader sstable = table.getLiveSSTables().iterator().next();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> sstable.selfRef().globalCount() == 1);
    }

    /**
     * A flush that cannot wait for the shards drops nothing: what they hold of its memtable stays queued, its sstables
     * are recorded to be built, and the index goes on serving, with every write.
     */
    @Test
    public void testFlushThatCannotWaitKeepsTheIndex() throws Throwable
    {
        long started = nanoTime();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = settings.flush_wait_timeout;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 0, "{\"a\":0}");
            apply.awaitHit();
            long held = nanoTime();
            for (int key = 1; key <= 100; key++)
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
            // in milliseconds: at least since the write that is held was queued
            long least = TimeUnit.NANOSECONDS.toMillis(nanoTime() - held);
            assertThat(shards.refreshLagMillis())
            .isBetween(least, TimeUnit.NANOSECONDS.toMillis(nanoTime() - started) + 1);
            // below the least value of the setting, to keep the test short: the shards get a second
            settings.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("6s");
            flush();
            assertThat(shards.flushes().gaps()).isPositive();
            assertThat(shards.expiredFlushWaits()).isEqualTo(1);
            assertThat(shards.pending()).isNotEmpty();
        }
        finally
        {
            settings.flush_wait_timeout = timeout;
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.queues().queues().stream().allMatch(queue -> queue.pending() == 0));
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> LiveShardsTest.count(index, shards, "{\"a\":{\"$gte\":0}}") == 101);
        assertThat(shards.droppedEntries()).isZero();
        assertThat(index.status().failure()).isNull();
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isTrue();
    }

    /**
     * What the shards of the table count: a document that the engine rejects, a refresh entry whose read failed, a read
     * in reduced mode, a gap.
     */
    @Test
    public void testCountsOfTheShards() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        AtomicReference<Fault> armed = new AtomicReference<>();
        try (Fault check = FaultPoints.fail(CHECK_DOCUMENT, () -> {
            // not for the document that takes its place
            armed.get().close();
            return new IllegalArgumentException("test");
        }))
        {
            armed.set(check);
            execute("INSERT INTO %s (k, doc) VALUES (2, '{}')");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.rejectedDocuments() == 1);
        }
        assertThat(shards.failedReads()).isZero();

        try (Fault read = FaultPoints.fail(BASE_READ, () -> new AssertionError("test")))
        {
            // a write that started and did not end leaves a refresh entry
            PartitionUpdate.SimpleBuilder update =
                PartitionUpdate.simpleBuilder(getCurrentColumnFamilyStore().metadata(), 1);
            update.row().add("doc", "{}");
            Index.PreparedWrite prepared = index.writes().prepareWrite(update.build(), WriteOptions.DEFAULT);
            ((Index.Indexer) prepared).begin();
            prepared.writeContextClosed();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.failedReads() == 1);
        }
        assertThat(shards.rejectedDocuments()).isEqualTo(1);

        assertThat(shards.readsInReducedMode()).isZero();
        shards.settings().readInReducedMode();
        assertThat(shards.readsInReducedMode()).isEqualTo(1);

        assertThat(shards.shardsWithGaps()).isZero();
        shards.queues().queues().get(0).gap(Long.MAX_VALUE);
        assertThat(shards.shardsWithGaps()).isEqualTo(1);
        assertThat(shards.failedShards()).isZero();
    }

    /**
     * A batch that still runs when the shards close after their time is failed first; the shards are closed and their
     * files deleted all the same.
     */
    @Test
    public void testCloseAfterItsTime() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        int open = NodeShards.node().openShards() - shards.shards().size();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = settings.flush_wait_timeout;
        ShardQueue applying = null;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            for (ShardQueue queue : shards.queues().queues())
            {
                if (queue.barrier().await(0, TimeUnit.NANOSECONDS))
                    continue;
                applying = queue;
            }
            assertThat(applying).isNotNull();
            // below the least value of the setting, to keep the test short
            settings.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("10ms");
            dropIndex("DROP INDEX %s.docs");
            index.lifecycle().closing().get(1, TimeUnit.MINUTES);
            assertThat(applying.hasFailed()).isTrue();
        }
        finally
        {
            settings.flush_wait_timeout = timeout;
        }
        // the batch ends on the closed shard
        assertThat(applying.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(QueueSpace.writes().used()).isZero();
        for (IndexShard shard : shards.shards())
            assertThatThrownBy(() -> shard.engine().acquireReader()).isInstanceOf(IllegalStateException.class);
        assertNoFiles(index);
    }

    /**
     * The barrier of a queue passes only once the entries applied before it are given back to their space: an unload
     * that starts while a thread gives back the charges of its batch returns with nothing held.
     */
    @Test
    public void testBarrierPassesOnceTheChargesAreGivenBack() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        assertThat(QueueSpace.writes().used()).isZero();
        AtomicReference<Throwable> unloadFailure = new AtomicReference<>();
        Thread unload = new Thread(() -> {
            try
            {
                index.getUnloadTask().call();
            }
            catch (Throwable t)
            {
                unloadFailure.set(t);
            }
        });
        ShardQueue.Barrier barrier = null;
        try (Fault uncharge = FaultPoints.stop(UNCHARGE))
        {
            try (Fault apply = FaultPoints.stop(APPLY))
            {
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
                apply.awaitHit();
                for (ShardQueue queue : shards.queues().queues())
                {
                    ShardQueue.Barrier waiting = queue.barrier();
                    if (!waiting.await(0, TimeUnit.NANOSECONDS))
                        barrier = waiting;
                }
                assertThat(barrier).isNotNull();
            }
            // the batch is applied, and its thread gives back the charge of its entry
            uncharge.awaitHit();
            assertThat(QueueSpace.writes().used()).isPositive();
            assertThat(barrier.await(0, TimeUnit.NANOSECONDS)).isFalse();
            unload.start();
        }
        unload.join();
        assertThat(unloadFailure.get()).isNull();
        assertThat(barrier.await(0, TimeUnit.NANOSECONDS)).isTrue();
        assertThat(QueueSpace.writes().used()).isZero();
        assertThat(index.lifecycle().shards()).isNull();
    }

    /**
     * A write that started before the shards opened and runs past {@code write_request_timeout} only delays the
     * decision: the check goes on, and once the write ends, on another table, the index is built.
     */
    @Test
    public void testWriteHeldPastTheTimeout() throws Throwable
    {
        String other = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        long writeTimeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);
        AtomicReference<Throwable> writeFailure = new AtomicReference<>();
        Thread write;
        JsonIndex index;
        try (Fault put = FaultPoints.stop(PUT))
        {
            write = new Thread(() -> {
                try
                {
                    execute("INSERT INTO " + KEYSPACE + '.' + other + " (k, v) VALUES (1, 1)");
                }
                catch (Throwable t)
                {
                    writeFailure.set(t);
                }
            });
            write.start();
            put.awaitHit();
            DatabaseDescriptor.setWriteRpcTimeout(100);
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            // each look comes 10 ms after the last one at least, so these take longer than the timeout
            try (Fault looks = FaultPoints.delay(WRITE_BARRIER, 1))
            {
                looks.awaitHits(30);
            }
            assertThat(index.lifecycle().initialization().isDone()).isFalse();
            assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(writeTimeout);
        }
        write.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(writeFailure.get()).isNull();
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isTrue();
    }

    /**
     * A drop returns while a batch of the index runs: the shards are closed and their files deleted once it ends, and
     * the index created again meanwhile opens without waiting for it.
     */
    @Test
    public void testDropDoesNotWaitForABatch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        int open = NodeShards.node().openShards();
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex first = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        first.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = first.lifecycle().shards();
        JsonIndex second;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            assertReturns(apply, () -> dropIndex("DROP INDEX %s.docs"));
            assertThat(first.lifecycle().shards()).isNull();
            assertThat(first.lifecycle().closing().isDone()).isFalse();
            for (ShardQueue queue : shards.queues().queues())
                assertThat(queue.hasFailed()).isFalse();
            for (Path directory : shards.indexDirectories())
                assertThat(directory).isDirectory();

            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            second = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            second.lifecycle().initialization().get(1, TimeUnit.MINUTES);
            assertThat(second.lifecycle().shards()).isNotNull();
            assertThat(first.lifecycle().closing().isDone()).isFalse();
        }
        first.lifecycle().closing().get(1, TimeUnit.MINUTES);
        for (ShardQueue queue : shards.queues().queues())
            assertThat(queue.hasFailed()).isFalse();
        assertNoFiles(first);
        assertThat(NodeShards.node().openShards()).isEqualTo(open + second.lifecycle().shards().shards().size());
        assertThat(QueueSpace.writes().used()).isZero();
    }

    /**
     * An index that comes back with the schema of another node, with the nonce of an index that this node still
     * closes, opens its shards in the same directories: only once the files of the other are deleted.
     */
    @Test
    public void testIndexBackDuringItsClose() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex first = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        first.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        TableMetadata withIndex = currentTableMetadata();
        JsonIndex second;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            dropIndex("DROP INDEX %s.docs");
            assertReturns(apply, () -> replaceTable(withIndex));
            second = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThat(second).isNotSameAs(first);
            assertThat(second.lifecycle().view().nonce()).isEqualTo(first.lifecycle().view().nonce());
            awaitOpeningThatWaits(second);
            assertThat(second.lifecycle().initialization().isDone()).isFalse();
            assertThat(first.lifecycle().closing().isDone()).isFalse();
        }
        second.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(first.lifecycle().closing().isDone()).isTrue();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"a\":2}");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertThat(second.lifecycle().shards().queues().losses()).isNull();
        // the row that the first index had is built
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(liveDocuments(second)).isEqualTo(2);
        for (Path directory : second.lifecycle().shards().indexDirectories())
            assertThat(directory).isDirectory();
    }

    /**
     * An index that comes back while the disk holds the deletion of its files fails after a time and touches no file;
     * an initialization after the deletion opens the shards.
     */
    @Test
    public void testIndexBackDuringACloseThatIsHeld() throws Throwable
    {
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = options.flush_wait_timeout;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        try (Fault fault = FaultPoints.fail(SECOND_SHARD, () -> new IOException("broken disk")))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            JsonIndex first = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> first.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class);
        }
        TableMetadata withIndex = currentTableMetadata();
        JsonIndex second;
        try (Fault delete = FaultPoints.stop(DELETE_FILES))
        {
            dropIndex("DROP INDEX %s.docs");
            delete.awaitHit();
            options.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("100ms");
            assertReturns(delete, () -> replaceTable(withIndex));
            second = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> second.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class)
            .hasMessageContaining("this node still closes the index docs");
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_FAILED);
            assertThat(second.lifecycle().shards()).isNull();
            assertThat(delete.hits()).isEqualTo(1);
        }
        finally
        {
            options.flush_wait_timeout = timeout;
        }
        // waits for the deletion, if it still runs
        second.lifecycle().getInitializationTask().call();
        for (Path directory : second.lifecycle().shards().indexDirectories())
            assertThat(directory).isDirectory();
        assertThat(second.status().failure()).isNull();
    }

    /**
     * A drop and a creation that come in one schema change give the open index the nonce of the new one: a later drop
     * still closes the files of the first, and an index that comes back with its nonce waits for them.
     */
    @Test
    public void testIndexBackDuringTheCloseOfAReplacedOne() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex first = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        first.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = first.lifecycle().shards();
        TableMetadata withIndex = currentTableMetadata();
        IndexMetadata index = withIndex.indexes.get("docs").get();
        Map<String, String> options = new HashMap<>(index.options);
        options.put(IndexOptions.NONCE, "0123456789abcdef0123456789abcdef");
        IndexMetadata replacement = IndexMetadata.fromSchemaMetadata(index.name, index.kind, options);
        JsonIndex second;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            replaceTable(withIndex.unbuild().indexes(Indexes.of(replacement)).build());
            assertThat(first.lifecycle().view().nonce()).isNotEqualTo(shards.nonce());
            dropIndex("DROP INDEX %s.docs");
            assertReturns(apply, () -> replaceTable(withIndex));
            second = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            awaitOpeningThatWaits(second);
            assertThat(second.lifecycle().initialization().isDone()).isFalse();
            for (Path directory : shards.indexDirectories())
                assertThat(directory).isDirectory();
        }
        second.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(second.lifecycle().shards()).isNotNull();
    }

    /**
     * The files that an index finds when it comes to a table that is open are not those of the last stop: writes have
     * reached the table without it, whatever its memtables hold now.
     */
    @Test
    public void testIndexOfAnOpenTableIsNoStart() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndex("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        flush();
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        assertThat(StorageService.instance.isDaemonSetupCompleted()).isFalse();
        assertThat(index.lifecycle().shards().indexDirectories()).allMatch(Files::isDirectory);
        assertThat(index.lifecycle().isStart()).isFalse();
    }

    /**
     * The drop of an index that waits for a close ends its wait, which holds the initialization of other indexes.
     */
    @Test
    public void testDropEndsTheWaitForAClose() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex first = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        first.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        TableMetadata withIndex = currentTableMetadata();
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = options.flush_wait_timeout;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            options.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("1h");
            dropIndex("DROP INDEX %s.docs");
            assertReturns(apply, () -> replaceTable(withIndex));
            JsonIndex second = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            awaitOpeningThatWaits(second);
            assertThat(second.lifecycle().initialization().isDone()).isFalse();
            assertReturns(apply, () -> dropIndex("DROP INDEX %s.docs"));
            second.lifecycle().initialization().get(1, TimeUnit.MINUTES);
            assertThat(second.lifecycle().shards()).isNull();
            assertThat(first.lifecycle().closing().isDone()).isFalse();
        }
        finally
        {
            options.flush_wait_timeout = timeout;
        }
        first.lifecycle().closing().get(1, TimeUnit.MINUTES);
    }

    /**
     * An opening deletes nothing where a shard is still open.
     */
    @Test
    public void testOpeningOverOpenShards() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThatThrownBy(() -> LiveShards.open(getCurrentColumnFamilyStore(), index.lifecycle().view(),
                                                 index.writes(), false, reason -> {}, () -> {}, () -> {},
                                                 () -> {}))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("is still open in");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertThat(index.lifecycle().shards().queues().losses()).isNull();
        assertThat(liveDocuments(index)).isEqualTo(1);
    }

    /**
     * What a close throws goes to the handler of the uncaught exceptions, which follows the policies of the node.
     */
    @Test
    public void testFailureOfACloseReachesTheHandler() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        long before = StorageMetrics.uncaughtExceptions.getCount();
        Future<?> closing = LiveShards.closeLater(table, "nonce", null, () -> {
            throw new IllegalStateException("test");
        });
        assertThatThrownBy(() -> closing.get(1, TimeUnit.MINUTES)).hasRootCauseMessage("test");
        assertThat(LiveShards.closes(table, "nonce")).isEmpty();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> StorageMetrics.uncaughtExceptions.getCount() == before + 1);
    }

    /** @return the documents of the open shards of the index after a refresh */
    private static long liveDocuments(JsonIndex index) throws IOException
    {
        long documents = 0;
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
        {
            queue.refresh();
            documents += queue.shard().engine().statistics().liveDocuments();
        }
        return documents;
    }

    /** Replaces a table in the schema, as one that comes from another node. */
    private static void replaceTable(TableMetadata table)
    {
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(table.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(table)));
        }, false);
    }

    /** Waits until the opening of the index waits for an earlier close, or has ended. */
    private static void awaitOpeningThatWaits(JsonIndex index)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> index.lifecycle().initialization().isDone()
                               || isAny(Thread.State.TIMED_WAITING, IndexLifecycle.class, "awaitEarlierCloses"));
    }

    /**
     * A drop returns while a truncate of the index waits for a batch: the shards are closed and their files deleted
     * once the truncate has ended, which fails no shard.
     */
    @Test
    public void testDropDuringATruncate() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        AtomicReference<Throwable> truncateFailure = new AtomicReference<>();
        Thread truncate = new Thread(() -> {
            try
            {
                index.getTruncateTask(0).call();
            }
            catch (Throwable t)
            {
                truncateFailure.set(t);
            }
        });
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            truncate.start();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> isTruncating(truncate));
            assertReturns(apply, () -> dropIndex("DROP INDEX %s.docs"));
            assertThat(truncate.isAlive()).isTrue();
            assertThat(index.lifecycle().closing().isDone()).isFalse();
        }
        truncate.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(truncate.isAlive()).isFalse();
        assertThat(truncateFailure.get()).isNull();
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        for (ShardQueue queue : shards.queues().queues())
            assertThat(queue.hasFailed()).isFalse();
        assertThat(QueueSpace.writes().used()).isZero();
        assertNoFiles(index);
    }

    /**
     * A second truncate of the index does not start before the first one, which waits for a batch, has ended.
     */
    @Test
    public void testTruncatesExcludeEachOther() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        Thread first = new Thread(() -> shards.truncate(1, TimeUnit.MINUTES), "first truncate");
        Thread second = new Thread(() -> shards.truncate(1, TimeUnit.MINUTES), "second truncate");
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            first.start();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> isTruncating(first));
            second.start();
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> second.getState() == Thread.State.BLOCKED || isTruncating(second));
            assertThat(isTruncating(second)).isFalse();
        }
        first.join(TimeUnit.MINUTES.toMillis(1));
        second.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(first.isAlive() || second.isAlive()).isFalse();
        for (ShardQueue queue : shards.queues().queues())
        {
            assertThat(queue.hasFailed()).isFalse();
            assertThat(queue.shard().engine().statistics().liveDocuments()).isZero();
        }
    }

    @Test
    public void testTruncateHeldAtTheDeletion() throws Throwable
    {
        assertHeldTruncateReturns(DELETE_ALL);
    }

    @Test
    public void testTruncateHeldAtTheCommit() throws Throwable
    {
        assertHeldTruncateReturns(TRUNCATE_COMMIT);
    }

    /**
     * A truncate held by the disk returns after {@code flush_wait_timeout}: the table saves its truncation record, and
     * the index is failed. Those sent again meanwhile return at once and take no thread. The thread left behind ends
     * with the disk, and the shards of the dropped index are closed then.
     */
    private void assertHeldTruncateReturns(String point) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        // the flush of the truncate has nothing to wait for
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = options.flush_wait_timeout;
        int free = LiveShards.Truncates.FREE.permits();
        try (Fault held = FaultPoints.stop(point))
        {
            options.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("500ms");
            assertReturns(held, () -> execute("TRUNCATE %s"));
            assertThat(held.hits()).isEqualTo(1);
            assertThat(SystemKeyspace.getTruncatedAt(table.metadata.id)).isPositive();
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_FAILED);
            assertThat(table.indexManager.isIndexQueryable(index)).isFalse();
            assertThat(LiveShards.Truncates.FREE.permits()).isEqualTo(free - 1);

            options.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("1h");
            for (int i = 0; i < 3; i++)
                assertReturns(held, () -> execute("TRUNCATE %s"));
            assertThat(held.hits()).isEqualTo(1);
            assertThat(LiveShards.Truncates.FREE.permits()).isEqualTo(free - 1);

            options.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("500ms");
            assertReturns(held, () -> dropIndex("DROP INDEX %s.docs"));
            // the thread left behind keeps the shards from being closed under it
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> index.lifecycle().closing().isDone()
                                   || isAny(Thread.State.BLOCKED, LiveShards.class, "close"));
            assertThat(index.lifecycle().closing().isDone()).isFalse();
        }
        finally
        {
            options.flush_wait_timeout = timeout;
        }
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> LiveShards.Truncates.FREE.permits() == free);
        assertNoFiles(index);
    }

    /**
     * A truncate that cannot start fails the shards, which would take no entry any more, and the table is truncated.
     */
    @Test
    public void testTruncateThatCannotStart() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        int free = LiveShards.Truncates.FREE.permits();
        try (Fault fault = FaultPoints.fail(START_TRUNCATE, () -> new IllegalStateException("no thread")))
        {
            index.getTruncateTask(0).call();
            assertThat(fault.hits()).isEqualTo(1);
        }
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.hasFailed()).isTrue();
        assertThat(LiveShards.Truncates.FREE.permits()).isEqualTo(free);
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isFalse();
    }

    /**
     * A truncate after the writes are queued and before the shards are published finds no shard to empty: they are
     * emptied once published, and the index is built without the documents of the truncated rows.
     */
    @Test
    public void testTruncateDuringTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index;
        try (Fault publish = FaultPoints.stop(PUBLISH))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            publish.awaitHit();
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            assertReturns(publish, () -> execute("TRUNCATE %s"));
        }
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            queue.refresh();
        assertThat(liveDocuments(index)).isZero();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"a\":2}");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertThat(liveDocuments(index)).isEqualTo(1);
    }

    /**
     * A flush between the opening of the queues and the publication of the shards tells the index nothing: it is
     * recorded once the shards are published, with a gap for every shard, as none has committed for it.
     */
    @Test
    public void testFlushDuringTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index;
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        long epoch;
        try (Fault publish = FaultPoints.stop(PUBLISH))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) table.indexManager.getIndexByName("docs");
            publish.awaitHit();
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            epoch = index.writes().queues().epochOf(table.getCurrentMemtable());
            assertReturns(publish, () -> table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS));
        }
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.queues().epochs().hasEnded(epoch));
        SSTableId flushed = table.getLiveSSTables().iterator().next().descriptor.id;
        Checkpoint state = shards.journal().journal().read(JournalState::checkpoint);
        assertThat(state.lowWaterMark()).isEqualTo(epoch);
        assertThat(state.known()).anySatisfy(known -> assertThat(known.id()).isEqualTo(flushed));
        assertThat(state.pending()).anySatisfy(entry -> assertThat(entry.entry().source()).isEqualTo(flushed));
    }

    /**
     * The failure of a truncate that the opening makes in place of one that found no shards leaves the index building,
     * as that of any other truncate, and does not fail the initialization.
     */
    @Test
    public void testFailureOfTheTruncateOfTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index;
        try (Fault truncate = FaultPoints.fail(EMPTY_SHARDS, () -> new IllegalStateException("cannot truncate")))
        {
            try (Fault publish = FaultPoints.stop(PUBLISH))
            {
                createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
                index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
                publish.awaitHit();
                assertReturns(publish, () -> execute("TRUNCATE %s"));
            }
            truncate.awaitHit();
        }
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(index.status().failure()).isNull();
        assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        execute("TRUNCATE %s");
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
    }

    /**
     * A drop beside a truncate that the opening makes in place of one that found no shards ends the opening.
     */
    @Test
    public void testDropDuringTheTruncateOfTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            try (Fault publish = FaultPoints.stop(PUBLISH))
            {
                createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
                index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
                publish.awaitHit();
                // the truncate of the opening waits for this batch
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
                apply.awaitHit();
                assertReturns(publish, () -> execute("TRUNCATE %s"));
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.lifecycle().shards() != null);
            assertReturns(apply, () -> dropIndex("DROP INDEX %s.docs"));
        }
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(index.lifecycle().shards()).isNull();
        assertNoFiles(index);
    }

    /**
     * The table is looked at before the opening ends, so a write that comes right after it starts no build of the rows
     * that the shards may miss.
     */
    @Test
    public void testWriteRightAfterTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index;
        try (Fault fault = FaultPoints.fail(SECOND_SHARD, () -> new IOException("broken disk")))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> index.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class);
        }
        // nothing else writes to the node meanwhile, so no earlier write is waited for
        index.lifecycle().getInitializationTask().call();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).isEmpty();
    }

    /**
     * A truncate that finds every thread for truncates taken fails the shards at once, and queues nothing.
     */
    @Test
    public void testTruncateWithoutAFreeThread() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(LiveShards.Truncates.FREE.tryAcquire(LiveShards.Truncates.THREADS, 1, TimeUnit.MINUTES)).isTrue();
        try
        {
            index.getTruncateTask(0).call();
            assertThat(LiveShards.Truncates.FREE.permits()).isZero();
        }
        finally
        {
            LiveShards.Truncates.FREE.release(LiveShards.Truncates.THREADS);
        }
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.hasFailed()).isTrue();
        assertThat(status("docs")).isEqualTo(Index.Status.BUILD_FAILED);
    }

    /** @return whether the thread waits, for a time at most, for the shards to be emptied */
    private static boolean isTruncating(Thread thread)
    {
        if (thread.getState() != Thread.State.TIMED_WAITING)
            return false;
        for (StackTraceElement frame : thread.getStackTrace())
        {
            if (frame.getClassName().equals(LiveShards.class.getName()) && frame.getMethodName().equals("truncate"))
                return true;
        }
        return false;
    }
}
