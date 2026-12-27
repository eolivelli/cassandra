/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.SocketException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.google.common.collect.Sets;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Refs;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;
import org.assertj.core.api.Assertions;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SecondaryIndexManagerTest extends CQLTester
{
    private static boolean backups;

    @BeforeClass
    public static void beforeClass()
    {
        backups = DatabaseDescriptor.isIncrementalBackupsEnabled();
        DatabaseDescriptor.setIncrementalBackupsEnabled(false);
    }

    @AfterClass
    public static void afterClass()
    {
        DatabaseDescriptor.setIncrementalBackupsEnabled(backups);
    }

    @After
    public void after()
    {
        TestingIndex.clear();
    }

    @Test
    public void creatingIndexMarksTheIndexAsBuilt()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void testIndexStatusPropagation()
    {
        assertFalse(Gossiper.instance.isEnabled());

        // create index with Gossiper not enabled: no index status propagation threads
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        createIndex("CREATE INDEX ON %s(b)");

        assertTrue(Thread.getAllStackTraces().keySet()
                         .stream()
                         .filter(t -> t.getName().contains("StatusPropagationExecutor"))
                         .findFirst().isEmpty());

        Gossiper.instance.start(0);
        try
        {
            // create index again with Gossiper started to submit index status propagation task
            createIndex("CREATE INDEX ON %s(c)");

            Thread statusPropagationThread = Thread.getAllStackTraces().keySet()
                                                   .stream()
                                                   .filter(t -> t.getName().contains("StatusPropagationExecutor"))
                                                   .findFirst().get();
            assertTrue(statusPropagationThread.isDaemon());
        }
        finally
        {
            Gossiper.instance.stop();
        }
    }

    @Test
    public void rebuilOrRecoveringIndexMarksTheIndexAsBuilt() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);
        
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void recreatingIndexMarksTheIndexAsBuilt()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        // drop the index and verify that it has been removed from the built indexes table
        dropIndex("DROP INDEX %s." + indexName);
        assertNotMarkedAsBuilt(indexName);

        // create the index again and verify that it's added to the built indexes table
        createIndex(String.format("CREATE INDEX %s ON %%s(c)", indexName));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void addingSSTablesMarksTheIndexAsBuilt()
    {
        Util.assumeLegacySecondaryIndex();
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            assertMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void testIndexRebuildWhenAddingSStableViaRemoteReload()
    {
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");

        assertMarkedAsBuilt(indexName);

        execute("Insert into %s(a,b,c) VALUES(1,1,1)");
        assertRows(execute("SELECT * FROM %s WHERE c=1"), row(1, 1, 1));
        flush(KEYSPACE);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Collection<SSTableReader> sstables = cfs.getLiveSSTables();

        // unlink sstable and index context: expect no rows to be read by base and index
        cfs.clearUnsafe();
        IndexMetadata indexMetadata = cfs.metadata().indexes.iterator().next();
        ((StorageAttachedIndex) cfs.getIndexManager().getIndex(indexMetadata)).getIndexContext().prepareSSTablesForRebuild(sstables);
        assertEmpty(execute("SELECT * FROM %s WHERE a=1"));
        assertEmpty(execute("SELECT * FROM %s WHERE c=1"));

        // TODO why? This change reverts back to behavior from before https://github.com/datastax/cassandra/pull/1491,
        // but it seems invalid.
        // track sstable again: expect no rows to be read by index
        cfs.getTracker().addInitialSSTables(sstables);
        assertRows(execute("SELECT * FROM %s WHERE a=1"), row(1, 1, 1));
        assertEmpty(execute("SELECT * FROM %s WHERE c=1"));

        // remote reload should trigger index rebuild
        cfs.getTracker().notifySSTablesChanged(Collections.emptySet(), sstables, OperationType.REMOTE_RELOAD, Optional.empty(), null);
        waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
        assertRows(execute("SELECT * FROM %s WHERE a=1"), row(1, 1, 1));
        assertRows(execute("SELECT * FROM %s WHERE c=1"), row(1, 1, 1));
    }

    @Test
    public void testPartialIndexRebuild()
    {
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");

        assertMarkedAsBuilt(indexName);

        execute("Insert into %s(a,b,c) VALUES(1,1,1)");
        assertRows(execute("SELECT * FROM %s WHERE c=1"), row(1, 1, 1));
        flush(KEYSPACE);

        execute("Insert into %s(a,b,c) VALUES(2,2,2)");
        flush(KEYSPACE);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        var sstables = cfs.getLiveSSTables().iterator();
        SSTableReader sstableToRebuild = sstables.next();
        assertTrue("Test needs two sstables to be valid", sstables.hasNext());

        // This test only partially covers building an index. The bug it covers was only reproducible when sstables
        // are not locally present due to logic in the StorageAttachedIndexGroup::prepareSSTablesToBuild method.
        // In order to simplify things, we just assert that the indexes still present in the view are not released.
        var indexMetadata = cfs.metadata().indexes.iterator().next();
        var indexContext = ((StorageAttachedIndex) cfs.getIndexManager().getIndex(indexMetadata)).getIndexContext();
        indexContext.prepareSSTablesForRebuild(Set.of(sstableToRebuild));

        // The indexes in the view must not be released
        for (var index : indexContext.getView().getIndexes())
            assertFalse(index.isReleased());
    }

    @Test
    public void remoteReloadOnSSTableAddMarksTheIndexAsBuilt()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null, OperationType.REMOTE_RELOAD, Optional.empty()), cfs.getTracker());
            waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
            assertMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void flushedSSTableDoesntBuildIndex()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        // Mark index removed to later chack the sstable added notification for a flushed sstable
        // doesn't build the index:
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, Mockito.mock(Memtable.class), OperationType.FLUSH, Optional.empty()), cfs.getTracker());
            waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
            assertNotMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void remoteReloadOnSSTableListChangeMarksTheIndexAsBuilt()
    {
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableListChangedNotification(sstables, null, OperationType.REMOTE_RELOAD, Optional.empty()), cfs.getTracker());
            waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
            assertMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void cannotRebuildRecoverWhileInitializationIsInProgress() throws Throwable
    {
        // create an index which blocks on creation
        TestingIndex.blockCreate();
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));

        // try to rebuild/recover the index before the index creation task has finished
        assertFalse(tryRebuild(defaultIndexName, false));
        assertFalse(tryRebuild(readOnlyIndexName, false));
        assertFalse(tryRebuild(writeOnlyIndexName, false));
        assertNotMarkedAsBuilt(defaultIndexName);
        assertNotMarkedAsBuilt(readOnlyIndexName);
        assertNotMarkedAsBuilt(writeOnlyIndexName);

        // check that the index is marked as built when the creation finishes
        TestingIndex.unblockCreate();
        waitForIndexQueryable(defaultIndexName);
        waitForIndexQueryable(readOnlyIndexName);
        waitForIndexQueryable(writeOnlyIndexName);
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);

        // now verify you can rebuild/recover
        assertTrue(tryRebuild(defaultIndexName, false));
        assertTrue(tryRebuild(readOnlyIndexName, false));
        assertTrue(tryRebuild(readOnlyIndexName, false));
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);
    }

    @Test
    public void cannotRebuildOrRecoverWhileAnotherRebuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built after initialization:
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);

        // rebuild the index in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            try
            {
                tryRebuild(defaultIndexName, false);
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the rebuild to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // verify rebuilding the index before the previous index build task has finished fails
        assertFalse(tryRebuild(defaultIndexName, false));
        assertNotMarkedAsBuilt(defaultIndexName);

        // check that the index is marked as built when the build finishes
        TestingIndex.unblockBuild();
        asyncBuild.join();
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);

        // now verify you can rebuild
        assertTrue(tryRebuild(defaultIndexName, false));
        assertTrue(tryRebuild(readOnlyIndexName, false));
        assertTrue(tryRebuild(writeOnlyIndexName, false));
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);
    }

    @Test
    public void cannotRebuildWhileAnSSTableBuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built after initialization:
        assertMarkedAsBuilt(indexName);

        // add sstables in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
            {
                cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the build to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // verify rebuilding the index before the previous index build task has finished fails
        assertFalse(tryRebuild(indexName, false));
        assertNotMarkedAsBuilt(indexName);

        // check that the index is marked as built when the build finishes
        TestingIndex.unblockBuild();
        asyncBuild.join();
        assertMarkedAsBuilt(indexName);

        // now verify you can rebuild
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void addingSSTableWhileRebuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built after initialization:
        assertMarkedAsBuilt(indexName);

        // rebuild the index in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            try
            {
                tryRebuild(indexName, false);
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the rebuild to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // try adding sstables and verify they are built but the index is not marked as built because of the pending build:
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            assertNotMarkedAsBuilt(indexName);
        }

        // unblock the pending build:
        TestingIndex.unblockBuild();
        asyncBuild.join();

        // verify the index is now built:
        assertMarkedAsBuilt(indexName);
        assertFalse(error.get());
    }

    @Test
    public void addingSSTableWithBuildFailureWhileRebuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built:
        assertMarkedAsBuilt(indexName);

        // rebuild the index in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            try
            {
                tryRebuild(indexName, false);
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the rebuild to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // try adding sstables but make the build fail:
        TestingIndex.shouldFailBuild = true;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            fail("Should have failed!");
        }
        catch (Throwable ex)
        {
            assertTrue(ex.getMessage().contains("configured to fail"));
        }

        // disable failures:
        TestingIndex.shouldFailBuild = false;

        // unblock the pending build:
        TestingIndex.unblockBuild();
        asyncBuild.join();

        // verify the index is *not* built due to the failing sstable build:
        assertNotMarkedAsBuilt(indexName);
        assertFalse(error.get());
    }

    @Test
    public void rebuildWithFailure()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));

        // Rebuild the index with failure and verify it is not marked as built
        TestingIndex.shouldFailBuild = true;
        try
        {
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
            fail("Should have failed!");
        }
        catch (Throwable ex)
        {
            assertTrue(ex.getMessage().contains("configured to fail"));
        }
        assertNotMarkedAsBuilt(indexName);
    }

    @Test
    public void initializingIndexNotQueryableButMaybeWritable()
    {
        TestingIndex.blockCreate();
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));

        // the index shouldn't be queryable while the initialization hasn't finished
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // the index should be queryable once the initialization has finished
        TestingIndex.unblockCreate();
        waitForIndexQueryable(defaultIndexName);
        waitForIndexQueryable(readOnlyIndexName);
        waitForIndexQueryable(writeOnlyIndexName);
        assertTrue(isQueryable(defaultIndexName));
        assertTrue(isQueryable(readOnlyIndexName));
        assertTrue(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void initializingIndexNotQueryableButMaybeNotWritableAfterPartialRebuild()
    {
        TestingIndex.blockCreate();
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));

        // the index should never be queryable while the initialization hasn't finished
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));

        // the index should always we writable while the initialization hasn't finished
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // a failing partial build doesn't set the index as queryable, but might set it as not writable
        TestingIndex.shouldFailBuild = true;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this);
            fail("Should have failed!");
        }
        catch (Throwable ex)
        {
            ex.printStackTrace();
            assertTrue(ex.getMessage().contains("configured to fail"));
        }
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // a successful partial build doesn't set the index as queryable nor writable
        TestingIndex.shouldFailBuild = false;
        cfs.indexManager.handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this);
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // the index should be queryable once the initialization has finished
        TestingIndex.unblockCreate();
        waitForIndexQueryable(defaultIndexName);
        assertTrue(isQueryable(defaultIndexName));
        assertTrue(isQueryable(readOnlyIndexName));
        assertTrue(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void indexWithFailedInitializationIsQueryableAndWritableAfterFullRebuild() throws Throwable
    {
        TestingIndex.shouldFailCreate = true;
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));
        waitForIndexBuilds(defaultIndexName);
        waitForIndexBuilds(readOnlyIndexName);
        waitForIndexBuilds(writeOnlyIndexName);

        tryRebuild(defaultIndexName, true);
        tryRebuild(readOnlyIndexName, true);
        tryRebuild(writeOnlyIndexName, true);
        TestingIndex.shouldFailCreate = false;

        // a successfull full rebuild should set the index as queryable/writable
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.rebuildIndexesBlocking(Sets.newHashSet(defaultIndexName, readOnlyIndexName, writeOnlyIndexName));
        assertTrue(isQueryable(defaultIndexName));
        assertTrue(isQueryable(readOnlyIndexName));
        assertTrue(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void indexWithFailedInitializationDoesNotChangeQueryabilityNorWritabilityAfterPartialRebuild()
    {
        TestingIndex.shouldFailCreate = true;
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));
        waitForIndexBuilds(defaultIndexName);
        waitForIndexBuilds(readOnlyIndexName);
        waitForIndexBuilds(writeOnlyIndexName);
        TestingIndex.shouldFailCreate = false;

        // the index should never be queryable, but it could be writable after the failed initialization
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // a successful partial build doesn't set the index as queryable nor writable
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this);
        waitForIndexBuilds(defaultIndexName);
        waitForIndexBuilds(readOnlyIndexName);
        waitForIndexBuilds(writeOnlyIndexName);
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void handleJVMStablityOnFailedCreate()
    {
        handleJVMStablityOnFailedCreate(new SocketException("Should not fail"), false);
        handleJVMStablityOnFailedCreate(new FileNotFoundException("Should not fail"), false);
        handleJVMStablityOnFailedCreate(new SocketException("Too many open files"), true);
        handleJVMStablityOnFailedCreate(new FileNotFoundException("Too many open files"), true);
        handleJVMStablityOnFailedCreate(new RuntimeException("Should not fail"), false);
    }

    private void handleJVMStablityOnFailedCreate(Throwable throwable, boolean shouldKillJVM)
    {
        KillerForTests killerForTests = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

        try
        {
            TestingIndex.shouldFailCreate = true;
            TestingIndex.failedCreateThrowable = throwable;

            createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
            String indexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
            tryRebuild(indexName, true);
            fail("Should have failed!");
        }
        catch (Throwable t)
        {
            assertEquals(shouldKillJVM, killerForTests.wasKilled());
        }
        finally
        {
            JVMStabilityInspector.replaceKiller(originalKiller);
            TestingIndex.shouldFailCreate = false;
            TestingIndex.failedCreateThrowable = null;
        }
    }

    @Test
    public void handleJVMStablityOnFailedRebuild()
    {
        handleJVMStablityOnFailedRebuild(new SocketException("Should not fail"), false);
        handleJVMStablityOnFailedRebuild(new FileNotFoundException("Should not fail"), false);
        handleJVMStablityOnFailedRebuild(new SocketException("Too many open files"), true);
        handleJVMStablityOnFailedRebuild(new FileNotFoundException("Too many open files"), true);
        handleJVMStablityOnFailedRebuild(new RuntimeException("Should not fail"), false);
    }

    private void handleJVMStablityOnFailedRebuild(Throwable throwable, boolean shouldKillJVM)
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));

        KillerForTests killerForTests = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

        try
        {
            TestingIndex.shouldFailBuild = true;
            TestingIndex.failedBuildTrowable = throwable;

            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
            fail("Should have failed!");
        }
        catch (Throwable t)
        {
            assertEquals(shouldKillJVM, killerForTests.wasKilled());
        }
        finally
        {
            JVMStabilityInspector.replaceKiller(originalKiller);
            TestingIndex.shouldFailBuild = false;
            TestingIndex.failedBuildTrowable = null;
        }
    }

    /**
     * A drop and a creation under one name that arrive as one schema change replace the instance when the class
     * differs.
     */
    @Test
    public void indexIsReplacedWhenItsClassChangesUnderTheSameName() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        execute("INSERT INTO %s (a, b, c) VALUES (1, 2, 3)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        IndexMetadata legacy = IndexMetadata.fromSchemaMetadata("replaced",
                                                                IndexMetadata.Kind.COMPOSITES,
                                                                Map.of(IndexTarget.TARGET_OPTION_NAME, "c"));
        IndexMetadata sai = customIndex("replaced", "StorageAttachedIndex");
        IndexMetadata custom = customIndex("replaced", InvalidatedIndex.class.getName());

        for (IndexMetadata definition : List.of(custom, sai, custom, legacy, custom, legacy, sai, legacy))
        {
            Index previous = manager.getIndexByName("replaced");
            pullIndex(definition);

            Index current = manager.getIndexByName("replaced");
            assertNotSame(previous, current);
            assertEquals(definition, current.getIndexMetadata());
            if (previous instanceof InvalidatedIndex)
                assertEquals(1, ((InvalidatedIndex) previous).invalidations);
            if (previous != null)
                assertFalse(manager.listIndexes().contains(previous));
            assertEquals(1, manager.listIndexes().size());
            assertEquals(1, manager.listIndexGroups().size());
            waitForIndexQueryable("replaced");
            waitForIndexBuilds("replaced");
            assertMarkedAsBuilt("replaced");
            if (definition != custom)
                assertRows(execute("SELECT a, b, c FROM %s WHERE c = 3"), row(1, 2, 3));
        }
    }

    /**
     * A new definition of the same class, also written with an alias, is handed to the instance, which stays.
     */
    @Test
    public void indexIsReloadedWhenItsDefinitionChangesWithinItsClass() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;

        pullIndex(customIndex("kept", InvalidatedIndex.class.getName()));
        waitForIndexQueryable("kept");
        InvalidatedIndex index = (InvalidatedIndex) manager.getIndexByName("kept");
        index.reloadedWith.clear();
        IndexMetadata updated = customIndex("kept", InvalidatedIndex.class.getName(), "option", "value");
        pullIndex(updated);
        assertSame(index, manager.getIndexByName("kept"));
        assertEquals(List.of(updated), index.reloadedWith);
        assertEquals(0, index.invalidations);
        assertTrue(isQueryable("kept"));

        pullIndex(customIndex("alias", "sai"));
        pullIndex(IndexMetadata.fromSchemaMetadata("legacy",
                                                   IndexMetadata.Kind.COMPOSITES,
                                                   Map.of(IndexTarget.TARGET_OPTION_NAME, "b")));
        Index sai = manager.getIndexByName("alias");
        Index legacy = manager.getIndexByName("legacy");
        for (String className : List.of("SAI", "StorageAttachedIndex", StorageAttachedIndex.class.getName(),
                                        IndexMetadata.DSE_STORAGE_ATTACHED_INDEX))
        {
            pullIndex(customIndex("alias", className));
            assertSame(className, sai, manager.getIndexByName("alias"));
        }
        schemaChange(formatQuery("ALTER TABLE %s WITH comment = 'unrelated'"));
        schemaChange(formatQuery("ALTER TABLE %s ADD d int"));
        assertSame(sai, manager.getIndexByName("alias"));
        assertSame(legacy, manager.getIndexByName("legacy"));
        assertSame(index, manager.getIndexByName("kept"));
    }

    /**
     * As after a failed creation: no instance when the new index cannot be instantiated, an instance that is not
     * queryable when its initialization fails.
     */
    @Test
    public void replacedIndexIsGoneWhenTheNewOneFails() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        pullIndex(customIndex("failed", InvalidatedIndex.class.getName()));
        waitForIndexQueryable("failed");
        InvalidatedIndex first = (InvalidatedIndex) manager.getIndexByName("failed");

        Assertions.assertThatThrownBy(() -> pullIndex(customIndex("failed", UninstantiableIndex.class.getName())))
                  .hasStackTraceContaining("no instance of this class");
        assertNull(manager.getIndexByName("failed"));
        assertEquals(1, first.invalidations);
        assertFalse(manager.isIndexQueryable("failed"));
        assertNotMarkedAsBuilt("failed");

        pullIndex(customIndex("failed", InvalidatedIndex.class.getName()));
        waitForIndexQueryable("failed");
        InvalidatedIndex second = (InvalidatedIndex) manager.getIndexByName("failed");

        TestingIndex.shouldFailCreate = true;
        pullIndex(customIndex("failed", TestingIndex.class.getName()));
        assertEquals(1, second.invalidations);
        assertTrue(manager.getIndexByName("failed") instanceof TestingIndex);
        Util.spinAssertEquals(Index.Status.BUILD_FAILED,
                              () -> IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                               KEYSPACE, "failed"),
                              60);
        assertFalse(isQueryable("failed"));
        assertNotMarkedAsBuilt("failed");
    }

    /**
     * A flush takes the groups of the indexes, then asks each one for its observer. The index asked first removes the
     * other one, whatever their order.
     */
    @Test
    public void flushSucceedsWhenAnIndexIsRemovedMeanwhile() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (String name : List.of("removed1", "removed2"))
        {
            pullIndex(customIndex(name, RemovingIndex.class.getName()));
            waitForIndexQueryable(name);
        }
        flush();
        assertEquals(2, cfs.indexManager.listIndexGroups().size());

        execute("INSERT INTO %s (a, b, c) VALUES (1, 2, 3)");
        for (Index index : cfs.indexManager.listIndexes())
            ((RemovingIndex) index).removesTheOthers = true;
        flush();

        assertEquals(1, cfs.indexManager.listIndexGroups().size());
        assertEquals(1, cfs.getLiveSSTables().size());
        assertTrue(cfs.getTracker().getView().flushingMemtables.isEmpty());
    }

    /** The read has taken the store and the index of the table before the drop. */
    @Test
    public void readThatMeetsTheDropOfItsTableOrIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String name = createIndex("CREATE CUSTOM INDEX ON %s (c) USING '" + InvalidatedIndex.class.getName() + '\'');
        Index.QueryPlan plan = planOf(cfs, name);
        cfs.indexManager.checkQueryability(plan);
        dropIndex("DROP INDEX %s." + name);
        Assertions.assertThatThrownBy(() -> cfs.indexManager.checkQueryability(plan))
                  .isInstanceOf(IndexNotAvailableException.class);

        name = createIndex("CREATE CUSTOM INDEX ON %s (c) USING '" + InvalidatedIndex.class.getName() + '\'');
        Index.QueryPlan other = planOf(cfs, name);
        cfs.indexManager.checkQueryability(other);
        dropTable("DROP TABLE %s");
        Assertions.assertThatThrownBy(() -> cfs.indexManager.checkQueryability(other))
                  .isInstanceOf(TableNotFoundException.class);
    }

    /** The keyspace has dropped its tables, and is still in the schema: the read does not wait until it is gone. */
    @Test
    public void readThatMeetsTheDropOfItsKeyspace() throws Throwable
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                         "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        createTable(keyspace, "CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        ColumnFamilyStore cfs = getColumnFamilyStore(keyspace, currentTable());
        String custom = createIndex(keyspace,
                                    "CREATE CUSTOM INDEX ON %s (c) USING '" + InvalidatedIndex.class.getName() + '\'');
        String sai = createIndex(keyspace, "CREATE CUSTOM INDEX ON %s (b) USING 'StorageAttachedIndex'");
        List<Index.QueryPlan> plans = List.of(planOf(cfs, custom), planOf(cfs, sai));
        for (Index.QueryPlan plan : plans)
            cfs.indexManager.checkQueryability(plan);

        // as the drop of the keyspace does
        Schema.instance.maybeRemoveKeyspaceInstance(keyspace, dropped -> {
            dropped.dropCf(cfs.metadata.id, true);
            assertNotNull(Schema.instance.getTableMetadata(cfs.metadata.id));
            for (Index.QueryPlan plan : plans)
            {
                Future<?> read = CompletableFuture.runAsync(() -> cfs.indexManager.checkQueryability(plan));
                Assertions.assertThatThrownBy(() -> read.get(1, TimeUnit.MINUTES))
                          .hasCauseInstanceOf(TableNotFoundException.class);
            }
        });
    }

    private static Index.QueryPlan planOf(ColumnFamilyStore cfs, String index)
    {
        return new StubIndexGroup().new StubQueryPlan(cfs.indexManager.getIndexByName(index), RowFilter.none());
    }

    private static IndexMetadata customIndex(String name, String className, String... namesAndValues)
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexTarget.CUSTOM_INDEX_OPTION_NAME, className);
        options.put(IndexTarget.TARGET_OPTION_NAME, "c");
        for (int i = 0; i < namesAndValues.length; i += 2)
            options.put(namesAndValues[i], namesAndValues[i + 1]);
        return IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options);
    }

    /**
     * Adds an index to the current table, in place of the one with its name if any, as a pull of the schema does.
     */
    private void pullIndex(IndexMetadata index)
    {
        TableMetadata table = currentTableMetadata();
        Indexes indexes = table.indexes.has(index.name) ? table.indexes.replace(index) : table.indexes.with(index);
        TableMetadata updated = table.unbuild().indexes(indexes).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(KEYSPACE);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(updated)));
        });
    }

    public static class InvalidatedIndex extends StubIndex
    {
        private final List<IndexMetadata> reloadedWith = new CopyOnWriteArrayList<>();
        private volatile int invalidations;

        public InvalidatedIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public Callable<?> getMetadataReloadTask(IndexMetadata indexMetadata)
        {
            reloadedWith.add(indexMetadata);
            return null;
        }

        @Override
        public Callable<?> getInvalidateTask()
        {
            return () -> {
                invalidations++;
                return null;
            };
        }
    }

    /** Removes the other indexes of its table, once asked to, when a flush takes its observer. */
    public static class RemovingIndex extends StubIndex
    {
        private final SecondaryIndexManager manager;
        private volatile boolean removesTheOthers;

        public RemovingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            manager = baseCfs.indexManager;
        }

        @Override
        public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker)
        {
            if (removesTheOthers)
            {
                for (Index index : manager.listIndexes())
                {
                    if (index != this)
                        index.unregister(manager);
                }
            }
            return null;
        }
    }

    public static class UninstantiableIndex extends StubIndex
    {
        public UninstantiableIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            throw new IllegalStateException("no instance of this class");
        }
    }

    @Test
    public void unknownCustomIndexIgnored() throws Throwable
    {
        Boolean previous = CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.setBoolean(true);
        try
        {
            createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

            IndexMetadata indexMetadata = IndexMetadata
                    .fromSchemaMetadata("index_name",
                                        IndexMetadata.Kind.CUSTOM,
                                        Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "org.apache.cassandra.index.sasi.SASIIndex",
                                               IndexTarget.TARGET_OPTION_NAME, "c"));

            TableMetadata current = cfs.metadata();
            TableMetadata withUnknown = current.unbuild().indexes(current.indexes.with(indexMetadata)).build();
            Schema.instance.transform(schema -> {
                KeyspaceMetadata ksm = schema.getNullable(KEYSPACE);
                return schema.withAddedOrUpdated(ksm.withSwapped(ksm.tables.withSwapped(withUnknown)));
            });
            // the mark of an earlier release, which marked the no-op index built
            SystemKeyspace.setIndexBuilt(KEYSPACE, "index_name");
            cfs.indexManager.rebuildIndexesBlocking(Collections.singleton("index_name"));

            // the no-op index takes writes, but it is neither queryable nor marked built, also after a rebuild
            Index noop = cfs.indexManager.getIndexByName("index_name");
            assertTrue(noop instanceof NoopIndex);
            assertTrue(cfs.indexManager.isIndexWritable(noop));
            assertFalse(cfs.indexManager.isIndexQueryable(noop));
            assertFalse(noop.isQueryable(Index.Status.BUILD_SUCCEEDED));
            assertEquals(Collections.singletonList("index_name"),
                         SystemKeyspace.getBuiltIndexes(KEYSPACE, Collections.singleton("index_name")));
            assertFalse(cfs.indexManager.getBuiltIndexNames().contains("index_name"));
            assertEquals(Index.Status.UNKNOWN,
                         IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                    KEYSPACE, "index_name"));
        }
        finally
        {
            if (null != previous)
                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.setBoolean((boolean)previous);
            else
                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.reset();
        }
    }

    @Test
    public void indexDirectoryIsDeletedWhenTheTableIsOpenedAndNoIndexOwnsIt() throws Throwable
    {
        createTable("CREATE TABLE %s (a int PRIMARY KEY, b int, c int)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", StubIndex.class.getName()));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File root = cfs.getDirectories().getDirectoryForNewSSTables().parent().resolve("reopened-" + currentTable());
        Directories directories = new Directories(cfs.metadata(),
                                                  List.of(new Directories.DataDirectory(root.resolve("1")),
                                                          new Directories.DataDirectory(root.resolve("2"))));
        List<File> tableDirectories = directories.getCFDirectories();
        assertEquals(2, tableDirectories.size());
        try
        {
            createIndexFiles(tableDirectories);

            // without its sstables the table keeps the directory
            open(cfs, directories, false);
            assertIndexFiles(tableDirectories, true);

            // with them it deletes it in every data directory, since the index of the table does not own it
            open(cfs, directories, true);
            assertIndexFiles(tableDirectories, false);
            for (File directory : tableDirectories)
                assertTrue(directory.resolve("other").exists());

            // an index that owns the directory keeps it
            createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'",
                                      DirectoryOwningIndex.class.getName()));
            createIndexFiles(tableDirectories);
            open(cfs, directories, true);
            assertIndexFiles(tableDirectories, true);
        }
        finally
        {
            root.deleteRecursive();
        }
    }

    @Test
    public void indexDirectoryThatCannotBeDeletedDoesNotStopTheTable() throws Throwable
    {
        createTable("CREATE TABLE %s (a int PRIMARY KEY, b int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File root = cfs.getDirectories().getDirectoryForNewSSTables().parent().resolve("edges-" + currentTable());
        Directories directories = new Directories(cfs.metadata(),
                                                  List.of(new Directories.DataDirectory(root.resolve("1")),
                                                          new Directories.DataDirectory(root.resolve("2")),
                                                          new Directories.DataDirectory(root.resolve("3")),
                                                          new Directories.DataDirectory(root.resolve("4"))));
        List<File> tableDirectories = directories.getCFDirectories();
        assertEquals(4, tableDirectories.size());
        File locked = tableDirectories.get(0).resolve(Directories.JSON_INDEX_SUBDIR).resolve("locked");
        File link = tableDirectories.get(1).resolve(Directories.JSON_INDEX_SUBDIR);
        File regularFile = tableDirectories.get(2).resolve(Directories.JSON_INDEX_SUBDIR);
        File withLink = tableDirectories.get(3).resolve(Directories.JSON_INDEX_SUBDIR);
        File outside = root.resolve("outside");
        try
        {
            // a directory with a file that cannot be deleted, a link to a directory outside the table, a file, and a
            // directory with a file and such a link
            Files.createDirectories(locked.toPath());
            Files.write(locked.resolve("file").toPath(), new byte[]{ 1 });
            Files.setPosixFilePermissions(locked.toPath(), PosixFilePermissions.fromString("r-xr-xr-x"));
            Assume.assumeFalse("a user who can write any directory can delete any file",
                               Files.isWritable(locked.toPath()));
            Files.createDirectories(outside.toPath());
            Files.write(outside.resolve("file").toPath(), new byte[]{ 1 });
            Files.createSymbolicLink(link.toPath(), outside.toPath().toAbsolutePath());
            Files.write(regularFile.toPath(), new byte[]{ 1 });
            Files.createDirectories(withLink.toPath());
            Files.write(withLink.resolve("file").toPath(), new byte[]{ 1 });
            Files.createSymbolicLink(withLink.resolve("link").toPath(), outside.toPath().toAbsolutePath());
            assertTrue(link.resolve("file").exists());
            assertTrue(withLink.resolve("link").resolve("file").exists());

            open(cfs, directories, true);

            assertTrue(locked.resolve("file").exists());
            assertFalse(Files.exists(link.toPath(), LinkOption.NOFOLLOW_LINKS));
            assertTrue(outside.resolve("file").exists());
            assertFalse(regularFile.exists());
            assertFalse(withLink.exists());
        }
        finally
        {
            if (locked.exists())
                Files.setPosixFilePermissions(locked.toPath(), PosixFilePermissions.fromString("rwxr-xr-x"));
            root.deleteRecursive();
        }
    }

    @Test
    public void indexDirectoryIsKeptForAnIndexOfAnUnknownClass() throws Throwable
    {
        createTable("CREATE TABLE %s (a int PRIMARY KEY, b int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File root = cfs.getDirectories().getDirectoryForNewSSTables().parent().resolve("unknown-" + currentTable());
        Directories directories = new Directories(cfs.metadata(),
                                                  List.of(new Directories.DataDirectory(root.resolve("1"))));
        List<File> tableDirectories = directories.getCFDirectories();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE,
                                                                  true))
        {
            IndexMetadata unknown = IndexMetadata.fromSchemaMetadata("later_index", IndexMetadata.Kind.CUSTOM,
                                                                     Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME,
                                                                            "org.example.LaterIndex",
                                                                            IndexTarget.TARGET_OPTION_NAME, "b"));
            TableMetadata current = cfs.metadata();
            TableMetadata withUnknown = current.unbuild().indexes(current.indexes.with(unknown)).build();
            Schema.instance.transform(schema -> {
                KeyspaceMetadata ksm = schema.getNullable(KEYSPACE);
                return schema.withAddedOrUpdated(ksm.withSwapped(ksm.tables.withSwapped(withUnknown)));
            });
            assertTrue(cfs.indexManager.getIndexByName("later_index") instanceof NoopIndex);
            createIndexFiles(tableDirectories);

            open(cfs, directories, true);
            assertIndexFiles(tableDirectories, true);
        }
        finally
        {
            root.deleteRecursive();
        }
    }

    /**
     * Opens another store of the table over the given directories. It is left as it is: invalidating it would
     * unregister the metrics of the table.
     */
    private static void open(ColumnFamilyStore cfs, Directories directories, boolean loadSSTables)
    {
        new ColumnFamilyStore(cfs.keyspace, cfs.getTableName(), Util.newSeqGen(), cfs.metadata, directories,
                              loadSSTables, false, true);
    }

    private static void createIndexFiles(List<File> tableDirectories) throws IOException
    {
        for (File directory : tableDirectories)
        {
            Files.createDirectories(directory.resolve(Directories.JSON_INDEX_SUBDIR).resolve("data").toPath());
            Files.write(directory.resolve(Directories.JSON_INDEX_SUBDIR).resolve("data").resolve("file").toPath(),
                        new byte[]{ 1 });
            Files.createDirectories(directory.resolve("other").toPath());
        }
    }

    private static void assertIndexFiles(List<File> tableDirectories, boolean exist)
    {
        for (File directory : tableDirectories)
            assertEquals(directory.toString(), exist, directory.resolve(Directories.JSON_INDEX_SUBDIR).exists());
    }

    /** An index that owns the directory of the JSON indexes of its table. */
    public static class DirectoryOwningIndex extends StubIndex
    {
        public DirectoryOwningIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean ownsDirectory(String name)
        {
            return Directories.JSON_INDEX_SUBDIR.equals(name);
        }
    }

    private static void assertMarkedAsBuilt(String indexName)
    {
        List<String> indexes = SystemKeyspace.getBuiltIndexes(KEYSPACE, Collections.singleton(indexName));
        assertEquals(1, indexes.size());
        assertEquals(indexName, indexes.get(0));
    }

    private static void assertNotMarkedAsBuilt(String indexName)
    {
        List<String> indexes = SystemKeyspace.getBuiltIndexes(KEYSPACE, Collections.singleton(indexName));
        assertTrue(indexes.isEmpty());
    }

    private boolean tryRebuild(String indexName, boolean wait) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        boolean done = false;
        do
        {
            try
            {
                cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
                done = true;
            }
            catch (IllegalStateException e)
            {
                assertTrue(e.getMessage().contains("currently in progress"));
            }
            Thread.sleep(500);
        }
        while (!done && wait);

        return done;
    }

    private boolean isQueryable(String indexName)
    {
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        Index index = manager.getIndexByName(indexName);
        return manager.isIndexQueryable(index);
    }

    private boolean isWritable(String indexName)
    {
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        Index index = manager.getIndexByName(indexName);
        return manager.isIndexWritable(index);
    }

    @Test
    public void groupHooksReachEveryGroupAndNeverThrow()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;

        // two failing groups around, so that one of them comes before the last one whatever the order of the groups
        List<StubIndexGroup> groups = List.of(new FailingGroup(), new StubIndexGroup(), new FailingGroup());
        for (StubIndexGroup group : groups)
            register(manager, stubIndex("stub_" + groups.indexOf(group)), group);

        TimeUUID id = TimeUUID.Generator.nextTimeUUID();
        Collection<SSTableReader> inputs = new ArrayList<>();
        Collection<SSTableReader> outputs = new ArrayList<>();
        Collection<Range<Token>> ranges = new ArrayList<>();
        manager.onSSTablesCommitting(id, OperationType.STREAM, StreamOperation.REPAIR, inputs, outputs, null);
        manager.onTransactionAborted(id);
        manager.onCleanup(ranges);

        for (StubIndexGroup group : groups)
        {
            assertEquals(List.of(Arrays.asList(id, OperationType.STREAM, StreamOperation.REPAIR, inputs, outputs, null)),
                         group.calls.to("onSSTablesCommitting"));
            assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
            assertEquals(List.of(List.of(ranges)), group.calls.to("onCleanup"));
        }
    }

    @Test
    public void onlyGroupsThatObserveTransactionsAreTold()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        StubIndexGroup blind = new StubIndexGroup()
        {
            @Override
            public boolean observesSSTableTransactions()
            {
                return false;
            }
        };
        register(manager, stubIndex("blind"), blind);
        assertTrue(manager.hasIndexes());
        assertFalse(manager.observesSSTableTransactions());

        StubIndexGroup observer = new StubIndexGroup();
        StubIndex observed = stubIndex("observed");
        register(manager, observed, observer);
        assertTrue(manager.observesSSTableTransactions());

        TimeUUID id = TimeUUID.Generator.nextTimeUUID();
        Collection<Range<Token>> ranges = new ArrayList<>();
        manager.onSSTablesCommitting(id, OperationType.COMPACTION, null, List.of(), List.of(), null);
        manager.onTransactionAborted(id);
        manager.onCleanup(ranges);
        assertEquals(1, observer.calls.to("onSSTablesCommitting").size());
        assertEquals(List.of(List.of(id)), observer.calls.to("onTransactionAborted"));
        assertTrue(blind.calls.to("onSSTablesCommitting").isEmpty());
        assertTrue(blind.calls.to("onTransactionAborted").isEmpty());
        // not a transaction
        assertEquals(List.of(List.of(ranges)), blind.calls.to("onCleanup"));

        manager.unregisterIndex(observed, new Index.Group.Key(observer));
        assertFalse(manager.observesSSTableTransactions());
    }

    @Test
    public void interruptOfAGroupIsDroppedAndTheOtherGroupsAreTold() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        // two groups throw an interrupt, one interrupts the thread
        List<InterruptedGroup> groups = List.of(new InterruptedGroup(),
                                                new SelfInterruptingGroup(),
                                                new InterruptedGroup());
        for (InterruptedGroup group : groups)
            register(manager, stubIndex("interrupted_" + groups.indexOf(group)), group);

        withLogAppender(SecondaryIndexManager.class, appender -> {
            try
            {
                manager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(), OperationType.COMPACTION, null,
                                             List.of(), List.of(), null);
                assertFalse(Thread.currentThread().isInterrupted());
            }
            finally
            {
                Thread.interrupted();
            }
            List<String> warnings = new ArrayList<>();
            for (ILoggingEvent event : appender.list)
            {
                if (event.getLevel() == Level.WARN)
                    warnings.add(event.getFormattedMessage());
            }
            assertEquals(3, warnings.size());
            for (InterruptedGroup group : groups)
            {
                String name = group.getClass().getName();
                assertTrue(warnings.toString(), warnings.stream().anyMatch(w -> w.contains("group " + name + " of")));
            }
        });
        // no group runs on an interrupted thread
        for (InterruptedGroup group : groups)
            assertEquals(List.of(false), group.interruptedAtTheCall);
    }

    @Test
    public void interruptFromBeforeTheCallIsSetAgainAfterIt() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        InterruptedGroup group = new InterruptedGroup()
        {
            @Override
            void interrupt()
            {
            }
        };
        register(manager, stubIndex("observer"), group);

        withLogAppender(SecondaryIndexManager.class, appender -> {
            try
            {
                Thread.currentThread().interrupt();
                manager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(), OperationType.COMPACTION, null,
                                             List.of(), List.of(), null);
                assertTrue(Thread.currentThread().isInterrupted());
            }
            finally
            {
                Thread.interrupted();
            }
            for (ILoggingEvent event : appender.list)
                assertFalse(event.getFormattedMessage(), event.getLevel() == Level.WARN);
        });
        assertEquals(List.of(false), group.interruptedAtTheCall);
    }

    @Test
    public void interruptOfAGroupThatRunsOutOfMemoryIsDropped()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        InterruptedGroup group = new InterruptedGroup()
        {
            @Override
            void interrupt()
            {
                Thread.currentThread().interrupt();
                throw new OutOfMemoryError("a group out of memory");
            }
        };
        register(manager, stubIndex("out_of_memory"), group);
        // the default handler of an OutOfMemoryError stops the process: this one only rethrows it
        BiConsumer<Throwable, Boolean> handler = JVMStabilityInspector.getGlobalErrorHandler();
        JVMStabilityInspector.setGlobalErrorHandler((t, uncaught) -> {
            if (t instanceof OutOfMemoryError)
                throw (OutOfMemoryError) t;
        });
        try
        {
            for (boolean interruptedBefore : new boolean[]{ false, true })
            {
                try
                {
                    if (interruptedBefore)
                        Thread.currentThread().interrupt();
                    Assertions.assertThatThrownBy(() -> manager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(),
                                                                                    OperationType.COMPACTION, null,
                                                                                    List.of(), List.of(), null))
                              .isInstanceOf(OutOfMemoryError.class);
                    // only an interrupt from before the call is left on the thread
                    assertEquals(interruptedBefore, Thread.currentThread().isInterrupted());
                }
                finally
                {
                    Thread.interrupted();
                }
            }
        }
        finally
        {
            JVMStabilityInspector.setGlobalErrorHandler(handler);
        }
        assertEquals(List.of(false, false), group.interruptedAtTheCall);
    }

    @Test
    public void failureBehindTheInterruptOfAGroupIsInspected()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        register(manager, stubIndex("interrupted"), new InterruptedGroup());
        List<Throwable> inspected = new ArrayList<>();
        BiConsumer<Throwable, Boolean> handler = JVMStabilityInspector.getGlobalErrorHandler();
        JVMStabilityInspector.setGlobalErrorHandler((t, uncaught) -> {
            inspected.add(t);
            if (t instanceof InterruptedException)
                throw new UncheckedInterruptedException((InterruptedException) t);
        });
        try
        {
            manager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(), OperationType.COMPACTION, null, List.of(), List.of(), null);
            assertFalse(Thread.currentThread().isInterrupted());
        }
        finally
        {
            Thread.interrupted();
            JVMStabilityInspector.setGlobalErrorHandler(handler);
        }
        assertTrue(inspected.stream().anyMatch(t -> t instanceof FSReadError));
    }

    @Test
    public void compactionCallbacksAreRequiredWhenOneGroupAsksForThem()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        assertFalse(manager.requiresCompactionCallbacks());

        register(manager, stubIndex("without_callbacks"), new StubIndexGroup()
        {
            @Override
            public boolean requiresCompactionCallbacks()
            {
                return false;
            }
        });
        assertFalse(manager.requiresCompactionCallbacks());

        register(manager, stubIndex("with_callbacks"), new StubIndexGroup());
        assertTrue(manager.requiresCompactionCallbacks());
    }

    @Test
    public void queryPlanForSinglePartitionIsTheSameAsForRange()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        StubIndex index = stubIndex("stub");
        StubIndexGroup group = new StubIndexGroup()
        {
            private final Index.QueryPlan plan = new StubQueryPlan(index, RowFilter.none());

            @Override
            public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
            {
                return plan;
            }
        };
        register(manager, index, group);

        RowFilter filter = parseReadCommand("SELECT * FROM %s WHERE v = 1 ALLOW FILTERING").rowFilter();
        Index.QueryPlan plan = manager.getBestIndexQueryPlanFor(filter);
        assertNotNull(plan);
        assertSame(plan, manager.getBestIndexQueryPlanFor(filter, true));
        assertSame(plan, manager.getBestIndexQueryPlanFor(filter, false));
        assertNull(manager.getBestIndexQueryPlanFor(RowFilter.none(), true));
    }

    @Test
    public void flushWithSupplierRunsTheFlushTasks()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        List<Memtable> flushed = new ArrayList<>();
        StubIndex index = new StubIndex(getCurrentColumnFamilyStore(), stubMetadata("stub"))
        {
            @Override
            public Callable<?> getBlockingFlushTask(Memtable memtable)
            {
                return () -> flushed.add(memtable);
            }
        };
        register(manager, index, new StubIndexGroup());

        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        manager.flushAllNonCFSBackedIndexesBlocking(memtable, () -> true);
        assertEquals(List.of(memtable), flushed);
    }

    @Test
    public void groupWithoutAnIndexerForAWriteLeavesTheOthersTheOutcome()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v1 int, v2 int)");
        String stubName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v1) USING '%s'",
                                                    StubIndex.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v2) USING '%s'", NoIndexerIndex.class.getName()));
        StubIndex stub = (StubIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(stubName);
        stub.calls.clear();

        execute("INSERT INTO %s (k, v1, v2) VALUES (?, ?, ?)", 1, 1, 1);

        assertEquals(List.of(List.of(true)), stub.calls.to("completed"));
        assertRows(execute("SELECT k FROM %s WHERE v1 = 1"), row(1));
    }

    /** An index that has no indexer for any write. */
    public static class NoIndexerIndex extends StubIndex
    {
        public NoIndexerIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public Indexer indexerFor(DecoratedKey key,
                                  RegularAndStaticColumns columns,
                                  long nowInSec,
                                  WriteContext ctx,
                                  IndexTransaction.Type transactionType,
                                  Memtable memtable)
        {
            return null;
        }
    }

    @Test
    public void shutdownTaskHandleCanRunTwice()
    {
        int tasks = SecondaryIndexManager.shutdownTaskCount();
        AtomicBoolean ran = new AtomicBoolean();
        Runnable handle = SecondaryIndexManager.registerShutdownTask(() -> ran.set(true));
        assertEquals(tasks + 1, SecondaryIndexManager.shutdownTaskCount());
        handle.run();
        handle.run();
        assertFalse(ran.get());
        assertEquals(tasks, SecondaryIndexManager.shutdownTaskCount());
    }

    @Test
    public void noShutdownTaskLeftAfterACreateAndADrop() throws Throwable
    {
        createTable("CREATE TABLE %s (a int PRIMARY KEY, b int)");
        int tasks = SecondaryIndexManager.shutdownTaskCount();
        String index = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'",
                                                 ShutdownTaskIndex.class.getName()));
        assertEquals(tasks + 1, SecondaryIndexManager.shutdownTaskCount());
        dropIndex(String.format("DROP INDEX %s.%s", KEYSPACE, index));
        assertEquals(tasks, SecondaryIndexManager.shutdownTaskCount());
    }

    /** An index that has a shutdown task while it is registered. */
    public static class ShutdownTaskIndex extends StubIndex
    {
        private volatile Runnable shutdownTask;

        public ShutdownTaskIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            super.register(registry);
            shutdownTask = SecondaryIndexManager.registerShutdownTask(() -> {});
        }

        @Override
        public Callable<?> getInvalidateTask()
        {
            return () -> {
                shutdownTask.run();
                return null;
            };
        }
    }

    private StubIndex stubIndex(String name)
    {
        return new StubIndex(getCurrentColumnFamilyStore(), stubMetadata(name));
    }

    private static IndexMetadata stubMetadata(String name)
    {
        return IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, Collections.emptyMap());
    }

    private static void register(SecondaryIndexManager manager, Index index, StubIndexGroup group)
    {
        manager.registerIndex(index, new Index.Group.Key(group), () -> group);
    }

    private static class InterruptedGroup extends StubIndexGroup
    {
        final List<Boolean> interruptedAtTheCall = new ArrayList<>();

        @Override
        public void onSSTablesCommitting(TimeUUID transactionId,
                                         OperationType operation,
                                         StreamOperation stream,
                                         Collection<SSTableReader> inputs,
                                         Collection<SSTableReader> outputs,
                                         Memtable memtable)
        {
            super.onSSTablesCommitting(transactionId, operation, stream, inputs, outputs, memtable);
            interruptedAtTheCall.add(Thread.currentThread().isInterrupted());
            interrupt();
        }

        void interrupt()
        {
            InterruptedException interrupt = new InterruptedException("a wait of the group");
            interrupt.initCause(new FSReadError("a read of the group", (Throwable) null));
            throw new RuntimeException(interrupt);
        }
    }

    private static class SelfInterruptingGroup extends InterruptedGroup
    {
        @Override
        void interrupt()
        {
            Thread.currentThread().interrupt();
        }
    }

    private static class FailingGroup extends StubIndexGroup
    {
        @Override
        public void onSSTablesCommitting(TimeUUID transactionId,
                                         OperationType operation,
                                         StreamOperation stream,
                                         Collection<SSTableReader> inputs,
                                         Collection<SSTableReader> outputs,
                                         Memtable memtable)
        {
            super.onSSTablesCommitting(transactionId, operation, stream, inputs, outputs, memtable);
            throw new IllegalStateException("Group is configured to fail.");
        }

        @Override
        public void onTransactionAborted(TimeUUID transactionId)
        {
            super.onTransactionAborted(transactionId);
            throw new IllegalStateException("Group is configured to fail.");
        }

        @Override
        public void onCleanup(Collection<Range<Token>> keptRanges)
        {
            super.onCleanup(keptRanges);
            throw new AssertionError("Group is configured to fail.");
        }
    }

    public static class TestingIndex extends StubIndex
    {
        private static volatile CountDownLatch createLatch;
        private static volatile CountDownLatch buildLatch;
        private static volatile CountDownLatch createWaitLatch;
        private static volatile CountDownLatch buildWaitLatch;
        static volatile boolean shouldBlockCreate = false;
        static volatile boolean shouldBlockBuild = false;
        static volatile boolean shouldFailCreate = false;
        static volatile boolean shouldFailBuild = false;
        static volatile Throwable failedCreateThrowable;
        static volatile Throwable failedBuildTrowable;

        @SuppressWarnings("WeakerAccess")
        public TestingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        static void blockCreate()
        {
            shouldBlockCreate = true;
            createLatch = new CountDownLatch(1);
            createWaitLatch = new CountDownLatch(1);
        }

        static void blockBuild()
        {
            shouldBlockBuild = true;
            buildLatch = new CountDownLatch(1);
            buildWaitLatch = new CountDownLatch(1);
        }

        static void unblockCreate()
        {
            createLatch.countDown();
        }

        static void unblockBuild()
        {
            buildLatch.countDown();
        }

        static void waitBlockedOnCreate() throws InterruptedException
        {
            createWaitLatch.await();
        }

        static void waitBlockedOnBuild() throws InterruptedException
        {
            buildWaitLatch.await();
        }

        static void clear()
        {
            reset(createLatch);
            reset(createWaitLatch);
            reset(buildLatch);
            reset(buildWaitLatch);
            createLatch = null;
            createWaitLatch = null;
            buildLatch = null;
            buildWaitLatch = null;
            shouldBlockCreate = false;
            shouldBlockBuild = false;
            shouldFailCreate = false;
            shouldFailBuild = false;
            failedCreateThrowable = null;
            failedBuildTrowable = null;
        }

        private static void reset(CountDownLatch latch)
        {
            if (latch == null)
                return;

            while (0L < latch.getCount())
                latch.countDown();
        }

        public Callable<?> getInitializationTask()
        {
            return () ->
            {
                if (shouldBlockCreate && createLatch != null)
                {
                    createWaitLatch.countDown();
                    createLatch.await();
                }

                if (shouldFailCreate)
                {
                    throw failedCreateThrowable == null
                          ? new IllegalStateException("Index is configured to fail.")
                          : new RuntimeException(failedCreateThrowable);
                }

                return null;
            };
        }

        public IndexBuildingSupport getBuildTaskSupport()
        {
            return new CollatedViewIndexBuildingSupport()
            {
                public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
                {
                    try
                    {
                        if (shouldBlockBuild && buildLatch != null)
                        {
                            buildWaitLatch.countDown();
                            buildLatch.await();
                        }
                        final SecondaryIndexBuilder builder = super.getIndexBuildTask(cfs, indexes, sstables, isFullRebuild);
                        return new SecondaryIndexBuilder()
                        {

                            @Override
                            public void build()
                            {
                                if (shouldFailBuild)
                                {
                                    throw failedBuildTrowable == null
                                          ? new IllegalStateException("Index is configured to fail.")
                                          : new RuntimeException(failedBuildTrowable);
                                }
                                builder.build();
                            }

                            @Override
                            public Progress getProgress()
                            {
                                return builder.getProgress();
                            }
                        };
                    }
                    catch (InterruptedException ex)
                    {
                        throw new RuntimeException(ex);
                    }
                }
            };
        }

        public boolean shouldBuildBlocking()
        {
            return true;
        }
    }

    /**
     * <code>TestingIndex</code> that only supports reads when initial build or full rebuild has failed.
     */
    public static class ReadOnlyOnFailureIndex extends TestingIndex
    {
        public ReadOnlyOnFailureIndex(ColumnFamilyStore baseCfs, IndexMetadata indexDef)
        {
            super(baseCfs, indexDef);
        }

        @Override
        public LoadType getSupportedLoadTypeOnFailure(boolean isInitialBuild)
        {
            return LoadType.READ;
        }
    }

    /**
     * <code>TestingIndex</code> that only supports writes when initial build or full rebuild has failed.
     */
    public static class WriteOnlyOnFailureIndex extends TestingIndex
    {
        public WriteOnlyOnFailureIndex(ColumnFamilyStore baseCfs, IndexMetadata indexDef)
        {
            super(baseCfs, indexDef);
        }

        @Override
        public LoadType getSupportedLoadTypeOnFailure(boolean isInitialBuild)
        {
            return LoadType.WRITE;
        }
    }
}
