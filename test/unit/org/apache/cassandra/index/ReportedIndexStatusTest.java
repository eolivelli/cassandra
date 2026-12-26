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

package org.apache.cassandra.index;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.ExecutorFactory;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.SecondaryIndexManagerTest.TestingIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

/**
 * Tests the status of an index that {@linkplain Index#managesOwnBuildStatus() manages its own build status}.
 */
public class ReportedIndexStatusTest extends CQLTester
{
    private static final List<Index.Status> REPORTS = List.of(Index.Status.FULL_REBUILD_STARTED,
                                                              Index.Status.BUILD_SUCCEEDED,
                                                              Index.Status.BUILD_FAILED);

    @After
    public void clearTestingIndex()
    {
        TestingIndex.clear();
    }

    @Test
    public void initializationDoesNotSetTheStatus()
    {
        ReportingIndex index = createReportingIndex();
        waitForManagementTasks();
        assertStatus(index, Index.Status.UNKNOWN);
        assertTrue(manager().isIndexWritable(index));
    }

    @Test
    public void failedInitializationDoesNotSetTheStatus()
    {
        TestingIndex.shouldFailCreate = true;
        ReportingIndex index = createReportingIndex();
        waitForManagementTasks();
        assertStatus(index, Index.Status.UNKNOWN);
        assertTrue(manager().isIndexWritable(index));

        for (Index.Status status : REPORTS)
        {
            report(index, status);
            Assertions.assertThatThrownBy(() -> manager().buildIndex(index).get()).hasMessageContaining("configured to fail");
            assertStatus(index, status);
        }
    }

    @Test
    public void indexThatFinishesLateWhileAnotherIsCreated() throws Exception
    {
        ReportingIndex index = createReportingIndex();
        manager().reportIndexBuilding(index);

        CountDownLatch finish = new CountDownLatch(1);
        Thread build = new Thread(() -> {
            await(finish);
            manager().reportIndexBuilt(index);
        });
        build.start();
        try
        {
            // the thread of the manager is free, so the other index is built meanwhile
            String sai = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(w) USING '%s'", StorageAttachedIndex.class.getName()));
            assertEquals(Index.Status.BUILD_SUCCEEDED, localStatus(sai));
            assertStatus(index, Index.Status.FULL_REBUILD_STARTED);
            assertEquals(List.of(sai), manager().getBuiltIndexNames());

            finish.countDown();
            build.join();
            assertStatus(index, Index.Status.BUILD_SUCCEEDED);
            assertTrue(manager().isIndexQueryable(sai));
        }
        finally
        {
            finish.countDown();
        }
    }

    @Test
    public void everyReportIsAcceptedFromEveryState()
    {
        ReportingIndex index = createReportingIndex();
        for (Index.Status from : REPORTS)
        {
            for (Index.Status to : REPORTS)
            {
                report(index, from);
                assertStatus(index, from);
                report(index, to);
                assertStatus(index, to);
            }
        }
    }

    @Test
    public void managerDoesNotChangeTheReportedStatus() throws Throwable
    {
        ReportingIndex index = createReportingIndex();
        waitForManagementTasks();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String name = index.getIndexMetadata().name;

        int key = 0;
        for (Index.Status status : REPORTS)
        {
            execute("INSERT INTO %s (k, v, w) VALUES (?, 0, 0)", key++);
            flush();
            report(index, status);

            manager().buildIndex(index).get();
            assertStatus(index, status);

            manager().rebuildIndexesBlocking(Collections.singleton(name));
            assertStatus(index, status);

            manager().handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this);
            assertStatus(index, status);

            manager().handleNotification(new SSTableListChangedNotification(cfs.getLiveSSTables(), Collections.emptyList(),
                                                                            OperationType.REMOTE_RELOAD, Optional.empty()), this);
            assertStatus(index, status);

            TestingIndex.shouldFailBuild = true;
            Assertions.assertThatThrownBy(() -> manager().rebuildIndexesBlocking(Collections.singleton(name)))
                      .hasMessageContaining("configured to fail");
            Assertions.assertThatThrownBy(() -> manager().handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this))
                      .hasMessageContaining("configured to fail");
            TestingIndex.shouldFailBuild = false;
            assertStatus(index, status);

            alterTable("ALTER TABLE %s WITH comment = '" + status + '\'');
            assertStatus(index, status);

            execute("TRUNCATE %s");
            assertStatus(index, status);
            assertTrue(manager().isIndexWritable(index));
        }
    }

    @Test
    public void reportWhileTheManagerIsLocked() throws Exception
    {
        ReportingIndex index = createReportingIndex();
        Thread thread = new Thread(() -> manager().reportIndexBuilt(index));
        synchronized (manager())
        {
            thread.start();
            thread.join(TimeUnit.MINUTES.toMillis(1));
            assertFalse(thread.isAlive());
        }
        assertStatus(index, Index.Status.BUILD_SUCCEEDED);
    }

    @Test
    public void reportsAfterTheIndexIsDroppedAreIgnored()
    {
        ReportingIndex dropped = createReportingIndex();
        manager().reportIndexBuilt(dropped);
        String name = dropped.getIndexMetadata().name;
        dropIndex("DROP INDEX %s." + name);
        assertReportsAreIgnored(dropped);

        // nor do they change the status of an index created later with the same name
        createIndexAsync(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'", name, ReportingIndex.class.getName()));
        ReportingIndex created = (ReportingIndex) manager().getIndexByName(name);
        assertNotSame(dropped, created);
        for (Index.Status status : REPORTS)
        {
            report(created, status);
            for (Index.Status late : REPORTS)
                report(dropped, late);
            assertStatus(created, status);
        }
    }

    @Test
    public void reportsAfterTheTableIsDroppedAreIgnored()
    {
        ReportingIndex index = createReportingIndex();
        SecondaryIndexManager manager = manager();
        manager.reportIndexBuilt(index);
        dropTable("DROP TABLE %s");

        for (Index.Status status : REPORTS)
        {
            report(manager, index, status);
            assertEquals(Index.Status.UNKNOWN, localStatus(index.getIndexMetadata().name));
            assertFalse(manager.isIndexQueryable(index));
        }
    }

    @Test
    public void reportsAfterTheTableIsUnloadedAreIgnored()
    {
        ReportingIndex index = createReportingIndex();
        manager().reportIndexBuilt(index);
        manager().unloadAllIndexes();
        manager().reportIndexFailed(index);
        assertStatus(index, Index.Status.BUILD_SUCCEEDED);
    }

    @Test
    public void dropDuringAReport() throws Exception
    {
        ReportingIndex index = createReportingIndex();
        SecondaryIndexManager manager = manager();
        String name = index.getIndexMetadata().name;
        Thread report = new Thread(() -> manager.reportIndexBuilt(index));
        Thread drop = new Thread(() -> manager.removeIndex(name));
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();

        // stops the report after it has found the index in use
        synchronized (IndexStatusManager.instance)
        {
            report.start();
            Util.spinAssertEquals(Thread.State.BLOCKED, report::getState, 60);
            drop.start();
            // the drop waits for the report, not for the lock held here
            Util.spinAssertEquals(report.getId(), () -> {
                ThreadInfo info = threads.getThreadInfo(drop.getId());
                return info == null ? -1 : info.getLockOwnerId();
            }, 60);
        }
        report.join();
        drop.join();

        assertEquals(Index.Status.UNKNOWN, localStatus(name));
        assertFalse(manager.isIndexQueryable(name));
    }

    @Test
    public void reportBeforeRegistrationIsIgnored()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        ReportingIndex index = new ReportingIndex(getCurrentColumnFamilyStore(), reportingMetadata("unregistered"));
        for (Index.Status status : REPORTS)
        {
            report(index, status);
            assertEquals(Index.Status.UNKNOWN, localStatus("unregistered"));
            assertFalse(manager().isIndexQueryable("unregistered"));
        }
    }

    @Test
    public void builtIndexThatRefusesQueriesIsNotQueryable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        String name = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", ReadsDisabledIndex.class.getName()));
        Index index = manager().getIndexByName(name);
        manager().reportIndexBuilt(index);
        assertEquals(Index.Status.BUILD_SUCCEEDED, localStatus(name));
        assertFalse(manager().isIndexQueryable(index));
        assertFalse(manager().getBuiltIndexNames().contains(name));
    }

    @Test
    public void managerCannotChangeTheStatusThroughTheQueryability()
    {
        ReportingIndex index = createReportingIndex();
        manager().reportIndexFailed(index);
        for (Index.Status status : Index.Status.values())
        {
            Assertions.assertThatThrownBy(() -> manager().makeIndexQueryable(index, status))
                      .isInstanceOf(IllegalArgumentException.class);
            Assertions.assertThatThrownBy(() -> manager().makeIndexNonQueryable(index, status))
                      .isInstanceOf(IllegalArgumentException.class);
        }
        assertStatus(index, Index.Status.BUILD_FAILED);
    }

    @Test
    public void defaultQueryabilityAcceptsOnlyABuiltOrUnknownIndex()
    {
        ReportingIndex index = createReportingIndex();
        for (Index.Status status : Index.Status.values())
            assertEquals(status.toString(), status == Index.Status.BUILD_SUCCEEDED || status == Index.Status.UNKNOWN,
                         index.isQueryable(status));
    }

    @Test
    public void equalReportsArePublishedOnce() throws Exception
    {
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        ReportingIndex index = createReportingIndex();
        String key = KEYSPACE + '.' + index.getIndexMetadata().name;
        List<Index.Status> published = new CopyOnWriteArrayList<>();
        IEndpointStateChangeSubscriber subscriber = new IEndpointStateChangeSubscriber()
        {
            @Override
            public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
            {
                if (endpoint.equals(local) && state == ApplicationState.INDEX_STATUS)
                    published.add(IndexStatusFormat.fromSerializedFormat(value.value).get(key));
            }
        };
        Gossiper.instance.register(subscriber);
        Gossiper.instance.start(0);
        try
        {
            List<Index.Status> reports = List.of(Index.Status.BUILD_SUCCEEDED, Index.Status.BUILD_SUCCEEDED,
                                                 Index.Status.BUILD_FAILED, Index.Status.BUILD_FAILED,
                                                 Index.Status.FULL_REBUILD_STARTED);
            for (Index.Status status : reports)
            {
                report(index, status);
                assertStatus(index, status);
            }
            // publications run in order, so the last one comes after any of an equal report
            Util.spinAssertEquals(Index.Status.FULL_REBUILD_STARTED,
                                  () -> published.isEmpty() ? null : published.get(published.size() - 1), 60);
            assertEquals(List.of(Index.Status.BUILD_SUCCEEDED, Index.Status.BUILD_FAILED, Index.Status.FULL_REBUILD_STARTED),
                         published);
        }
        finally
        {
            Gossiper.instance.stop();
            Gossiper.instance.unregister(subscriber);
        }
    }

    @Test
    public void concurrentReportsAndDrop() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        SecondaryIndexManager manager = manager();
        IndexMetadata metadata = reportingMetadata("raced");

        for (int i = 0; i < 100; i++)
        {
            manager.addIndex(metadata, true).get();
            Index index = manager.getIndexByName(metadata.name);
            CyclicBarrier start = new CyclicBarrier(REPORTS.size() + 1);
            List<Thread> threads = new ArrayList<>();
            for (Index.Status status : REPORTS)
            {
                threads.add(new Thread(() -> {
                    await(start);
                    for (int j = 0; j < 50; j++)
                        report(manager, index, status);
                }));
            }
            threads.forEach(Thread::start);
            start.await();
            manager.removeIndex(metadata.name);
            for (Thread thread : threads)
                thread.join();

            assertEquals(Index.Status.UNKNOWN, localStatus(metadata.name));
            assertFalse(manager.isIndexQueryable(metadata.name));
        }
    }

    @Test
    public void nothingIsReadBackAfterARestart() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        IndexMetadata metadata = reportingMetadata("restarted");
        manager().addIndex(metadata, false).get();
        manager().reportIndexBuilt(manager().getIndexByName(metadata.name));
        assertStatus(manager().getIndexByName(metadata.name), Index.Status.BUILD_SUCCEEDED);

        // as a new process does when it opens the table
        IndexStatusManager.instance.peerIndexStatus.remove(FBUtilities.getBroadcastAddressAndPort());
        SecondaryIndexManager restarted = new SecondaryIndexManager(getCurrentColumnFamilyStore());
        try
        {
            restarted.addIndex(metadata, true).get();
            assertStatus(restarted, restarted.getIndexByName(metadata.name), Index.Status.UNKNOWN);
        }
        finally
        {
            getCurrentColumnFamilyStore().getTracker().unsubscribe(restarted);
        }
    }

    @Test
    public void reportsReachThePeers() throws Exception
    {
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.99");
        ReportingIndex index = createReportingIndex();
        String name = index.getIndexMetadata().name;
        Gossiper.instance.start(0);
        try
        {
            for (Index.Status status : REPORTS)
            {
                report(index, status);
                Util.spinAssertEquals(status, () -> {
                    // the local state is what a peer receives
                    EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(local);
                    VersionedValue value = state == null ? null : state.getApplicationState(ApplicationState.INDEX_STATUS);
                    IndexStatusManager.instance.receivePeerIndexStatus(peer, value);
                    return IndexStatusManager.instance.getIndexStatus(peer, KEYSPACE, name);
                }, 60);
            }
        }
        finally
        {
            Gossiper.instance.stop();
            IndexStatusManager.instance.peerIndexStatus.remove(peer);
        }
    }

    @Test
    public void indexThatDoesNotManageItsStatusCannotReport()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        String name = createIndex("CREATE INDEX ON %s(v)");
        Index index = manager().getIndexByName(name);
        for (Index.Status status : REPORTS)
        {
            Assertions.assertThatThrownBy(() -> report(index, status))
                      .isInstanceOf(IllegalArgumentException.class)
                      .hasMessageContaining(name);
            assertTrue(manager().isIndexQueryable(index));
            assertEquals(Index.Status.BUILD_SUCCEEDED, localStatus(name));
        }
    }

    /**
     * The request to rebuild it is handed to the index, and waits for its rebuild.
     */
    @Test
    public void rebuildRequestIsHandedToTheIndex() throws Throwable
    {
        ReportingIndex index = createReportingIndex();
        String other = createIndex("CREATE INDEX ON %s(w)");
        String name = index.getIndexMetadata().name;
        execute("INSERT INTO %s (k, v, w) VALUES (1, 1, 1)");
        flush();
        manager().rebuildIndexesBlocking(Set.of(other));
        assertEquals(0, index.rebuilds.get());

        AsyncPromise<Void> rebuild = new AsyncPromise<>();
        index.rebuild = rebuild;
        Future<?> request = ExecutorFactory.Global.executorFactory().sequential("rebuild request")
                                                  .submit(() -> manager().rebuildIndexesBlocking(Set.of(name, other)));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.rebuilds.get() == 1);
        assertFalse(request.isDone());
        rebuild.setSuccess(null);
        request.get(1, TimeUnit.MINUTES);

        index.rebuild = ImmediateFuture.failure(new IllegalStateException("cannot be rebuilt"));
        Assertions.assertThatThrownBy(() -> manager().rebuildIndexesBlocking(Set.of(name)))
                  .hasRootCauseMessage("cannot be rebuilt");
    }

    private ReportingIndex createReportingIndex()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        String name = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", ReportingIndex.class.getName()));
        return (ReportingIndex) manager().getIndexByName(name);
    }

    private static IndexMetadata reportingMetadata(String name)
    {
        return IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM,
                                                Collections.singletonMap("class_name", ReportingIndex.class.getName()));
    }

    /**
     * Waits for the initialization tasks submitted before, and for what the manager does at their end: they run in order
     * on one thread.
     */
    private void waitForManagementTasks()
    {
        createIndex("CREATE INDEX ON %s(w)");
    }

    private SecondaryIndexManager manager()
    {
        return getCurrentColumnFamilyStore().indexManager;
    }

    private void report(Index index, Index.Status status)
    {
        report(manager(), index, status);
    }

    private static void report(SecondaryIndexManager manager, Index index, Index.Status status)
    {
        switch (status)
        {
            case FULL_REBUILD_STARTED:
                manager.reportIndexBuilding(index);
                break;
            case BUILD_SUCCEEDED:
                manager.reportIndexBuilt(index);
                break;
            case BUILD_FAILED:
                manager.reportIndexFailed(index);
                break;
            default:
                throw new AssertionError(status);
        }
    }

    private void assertReportsAreIgnored(Index index)
    {
        for (Index.Status status : REPORTS)
        {
            report(index, status);
            assertStatus(index, Index.Status.UNKNOWN);
        }
    }

    private void assertStatus(Index index, Index.Status status)
    {
        assertStatus(manager(), index, status);
    }

    private static void assertStatus(SecondaryIndexManager manager, Index index, Index.Status status)
    {
        String name = index.getIndexMetadata().name;
        boolean queryable = status == Index.Status.BUILD_SUCCEEDED;
        assertEquals(status, localStatus(name));
        assertEquals(queryable, manager.isIndexQueryable(index));
        assertEquals(queryable, manager.getBuiltIndexNames().contains(name));
        assertFalse(manager.isIndexBuilding(name));
        assertFalse(manager.needsFullRebuild(name));

        assertTrue(SystemKeyspace.getBuiltIndexes(KEYSPACE, Collections.singleton(name)).isEmpty());

        StubIndexGroup group = new StubIndexGroup();
        Index.QueryPlan plan = group.new StubQueryPlan(index, RowFilter.none());
        if (queryable)
            manager.checkQueryability(plan);
        else
            Assertions.assertThatThrownBy(() -> manager.checkQueryability(plan))
                      .isExactlyInstanceOf(status == Index.Status.FULL_REBUILD_STARTED ? IndexBuildInProgressException.class
                                                                                      : IndexNotAvailableException.class);
    }

    private static Index.Status localStatus(String indexName)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, indexName);
    }

    private static void await(CountDownLatch latch)
    {
        try
        {
            latch.await();
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    private static void await(CyclicBarrier barrier)
    {
        try
        {
            barrier.await();
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * Its {@code isQueryable} is the default.
     */
    public static class ReportingIndex extends TestingIndex
    {
        final AtomicInteger rebuilds = new AtomicInteger();
        volatile Future<Void> rebuild = ImmediateFuture.success(null);

        public ReportingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean managesOwnBuildStatus()
        {
            return true;
        }

        @Override
        public Future<?> rebuild()
        {
            rebuilds.incrementAndGet();
            if (shouldFailBuild)
                return ImmediateFuture.failure(new IllegalStateException("configured to fail"));
            return rebuild;
        }
    }

    /**
     * Refuses queries whatever its status, as an index whose reads are disabled does.
     */
    public static class ReadsDisabledIndex extends ReportingIndex
    {
        public ReadsDisabledIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean isQueryable(Status status)
        {
            return false;
        }
    }
}
