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

package org.apache.cassandra.index.json.write;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.ByteBuffer;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import com.google.common.base.Strings;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.json.document.DedicatedPath;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.SteppedLuceneShards;
import org.apache.cassandra.index.json.engine.TextAnalyzer;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextIndexes;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.filesystem.ListenableFileSystem;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static org.apache.cassandra.index.json.write.IndexerPool.MIN_CPU_NANOS;
import static org.apache.cassandra.index.json.write.IndexerPool.STALL_NANOS;
import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.IndexerPool.TICK_NANOS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class IndexerPoolTest
{
    private static final long NO_TARGET = Long.MAX_VALUE;
    private static final String SMALL = "{\"a\":1}";

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private final List<CountDownLatch> gates = new ArrayList<>();
    private Consumer<Throwable> diskHandler;
    /** What reached the disk failure policy. */
    private final List<Throwable> diskErrors = new ArrayList<>();

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void captureDiskErrors()
    {
        diskHandler = JVMStabilityInspector.getDiskErrorHandler();
        JVMStabilityInspector.setDiskErrorHandler(t -> {
            if (t instanceof FSWriteError)
            {
                synchronized (diskErrors)
                {
                    diskErrors.add(t);
                }
            }
        });
    }

    @After
    public void close() throws Exception
    {
        for (CountDownLatch gate : gates)
            gate.decrement();
        if (fixture != null)
            fixture.close();
        JVMStabilityInspector.setDiskErrorHandler(diskHandler);
    }

    /**
     * @return a gate that the shard waits for before it applies, longer than any wait of a test, and counts the
     * applies that wait
     */
    private CountDownLatch block(QueueFixture.Shard shard, AtomicInteger waiting)
    {
        CountDownLatch gate = CountDownLatch.newCountDownLatch(1);
        gates.add(gate);
        shard.hook = updates -> {
            waiting.incrementAndGet();
            gate.await(10, TimeUnit.MINUTES);
        };
        return gate;
    }

    @Test
    public void testEntriesReachTheirShards() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 2);
        QueueFixture.Shard first = fixture.addShard("data", ShardRole.SERVING, 10);
        QueueFixture.Shard second = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        fixture.pool.start();

        int a = first.key(0);
        int b = second.key(0);
        fixture.write(a, SMALL);
        fixture.write(b, SMALL);
        // after the first is applied, so that no batch takes both writes of the key, which would apply only the last
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.applied.size() == 1);
        fixture.write(a, "{\"a\":2}");
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.applied.size() == 2 && second.applied.size() == 1);
        assertThat(first.appliedKeys()).containsExactly(a, a);
        assertThat(second.appliedKeys()).containsExactly(b);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.writes.used() == 0);
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());
    }

    /** The heap of an analysis is in the space that a document waits for, from the moment its index is there. */
    @Test
    public void testSpaceOfAnAnalysis() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 20, NO_TARGET, 1);
        ShardQueue queue = fixture.addShard("shard", ShardRole.SERVING, 10).queue;
        fixture.open();
        QueueEntry entry = QueueEntry.of(QueueFixture.update(1, SMALL, 1), QueueFixture.COLUMN);
        long without = queue.parseBound(entry);
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");
        TextIndex index = new TextIndex("ks.t.i", "00".repeat(16), List.of(PathPattern.parse("a")), analyzer, analyzer);
        DocumentSettings settings = DocumentSettings.builder().idType(UTF8Type.instance)
                                                    .textIndexes(new TextIndexes(List.of(index))).build();
        queue.changeSettings(settings, 0);
        assertThat(settings.analysisBound(entry.valueBytes())).isPositive();
        assertThat(queue.parseBound(entry)).isEqualTo(without + settings.analysisBound(entry.valueBytes()));
    }

    /**
     * A disk that does not answer, under a document whose permit is the whole space: the other directory goes on
     * indexing once the stuck one is stalled, and the space has its size again when the disk recovers.
     */
    @Test
    public void testStuckDirectoryGivesBackItsPermit() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 20, NO_TARGET, 2);
        QueueFixture.Shard stuck = fixture.addShard("stuck", ShardRole.SERVING, 10);
        QueueFixture.Shard healthy = fixture.addShard("healthy", ShardRole.SERVING, 10);
        fixture.open();
        AtomicInteger waiting = new AtomicInteger();
        CountDownLatch disk = block(stuck, waiting);
        fixture.pool.start();
        fixture.pool.tick(1);

        String large = "{\"s\":\"" + Strings.repeat("x", 64 << 10) + "\"}";
        assertThat(stuck.queue.parseBound(QueueEntry.of(QueueFixture.update(1, large, 1), QueueFixture.COLUMN)))
        .isGreaterThan(fixture.parseSpace.capacity());
        fixture.write(stuck.key(0), large);
        await().atMost(1, TimeUnit.MINUTES).until(() -> waiting.get() == 1);
        assertThat(fixture.parseSpace.available()).isZero();

        int key = healthy.key(0);
        fixture.write(key, SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.busyThreads() == 2);
        // the other thread waits for a permit, which does not count as work in its directory
        for (long second = 1; second < 10; second++)
        {
            fixture.pool.tick(1 + second * TICK_NANOS);
            assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isFalse();
            assertThat(fixture.pool.isStalled(healthy.dataDirectory)).isFalse();
        }
        assertThat(healthy.applied).isEmpty();

        fixture.pool.tick(1 + STALL_NANOS);
        assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isTrue();
        await().atMost(1, TimeUnit.MINUTES).until(() -> healthy.applied.size() == 1);
        int next = healthy.key(key + 1);
        fixture.write(next, SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> healthy.applied.size() == 2);
        assertThat(healthy.appliedKeys()).containsExactly(key, next);
        assertThat(fixture.pool.isStalled(healthy.dataDirectory)).isFalse();

        disk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> stuck.applied.size() == 1);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.busyThreads() == 0);
        assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isFalse();
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());
    }

    /**
     * A thread that took a shard of a directory before it stalled, and gets its permit afterwards, gives its batch
     * back without applying it there: the entry stays queued, and is applied once the directory moves again.
     */
    @Test
    public void testThreadThatClaimedBeforeTheStallGivesItsBatchBack() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 3, 1L << 20, NO_TARGET, 3);
        QueueFixture.Shard first = fixture.addShard("stuck", ShardRole.SERVING, 10);
        QueueFixture.Shard second = fixture.addShard("stuck", ShardRole.SERVING, 10);
        QueueFixture.Shard healthy = fixture.addShard("healthy", ShardRole.SERVING, 10);
        fixture.open();
        AtomicInteger waiting = new AtomicInteger();
        CountDownLatch disk = block(first, waiting);
        second.hook = first.hook;
        fixture.pool.start();
        fixture.pool.tick(1);

        String large = "{\"s\":\"" + Strings.repeat("x", 64 << 10) + "\"}";
        fixture.write(first.key(0), large);
        await().atMost(1, TimeUnit.MINUTES).until(() -> waiting.get() == 1);
        fixture.write(second.key(0), large);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.parseSpace.waiting() == 1);
        fixture.write(healthy.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.parseSpace.waiting() == 2);

        for (long tick = 1; tick <= 10; tick++)
            fixture.pool.tick(1 + tick * TICK_NANOS);
        assertThat(fixture.pool.isStalled(first.dataDirectory)).isTrue();
        // the second thread gets the whole space first, and gives it back with its batch
        await().atMost(1, TimeUnit.MINUTES).until(() -> healthy.applied.size() == 1);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.threadsIn(first.dataDirectory) == 1);
        assertThat(waiting.get()).isEqualTo(1);
        assertThat(second.queue.pending()).isEqualTo(1);
        assertThat(second.applied).isEmpty();
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());

        disk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.applied.size() == 1);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.busyThreads() == 0);
        assertThat(first.applied).hasSize(1);
        assertThat(fixture.pool.isStalled(first.dataDirectory)).isFalse();
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());
        assertThat(fixture.writes.used()).isZero();
    }

    /**
     * A dead disk: its calls fail after a long time. Once stalled, the directory takes one thread at a time, a probe,
     * and the stall does not end when a thread leaves it after a failed call, only when something is applied there.
     */
    @Test
    public void testStalledDirectoryTakesOneProbeAtATime() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 3, 1L << 30, NO_TARGET, 4);
        QueueFixture.Shard failing = fixture.addShard("dead", ShardRole.SERVING, 10);
        QueueFixture.Shard probed = fixture.addShard("dead", ShardRole.SERVING, 10);
        QueueFixture.Shard waiting = fixture.addShard("dead", ShardRole.SERVING, 10);
        QueueFixture.Shard healthy = fixture.addShard("healthy", ShardRole.SERVING, 10);
        fixture.open();
        Path dead = failing.dataDirectory;
        CountDownLatch call = CountDownLatch.newCountDownLatch(1);
        gates.add(call);
        AtomicBoolean called = new AtomicBoolean();
        failing.hook = updates -> {
            called.set(true);
            call.await(10, TimeUnit.MINUTES);
            throw new IOException("Input/output error");
        };
        AtomicInteger probes = new AtomicInteger();
        CountDownLatch disk = block(probed, probes);
        waiting.hook = probed.hook;
        fixture.pool.start();
        fixture.pool.tick(1);

        fixture.write(failing.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).untilTrue(called);
        long now = 1;
        for (int tick = 0; tick < 10; tick++)
            fixture.pool.tick(now += TICK_NANOS);
        assertThat(fixture.pool.isStalled(dead)).isTrue();
        assertThat(fixture.pool.metrics().stalledDirectories()).isEqualTo(1);
        // one of three
        assertThat(fixture.pool.metrics().busyPercent()).isEqualTo(33);
        fixture.write(probed.key(0), SMALL);
        fixture.write(waiting.key(0), SMALL);

        // the call fails: nothing moved, the directory stays stalled and takes one probe
        call.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> probes.get() == 1);
        assertThat(failing.queue.hasFailed()).isTrue();
        assertThat(fixture.pool.isStalled(dead)).isTrue();
        assertThat(diskErrors).hasSize(1);
        assertThat(diskErrors.get(0).getCause()).hasMessage("Input/output error");

        // the other threads look at every shard as they serve the healthy one, and leave the other dead one alone
        int key = healthy.key(0);
        for (int i = 0; i < 2; i++)
        {
            fixture.write(key, SMALL);
            key = healthy.key(key + 1);
            int applied = i + 1;
            await().atMost(1, TimeUnit.MINUTES).until(() -> healthy.applied.size() == applied);
            assertThat(fixture.pool.threadsIn(dead)).isEqualTo(1);
        }
        assertThat(probes.get()).isEqualTo(1);
        // a probe that does not move gives its permit back too
        for (int tick = 0; tick < 10; tick++)
            fixture.pool.tick(now += TICK_NANOS);
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());
        assertThat(fixture.pool.isStalled(dead)).isTrue();

        // the disk is back: the probe applies its batch, the stall ends, and the other shard is served
        disk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> probed.applied.size() + waiting.applied.size() == 2);
        assertThat(fixture.pool.isStalled(dead)).isFalse();
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.busyThreads() == 0);
        assertThat(fixture.pool.metrics().busyPercent()).isZero();
        assertThat(fixture.pool.metrics().stalledDirectories()).isZero();
        assertThat(fixture.writes.used()).isZero();
    }

    @Test
    public void testOneDirectoryNeverTakesTheLastThread() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 3);
        QueueFixture.Shard first = fixture.addShard("slow", ShardRole.SERVING, 10);
        QueueFixture.Shard second = fixture.addShard("slow", ShardRole.SERVING, 10);
        QueueFixture.Shard other = fixture.addShard("other", ShardRole.SERVING, 10);
        fixture.open();
        AtomicInteger waiting = new AtomicInteger();
        CountDownLatch disk = block(first, waiting);
        second.hook = first.hook;
        fixture.pool.start();

        fixture.write(first.key(0), SMALL);
        fixture.write(second.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> waiting.get() == 1);
        fixture.write(other.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> other.applied.size() == 1);
        assertThat(waiting.get()).isEqualTo(1);

        disk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.applied.size() + second.applied.size() == 2);
    }

    /**
     * The sync of a large merge completes I/O calls in steps: a thread that waits behind it is not stalled.
     */
    @Test
    public void testSlowDiskIsNotStalled() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        AtomicInteger waiting = new AtomicInteger();
        CountDownLatch disk = block(shard, waiting);
        fixture.pool.start();
        fixture.write(shard.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> waiting.get() == 1);

        long now = 1;
        fixture.pool.tick(now);
        for (int step = 0; step < 120; step++)
        {
            // a step of the sync of the merge has ended
            fixture.pool.onCompletedIo(shard.directory);
            now += TICK_NANOS;
            fixture.pool.tick(now);
            assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
        }
        // a call on another directory is no progress here
        for (int second = 1; second < 10; second++)
        {
            fixture.pool.onCompletedIo(folder.getRoot().toPath().resolve("elsewhere"));
            now += TICK_NANOS;
            fixture.pool.tick(now);
            assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
        }
        now += TICK_NANOS;
        fixture.pool.tick(now);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();

        // the disk moves again
        fixture.pool.onCompletedIo(shard.directory);
        fixture.pool.tick(now + TICK_NANOS);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
        disk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 1);
    }

    /**
     * A pause of the process, here 100 seconds between two ticks, counts as two periods of the detector.
     */
    @Test
    public void testPauseCountsTwoPeriods() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        AtomicInteger waiting = new AtomicInteger();
        block(shard, waiting);
        fixture.pool.start();
        fixture.write(shard.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> waiting.get() == 1);

        long now = 1;
        fixture.pool.tick(now);
        now += 100 * TICK_NANOS;
        fixture.pool.tick(now);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
        for (int second = 3; second < 10; second++)
        {
            now += TICK_NANOS;
            fixture.pool.tick(now);
            assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
        }
        now += TICK_NANOS;
        fixture.pool.tick(now);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
    }

    /**
     * Two threads apply two documents of one shard at the same time, and both bring a new path as the shard has room
     * for one more: the path is dedicated for both or for neither.
     */
    @Test
    public void testThreadsOfAShardShareItsDedicatedPaths() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.BUILDING, 1);
        fixture.open();
        CyclicBarrier together = new CyclicBarrier(2);
        shard.hook = updates -> together.await(1, TimeUnit.MINUTES);

        int first = shard.key(0, 0, 2);
        int second = shard.key(0, 1, 2);
        fixture.write(first, "{\"q\":1,\"p\":\"x\"}");
        fixture.write(second, "{\"p\":\"y\"}");
        fixture.pool.start();
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 2);
        assertThat(new HashSet<>(shard.threads)).hasSize(2);
        assertThat(shard.queue.hasFailed()).isFalse();

        String dedicated = new DedicatedPath("p", false, false).strings.name();
        boolean[] usesDedicated = new boolean[2];
        for (int i = 0; i < 2; i++)
        {
            DocumentDescription document = shard.applied.get(i).document();
            for (FieldValue value : document.values())
                usesDedicated[i] |= value.field().name().equals(dedicated);
        }
        assertThat(usesDedicated[0]).isEqualTo(usesDedicated[1])
                                    .isEqualTo(shard.shard.dedicatedPaths().find("p") != null);
    }

    /**
     * A batch whose permit is the whole space waits once for it and keeps its place: a smaller request that comes
     * later does not overtake it, however long the space stays held.
     */
    @Test
    public void testPermitIsAwaitedInTheOrderOfTheRequests() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 100, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        ParseSpace.Permit held = fixture.parseSpace.acquire(40, 0, TimeUnit.SECONDS);
        AtomicReference<CompletableFuture<ParseSpace.Permit>> later = new AtomicReference<>();
        AtomicBoolean overtaken = new AtomicBoolean();
        shard.hook = updates -> overtaken.set(later.get().isDone());
        fixture.pool.start();
        fixture.write(shard.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.parseSpace.waiting() == 1);
        Thread indexer = indexerThread();
        // one wait without a time limit, not a wait that times out and asks again at the end of the queue
        await().atMost(1, TimeUnit.MINUTES).until(() -> indexer.getState() == Thread.State.WAITING);

        later.set(CompletableFuture.supplyAsync(() -> {
            try
            {
                return fixture.parseSpace.acquire(40, 1, TimeUnit.MINUTES);
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
        }));
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.parseSpace.waiting() == 2);
        held.close();
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 1);
        assertThat(overtaken.get()).isFalse();
        later.get().get(1, TimeUnit.MINUTES).close();
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());
    }

    /** @return the indexer thread that waits in the space of parsing */
    private static Thread indexerThread()
    {
        for (Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet())
        {
            if (!thread.getKey().getName().startsWith("JsonIndexer:"))
                continue;
            for (StackTraceElement frame : thread.getValue())
            {
                if (frame.getClassName().equals(ParseSpace.class.getName()))
                    return thread.getKey();
            }
        }
        throw new AssertionError("No indexer thread waits for a permit");
    }

    /**
     * Stopped while its thread waits for the permit of a batch, the pool gives the batch back: it stays queued, keeps
     * its charge, and its barrier does not pass.
     */
    @Test
    public void testStopGivesBackATakenBatch() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 20, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        ParseSpace.Permit all = fixture.parseSpace.acquire(1L << 20, 0, TimeUnit.SECONDS);
        fixture.pool.start();
        fixture.write(shard.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.parseSpace.waiting() == 1);
        long used = fixture.writes.used();
        ShardQueue.Barrier barrier = shard.queue.barrier();

        fixture.pool.stop();
        assertThat(fixture.parseSpace.waiting()).isZero();
        assertThat(barrier.isPassed()).isFalse();
        assertThat(shard.queue.pending()).isEqualTo(1);
        assertThat(shard.queue.queuedEntries()).hasSize(1);
        assertThat(shard.applied).isEmpty();
        assertThat(shard.queue.hasFailed()).isFalse();
        assertThat(fixture.table.droppedEntries()).isZero();
        assertThat(fixture.writes.used()).isEqualTo(used).isPositive();
        all.close();
    }

    /**
     * A thread that fails outside the apply of a batch is replaced, and the pool goes on with as many threads.
     */
    @Test
    public void testFailedThreadIsReplaced() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        shard.statisticsFailure = new AssertionError("test");
        fixture.pool.start();
        int key = shard.key(0);
        fixture.write(key, SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.replacedThreads() == 1);
        assertThat(shard.applied).hasSize(1);
        assertThat(shard.queue.hasFailed()).isFalse();
        assertThat(fixture.writes.used()).isZero();
        assertThat(fixture.pool.busyThreads()).isZero();

        shard.statisticsFailure = null;
        fixture.write(shard.key(key + 1), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 2);
        assertThat(shard.threads).containsExactly("JsonIndexer:0", "JsonIndexer:1");
        assertThat(fixture.pool.replacedThreads()).isEqualTo(1);
        assertThat(fixture.pool.runningThreads()).isEqualTo(1);
    }

    /**
     * When no thread can take the place of one that failed, the pool goes on with one thread fewer.
     */
    @Test
    public void testFailedThreadThatCannotBeReplaced() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        shard.statisticsFailure = new AssertionError("test");
        fixture.pool.start();
        fixture.threadFailure = new OutOfMemoryError("unable to create native thread");
        int key = shard.key(0);
        fixture.write(key, SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.runningThreads() == 1);
        assertThat(fixture.pool.replacedThreads()).isEqualTo(1);

        shard.statisticsFailure = null;
        fixture.write(shard.key(key + 1), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 2);
        assertThat(fixture.pool.runningThreads()).isEqualTo(1);
    }

    /**
     * An error of the disk while a batch is applied fails the shard and goes to the disk failure policy, once the batch
     * has been released.
     */
    @Test
    public void testDiskErrorGoesToThePolicyAfterTheBatchIsReleased() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        shard.hook = updates -> {
            throw new IOException("No space left on device");
        };
        AtomicLong usedAtPolicy = new AtomicLong(-1);
        JVMStabilityInspector.setDiskErrorHandler(t -> {
            if (t instanceof FSWriteError)
            {
                usedAtPolicy.compareAndSet(-1, fixture.writes.used() + shard.queue.pending());
                diskErrors.add(t);
            }
        });
        fixture.pool.start();
        fixture.write(shard.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> usedAtPolicy.get() >= 0);
        assertThat(usedAtPolicy.get()).isZero();
        assertThat(shard.queue.hasFailed()).isTrue();
        assertThat(diskErrors.get(0).getCause()).hasMessage("No space left on device");
    }

    @Test
    public void testDiskErrors()
    {
        IOException io = new IOException("Input/output error");
        assertThat(IndexerPool.diskError(io)).isSameAs(io);
        assertThat(IndexerPool.diskError(new EngineFailedException("failed", EngineFailedException.Reason.FAILED, io)))
        .isSameAs(io);
        assertThat(IndexerPool.diskError(new EngineFailedException("failed", EngineFailedException.Reason.FAILED,
                                                                   new IllegalStateException("tragic")))).isNull();
        // damaged files are for the rebuild of the shard, not for the policy
        assertThat(IndexerPool.diskError(new EngineFailedException("damaged", EngineFailedException.Reason.CORRUPT,
                                                                   io))).isNull();
        assertThat(IndexerPool.diskError(new IllegalStateException("rejected", new RuntimeException()))).isNull();
    }

    /**
     * Writers, indexer threads and barriers together, on a shard that serves and one being built whose division
     * follows the idle threads: no document replaces a newer one, every barrier passes after what was queued before
     * it, refresh entries included, every key ends with the document of its row, and every space is given back.
     */
    @Test
    public void testOrderAndBarriersUnderLoad() throws Exception
    {
        orderAndBarriersUnderLoad(1L << 30);
    }

    /**
     * The same with a parse space so small that most batches end at an entry that does not fit.
     */
    @Test
    public void testOrderAndBarriersUnderLoadInASmallSpace() throws Exception
    {
        orderAndBarriersUnderLoad(1L << 18);
    }

    private void orderAndBarriersUnderLoad(long parseSpace) throws Exception
    {
        int keys = 64;
        int writes = 20_000;
        fixture = new QueueFixture(folder.getRoot().toPath(), 3, parseSpace, 0, 2);
        QueueFixture.Shard serving = fixture.addShard("data", ShardRole.SERVING, 10);
        QueueFixture.Shard building = fixture.addShard("data", ShardRole.BUILDING, 10);
        fixture.open();
        // by key, the last version applied and whether the last document is a placeholder without a version
        Map<Integer, long[]> applied = new ConcurrentHashMap<>();
        AtomicLong violations = new AtomicLong();
        QueueFixture.Hook record = updates -> {
            for (DocumentUpdate update : updates)
            {
                // the removal of a key whose puts all failed
                if (update.document() == null)
                    continue;
                int key = ByteBuffer.wrap(update.key().key().array()).getInt(0);
                long version = versionOf(update);
                long[] state = applied.computeIfAbsent(key, k -> new long[2]);
                synchronized (state)
                {
                    if (version < 0)
                    {
                        state[1] = 1;
                        continue;
                    }
                    // a document never replaces a newer one; the read of a row can give the version applied
                    if (version < state[0])
                        violations.incrementAndGet();
                    state[0] = version;
                    state[1] = 0;
                }
            }
        };
        serving.hook = record;
        building.hook = record;
        fixture.pool.start();

        int[] keyOf = new int[keys];
        for (int i = 0; i < keys; i++)
            keyOf[i] = (i % 2 == 0 ? serving : building).key(i * 1000);
        Map<Integer, Long> lastQueued = new ConcurrentHashMap<>();
        Map<Integer, Long> lastWritten = new ConcurrentHashMap<>();
        AtomicBoolean done = new AtomicBoolean();
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            long[] timestamps = new long[keys];
            for (int i = 0; i < writes; i++)
            {
                int k = random.nextInt(keys);
                long timestamp = ++timestamps[k];
                PartitionUpdate update = QueueFixture.update(keyOf[k], "{\"n\":" + timestamp + "}", timestamp);
                PreparedEntry prepared = fixture.table.prepare(update);
                prepared.begin();
                // on four keys, one put in fifty fails after it started: a refresh entry is queued in its place,
                // which reads the row
                boolean success = k >= 4 || random.nextInt(50) != 0;
                if (success)
                {
                    fixture.rows.put(QueueEntry.of(update, COLUMN), 0);
                    lastWritten.put(keyOf[k], timestamp);
                }
                prepared.completed(success);
                if (success && prepared.isReserved())
                    lastQueued.put(keyOf[k], timestamp);
            }
            done.set(true);
        });

        int barriers = 0;
        List<String> early = new ArrayList<>();
        while (!done.get() || barriers < 10)
        {
            QueueFixture.Shard shard = barriers % 2 == 0 ? serving : building;
            Map<Integer, Long> queued = new HashMap<>(lastQueued);
            ShardQueue.Barrier barrier = shard.queue.barrier();
            assertThat(barrier.await(1, TimeUnit.MINUTES)).isTrue();
            for (Map.Entry<Integer, Long> entry : queued.entrySet())
            {
                if (!shard.queue.slice().contains(QueueFixture.token(entry.getKey())))
                    continue;
                long[] state = applied.get(entry.getKey());
                if (state == null)
                {
                    early.add(entry.getKey() + ": " + entry.getValue() + " queued, nothing applied");
                    continue;
                }
                synchronized (state)
                {
                    if (state[1] == 0 && state[0] < entry.getValue())
                        early.add(entry.getKey() + ": " + entry.getValue() + " queued, " + state[0] + " applied");
                }
            }
            barriers++;
        }
        writer.get(1, TimeUnit.MINUTES);
        assertThat(serving.queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(building.queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.busyThreads() == 0);

        assertThat(early).isEmpty();
        assertThat(fixture.table.droppedEntries()).isZero();
        assertThat(violations.get()).isZero();
        for (Map.Entry<Integer, Long> written : lastWritten.entrySet())
            assertThat(applied.get(written.getKey())).as("key %s", written.getKey())
                                                     .containsExactly(written.getValue(), 0);
        assertThat(serving.queue.hasFailed()).isFalse();
        assertThat(building.queue.hasFailed()).isFalse();
        assertThat(fixture.writes.used()).isZero();
        assertThat(fixture.refreshes.used()).isZero();
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());
        assertThat(serving.queue.pending() + building.queue.pending()).isZero();
    }

    private static long versionOf(DocumentUpdate update)
    {
        for (FieldValue value : update.document().values())
        {
            if (value.field().equals(Fields.VERSION))
                return DocumentVersion.decode(value.bytesValue().array()).timestamp();
        }
        return -1;
    }

    /**
     * A refresh and a merge of a real Lucene shard on a slow disk: each write of their files takes a second, and the
     * shard has a thread that waits behind them. The directory of the shard tells the pool of each I/O call that
     * completes, so it is not stalled, however long the merge takes; without I/O it is.
     */
    @Test
    public void testMergeOnASlowDiskIsNotStalled() throws Exception
    {
        ListenableFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), new FileFaults());
        Path root = disk.getPath(folder.getRoot().getAbsolutePath());
        fixture = new QueueFixture(root, 1, 1L << 30, NO_TARGET, 1,
                                   listener -> new SteppedLuceneShards(QueueFixture.settings(), listener,
                                                                       QueueFixture.mergeExecutor()));
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        // segments in which documents were replaced, and the changes of a third round in memory: its refresh writes
        // a segment and merges them, which expunges the replaced documents
        String text = Strings.repeat("y", 200);
        for (int round = 0; round < 3; round++)
        {
            for (int key = 0; key < 2000; key++)
                fixture.write(key, "{\"r\":" + round + ",\"t\":\"" + text + key + "\"}");
            int part = shard.queue.claim(1, NO_TARGET);
            List<QueueEntry> batch = shard.queue.take(part, Integer.MAX_VALUE, Long.MAX_VALUE);
            shard.queue.apply(batch);
            shard.queue.release(part, batch);
            if (round < 2)
                assertThat(shard.shard.engine().refresh()).isTrue();
        }
        shard.applied.clear();

        AtomicInteger waiting = new AtomicInteger();
        CountDownLatch gate = block(shard, waiting);
        fixture.pool.start();
        fixture.write(shard.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> waiting.get() == 1);

        AtomicLong now = new AtomicLong(1);
        fixture.pool.tick(now.get());
        AtomicInteger steps = new AtomicInteger();
        AtomicBoolean stalled = new AtomicBoolean();
        try (ListenableFileSystem.Unsubscribable slow = disk.onPreWrite((path, channel, position, src) -> {
            fixture.pool.tick(now.addAndGet(TICK_NANOS));
            steps.incrementAndGet();
            stalled.compareAndSet(false, fixture.pool.isStalled(shard.dataDirectory));
        }))
        {
            assertThat(shard.shard.engine().refresh()).isTrue();
        }
        assertThat(shard.shard.engine().statistics().segments()).isEqualTo(1);
        assertThat(shard.shard.engine().statistics().removedDocuments()).isZero();
        assertThat(steps.get()).isGreaterThan((int) (2 * STALL_NANOS / TICK_NANOS));
        assertThat(stalled.get()).isFalse();

        // the first tick sees the last calls of the refresh
        for (int tick = 0; tick <= 10; tick++)
            fixture.pool.tick(now.addAndGet(TICK_NANOS));
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        gate.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 1);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
    }

    /** The CPU time that the test gives to each thread, 0 for the others. */
    private final Map<Thread, AtomicLong> cpuTimes = new ConcurrentHashMap<>();
    private long poolTime;

    /** One shard, whose pool takes the CPU time of the threads from the test. */
    private QueueFixture.Shard shardWithCpuTimes() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        fixture.cpuTime = thread -> cpuTimes.computeIfAbsent(thread, ignored -> new AtomicLong()).get();
        tickPool(1);
        return shard;
    }

    private void tickPool(int seconds)
    {
        for (int i = 0; i < seconds; i++)
            fixture.pool.tick(poolTime = Math.max(1, poolTime + TICK_NANOS));
    }

    /** Ticks after a thread has used some CPU time. */
    private void tickAfter(Thread thread, long cpuNanos)
    {
        cpuTimes.computeIfAbsent(thread, ignored -> new AtomicLong()).addAndGet(cpuNanos);
        tickPool(1);
    }

    /**
     * A thread that computes without an I/O call does not stall its directory, however long; one that uses less CPU
     * time than {@link IndexerPool#MIN_CPU_NANOS} between two ticks, as when it only wakes up to look again, does.
     */
    @Test
    public void testThreadThatComputesDoesNotStallItsDirectory() throws Exception
    {
        Path directory = shardWithCpuTimes().dataDirectory;
        Thread thread = Thread.currentThread();
        IndexerPool.DirectoryWork work = fixture.pool.workStarted(directory);
        for (int second = 0; second < 15; second++)
        {
            tickAfter(thread, MIN_CPU_NANOS);
            assertThat(fixture.pool.isStalled(directory)).isFalse();
        }
        for (int second = 1; second < 10; second++)
        {
            tickAfter(thread, MIN_CPU_NANOS - 1);
            assertThat(fixture.pool.isStalled(directory)).isFalse();
        }
        tickAfter(thread, MIN_CPU_NANOS - 1);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        work.ended(false);
    }

    /**
     * What a thread used before it came in, or before the last I/O call that completed, is no progress.
     */
    @Test
    public void testEarlierCpuTimeIsNoProgress() throws Exception
    {
        QueueFixture.Shard shard = shardWithCpuTimes();
        Path directory = shard.dataDirectory;
        Thread thread = Thread.currentThread();
        cpuTimes.computeIfAbsent(thread, ignored -> new AtomicLong()).set(TimeUnit.HOURS.toNanos(1));
        IndexerPool.DirectoryWork work = fixture.pool.workStarted(directory);
        tickPool(9);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isTrue();

        fixture.pool.onCompletedIo(shard.directory);
        tickAfter(thread, MIN_CPU_NANOS);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        tickPool(9);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        work.ended(false);
    }

    /**
     * One thread that computes is progress, whichever it is, while the others are blocked.
     */
    @Test
    public void testAnyThreadThatComputesIsProgress() throws Exception
    {
        QueueFixture.Shard shard = shardWithCpuTimes();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 3; i++)
        {
            Thread thread = new Thread(() -> fixture.pool.workStarted(shard.dataDirectory));
            thread.start();
            thread.join();
            threads.add(thread);
        }
        tickPool(1);
        for (Thread thread : threads)
        {
            for (int second = 0; second < 15; second++)
                tickAfter(thread, MIN_CPU_NANOS);
            assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
        }
    }

    /**
     * The threads are measured one by one: several that only wake up to look again are no progress together.
     */
    @Test
    public void testThreadsThatHardlyComputeAreNoProgress() throws Exception
    {
        Path directory = shardWithCpuTimes().dataDirectory;
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 3; i++)
        {
            Thread thread = new Thread(() -> fixture.pool.workStarted(directory));
            thread.start();
            thread.join();
            threads.add(thread);
        }
        for (int second = 0; second < 10; second++)
        {
            assertThat(fixture.pool.isStalled(directory)).isFalse();
            for (Thread thread : threads)
                cpuTimes.computeIfAbsent(thread, ignored -> new AtomicLong()).addAndGet(MIN_CPU_NANOS - 1);
            tickPool(1);
        }
        assertThat(fixture.pool.isStalled(directory)).isTrue();
    }

    /**
     * What a merge used while nothing else ran in the directory is no progress for the commit that comes in.
     */
    @Test
    public void testCpuTimeWithoutWorkIsNoProgress() throws Exception
    {
        QueueFixture.Shard shard = shardWithCpuTimes();
        Path directory = shard.dataDirectory;
        Thread merge = new Thread(() -> fixture.pool.mergeStarted(shard.directory));
        merge.start();
        merge.join();
        IndexerPool.DirectoryWork first = fixture.pool.workStarted(directory);
        tickPool(1);
        first.ended(false);
        tickAfter(merge, MIN_CPU_NANOS);
        cpuTimes.get(merge).addAndGet(TimeUnit.HOURS.toNanos(1));

        IndexerPool.DirectoryWork second = fixture.pool.workStarted(directory);
        tickPool(9);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        second.ended(false);
    }

    /**
     * A refresh that has nothing to show writes nothing: it does not end the stall that something else causes.
     */
    @Test
    public void testRefreshThatChangesNothingDoesNotEndAStall() throws Exception
    {
        QueueFixture.Shard shard = shardWithCpuTimes();
        IndexerPool.DirectoryWork work = fixture.pool.workStarted(shard.dataDirectory);
        tickPool(10);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        assertThat(shard.queue.refresh()).isFalse();
        tickPool(1);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        work.ended(false);
    }

    /**
     * The CPU time does not end a stall: a thread computes before it finds that the disk is still stuck.
     */
    @Test
    public void testComputingDoesNotEndAStall() throws Exception
    {
        Path directory = shardWithCpuTimes().dataDirectory;
        IndexerPool.DirectoryWork work = fixture.pool.workStarted(directory);
        tickPool(10);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        for (int second = 0; second < 3; second++)
            tickAfter(Thread.currentThread(), MIN_CPU_NANOS);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        work.ended(true);
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
    }

    /**
     * A commit that waits for a merge that computes does not stall the directory, but does when the merge is blocked
     * too. A merge alone does not stall it, as it may wait for its turn to write.
     */
    @Test
    public void testMergeThatComputesIsProgress() throws Exception
    {
        QueueFixture.Shard shard = shardWithCpuTimes();
        Path directory = shard.dataDirectory;
        AtomicReference<Runnable> started = new AtomicReference<>();
        Thread mergeThread = new Thread(() -> started.set(fixture.pool.mergeStarted(shard.directory)));
        mergeThread.start();
        mergeThread.join();
        Runnable merge = started.get();
        tickPool(20);
        assertThat(fixture.pool.isStalled(directory)).isFalse();

        IndexerPool.DirectoryWork commit = fixture.pool.workStarted(directory);
        for (int second = 0; second < 15; second++)
            tickAfter(mergeThread, MIN_CPU_NANOS);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        tickPool(10);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        fixture.pool.onCompletedIo(shard.directory);
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isFalse();

        // ended: what its thread does later is no progress there
        merge.run();
        for (int second = 0; second < 10; second++)
            tickAfter(mergeThread, MIN_CPU_NANOS);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        commit.ended(true);
    }

    /**
     * A pause of the process, during which no thread runs and no tick is made, adds at most two seconds to the time
     * without progress: it does not stall a directory by itself.
     */
    @Test
    public void testPauseDoesNotStallADirectory() throws Exception
    {
        Path directory = shardWithCpuTimes().dataDirectory;
        IndexerPool.DirectoryWork work = fixture.pool.workStarted(directory);
        tickPool(1);
        poolTime += TimeUnit.SECONDS.toNanos(12);
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        // a second before the pause, two for it, and six more
        tickPool(6);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        work.ended(false);
    }

    /**
     * Without the CPU time of the threads, a directory where nothing is applied and no I/O call completes is stalled.
     */
    @Test
    public void testCpuTimeNotSupported() throws Exception
    {
        ThreadMXBean threads = Mockito.mock(ThreadMXBean.class);
        assertThat(IndexerPool.cpuTime(threads).applyAsLong(Thread.currentThread())).isNegative();
        Mockito.when(threads.isThreadCpuTimeSupported()).thenReturn(true);
        assertThat(IndexerPool.cpuTime(threads).applyAsLong(Thread.currentThread())).isNegative();
        Mockito.verify(threads, Mockito.never()).getThreadCpuTime(Mockito.anyLong());

        Path directory = shardWithCpuTimes().dataDirectory;
        fixture.cpuTime = IndexerPool.cpuTime(threads);
        IndexerPool.DirectoryWork work = fixture.pool.workStarted(directory);
        tickPool(9);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isTrue();
        work.ended(false);
    }

    /**
     * With the CPU time that the JVM tells: a refresh that computes does not stall its directory, and one whose write
     * is held by the disk does.
     */
    @Test
    public void testRefreshHeldInAWriteStallsItsDirectory() throws Exception
    {
        FileFaults faults = new FileFaults();
        ListenableFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        fixture = new QueueFixture(disk.getPath(folder.getRoot().getAbsolutePath()), 1, 1L << 30, NO_TARGET, 1,
                                   listener -> new SteppedLuceneShards(QueueFixture.settings(), listener,
                                                                       QueueFixture.mergeExecutor()));
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        fixture.write(shard.key(0), SMALL);
        int part = shard.queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = shard.queue.take(part, 10, Long.MAX_VALUE);
        shard.queue.apply(batch);
        shard.queue.release(part, batch);
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        fixture.cpuTime = IndexerPool.cpuTime(threads);
        Path directory = shard.dataDirectory;
        tickPool(1);

        AtomicBoolean computing = new AtomicBoolean(true);
        Thread refresh = new Thread(() -> {
            IndexerPool.DirectoryWork work = fixture.pool.workStarted(directory);
            while (computing.get())
                Thread.onSpinWait();
            work.ended(false);
            try
            {
                shard.queue.refresh();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }, "refresh");
        try (Fault fault = faults.blockDisk(file -> true))
        {
            refresh.start();
            for (int second = 0; second < 15; second++)
            {
                long before = threads.getThreadCpuTime(refresh.getId());
                await().atMost(1, TimeUnit.MINUTES)
                       .until(() -> threads.getThreadCpuTime(refresh.getId()) - before > 2 * MIN_CPU_NANOS);
                tickPool(1);
                assertThat(fixture.pool.isStalled(directory)).isFalse();
            }
            computing.set(false);
            fault.awaitHit();
            await().atMost(1, TimeUnit.MINUTES).until(() -> refresh.getState() == Thread.State.WAITING);
            // the first tick sees what it computed before
            tickPool(11);
            assertThat(fixture.pool.isStalled(directory)).isTrue();
        }
        refresh.join();
        tickPool(1);
        assertThat(fixture.pool.isStalled(directory)).isFalse();
    }

    /**
     * An indexer thread held in a read of the index, which is not reported as an I/O call, stalls its directory.
     */
    @Test
    public void testThreadHeldInAReadStallsItsDirectory() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        fixture.cpuTime = IndexerPool.cpuTime(ManagementFactory.getThreadMXBean());
        CountDownLatch gate = CountDownLatch.newCountDownLatch(1);
        gates.add(gate);
        AtomicReference<Thread> reading = new AtomicReference<>();
        shard.beforeLookup = key -> {
            reading.set(Thread.currentThread());
            gate.awaitUninterruptibly();
        };
        fixture.pool.start();
        fixture.write(shard.key(0), SMALL);
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> reading.get() != null && reading.get().getState() == Thread.State.WAITING);
        tickPool(12);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        gate.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 1);
        await().atMost(1, TimeUnit.MINUTES).until(() -> !fixture.pool.isStalled(shard.dataDirectory));
    }

    /**
     * A truncate held in its commit, the step that waits for the disk, stalls the directory too.
     */
    @Test
    public void testTruncateHeldInItsCommitStallsItsDirectory() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        CountDownLatch gate = CountDownLatch.newCountDownLatch(1);
        gates.add(gate);
        CountDownLatch committing = CountDownLatch.newCountDownLatch(1);
        shard.commitHook = () -> {
            committing.decrement();
            gate.awaitUninterruptibly();
        };
        Thread truncate = new Thread(() -> fixture.truncate(1, TimeUnit.MINUTES), "truncate");
        truncate.start();
        assertThat(committing.await(1, TimeUnit.MINUTES)).isTrue();
        tickPool(12);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        gate.decrement();
        truncate.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(truncate.isAlive()).isFalse();
        assertThat(shard.queue.hasFailed()).isFalse();
        tickPool(12);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
    }

    /** @return whether an indexer thread waits to be told of entries */
    private static boolean isAnIndexerIdle()
    {
        for (Thread thread : Thread.getAllStackTraces().keySet())
        {
            if (thread.getName().startsWith("JsonIndexer:") && thread.getState() == Thread.State.WAITING)
                return true;
        }
        return false;
    }

    /**
     * What is queued while a truncate empties the shard is applied once it ends, without another write.
     */
    @Test
    public void testWriteQueuedDuringATruncateIsApplied() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        CountDownLatch gate = CountDownLatch.newCountDownLatch(1);
        gates.add(gate);
        CountDownLatch deleting = CountDownLatch.newCountDownLatch(1);
        shard.beforeDeleteAll = () -> {
            deleting.decrement();
            gate.awaitUninterruptibly();
        };
        Thread truncate = new Thread(() -> fixture.truncate(1, TimeUnit.MINUTES), "truncate");
        truncate.start();
        assertThat(deleting.await(1, TimeUnit.MINUTES)).isTrue();
        fixture.write(shard.key(0), SMALL);
        // a thread that starts now looks at the queue, takes nothing and waits to be told
        fixture.pool.start();
        await().atMost(1, TimeUnit.MINUTES).until(IndexerPoolTest::isAnIndexerIdle);
        assertThat(shard.applied).isEmpty();
        gate.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 1);
        truncate.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(truncate.isAlive()).isFalse();
    }

    /**
     * A truncate held while it empties a shard stalls the directory, and ends the stall once it has written.
     */
    @Test
    public void testTruncateHeldInItsDeletionStallsItsDirectory() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        CountDownLatch gate = CountDownLatch.newCountDownLatch(1);
        gates.add(gate);
        CountDownLatch deleting = CountDownLatch.newCountDownLatch(1);
        shard.beforeDeleteAll = () -> {
            deleting.decrement();
            gate.awaitUninterruptibly();
        };
        Thread truncate = new Thread(() -> fixture.truncate(1, TimeUnit.MINUTES), "truncate");
        truncate.start();
        assertThat(deleting.await(1, TimeUnit.MINUTES)).isTrue();
        tickPool(12);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        gate.decrement();
        truncate.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(truncate.isAlive()).isFalse();
        assertThat(shard.queue.hasFailed()).isFalse();
        tickPool(12);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
    }
}
