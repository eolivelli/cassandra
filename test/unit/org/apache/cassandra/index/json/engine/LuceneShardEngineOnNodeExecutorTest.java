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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Stream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.junit.Test;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.FieldsConsumer;
import org.apache.lucene.codecs.FieldsProducer;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;

import org.apache.cassandra.utils.memory.MemoryUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The tests of {@link LuceneShardEngineTest}, with the merges on the threads of a {@link NodeMergeExecutor}, and those
 * of the merges that wait for a thread.
 */
public class LuceneShardEngineOnNodeExecutorTest extends LuceneShardEngineTest
{
    static final MergeSettings UNLIMITED = new MergeSettings()
    {
        @Override
        public Path dataDirectory(Path shardDirectory)
        {
            return shardDirectory.getParent();
        }

        @Override
        public long throughput(Path dataDirectory)
        {
            return Long.MAX_VALUE;
        }

        @Override
        public int liveSharePercent()
        {
            return 60;
        }
    };

    private EngineSettings engineSettings;

    @Override
    protected MergeExecutor createMergeExecutor(MergeGuard guard)
    {
        return new NodeMergeExecutor(2, UNLIMITED, guard);
    }

    @Override
    protected ShardEngine.Factory createFactory(EngineSettings settings, IoListener listener, MergeExecutor merges)
    throws IOException
    {
        engineSettings = settings;
        return super.createFactory(settings, listener, merges);
    }

    /** Holds the only thread of an executor, until it is released, and then also when it is stopped. */
    private static class Blocker implements MergeTask
    {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        volatile boolean stopped;
        volatile boolean ignoresStop = true;

        @Override
        public Path shardDirectory()
        {
            return Path.of("/elsewhere/shard");
        }

        @Override
        public String tableName()
        {
            return "other.table";
        }

        @Override
        public Kind kind()
        {
            return Kind.LIVE;
        }

        @Override
        public long estimatedBytes()
        {
            return Long.MAX_VALUE;
        }

        @Override
        public long writtenBytes()
        {
            return 0;
        }

        @Override
        public long backlogSegments()
        {
            return 0;
        }

        @Override
        public void run(MergeThrottle throttle)
        {
            started.countDown();
            try
            {
                while (!release.await(1, TimeUnit.MILLISECONDS))
                {
                    if (stopped && !ignoresStop)
                        return;
                }
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
        }

        @Override
        public void stop()
        {
            stopped = true;
        }

        @Override
        public boolean isStopped()
        {
            return stopped;
        }
    }

    /** An executor whose only thread is held. */
    private class Busy
    {
        final Guard guard = new Guard();
        final NodeMergeExecutor executor = new NodeMergeExecutor(1, UNLIMITED, guard);
        final Blocker blocker = new Blocker();

        Busy() throws InterruptedException
        {
            executor.submit(blocker);
            assertThat(blocker.started.await(1, TimeUnit.MINUTES)).isTrue();
        }

        LuceneShards shards()
        {
            return new LuceneShards(engineSettings, path -> {}, executor);
        }

        /** @return the merge of the engine that waits */
        MergeTask writeUntilAMergeWaits(ShardEngine engine) throws IOException
        {
            for (long token = 0; executor.merges().size() < 2; token++)
            {
                assertThat(token).isLessThan(1000);
                apply(engine, replace(token));
                engine.refresh();
            }
            for (MergeTask merge : executor.merges())
            {
                if (merge != blocker)
                    return merge;
            }
            throw new AssertionError();
        }

        /** Ends the executor, and checks that no merge of an engine has started. */
        void end() throws InterruptedException
        {
            blocker.release.countDown();
            assertThat(executor.shutdown(1, TimeUnit.MINUTES)).isTrue();
            assertThat(guard.asked).containsExactly(blocker);
            assertThat(guard.ended).containsExactly(blocker);
        }
    }

    @Test(timeout = 60_000)
    public void testCloseAndDeleteAllDoNotWaitForAMergeBehindABusyExecutor() throws Exception
    {
        Busy busy = new Busy();
        try (ShardEngine engine = busy.shards().create(directory("busy"), data("created"), ShardRole.SERVING))
        {
            MergeTask first = busy.writeUntilAMergeWaits(engine);
            engine.deleteAll();
            assertThat(first.isStopped()).isTrue();
            assertThat(engine.hasPendingMerges()).isFalse();

            MergeTask second = busy.writeUntilAMergeWaits(engine);
            engine.commit(() -> data("last"));
            engine.close();
            assertThat(second.isStopped()).isTrue();
            assertThat(engine.failure()).isNull();
        }
        busy.end();
        assertThat(factory.readLastCommit(directory("busy"))).isEqualTo(data("last"));
    }

    @Test(timeout = 60_000)
    public void testShutdownDoesNotWaitForAMergeBehindABusyExecutor() throws Exception
    {
        Busy busy = new Busy();
        try (ShardEngine engine = busy.shards().create(directory("busy"), data("created"), ShardRole.SERVING))
        {
            MergeTask waiting = busy.writeUntilAMergeWaits(engine);
            // the held merge does not stop
            assertThat(busy.executor.shutdown(10, TimeUnit.MILLISECONDS)).isFalse();
            assertThat(waiting.isStopped()).isTrue();
            assertThat(engine.hasPendingMerges()).isFalse();
            busy.blocker.ignoresStop = false;
            busy.end();

            // the engine goes on without merges
            apply(engine, replace(1000));
            engine.refresh();
            engine.maybeMerge();
            assertThat(engine.hasPendingMerges()).isFalse();
            engine.commit(() -> data("last"));
            assertThat(engine.failure()).isNull();
        }
    }

    @Test(timeout = 60_000)
    public void testFailedFlushDoesNotWaitForAMergeBehindABusyExecutor() throws Exception
    {
        Busy busy = new Busy();
        FailingFlushes keys = new FailingFlushes();
        LuceneShards shards = new LuceneShards(engineSettings, path -> {}, busy.executor)
        {
            @Override
            Codec codec(Predicate<String> isVersion)
            {
                return ShardCodec.create(keys, new Lucene90DocValuesFormat(), isVersion);
            }
        };
        try (ShardEngine engine = shards.create(directory("busy"), data("created"), ShardRole.SERVING))
        {
            MergeTask waiting = busy.writeUntilAMergeWaits(engine);
            keys.fail = true;
            apply(engine, replace(1000));
            assertThatThrownBy(engine::refresh).isInstanceOf(EngineFailedException.class);
            assertThat(waiting.isStopped()).isTrue();
            assertThat(engine.failure()).isNotNull();
        }
        busy.end();
    }

    private static MergeSettings slow()
    {
        return new MergeSettings()
        {
            @Override
            public Path dataDirectory(Path shardDirectory)
            {
                return shardDirectory.getParent();
            }

            @Override
            public long throughput(Path dataDirectory)
            {
                // a merge waits at its second write until it is stopped
                return 1;
            }

            @Override
            public int liveSharePercent()
            {
                return 60;
            }
        };
    }

    /**
     * A merge slowed down by the rate is stopped by the shutdown of the executor or by the close of its engine. It
     * leaves no file and no memory behind.
     */
    @Test(timeout = 60_000)
    public void testStoppedMergeLeavesNothing() throws Exception
    {
        for (boolean shutdown : new boolean[]{ true, false })
        {
            long allocated = MemoryUtil.allocated();
            Guard slowGuard = new Guard();
            NodeMergeExecutor slow = new NodeMergeExecutor(2, slow(), slowGuard);
            Path directory = directory("slow" + shutdown);
            ShardEngine engine = new LuceneShards(engineSettings, path -> {}, slow).create(directory, data("created"),
                                                                                           ShardRole.SERVING);
            for (long token = 0; slowGuard.started.isEmpty(); token++)
            {
                assertThat(token).isLessThan(1000);
                apply(engine, replace(token));
                engine.refresh();
                engine.maybeMerge();
            }
            MergeTask merge = slowGuard.started.get(0);
            await(() -> merge.writtenBytes() > 0, "the first write of the merge");
            if (shutdown)
                assertThat(slow.shutdown(1, TimeUnit.MINUTES)).isTrue();
            engine.commit(() -> data("last"));
            engine.close();
            assertThat(merge.isStopped()).isTrue();
            assertThat(slow.shutdown(1, TimeUnit.MINUTES)).isTrue();
            assertThat(slowGuard.ended).containsExactlyInAnyOrderElementsOf(slowGuard.started);
            assertThat(engine.failure()).isNull();
            assertThat(MemoryUtil.allocated()).isEqualTo(allocated);
            assertThat(segmentFiles(directory)).isEqualTo(committedFiles(directory));
        }
    }

    private static Set<String> segmentFiles(Path directory) throws IOException
    {
        Set<String> files = new HashSet<>();
        try (Stream<Path> list = Files.list(directory))
        {
            list.map(file -> file.getFileName().toString()).filter(name -> name.startsWith("_")).forEach(files::add);
        }
        return files;
    }

    private static Set<String> committedFiles(Path directory) throws IOException
    {
        try (Directory lucene = FSDirectory.open(directory))
        {
            return new HashSet<>(SegmentInfos.readLatestCommit(lucene).files(false));
        }
    }

    /** The format of the keys, whose flushes fail once asked to. */
    private static final class FailingFlushes extends PostingsFormat
    {
        private final PostingsFormat keys = new ShardKeyPostingsFormat();
        volatile boolean fail;

        private FailingFlushes()
        {
            super(ShardKeyPostingsFormat.NAME);
        }

        @Override
        public FieldsConsumer fieldsConsumer(SegmentWriteState state) throws IOException
        {
            if (fail && state.context.context == IOContext.Context.FLUSH)
                throw new IOException("Flush of " + state.segmentInfo.name + " fails");
            return keys.fieldsConsumer(state);
        }

        @Override
        public FieldsProducer fieldsProducer(SegmentReadState state) throws IOException
        {
            return keys.fieldsProducer(state);
        }
    }
}
