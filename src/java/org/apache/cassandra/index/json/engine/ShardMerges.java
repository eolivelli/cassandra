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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.apache.lucene.index.FilterMergePolicy;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeScheduler;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.InfoStream;

/**
 * The merges of one shard, between its writer and the {@link MergeExecutor}. The {@link ShardMergePolicy} chooses them.
 * <p>
 * The writer waits for the merges that it knows when it is closed, when it deletes everything and when it fails, so it
 * is not told of a merge that waits for its turn. Such a merge is given to the writer by the thread that runs it, if
 * its segments are still there.
 * <p>
 * The writer looks for merges by itself in many places. This class answers only the calls that it asks for, see
 * {@link #ask}.
 */
final class ShardMerges
{
    private static final int NAME_RADIX = Character.MAX_RADIX;
    private static final long STOP_CHECK_MILLIS = 50;

    /**
     * Looks at the segments while the writer is locked.
     */
    private interface Question
    {
        /**
         * @return the merge that the writer has to run, null when there is none
         */
        MergePolicy.OneMerge answer(SegmentInfos infos, MergePolicy.MergeContext context) throws IOException;
    }

    private final LuceneShardEngine engine;
    private final MergeExecutor executor;
    private final EngineSettings settings;
    private final IoListener listener;
    private final ShardMergePolicy choice;
    private final Policy policy;
    private final Scheduler scheduler = new Scheduler();
    private volatile IndexWriter writer;

    private final Object asking = new Object();
    private volatile Question question;
    private volatile Thread asker;
    private MergePolicy.OneMerge started;
    private MergeScheduler.MergeSource source;

    /** The merges that wait, and those that run, also after they were told to stop. */
    private final Set<Task> tasks = ConcurrentHashMap.newKeySet();
    private final Object taskEnded = new Object();

    private final AtomicLong ended = new AtomicLong();

    /** The names of the segments that a split gave. The names of a shard are not used again. */
    private volatile Set<String> segmentsOfSplit = Collections.emptySet();

    private volatile long[] segmentBytes = {};
    /** The sizes of the segments as the merge policy counts them. */
    private volatile long[] segmentSizes = {};
    /** The last backlog computed, for the sizes and the largest segment size it was computed with. */
    private volatile Backlog backlog = new Backlog(segmentSizes, 0, new long[]{ 0, 0 });

    private static final class Backlog
    {
        final long[] sizes;
        final long maxSegmentBytes;
        final long[] value;

        Backlog(long[] sizes, long maxSegmentBytes, long[] value)
        {
            this.sizes = sizes;
            this.maxSegmentBytes = maxSegmentBytes;
            this.value = value;
        }
    }

    ShardMerges(LuceneShardEngine engine, MergeExecutor executor, EngineSettings settings, IoListener listener)
    {
        this.listener = listener;
        this.engine = engine;
        this.executor = executor;
        this.settings = settings;
        this.choice = new ShardMergePolicy(settings);
        this.policy = new Policy(choice.keepingTombstones());
    }

    MergePolicy policy()
    {
        return policy;
    }

    MergeScheduler scheduler()
    {
        return scheduler;
    }

    void setWriter(IndexWriter writer)
    {
        this.writer = writer;
    }

    /**
     * @return the size of each segment of the shard
     */
    long[] segmentBytes()
    {
        return segmentBytes;
    }

    long backlogSegments()
    {
        return backlog()[0];
    }

    long backlogBytes()
    {
        return backlog()[1];
    }

    /**
     * @return the heap that the merge policy keeps for the tombstones of the segments
     */
    long tombstonePositionsBytes()
    {
        return choice.tombstonePositionsBytes();
    }

    /**
     * @return the backlog, in segments and bytes, with the largest segment size set now
     */
    private long[] backlog()
    {
        long[] sizes = segmentSizes;
        long maxSegmentBytes = settings.maxSegmentBytes();
        Backlog last = backlog;
        if (last.sizes != sizes || last.maxSegmentBytes != maxSegmentBytes)
        {
            last = new Backlog(sizes, maxSegmentBytes, ShardMergePolicy.backlog(sizes, maxSegmentBytes));
            backlog = last;
        }
        return last.value;
    }

    /**
     * @return the merges that the writer has run
     */
    long ended()
    {
        return ended.get();
    }

    boolean hasPending()
    {
        for (Task task : tasks)
        {
            if (!task.isStopped())
                return true;
        }
        return false;
    }

    void stopAll()
    {
        for (Task task : tasks)
            task.stop();
    }

    /**
     * Learns the segments of the shard again. The other methods, and the writer when it writes a segment, do so too.
     */
    void updateSegments() throws IOException
    {
        ask((infos, context) -> null);
    }

    void markSegmentsOfSplit() throws IOException
    {
        ask((infos, context) -> {
            Set<String> names = new HashSet<>();
            for (SegmentCommitInfo segment : infos)
                names.add(segment.info.name);
            segmentsOfSplit = names;
            return null;
        });
    }

    void find() throws IOException
    {
        List<Task> found = new ArrayList<>();
        ask((infos, context) -> {
            Context free = new Context(context, claimed());
            add(found, policy.found(infos, free), false, context);
            return null;
        });
        submit(found);
    }

    /**
     * See {@link ShardEngine#expungeDeletes}. Every segment that the writer had when this began is merged when it holds
     * something to reclaim. The later ones hold nothing that was removed before.
     */
    void expunge(BooleanSupplier stopped) throws IOException
    {
        if (stopped.getAsBoolean())
            throw new OperationStoppedException();
        writer.flush();
        long[] end = { -1 };
        List<Task> own = new ArrayList<>();
        try
        {
            while (true)
            {
                List<Task> found = new ArrayList<>();
                Set<Task> awaited = new HashSet<>();
                ask((infos, context) -> {
                    if (end[0] == -1)
                        end[0] = infos.counter;
                    Set<SegmentCommitInfo> excluded = claimed();
                    for (SegmentCommitInfo segment : infos)
                    {
                        if (Long.parseLong(segment.info.name.substring(1), NAME_RADIX) >= end[0])
                            excluded.add(segment);
                        else if (context.numDeletesToMerge(segment) > 0)
                            addTaskOf(segment, awaited);
                    }
                    add(found, policy.foundForDeletes(infos, new Context(context, excluded)), true, context);
                    return null;
                });
                own.addAll(found);
                submit(found);
                awaited.addAll(found);
                if (awaited.isEmpty())
                    return;
                await(awaited, stopped);
                engine.checkUsable();
                for (Task task : found)
                {
                    if (task.isStopped())
                        throw new OperationStoppedException();
                }
            }
        }
        finally
        {
            for (Task task : own)
                task.stop();
        }
    }

    private void addTaskOf(SegmentCommitInfo segment, Set<Task> found)
    {
        for (Task task : tasks)
        {
            if (task.merge.segments.contains(segment))
                found.add(task);
        }
    }

    private void await(Collection<Task> awaited, BooleanSupplier stopped) throws IOException
    {
        while (!Collections.disjoint(tasks, awaited))
        {
            engine.checkUsable();
            if (stopped.getAsBoolean())
                throw new OperationStoppedException();
            synchronized (taskEnded)
            {
                try
                {
                    if (!Collections.disjoint(tasks, awaited))
                        TimeUnit.MILLISECONDS.timedWait(taskEnded, STOP_CHECK_MILLIS);
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    throw new OperationStoppedException();
                }
            }
        }
    }

    /**
     * @return the segments of the tasks that have not merged them yet. The writer knows only those of the merges that
     * run.
     */
    private Set<SegmentCommitInfo> claimed()
    {
        Set<SegmentCommitInfo> segments = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Task task : tasks)
        {
            if (task.state.get() != State.ENDED)
                segments.addAll(task.merge.segments);
        }
        return segments;
    }

    private void add(List<Task> found, MergePolicy.MergeSpecification specification, boolean forced,
                     MergePolicy.MergeContext context) throws IOException
    {
        if (specification == null)
            return;
        for (MergePolicy.OneMerge merge : specification.merges)
        {
            long bytes = 0;
            long bytesOfSplit = 0;
            long estimatedBytes = 0;
            for (SegmentCommitInfo segment : merge.segments)
            {
                long size = segment.sizeInBytes();
                bytes += size;
                if (segmentsOfSplit.contains(segment.info.name))
                    bytesOfSplit += size;
                estimatedBytes += choice.size(segment, context);
            }
            boolean live = !forced && engine.role() == ShardRole.SERVING && bytesOfSplit <= bytes / 2;
            Task task = new Task(merge, live ? MergeTask.Kind.LIVE : MergeTask.Kind.BACKGROUND, estimatedBytes);
            tasks.add(task);
            found.add(task);
        }
    }

    /**
     * To be called without a lock: the executor may run the merge at once.
     */
    private void submit(List<Task> found)
    {
        for (Task task : found)
        {
            if (engine.isUsable())
                executor.submit(task);
            else
                task.stop();
        }
    }

    /**
     * Has the writer look for merges, on this thread, and answers with the question.
     *
     * @return where the merge that was answered is to be run, null when the writer has not taken it
     */
    private MergeScheduler.MergeSource ask(Question asked) throws IOException
    {
        synchronized (asking)
        {
            started = null;
            source = null;
            asker = Thread.currentThread();
            question = asked;
            try
            {
                writer.maybeMerge();
                return source;
            }
            finally
            {
                question = null;
                asker = null;
            }
        }
    }

    private void setSegments(SegmentInfos infos, MergePolicy.MergeContext context) throws IOException
    {
        long[] bytes = new long[infos.size()];
        long[] sizes = new long[infos.size()];
        for (int i = 0; i < bytes.length; i++)
        {
            bytes[i] = infos.info(i).sizeInBytes();
            sizes[i] = choice.size(infos.info(i), context);
        }
        segmentBytes = bytes;
        segmentSizes = sizes;
    }

    private final class Policy extends FilterMergePolicy
    {
        private Policy(MergePolicy in)
        {
            super(in);
        }

        private MergeSpecification found(SegmentInfos infos, MergeContext context) throws IOException
        {
            return in.findMerges(MergeTrigger.EXPLICIT, infos, context);
        }

        private MergeSpecification foundForDeletes(SegmentInfos infos, MergeContext context) throws IOException
        {
            return in.findForcedDeletesMerges(infos, context);
        }

        @Override
        public MergeSpecification findMerges(MergeTrigger trigger, SegmentInfos infos, MergeContext context)
        throws IOException
        {
            setSegments(infos, context);
            if (asker != Thread.currentThread())
                return null;
            Question asked = question;
            question = null;
            started = asked == null ? null : asked.answer(infos, context);
            if (started == null)
                return null;
            MergeSpecification specification = new MergeSpecification();
            specification.add(started);
            return specification;
        }

        @Override
        public MergeSpecification findFullFlushMerges(MergeTrigger trigger, SegmentInfos infos, MergeContext context)
        {
            return null;
        }

        // every merge goes through ask: the scheduler would never run one that the writer found by itself

        @Override
        public MergeSpecification findForcedMerges(SegmentInfos infos, int maxSegmentCount,
                                                   Map<SegmentCommitInfo, Boolean> segmentsToMerge,
                                                   MergeContext context)
        {
            return null;
        }

        @Override
        public MergeSpecification findForcedDeletesMerges(SegmentInfos infos, MergeContext context)
        {
            return null;
        }
    }

    /**
     * Called by the writer on the thread that has asked for the merge, and on no other.
     */
    private final class Scheduler extends MergeScheduler
    {
        @Override
        public void merge(MergeSource from, MergeTrigger trigger)
        {
            MergePolicy.OneMerge next = from.getNextMerge();
            if (next == null)
                return;
            assert next == started && Thread.holdsLock(asking);
            source = from;
        }

        @Override
        public Directory wrapForMerge(MergePolicy.OneMerge merge, Directory in)
        {
            for (Task task : tasks)
            {
                if (task.merge == merge)
                    return new MergeDirectory(in, task);
            }
            throw new IllegalStateException("The merge of " + merge.segString() + " is not known");
        }

        @Override
        public void close()
        {
        }
    }

    private static final class MergeDirectory extends FilterDirectory
    {
        private final Task task;

        private MergeDirectory(Directory in, Task task)
        {
            super(in);
            this.task = task;
        }

        private IOContext context(IOContext context)
        {
            return new ShardDirectory.MergeContext(context, task::beforeWrite);
        }

        @Override
        public IndexOutput createOutput(String name, IOContext context) throws IOException
        {
            return in.createOutput(name, context(context));
        }

        @Override
        public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) throws IOException
        {
            return in.createTempOutput(prefix, suffix, context(context));
        }
    }

    /**
     * What the policy sees: the segments that it must leave alone are being merged.
     */
    private static final class Context implements MergePolicy.MergeContext
    {
        private final MergePolicy.MergeContext in;
        private final Set<SegmentCommitInfo> merging;

        private Context(MergePolicy.MergeContext in, Set<SegmentCommitInfo> excluded)
        {
            this.in = in;
            this.merging = excluded;
            merging.addAll(in.getMergingSegments());
        }

        @Override
        public int numDeletesToMerge(SegmentCommitInfo info) throws IOException
        {
            return in.numDeletesToMerge(info);
        }

        @Override
        public int numDeletedDocs(SegmentCommitInfo info)
        {
            return in.numDeletedDocs(info);
        }

        @Override
        public InfoStream getInfoStream()
        {
            return in.getInfoStream();
        }

        @Override
        public Set<SegmentCommitInfo> getMergingSegments()
        {
            return Collections.unmodifiableSet(merging);
        }
    }

    private enum State
    {
        WAITING, RUNNING, ENDED, STOPPED
    }

    private final class Task implements MergeTask
    {
        private final MergePolicy.OneMerge merge;
        private final Kind kind;
        private final long estimatedBytes;
        private final AtomicReference<State> state = new AtomicReference<>(State.WAITING);
        private volatile long writtenBytes;
        private MergeThrottle throttle;

        private Task(MergePolicy.OneMerge merge, Kind kind, long estimatedBytes)
        {
            this.merge = merge;
            this.kind = kind;
            this.estimatedBytes = estimatedBytes;
        }

        @Override
        public Path shardDirectory()
        {
            return engine.path();
        }

        @Override
        public String tableName()
        {
            return settings.tableName();
        }

        @Override
        public Kind kind()
        {
            return kind;
        }

        @Override
        public long estimatedBytes()
        {
            return estimatedBytes;
        }

        @Override
        public long writtenBytes()
        {
            return writtenBytes;
        }

        @Override
        public long backlogSegments()
        {
            return ShardMerges.this.backlogSegments();
        }

        private void beforeWrite(long bytes) throws IOException
        {
            merge.checkAborted();
            throttle.beforeWrite(bytes);
            merge.checkAborted();
            writtenBytes += bytes;
        }

        @Override
        public void run(MergeThrottle mergeThrottle)
        {
            // the interrupt would close the files of the engine
            if (Thread.currentThread().isInterrupted())
                stop();
            if (!state.compareAndSet(State.WAITING, State.RUNNING))
                return;
            throttle = mergeThrottle;
            Runnable mergeEnded = listener.mergeStarted(engine.path());
            try
            {
                MergeScheduler.MergeSource from = ask(this::start);
                if (from != null)
                {
                    from.merge(merge);
                    // also when it was told to stop, which may come too late for the writer
                    ended.incrementAndGet();
                }
                if (from != null && !merge.isAborted() && state.compareAndSet(State.RUNNING, State.ENDED)
                    && engine.isUsable())
                {
                    // the policy answers only ask, not the writer when a merge ends: the next tier, or the next
                    // segment to purge, is looked for here, so that a shard without writes merges until nothing is
                    // left. Before the task ends, so that the shard never shows no pending merge in between
                    find();
                }
            }
            catch (Throwable t)
            {
                engine.fail(t);
            }
            finally
            {
                mergeEnded.run();
                state.compareAndSet(State.RUNNING, State.STOPPED);
                end();
            }
        }

        private MergePolicy.OneMerge start(SegmentInfos infos, MergePolicy.MergeContext context)
        {
            return isStopped() || !infos.asList().containsAll(merge.segments) ? null : merge;
        }

        private void end()
        {
            tasks.remove(this);
            synchronized (taskEnded)
            {
                taskEnded.notifyAll();
            }
        }

        @Override
        public void stop()
        {
            if (state.compareAndSet(State.WAITING, State.STOPPED))
                end();
            else if (state.compareAndSet(State.RUNNING, State.STOPPED))
                merge.setAborted();
        }

        @Override
        public boolean isStopped()
        {
            // a writer that fails gives its merges up, and waits for them, before anybody else learns of it
            return state.get() == State.STOPPED || merge.isAborted();
        }
    }
}
