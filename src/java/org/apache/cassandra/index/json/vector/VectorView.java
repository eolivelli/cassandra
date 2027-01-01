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
package org.apache.cassandra.index.json.vector;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;
import java.util.function.LongConsumer;

import io.github.jbellis.jvector.util.Bits;

/**
 * A vector store at one moment: its segments, its recent graphs, and one version of its live set. It never changes, and
 * its files and graphs stay open while somebody has a reference.
 * <p>
 * A vector is live when a document that the readers of the same {@link
 * org.apache.cassandra.index.json.shard.DirectoryView} show names its id.
 */
public final class VectorView
{
    /** Where the vectors are: the same object in every view until a segment or a recent graph comes or goes. */
    static final class Parts
    {
        final List<VectorSegment> segments;
        /** The oldest first; only the last one gets new vectors. */
        final List<RecentGraph> recents;

        Parts(List<VectorSegment> segments, List<RecentGraph> recents)
        {
            this.segments = Collections.unmodifiableList(segments);
            this.recents = Collections.unmodifiableList(recents);
        }

        int count()
        {
            return segments.size() + recents.size();
        }

        /** @return where a vector is, for {@link #part} and {@link #position}; -1 when the store does not have it */
        long find(long id)
        {
            for (int i = 0; i < segments.size(); i++)
            {
                SegmentIds ids = segments.get(i).ids();
                if (Long.compareUnsigned(id, ids.get(0)) < 0 || Long.compareUnsigned(id, ids.get(ids.size() - 1)) > 0)
                    continue;
                int ordinal = segments.get(i).find(id);
                if (ordinal >= 0)
                    return place(i, ordinal);
            }
            for (int i = 0; i < recents.size(); i++)
            {
                int position = recents.get(i).find(id);
                if (position >= 0)
                    return place(segments.size() + i, position);
            }
            return -1;
        }

        long token(long place)
        {
            int part = part(place);
            return part < segments.size() ? segments.get(part).tokens().get(position(place))
                                          : recents.get(part - segments.size()).token(position(place));
        }

        static long place(int part, int position)
        {
            return (long) part << Integer.SIZE | position;
        }

        static int part(long place)
        {
            return (int) (place >>> Integer.SIZE);
        }

        static int position(long place)
        {
            return (int) place;
        }
    }

    /** A segment in a view. */
    public static final class SegmentView
    {
        private final VectorSegment segment;
        private final LiveBits live;

        private SegmentView(VectorSegment segment, LiveBits live)
        {
            this.segment = segment;
            this.live = live;
        }

        public VectorSegment segment()
        {
            return segment;
        }

        /** @return the live vectors, by ordinal */
        public LiveBits live()
        {
            return live;
        }

        /** @return the nodes that a search may return, by number: those with a live vector */
        public Bits liveNodes()
        {
            return live;
        }
    }

    /** A recent graph in a view. The graph can have more than {@link #size} nodes by now: no bit of those is set. */
    public static final class RecentView
    {
        private final RecentGraph graph;
        private final LiveBits live;
        private final RecentGraph.Contents contents;

        private RecentView(RecentGraph graph, LiveBits live)
        {
            this.graph = graph;
            this.live = live;
            this.contents = graph.contents();
        }

        public RecentGraph graph()
        {
            return graph;
        }

        public int size()
        {
            return contents.size;
        }

        /** @return the live vectors, by position */
        public LiveBits live()
        {
            return live;
        }

        /** @return the nodes that a search may return, by number: those with a live vector */
        public Bits liveNodes()
        {
            return live;
        }

        /** Calls back with the position of each vector that a search has to score itself. The graph can have it too. */
        public void forEachQueued(IntConsumer consumer)
        {
            for (int position : contents.queued)
            {
                if (live.get(position))
                    consumer.accept(position);
            }
        }
    }

    final FileSet files;
    final Parts parts;
    private final LiveBits[] live;
    private final List<SegmentView> segments;
    private final List<RecentView> recents;
    private final AtomicInteger references = new AtomicInteger(1);

    /**
     * @param files that have the parts, acquired for the view: it releases them
     * @param live by part, the segments first
     */
    VectorView(FileSet files, Parts parts, LiveBits[] live)
    {
        this.files = files;
        this.parts = parts;
        this.live = live;
        List<SegmentView> segments = new ArrayList<>(parts.segments.size());
        for (int i = 0; i < parts.segments.size(); i++)
            segments.add(new SegmentView(parts.segments.get(i), live[i]));
        List<RecentView> recents = new ArrayList<>(parts.recents.size());
        for (int i = 0; i < parts.recents.size(); i++)
        {
            RecentGraph graph = parts.recents.get(i);
            // the maker of the view has a reference, or the view before
            if (!graph.tryAcquire())
                throw new IllegalStateException("The recent graph of " + graph.log().path() + " is closed");
            recents.add(new RecentView(graph, live[segments.size() + i]));
        }
        this.segments = Collections.unmodifiableList(segments);
        this.recents = Collections.unmodifiableList(recents);
    }

    /** @return whether the view can be used until {@link #release}; {@code false} once the last reference is gone */
    public boolean tryAcquire()
    {
        int current = references.get();
        while (current > 0)
        {
            if (references.compareAndSet(current, current + 1))
                return true;
            current = references.get();
        }
        return false;
    }

    public void release()
    {
        int left = references.decrementAndGet();
        if (left < 0)
            throw new IllegalStateException("A view of a vector store was released more often than acquired");
        if (left > 0)
            return;
        for (RecentGraph graph : parts.recents)
            graph.release();
        files.release();
    }

    public List<SegmentView> segments()
    {
        return segments;
    }

    public List<RecentView> recents()
    {
        return recents;
    }

    LiveBits live(int part)
    {
        return live[part];
    }

    /** @return the bits by part, to make the next version of */
    LiveBits[] copyOfLive()
    {
        return live.clone();
    }

    public boolean isLive(long id)
    {
        long place = parts.find(id);
        return place >= 0 && live[Parts.part(place)].get(Parts.position(place));
    }

    /** Calls the consumer with the id of each live vector, in no order. */
    public void forEachLive(LongConsumer ids)
    {
        for (SegmentView segment : segments)
            segment.live.forEach(ordinal -> ids.accept(segment.segment.ids().get(ordinal)));
        for (RecentView recent : recents)
        {
            recent.live.forEach(position -> {
                if (!recent.graph.isLost(position))
                    ids.accept(recent.graph.id(position));
            });
        }
    }

    public long liveVectors()
    {
        long count = 0;
        for (LiveBits bits : live)
            count += bits.count();
        return count;
    }

    /** @return the vectors that the store has, live or not */
    public long storedVectors()
    {
        long count = 0;
        for (SegmentView segment : segments)
            count += segment.segment.size();
        for (RecentView recent : recents)
            count += recent.size();
        return count;
    }

    /** @return the heap of this version of the live set */
    public long liveBytes()
    {
        long bytes = 0;
        for (LiveBits bits : live)
            bytes += bits.bytes();
        return bytes;
    }

    boolean hasBulkLogs()
    {
        for (VectorLog log : files.logs())
        {
            if (log.kind() == VectorLog.Kind.BULK)
                return true;
        }
        return false;
    }
}
