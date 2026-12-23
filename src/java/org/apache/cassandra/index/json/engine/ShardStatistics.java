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

/**
 * The size of a shard at one moment. The numbers are read one after the other while the shard may change, so they need
 * not agree with each other exactly.
 * <p>
 * The segments, their size and the backlog include what {@link ShardEngine#apply} has written before it returned,
 * although no reader sees it before the next refresh.
 */
public final class ShardStatistics
{
    private final long liveDocuments;
    private final long tombstones;
    private final long removedDocuments;
    private final long heldDocuments;
    private final long documentLimit;
    private final long segments;
    private final long diskBytes;
    private final long backlogSegments;
    private final long backlogBytes;
    private final long readerStateBytes;
    private final long liveDocsBytes;
    private final long bufferedBytes;

    private ShardStatistics(Builder builder)
    {
        this.liveDocuments = builder.liveDocuments;
        this.tombstones = builder.tombstones;
        this.removedDocuments = builder.removedDocuments;
        this.heldDocuments = builder.heldDocuments;
        this.documentLimit = builder.documentLimit;
        this.segments = builder.segments;
        this.diskBytes = builder.diskBytes;
        this.backlogSegments = builder.backlogSegments;
        this.backlogBytes = builder.backlogBytes;
        this.readerStateBytes = builder.readerStateBytes;
        this.liveDocsBytes = builder.liveDocsBytes;
        this.bufferedBytes = builder.bufferedBytes;
    }

    /**
     * @return the documents in the view of the last refresh, without the tombstones
     */
    public long liveDocuments()
    {
        return liveDocuments;
    }

    /**
     * @return the tombstones in the view of the last refresh
     */
    public long tombstones()
    {
        return tombstones;
    }

    /**
     * @return the replaced and removed documents that still take space in the segments, as of the last refresh
     */
    public long removedDocuments()
    {
        return removedDocuments;
    }

    /**
     * @return what counts against {@link #documentLimit}: every document in the segments, removed ones included, and
     * those not written to a segment yet
     */
    public long heldDocuments()
    {
        return heldDocuments;
    }

    /**
     * @return the largest number of documents that a shard can hold
     */
    public long documentLimit()
    {
        return documentLimit;
    }

    /**
     * @return the segments of the shard
     */
    public long segments()
    {
        return segments;
    }

    /**
     * @return the size of the segments
     */
    public long diskBytes()
    {
        return diskBytes;
    }

    /**
     * @return the merge backlog: of the segments that a merge can still reduce, those of at most half of
     * {@link EngineSettings#maxSegmentBytes}, the ones beyond what the merge policy allows for their bytes. A fully
     * merged shard has none, whatever the size of its refreshes.
     */
    public long backlogSegments()
    {
        return backlogSegments;
    }

    /**
     * @return the size of the segments of {@link #backlogSegments}, counted as the smallest ones
     */
    public long backlogBytes()
    {
        return backlogBytes;
    }

    /**
     * @return an estimate of the heap that the open segments take for reading, without {@link #liveDocsBytes}
     */
    public long readerStateBytes()
    {
        return readerStateBytes;
    }

    /**
     * @return the heap of the bitsets that tell which documents of the segments are removed, and of the positions of
     * the tombstones that the merges keep
     */
    public long liveDocsBytes()
    {
        return liveDocsBytes;
    }

    /**
     * @return the heap taken by the changes that are not written to a segment yet
     */
    public long bufferedBytes()
    {
        return bufferedBytes;
    }

    public static final class Builder
    {
        private long liveDocuments;
        private long tombstones;
        private long removedDocuments;
        private long heldDocuments;
        private long documentLimit;
        private long segments;
        private long diskBytes;
        private long backlogSegments;
        private long backlogBytes;
        private long readerStateBytes;
        private long liveDocsBytes;
        private long bufferedBytes;

        public Builder liveDocuments(long liveDocuments)
        {
            this.liveDocuments = liveDocuments;
            return this;
        }

        public Builder tombstones(long tombstones)
        {
            this.tombstones = tombstones;
            return this;
        }

        public Builder removedDocuments(long removedDocuments)
        {
            this.removedDocuments = removedDocuments;
            return this;
        }

        public Builder heldDocuments(long heldDocuments)
        {
            this.heldDocuments = heldDocuments;
            return this;
        }

        public Builder documentLimit(long documentLimit)
        {
            this.documentLimit = documentLimit;
            return this;
        }

        public Builder segments(long segments)
        {
            this.segments = segments;
            return this;
        }

        public Builder diskBytes(long diskBytes)
        {
            this.diskBytes = diskBytes;
            return this;
        }

        public Builder backlogSegments(long backlogSegments)
        {
            this.backlogSegments = backlogSegments;
            return this;
        }

        public Builder backlogBytes(long backlogBytes)
        {
            this.backlogBytes = backlogBytes;
            return this;
        }

        public Builder readerStateBytes(long readerStateBytes)
        {
            this.readerStateBytes = readerStateBytes;
            return this;
        }

        public Builder liveDocsBytes(long liveDocsBytes)
        {
            this.liveDocsBytes = liveDocsBytes;
            return this;
        }

        public Builder bufferedBytes(long bufferedBytes)
        {
            this.bufferedBytes = bufferedBytes;
            return this;
        }

        public ShardStatistics build()
        {
            return new ShardStatistics(this);
        }
    }
}
