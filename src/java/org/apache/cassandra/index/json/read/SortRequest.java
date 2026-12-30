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

package org.apache.cassandra.index.json.read;

import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;

/**
 * What a coordinator asks of a replica for a sorted query: the first entries of some token ranges. The search of a
 * replica takes several requests when an answer is not enough, each {@link #continueAfter} the one before.
 */
final class SortRequest
{
    static final Serializer serializer = new Serializer();

    /** What the replica answers. Written by its ordinal. */
    enum Kind
    {
        /** The entries of a sort, by paths or by score as the expression says. */
        SORT,
        /** The number of rows that match, up to the maximum of the expression. */
        COUNT
    }

    /** Of this request alone, to cancel it: not used again for a continuation. */
    final TimeUUID id;
    final TableId table;
    final Kind kind;
    /** The value of the expression as the replicas get it in a read. */
    final ByteBuffer expression;
    /** In a continuation, without those that the first answer {@link SortAnswer#excluded excluded}. */
    final TokenIntervals tokens;
    /** Only the rows whose position is after it are wanted, null for all. */
    @Nullable
    final SortPosition pageStart;
    /**
     * The bound of the last answer, null in the first request. Only the documents that the index has after it are
     * searched. The rows of those that the index cannot sort are read again, so an entry out of place that is after it
     * comes again. In a sort by score, whose scores can change between two requests, it only tells that the request
     * continues another: the search starts again from the first entry, for more of them.
     */
    @Nullable
    final SortPosition continueAfter;
    final int maxEntries;
    final long maxBytes;
    /**
     * Whether the ranges whose index may lack a few rows are searched; false to leave them out and report them. The
     * answer lists them in both cases.
     */
    final boolean acceptIncomplete;
    final long nowInSec;
    /**
     * Since the statement started, for a query that waits for a refresh: the replica takes it off its own clock, so no
     * clock is compared between nodes.
     */
    final long elapsedNanos;
    /** Whether a count may wait until others of the node have ended, rather than be refused at once. */
    final boolean mayWait;

    SortRequest(TimeUUID id,
                TableId table,
                ByteBuffer expression,
                TokenIntervals tokens,
                @Nullable SortPosition pageStart,
                @Nullable SortPosition continueAfter,
                int maxEntries,
                long maxBytes,
                boolean acceptIncomplete,
                long nowInSec,
                long elapsedNanos)
    {
        this(id, table, Kind.SORT, expression, tokens, pageStart, continueAfter, maxEntries, maxBytes,
             acceptIncomplete, nowInSec, elapsedNanos, true);
        Preconditions.checkArgument(maxEntries > 0, "A request for %s entries", maxEntries);
        Preconditions.checkArgument(maxBytes > 0, "A request for %s bytes", maxBytes);
    }

    static SortRequest count(TimeUUID id,
                             TableId table,
                             ByteBuffer expression,
                             TokenIntervals tokens,
                             boolean acceptIncomplete,
                             long nowInSec,
                             long elapsedNanos,
                             boolean mayWait)
    {
        return new SortRequest(id, table, Kind.COUNT, expression, tokens, null, null, 0, 0, acceptIncomplete, nowInSec,
                               elapsedNanos, mayWait);
    }

    private SortRequest(TimeUUID id,
                        TableId table,
                        Kind kind,
                        ByteBuffer expression,
                        TokenIntervals tokens,
                        @Nullable SortPosition pageStart,
                        @Nullable SortPosition continueAfter,
                        int maxEntries,
                        long maxBytes,
                        boolean acceptIncomplete,
                        long nowInSec,
                        long elapsedNanos,
                        boolean mayWait)
    {
        Preconditions.checkArgument(elapsedNanos >= 0, "A request sent %s ns after its statement", elapsedNanos);
        this.id = id;
        this.table = table;
        this.kind = kind;
        this.expression = expression;
        this.tokens = tokens;
        this.pageStart = pageStart;
        this.continueAfter = continueAfter;
        this.maxEntries = maxEntries;
        this.maxBytes = maxBytes;
        this.acceptIncomplete = acceptIncomplete;
        this.nowInSec = nowInSec;
        this.elapsedNanos = elapsedNanos;
        this.mayWait = mayWait;
    }

    static final class Serializer implements IVersionedSerializer<SortRequest>
    {
        private static final Kind[] KINDS = Kind.values();

        private Serializer()
        {
        }

        @Override
        public void serialize(SortRequest request, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(SortMessages.VERSION);
            request.id.serialize(out);
            request.table.serialize(out);
            out.writeByte(request.kind.ordinal());
            ByteBufferUtil.writeWithVIntLength(request.expression, out);
            SortMessages.writeTokens(request.tokens, out);
            SortMessages.writePosition(request.pageStart, out);
            SortMessages.writePosition(request.continueAfter, out);
            out.writeUnsignedVInt32(request.maxEntries);
            out.writeUnsignedVInt(request.maxBytes);
            out.writeBoolean(request.acceptIncomplete);
            out.writeUnsignedVInt(request.nowInSec);
            out.writeUnsignedVInt(request.elapsedNanos);
            out.writeBoolean(request.mayWait);
        }

        @Override
        public SortRequest deserialize(DataInputPlus in, int version) throws IOException
        {
            SortMessages.checkVersion(in.readByte());
            return new SortRequest(TimeUUID.deserialize(in),
                                   TableId.deserialize(in),
                                   SortMessages.readEnum(in, KINDS),
                                   ByteBuffer.wrap(SortMessages.readBytes(in, SortMessages.maxBytes())),
                                   SortMessages.readTokens(in),
                                   SortMessages.readPosition(in),
                                   SortMessages.readPosition(in),
                                   in.readUnsignedVInt32(),
                                   in.readUnsignedVInt(),
                                   in.readBoolean(),
                                   in.readUnsignedVInt(),
                                   in.readUnsignedVInt(),
                                   in.readBoolean());
        }

        @Override
        public long serializedSize(SortRequest request, int version)
        {
            return 1
                   + TimeUUID.Serializer.instance.serializedSize(request.id, version)
                   + request.table.serializedSize()
                   + 1
                   + ByteBufferUtil.serializedSizeWithVIntLength(request.expression)
                   + SortMessages.tokensSize(request.tokens)
                   + SortMessages.positionSize(request.pageStart)
                   + SortMessages.positionSize(request.continueAfter)
                   + TypeSizes.sizeofUnsignedVInt(request.maxEntries)
                   + TypeSizes.sizeofUnsignedVInt(request.maxBytes)
                   + TypeSizes.BOOL_SIZE
                   + TypeSizes.sizeofUnsignedVInt(request.nowInSec)
                   + TypeSizes.sizeofUnsignedVInt(request.elapsedNanos)
                   + TypeSizes.BOOL_SIZE;
        }
    }
}
