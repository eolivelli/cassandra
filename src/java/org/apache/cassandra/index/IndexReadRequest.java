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

import java.io.IOException;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.TrackedDataInputPlus;

import static org.apache.cassandra.db.TypeSizes.sizeof;
import static org.apache.cassandra.db.TypeSizes.sizeofUnsignedVInt;

/**
 * What the coordinator of an index read asks of one replica, beside the {@link org.apache.cassandra.db.ReadCommand}:
 * how much to return before it stops and reports where, in an {@link IndexReadResult}. Sent only for the query plans
 * that {@linkplain Index.QueryPlan#usesStopPositions() use stop positions}.
 */
public final class IndexReadRequest
{
    /** The most bytes of the serialized value: version, length, and the three fields at their largest. */
    public static final int MAX_SERIALIZED_SIZE = sizeof(IndexReadParamSerializer.VERSION)
                                                  + sizeofUnsignedVInt(3 * sizeofUnsignedVInt(Long.MAX_VALUE))
                                                  + sizeofUnsignedVInt(Integer.MAX_VALUE)
                                                  + 2 * sizeofUnsignedVInt(Long.MAX_VALUE);

    /** Serializes the value of the message parameter: its row limit, byte limit and elapsed time, as unsigned vints. */
    public static final IVersionedSerializer<IndexReadRequest> serializer = new IndexReadParamSerializer<>()
    {
        @Override
        long fieldsSize(IndexReadRequest request, int version)
        {
            return sizeofUnsignedVInt(request.rowLimit)
                   + sizeofUnsignedVInt(request.byteLimit)
                   + sizeofUnsignedVInt(request.elapsedMillis);
        }

        @Override
        void serializeFields(IndexReadRequest request, DataOutputPlus out, int version) throws IOException
        {
            out.writeUnsignedVInt((long) request.rowLimit);
            out.writeUnsignedVInt(request.byteLimit);
            out.writeUnsignedVInt(request.elapsedMillis);
        }

        @Override
        IndexReadRequest deserializeFields(TrackedDataInputPlus in, long length, int version)
        throws IOException, MalformedException
        {
            long rowLimit = in.readUnsignedVInt();
            long byteLimit = in.readUnsignedVInt();
            long elapsedMillis = in.readUnsignedVInt();
            if (rowLimit < 0 || rowLimit > Integer.MAX_VALUE)
                throw new MalformedException("Row limit of an index read above " + Integer.MAX_VALUE + ": " +
                                             Long.toUnsignedString(rowLimit));
            if (byteLimit < 0 || elapsedMillis < 0)
                throw new MalformedException("Byte limit or elapsed time of an index read above " + Long.MAX_VALUE);
            return new IndexReadRequest((int) rowLimit, byteLimit, elapsedMillis);
        }

        @Override
        IndexReadRequest malformed(String reason)
        {
            return new IndexReadRequest(reason);
        }

        @Override
        boolean isMalformed(IndexReadRequest request)
        {
            return request.malformedReason != null;
        }
    };

    /** The number of rows after which the replica stops. */
    public final int rowLimit;

    /**
     * The size of the rows after which the replica stops, in bytes: the sum of their
     * {@link org.apache.cassandra.db.rows.Row#dataSize()}. The coordinator measures the rows it holds in the same way.
     */
    public final long byteLimit;

    /** The time since the start of the query on the coordinator, when the request was sent. */
    public final long elapsedMillis;

    /** Why the value received could not be read, or {@code null} for a request that can be used. */
    @Nullable
    private final String malformedReason;

    public IndexReadRequest(int rowLimit, long byteLimit, long elapsedMillis)
    {
        Preconditions.checkArgument(rowLimit >= 0 && byteLimit >= 0 && elapsedMillis >= 0,
                                    "Negative limit or elapsed time of an index read: %s, %s, %s",
                                    rowLimit, byteLimit, elapsedMillis);
        this.rowLimit = rowLimit;
        this.byteLimit = byteLimit;
        this.elapsedMillis = elapsedMillis;
        this.malformedReason = null;
    }

    private IndexReadRequest(String malformedReason)
    {
        this.rowLimit = 0;
        this.byteLimit = 0;
        this.elapsedMillis = 0;
        this.malformedReason = malformedReason;
    }

    /**
     * @return true if the value received could not be read: the read that carries it fails
     */
    public boolean isMalformed()
    {
        return malformedReason != null;
    }

    /**
     * @return why the value received could not be read, or {@code null} if it was read
     */
    @Nullable
    public String malformedReason()
    {
        return malformedReason;
    }
}
