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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * The answer of a replica to a {@link SortRequest}: positions, not rows. Those in place are candidates of the index, as
 * it was at its last refresh: the row can have changed or be deleted, or not match. The coordinator reads each row.
 */
final class SortAnswer
{
    static final Serializer serializer = new Serializer();

    /** In the order of the sort. */
    final List<Entry> entries;
    /**
     * Every document that the index has up to this position was searched, and there may be more after it; null when
     * there is none left.
     */
    @Nullable
    final SortPosition bound;
    /** The tokens of the request that no shard has, which were not searched. */
    final TokenIntervals notIndexed;

    SortAnswer(List<Entry> entries, @Nullable SortPosition bound, TokenIntervals notIndexed)
    {
        this.entries = Collections.unmodifiableList(entries);
        this.bound = bound;
        this.notIndexed = notIndexed;
    }

    static final class Entry
    {
        final SortPosition position;
        /**
         * The index does not have the document at this position, so the entry does not depend on the bound of its
         * answer, and can be after it.
         */
        final boolean isOutOfPlace;

        Entry(SortPosition position, boolean isOutOfPlace)
        {
            this.position = position;
            this.isOutOfPlace = isOutOfPlace;
        }
    }

    static final class Serializer implements IVersionedSerializer<SortAnswer>
    {
        private Serializer()
        {
        }

        @Override
        public void serialize(SortAnswer answer, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(SortMessages.VERSION);
            out.writeUnsignedVInt32(answer.entries.size());
            for (Entry entry : answer.entries)
            {
                out.writeBoolean(entry.isOutOfPlace);
                SortMessages.writePosition(entry.position, out);
            }
            SortMessages.writePosition(answer.bound, out);
            SortMessages.writeTokens(answer.notIndexed, out);
        }

        @Override
        public SortAnswer deserialize(DataInputPlus in, int version) throws IOException
        {
            SortMessages.checkVersion(in.readByte());
            int size = in.readUnsignedVInt32();
            List<Entry> entries = new ArrayList<>();
            for (int i = 0; i < size; i++)
            {
                boolean isOutOfPlace = in.readBoolean();
                entries.add(new Entry(SortMessages.readPosition(in), isOutOfPlace));
            }
            SortPosition bound = SortMessages.readPosition(in);
            return new SortAnswer(entries, bound, SortMessages.readTokens(in));
        }

        @Override
        public long serializedSize(SortAnswer answer, int version)
        {
            long size = 1 + TypeSizes.sizeofUnsignedVInt(answer.entries.size());
            for (Entry entry : answer.entries)
                size += TypeSizes.BOOL_SIZE + SortMessages.positionSize(entry.position);
            return size + SortMessages.positionSize(answer.bound) + SortMessages.tokensSize(answer.notIndexed);
        }
    }
}
