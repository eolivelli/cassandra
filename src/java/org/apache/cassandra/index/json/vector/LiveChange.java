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
import java.util.List;

import org.agrona.collections.LongArrayList;

import org.apache.cassandra.index.json.engine.TokenIntervals;

/**
 * What one event changes in the live set of a store, by id. It is applied in this order: the vectors of the deleted
 * ranges lose their bits, then the ids to clear, and then the ids to set get theirs. An id that the store does not have
 * changes nothing.
 */
public final class LiveChange
{
    /** Tokens whose documents were deleted. A vector that came after it, with a higher id, is not one of theirs. */
    static final class DeletedRange
    {
        final TokenIntervals tokens;
        final long highestId;

        DeletedRange(TokenIntervals tokens, long highestId)
        {
            this.tokens = tokens;
            this.highestId = highestId;
        }

        boolean covers(long id, long token)
        {
            return Long.compareUnsigned(id, highestId) <= 0 && tokens.contains(token);
        }
    }

    final List<DeletedRange> deleted = new ArrayList<>();
    final LongArrayList cleared = new LongArrayList();
    final LongArrayList set = new LongArrayList();

    /** @param highestId the highest id allocated when the documents were deleted */
    public LiveChange delete(TokenIntervals tokens, long highestId)
    {
        deleted.add(new DeletedRange(tokens, highestId));
        return this;
    }

    public LiveChange clear(long id)
    {
        cleared.addLong(id);
        return this;
    }

    public LiveChange set(long id)
    {
        set.addLong(id);
        return this;
    }
}
