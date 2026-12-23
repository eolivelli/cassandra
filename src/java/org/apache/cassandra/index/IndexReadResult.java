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

import java.util.List;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * What a replica reports about its answer to a read with an {@link IndexReadRequest}.
 */
public final class IndexReadResult
{
    /**
     * The token up to which, inclusive, the answer has all the matching rows, or {@code null} if the replica completed
     * its ranges.
     */
    @Nullable
    public final Token stopPosition;

    /** The parts of the ranges that the index of the replica does not cover. */
    public final List<Range<Token>> notIndexed;

    /** The parts of the ranges for which the index of the replica may lack rows. */
    public final List<Range<Token>> incomplete;

    /** The time that the request waited on the replica before it ran, in milliseconds. */
    public final long queuedMillis;

    public IndexReadResult(@Nullable Token stopPosition,
                           List<Range<Token>> notIndexed,
                           List<Range<Token>> incomplete,
                           long queuedMillis)
    {
        this.stopPosition = stopPosition;
        this.notIndexed = ImmutableList.copyOf(notIndexed);
        this.incomplete = ImmutableList.copyOf(incomplete);
        this.queuedMillis = queuedMillis;
    }
}
