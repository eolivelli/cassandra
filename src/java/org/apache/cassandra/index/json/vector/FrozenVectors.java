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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.function.BooleanSupplier;

import io.github.jbellis.jvector.graph.disk.OrdinalMapper;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;

/**
 * The vectors of a recent graph that a segment gets, in the order of their ids, which is nearly that of their arrival.
 */
final class FrozenVectors implements VectorSource, OrdinalMapper
{
    private final RecentGraph graph;
    private final BooleanSupplier isStopped;
    /** By ordinal. */
    private final int[] positions;
    /** By position, {@link #OMITTED} for those left out. */
    private final int[] ordinals;

    /**
     * @param leftOut positions
     * @param isStopped whether the writer of the segment is to give up; asked for each vector that it reads
     */
    FrozenVectors(RecentGraph graph, BitSet leftOut, BooleanSupplier isStopped)
    {
        this.graph = graph;
        this.isStopped = isStopped;
        int size = graph.size();
        int kept = size - leftOut.cardinality();
        // sorted as pairs without an object for each: the ids are distinct
        long[] ids = new long[kept];
        int next = 0;
        for (int position = 0; position < size; position++)
        {
            if (!leftOut.get(position))
                ids[next++] = graph.id(position);
        }
        Arrays.sort(ids);
        positions = new int[kept];
        ordinals = new int[size];
        Arrays.fill(ordinals, OMITTED);
        for (int ordinal = 0; ordinal < kept; ordinal++)
        {
            positions[ordinal] = graph.find(ids[ordinal]);
            ordinals[positions[ordinal]] = ordinal;
        }
    }

    /** @return the bits of the segment for those of the recent graph */
    LiveBits bitsOf(LiveBits live)
    {
        return update(LiveBits.NONE, LiveBits.NONE, live);
    }

    /**
     * @param bits of the segment, for the bits {@code from} of the recent graph
     * @return the bits of the segment for the bits {@code to}
     */
    LiveBits update(LiveBits bits, LiveBits from, LiveBits to)
    {
        LiveBits.Change change = bits.change();
        to.forEachChange(from, position -> {
            int ordinal = ordinals[position];
            if (ordinal == OMITTED)
                return;
            if (to.get(position))
                change.set(ordinal);
            else
                change.clear(ordinal);
        });
        return change.done();
    }

    @Override
    public int size()
    {
        return positions.length;
    }

    @Override
    public long id(int ordinal)
    {
        return graph.id(positions[ordinal]);
    }

    @Override
    public long token(int ordinal)
    {
        return graph.token(positions[ordinal]);
    }

    @Override
    public Bytes key(int ordinal)
    {
        return graph.key(positions[ordinal]);
    }

    @Override
    public ByteBuffer stored(int ordinal) throws IOException
    {
        if (isStopped.getAsBoolean())
            throw new OperationStoppedException();
        return graph.stored(positions[ordinal]);
    }

    @Override
    public boolean areUnitLength()
    {
        for (int position : positions)
        {
            if (!graph.isUnitLength(position))
                return false;
        }
        return true;
    }

    @Override
    public int maxOrdinal()
    {
        return positions.length - 1;
    }

    @Override
    public int oldToNew(int position)
    {
        return ordinals[position];
    }

    @Override
    public int newToOld(int ordinal)
    {
        return positions[ordinal];
    }
}
