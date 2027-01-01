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
import java.util.Arrays;

import org.agrona.collections.IntArrayList;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * Some ordinals of a segment, few of them as a rule. Immutable.
 */
final class OrdinalSet
{
    static final OrdinalSet EMPTY = new OrdinalSet(new int[0]);

    /** Ascending. */
    private final int[] ordinals;

    private OrdinalSet(int[] ordinals)
    {
        this.ordinals = ordinals;
    }

    /** @param ordinals in any order, also more than once */
    static OrdinalSet of(int... ordinals)
    {
        if (ordinals.length == 0)
            return EMPTY;
        int[] sorted = ordinals.clone();
        Arrays.sort(sorted);
        int size = 1;
        for (int i = 1; i < sorted.length; i++)
        {
            if (sorted[i] != sorted[i - 1])
                sorted[size++] = sorted[i];
        }
        return new OrdinalSet(Arrays.copyOf(sorted, size));
    }

    OrdinalSet with(OrdinalSet others)
    {
        if (containsAll(others))
            return this;
        int[] all = new int[ordinals.length + others.ordinals.length];
        int size = 0;
        int i = 0;
        int j = 0;
        while (i < ordinals.length || j < others.ordinals.length)
        {
            int next = j == others.ordinals.length || i < ordinals.length && ordinals[i] <= others.ordinals[j]
                       ? ordinals[i]
                       : others.ordinals[j];
            if (i < ordinals.length && ordinals[i] == next)
                i++;
            if (j < others.ordinals.length && others.ordinals[j] == next)
                j++;
            all[size++] = next;
        }
        return new OrdinalSet(Arrays.copyOf(all, size));
    }

    int size()
    {
        return ordinals.length;
    }

    boolean isEmpty()
    {
        return ordinals.length == 0;
    }

    /** @return the ordinal at a place of the ascending order */
    int get(int index)
    {
        return ordinals[index];
    }

    boolean contains(int ordinal)
    {
        return ordinals.length > 0 && Arrays.binarySearch(ordinals, ordinal) >= 0;
    }

    boolean containsAll(OrdinalSet others)
    {
        int i = 0;
        for (int other : others.ordinals)
        {
            while (i < ordinals.length && ordinals[i] < other)
                i++;
            if (i == ordinals.length || ordinals[i] != other)
                return false;
        }
        return true;
    }

    /** Writes the number of the ordinals, and the distance of each from the one before. */
    void write(DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(ordinals.length);
        int last = 0;
        for (int ordinal : ordinals)
        {
            out.writeUnsignedVInt32(ordinal - last);
            last = ordinal;
        }
    }

    /** @param size of the segment */
    static OrdinalSet read(DataInputPlus in, int size) throws IOException
    {
        int count = in.readUnsignedVInt32();
        // not allocated at once: the number can be damaged
        IntArrayList ordinals = new IntArrayList();
        long last = 0;
        for (int i = 0; i < count; i++)
        {
            int distance = in.readUnsignedVInt32();
            last += distance;
            if (last < 0 || last >= size || i > 0 && distance <= 0)
                throw new CorruptVectorFileException("A list of ordinals has " + last + " of " + size + " vectors");
            ordinals.addInt((int) last);
        }
        return ordinals.isEmpty() ? EMPTY : new OrdinalSet(ordinals.toIntArray());
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof OrdinalSet && Arrays.equals(ordinals, ((OrdinalSet) other).ordinals);
    }

    @Override
    public int hashCode()
    {
        return Arrays.hashCode(ordinals);
    }

    @Override
    public String toString()
    {
        return Arrays.toString(ordinals);
    }
}
