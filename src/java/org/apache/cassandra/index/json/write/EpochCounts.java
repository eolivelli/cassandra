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

package org.apache.cassandra.index.json.write;

import java.util.Arrays;

/**
 * The entries of a queue by epoch, for the epochs above 0: an entry of epoch 0 belongs to no memtable, and no flush
 * waits for it. A queue holds the entries of a few memtables at a time, so the epochs are kept in a small array,
 * without an allocation per entry. Not thread-safe.
 */
final class EpochCounts
{
    private long[] epochs = new long[4];
    private int[] counts = new int[4];
    private int size;

    void add(long epoch)
    {
        if (epoch == 0)
            return;
        int index = indexOf(epoch);
        if (index >= 0)
        {
            counts[index]++;
            return;
        }
        if (size == epochs.length)
        {
            epochs = Arrays.copyOf(epochs, size * 2);
            counts = Arrays.copyOf(counts, size * 2);
        }
        epochs[size] = epoch;
        counts[size] = 1;
        size++;
    }

    /**
     * @return false when no entry of the epoch is counted, which changes nothing
     */
    boolean remove(long epoch)
    {
        if (epoch == 0)
            return true;
        int index = indexOf(epoch);
        if (index < 0)
            return false;
        if (--counts[index] > 0)
            return true;
        size--;
        epochs[index] = epochs[size];
        counts[index] = counts[size];
        return true;
    }

    /**
     * @return whether an entry of an epoch above 0 and up to this one is counted
     */
    boolean anyUpTo(long epoch)
    {
        for (int i = 0; i < size; i++)
        {
            if (epochs[i] <= epoch)
                return true;
        }
        return false;
    }

    /** @return the epochs that are counted */
    long[] epochs()
    {
        return Arrays.copyOf(epochs, size);
    }

    /** @return the entries of the epoch */
    int count(long epoch)
    {
        int index = indexOf(epoch);
        return index < 0 ? 0 : counts[index];
    }

    private int indexOf(long epoch)
    {
        for (int i = 0; i < size; i++)
        {
            if (epochs[i] == epoch)
                return i;
        }
        return -1;
    }
}
