/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.utils;

import java.util.Arrays;
import java.util.Iterator;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentSkipListMap;
import javax.annotation.Nullable;

import com.google.common.collect.Iterators;

import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.utils.ObjectSizes;

/**
 * A sorted set of {@link PrimaryKey}s.
 *
 * The primary keys are sorted first by token, then by partition key value, and then by clustering.
 */
public class PrimaryKeys implements Iterable<MemoryIndex.PkWithFrequency>
{
    private static final long EMPTY_SIZE = ObjectSizes.measure(new PrimaryKeys());

    // from https://github.com/gaul/java-collection-overhead
    private static final long MAP_ENTRY_OVERHEAD = 40 + Integer.BYTES;

    private final ConcurrentSkipListMap<PrimaryKey, Integer> keys = new ConcurrentSkipListMap<>();

    /**
     * For ordinal-carrying indexes (values(col).field targets over non-frozen collections of frozen UDT elements,
     * nested-data stage N3.2) the sorted set of element ordinals of each key, lazily created on the first
     * ordinal-bearing addition. {@code null} for all other indexes. Reads and writes go through the concurrent
     * map's atomic merge, mirroring the frequency map above.
     */
    @Nullable
    private volatile ConcurrentSkipListMap<PrimaryKey, int[]> ordinals;

    /**
     * Adds the specified {@link PrimaryKey} incrementing its frequency.
     *
     * @param key a primary key
     * @return the bytes allocated for the key (0 if it already existed in the set)
     */
    public long addAndIncrementFrequency(PrimaryKey key)
    {
        return keys.compute(key, (k, v) -> v == null ? 1 : v + 1) == 1 ? MAP_ENTRY_OVERHEAD : 0;
    }

    /**
     * Adds the specified {@link PrimaryKey} resetting its frequency to 1.
     *
     * @param key a primary key
     * @return the bytes allocated for the key (0 if it already existed in the set)
     */
    public long addAndResetFrequency(PrimaryKey key)
    {
        Object prev = keys.put(key, 1);
        return prev == null ? MAP_ENTRY_OVERHEAD : 0;
    }

    /**
     * Adds the specified {@link PrimaryKey} with the given element ordinal, merging the ordinal into the key's
     * sorted ordinal set (nested-data stage N3.2). Frequencies are not tracked for ordinal-carrying indexes
     * (their targets are never analyzed), so the key's frequency is pinned to 1.
     *
     * @return the bytes allocated for the key and its ordinal entry (approximate)
     */
    public long addWithOrdinal(PrimaryKey key, int ordinal)
    {
        long allocated = addAndResetFrequency(key);
        ConcurrentSkipListMap<PrimaryKey, int[]> ordinals = ordinalsMap();
        // approximate: one map entry when the mapping is created, one int slot when the ordinal is new,
        // nothing on a duplicate addition (mergeOrdinal signals the no-op by returning the existing array)
        long[] delta = new long[1];
        ordinals.compute(key, (k, existing) -> {
            if (existing == null)
            {
                delta[0] = MAP_ENTRY_OVERHEAD;
                return new int[]{ ordinal };
            }
            int[] merged = mergeOrdinal(existing, new int[]{ ordinal });
            delta[0] = merged == existing ? 0 : Integer.BYTES;
            return merged;
        });
        return allocated + delta[0];
    }

    /**
     * Removes the given element ordinal from the specified {@link PrimaryKey}, removing the key entirely when its
     * ordinal set becomes empty (nested-data stage N3.2). Removing an ordinal that was never added is a no-op and
     * releases nothing ({@code removeOrdinal} signals it by returning the existing array).
     *
     * @return the bytes released (approximate, negative or zero)
     */
    public long removeWithOrdinal(PrimaryKey key, int ordinal)
    {
        ConcurrentSkipListMap<PrimaryKey, int[]> ordinals = this.ordinals;
        if (ordinals == null)
            return remove(key);

        long[] delta = new long[1];
        int[] remaining = ordinals.computeIfPresent(key, (k, existing) -> {
            int[] shrunk = removeOrdinal(existing, ordinal);
            if (shrunk == existing)
                delta[0] = 0;                   // absent ordinal: nothing was allocated for it, release nothing
            else if (shrunk == null)
                delta[0] = -MAP_ENTRY_OVERHEAD; // last ordinal: the mapping is removed, mirroring its creation
            else
                delta[0] = -Integer.BYTES;
            return shrunk;
        });
        if (remaining == null)
        {
            // ordinal set exhausted (or never present, delta 0): the key no longer has any matching element
            // for this term
            return delta[0] + remove(key);
        }
        return delta[0];
    }

    /**
     * @return the sorted element ordinals recorded for the given key, or {@code null} when this set carries no
     * ordinals (non ordinal-carrying indexes, see {@link #addWithOrdinal}).
     */
    @Nullable
    public int[] ordinalsFor(PrimaryKey key)
    {
        ConcurrentSkipListMap<PrimaryKey, int[]> ordinals = this.ordinals;
        return ordinals == null ? null : ordinals.get(key);
    }

    private ConcurrentSkipListMap<PrimaryKey, int[]> ordinalsMap()
    {
        ConcurrentSkipListMap<PrimaryKey, int[]> map = ordinals;
        if (map == null)
        {
            // Writers are synchronized by the memtable index (TrieMemoryIndex methods are synchronized), so
            // plain lazy initialization of the volatile field is safe.
            map = new ConcurrentSkipListMap<>();
            ordinals = map;
        }
        return map;
    }

    private static int[] mergeOrdinal(int[] existing, int[] addition)
    {
        assert addition.length == 1;
        int ordinal = addition[0];
        int idx = Arrays.binarySearch(existing, ordinal);
        if (idx >= 0)
            return existing;
        idx = -idx - 1;
        int[] merged = new int[existing.length + 1];
        System.arraycopy(existing, 0, merged, 0, idx);
        merged[idx] = ordinal;
        System.arraycopy(existing, idx, merged, idx + 1, existing.length - idx);
        return merged;
    }

    @Nullable
    private static int[] removeOrdinal(int[] existing, int ordinal)
    {
        int idx = Arrays.binarySearch(existing, ordinal);
        if (idx < 0)
            return existing;
        if (existing.length == 1)
            return null; // computeIfPresent removes the mapping
        int[] shrunk = new int[existing.length - 1];
        System.arraycopy(existing, 0, shrunk, 0, idx);
        System.arraycopy(existing, idx + 1, shrunk, idx, existing.length - idx - 1);
        return shrunk;
    }

    /**
     * Removes the specified {@link PrimaryKey}.
     *
     * @param key the key to remove
     * @return
     */
    public long remove(PrimaryKey key)
    {
        ConcurrentSkipListMap<PrimaryKey, int[]> ordinals = this.ordinals;
        if (ordinals != null)
            ordinals.remove(key);
        return keys.remove(key) != null ? -MAP_ENTRY_OVERHEAD : 0;
    }

    public SortedSet<PrimaryKey> keys()
    {
        return keys.keySet();
    }

    public int size()
    {
        return keys.size();
    }

    public boolean isEmpty()
    {
        return keys.isEmpty();
    }

    public static long unsharedHeapSize()
    {
        return EMPTY_SIZE;
    }

    @Override
    public Iterator<MemoryIndex.PkWithFrequency> iterator()
    {
        ConcurrentSkipListMap<PrimaryKey, int[]> ordinals = this.ordinals;
        return Iterators.transform(keys.entrySet().iterator(),
                                   entry -> {
                                       int[] keyOrdinals = ordinals == null ? null : ordinals.get(entry.getKey());
                                       return keyOrdinals == null
                                              ? new MemoryIndex.PkWithFrequency(entry.getKey(), entry.getValue())
                                              : new MemoryIndex.PkWithOrdinals(entry.getKey(), entry.getValue(), keyOrdinals);
                                   });
    }
}
