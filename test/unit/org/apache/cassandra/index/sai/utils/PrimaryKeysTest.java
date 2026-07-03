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

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.disk.v2.TokenOnlyPrimaryKey;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Heap-accounting tests for the ordinal-carrying additions to {@link PrimaryKeys} (nested-data stage N3.2):
 * the byte deltas returned by {@link PrimaryKeys#addWithOrdinal} and {@link PrimaryKeys#removeWithOrdinal} feed
 * the memtable index memory tracking, so no-op operations (duplicate add, absent remove) must return 0 and a
 * key's full add/remove cycle must be symmetric — otherwise the tracked usage drifts from the real usage for
 * the lifetime of the memtable.
 */
public class PrimaryKeysTest
{
    private static PrimaryKey key(long token)
    {
        return new TokenOnlyPrimaryKey(new Murmur3Partitioner.LongToken(token));
    }

    @Test
    public void testDuplicateAddWithOrdinalIsNoOp()
    {
        PrimaryKeys keys = new PrimaryKeys();
        PrimaryKey key = key(1);

        long allocated = keys.addWithOrdinal(key, 10);
        assertTrue("the first ordinal-bearing addition must allocate", allocated > 0);
        assertArrayEquals(new int[]{ 10 }, keys.ordinalsFor(key));

        // adding the same (key, ordinal) again allocates nothing: the mapping and the ordinal already exist
        assertEquals(0, keys.addWithOrdinal(key, 10));
        assertArrayEquals(new int[]{ 10 }, keys.ordinalsFor(key));

        // a new ordinal on an existing key only allocates the int slot
        assertEquals(Integer.BYTES, keys.addWithOrdinal(key, 20));
        assertArrayEquals(new int[]{ 10, 20 }, keys.ordinalsFor(key));

        // and again: duplicates of any existing ordinal are free
        assertEquals(0, keys.addWithOrdinal(key, 20));
        assertEquals(0, keys.addWithOrdinal(key, 10));
        assertArrayEquals(new int[]{ 10, 20 }, keys.ordinalsFor(key));
    }

    @Test
    public void testAbsentRemoveWithOrdinalIsNoOp()
    {
        PrimaryKeys keys = new PrimaryKeys();
        PrimaryKey key = key(1);
        keys.addWithOrdinal(key, 10);
        keys.addWithOrdinal(key, 20);

        // removing an ordinal that was never added releases nothing
        assertEquals(0, keys.removeWithOrdinal(key, 99));
        assertArrayEquals(new int[]{ 10, 20 }, keys.ordinalsFor(key));
        assertEquals(1, keys.size());

        // removing an ordinal for a key that was never added releases nothing and adds nothing
        assertEquals(0, keys.removeWithOrdinal(key(2), 10));
        assertEquals(1, keys.size());
    }

    @Test
    public void testAddRemoveCycleIsSymmetric()
    {
        PrimaryKeys keys = new PrimaryKeys();
        PrimaryKey key = key(1);

        long firstAdd = keys.addWithOrdinal(key, 10);
        long secondAdd = keys.addWithOrdinal(key, 20);
        assertEquals(Integer.BYTES, secondAdd);

        // removing a non-last ordinal releases exactly what its addition allocated
        assertEquals(-secondAdd, keys.removeWithOrdinal(key, 20));
        assertArrayEquals(new int[]{ 10 }, keys.ordinalsFor(key));

        // removing the last ordinal drops the key and releases exactly what the first addition allocated
        assertEquals(-firstAdd, keys.removeWithOrdinal(key, 10));
        assertTrue(keys.isEmpty());
        assertNull(keys.ordinalsFor(key));

        // the whole cycle nets to zero, including the no-ops
        long net = 0;
        net += keys.addWithOrdinal(key, 1);
        net += keys.addWithOrdinal(key, 2);
        net += keys.addWithOrdinal(key, 2);      // duplicate: 0
        net += keys.removeWithOrdinal(key, 3);   // absent:    0
        net += keys.removeWithOrdinal(key, 1);
        net += keys.removeWithOrdinal(key, 2);
        assertEquals(0, net);
        assertTrue(keys.isEmpty());
    }
}
