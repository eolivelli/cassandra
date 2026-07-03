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

package org.apache.cassandra.db.memtable;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;

/**
 * {@code Memtable#getMinLocalDeletionTime()} must mean what its consumers (tombstone purging during reads, the SAI
 * aggregation staleness detector) assume: {@code Long.MAX_VALUE} iff no deletion or TTL was applied, the smallest
 * actual local deletion time otherwise. The skiplist memtables fold the per-update {@code EncodingStats} minima,
 * and an update without any deletion or TTL carries the "no deletion" 2015 serialization epoch, which is smaller
 * than any real local deletion time: a raw fold would let the first deletion-free insert pin the minimum at the
 * epoch forever, hiding the actual deletion time of every later tombstone. The fold must skip the epoch (as
 * {@code EncodingStats.mergeMinLocalDeletionTime}, used by {@code TrieMemtable}, already does).
 * <p>
 * This is deliberately a direct memtable-level test: {@code ShardedSkipListMemtable} cannot be declared in schema
 * under pre-5.0 storage compatibility modes, so a CQL-level test cannot cover it in every configuration.
 */
public class MemtableMinLocalDeletionTimeTest extends CQLTester
{
    @Test
    public void testSkipListMemtable()
    {
        ColumnFamilyStore cfs = prepareTable();
        assertMinLocalDeletionTimeTracksOnlyGenuineDeletions(new SkipListMemtable(null, cfs.metadata, cfs), cfs);
    }

    @Test
    public void testShardedSkipListMemtable()
    {
        ColumnFamilyStore cfs = prepareTable();
        assertMinLocalDeletionTimeTracksOnlyGenuineDeletions(new ShardedSkipListMemtable(null, cfs.metadata, cfs, 4), cfs);
    }

    private ColumnFamilyStore prepareTable()
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        return getCurrentColumnFamilyStore();
    }

    private void assertMinLocalDeletionTimeTracksOnlyGenuineDeletions(Memtable memtable, ColumnFamilyStore cfs)
    {
        assertEquals("A fresh memtable must report no deletions",
                     Long.MAX_VALUE, memtable.getMinLocalDeletionTime());

        // Deletion-free inserts carry the EncodingStats "no deletion" epoch and must not lower the minimum
        apply(memtable, insert(cfs, 1));
        apply(memtable, insert(cfs, 2));
        assertEquals("Deletion-free inserts must not fold the EncodingStats epoch into the minimum",
                     Long.MAX_VALUE, memtable.getMinLocalDeletionTime());

        // ... while a genuine deletion must lower it to its actual local deletion time
        long nowInSec = FBUtilities.nowInSeconds();
        apply(memtable, PartitionUpdate.fullPartitionDelete(cfs.metadata(), ByteBufferUtil.bytes(1),
                                                            FBUtilities.timestampMicros(), nowInSec));
        assertEquals("A partition deletion must lower the minimum to its actual local deletion time",
                     nowInSec, memtable.getMinLocalDeletionTime());
    }

    private static PartitionUpdate insert(ColumnFamilyStore cfs, int pk)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(cfs.metadata(), pk);
        builder.row(0).add("v", pk);
        return builder.build();
    }

    private static void apply(Memtable memtable, PartitionUpdate update)
    {
        OpOrder opOrder = new OpOrder();
        try (OpOrder.Group group = opOrder.start())
        {
            memtable.put(update, UpdateTransaction.NO_OP, group);
        }
    }
}
