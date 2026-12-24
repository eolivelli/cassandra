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

package org.apache.cassandra.service.reads.range;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.service.QueryInfoTracker.ReadTracker;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * A DSE 6 replica has no multi-range read verb: in DSE 6 compatibility mode a range read is never grouped
 * by endpoint into multi-range reads, whichever replicas would be chosen; with the mode off an SAI query is.
 */
public class Dse6EndpointGroupingTest extends CQLTester
{
    private StorageCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void noEndpointGroupingInDse6Mode()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        ReadCommand command = parseReadCommand("SELECT * FROM %s WHERE v = 1");
        assertNotNull(command.indexQueryPlan());

        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        assertTrue(RangeCommandIterator.supportsEndpointGrouping(command));
        assertTrue(RangeCommandIterator.isEndpointGroupingEnabled());

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertFalse(RangeCommandIterator.supportsEndpointGrouping(command));
        assertFalse(RangeCommandIterator.isEndpointGroupingEnabled());
    }

    /** In DSE 6 compatibility mode a plan that asks for one round is not asked, and the cap holds. */
    @Test
    public void noOneRoundInDse6Mode()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'",
                                  RangeCommandsTest.RoundsIndex.class.getName()));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        ReadCommand command = parseReadCommand("SELECT * FROM %s WHERE v = 0");
        RangeCommandsTest.RoundsIndex.oneRound = true;
        RangeCommandsTest.RoundsIndex.grouped = true;
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            PartitionRangeReadCommand rangeRead = (PartitionRangeReadCommand) command;
            Dispatcher.RequestTime now = Dispatcher.RequestTime.forImmediateExecution();
            try (RangeCommandIterator partitions = RangeCommands.rangeCommandIterator(rangeRead,
                                                                                      ConsistencyLevel.ONE,
                                                                                      now,
                                                                                      ReadTracker.NOOP))
            {
                assertTrue(partitions instanceof NonGroupingRangeCommandIterator);
                assertTrue(RangeCommandsTest.roundsGroup(cfs).calls.to("runsInOneRound").isEmpty());
            }
        }
        finally
        {
            RangeCommandsTest.RoundsIndex.resetFlags();
        }
    }

    /** Nor in DSE 5.1 compatibility mode: Apache Cassandra 3.11, and DSE 5.1, have no multi-range read verb either. */
    @Test
    public void noEndpointGroupingInDse51Mode()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        ReadCommand command = parseReadCommand("SELECT * FROM %s WHERE v = 1");

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertFalse(RangeCommandIterator.supportsEndpointGrouping(command));
        assertFalse(RangeCommandIterator.isEndpointGroupingEnabled());
    }
}
