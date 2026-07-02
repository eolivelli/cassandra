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
package org.apache.cassandra.index.sai.disk.v1;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.utils.PrimaryKey;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end tests of the per-index {@code COLUMN_VALUES} forward index: create a numeric SAI index at
 * {@link Version#AGGREGATION_EARLIEST} (GA), insert (including nulls, negatives and extremes), flush and compact,
 * then open the component off the sstable index segments and verify the stored values match the inserted data
 * rowId by rowId (mapping rowIds back to partition keys via the primary key map).
 */
public class ColumnValuesComponentTest extends SAITester
{
    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testFlushedAndCompactedSSTablesAtAggregationVersion() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.AGGREGATION_EARLIEST);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val bigint)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();

        Map<Integer, Long> expected = new HashMap<>();
        insertRows(expected, 0, 200);
        flush();

        IndexContext context = getIndexContext(indexName);
        assertNotNull(context);
        assertEquals(Version.AGGREGATION_EARLIEST, context.version());

        // flush path (MemtableIndexWriter)
        verifyColumnValues(context, expected);
        assertTrue(verifyChecksum(context));

        // add a second sstable, including extremes, then verify both
        insertRows(expected, 200, 400);
        flush();
        verifyColumnValues(context, expected);

        // compaction path (SSTableIndexWriter/SegmentBuilder), forcing multiple segments per sstable index
        long previous = SegmentBuilder.updateLastValidSegmentRowId(97);
        try
        {
            compact();
            waitForCompactionsFinished();
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(previous);
        }

        verifyColumnValues(context, expected);
        assertTrue(verifyChecksum(context));

        // the index is still queryable with the extra component present
        assertEquals(1, execute("SELECT pk FROM %s WHERE val = ?", valueForKey(4)).size());
    }

    @Test
    public void testPreAggregationVersionDoesNotWriteComponent() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.LATEST); // FA, the latest pre-GA version

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val bigint)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();

        Map<Integer, Long> expected = new HashMap<>();
        insertRows(expected, 0, 100);
        flush();
        compact();
        waitForCompactionsFinished();

        IndexContext context = getIndexContext(indexName);
        assertNotNull(context);
        assertEquals(Version.LATEST, context.version());

        for (SSTableIndex sstableIndex : context.getView().getIndexes())
        {
            assertFalse("FA index must not have a COLUMN_VALUES component",
                        sstableIndex.usedPerIndexComponents().has(IndexComponentType.COLUMN_VALUES));
            for (Segment segment : sstableIndex.getSegments())
            {
                assertNull(segment.metadata.componentMetadatas.getOptional(IndexComponentType.COLUMN_VALUES));
                assertNull(ColumnValuesReader.open(segment.indexFiles, segment.metadata));
            }
        }

        // FA components (without the forward index) still validate
        assertTrue(verifyChecksum(context));
        assertEquals(1, execute("SELECT pk FROM %s WHERE val = ?", valueForKey(4)).size());
    }

    private void insertRows(Map<Integer, Long> expected, int fromKey, int toKey) throws Throwable
    {
        for (int pk = fromKey; pk < toKey; pk++)
        {
            if (pk % 7 == 3)
            {
                // row without a value for the indexed column
                execute("INSERT INTO %s (pk) VALUES (?)", pk);
                expected.put(pk, null);
            }
            else
            {
                long value = valueForKey(pk);
                execute("INSERT INTO %s (pk, val) VALUES (?, ?)", pk, value);
                expected.put(pk, value);
            }
        }
    }

    private static long valueForKey(int pk)
    {
        switch (pk % 5)
        {
            case 0: return Long.MIN_VALUE + pk;
            case 1: return Long.MAX_VALUE - pk;
            case 2: return -pk * 1_000_003L;
            default: return pk * 37L;
        }
    }

    /**
     * Opens the COLUMN_VALUES component off every segment of every sstable index and verifies its content
     * rowId by rowId against the inserted data, mapping rowIds to partition keys via the primary key map.
     */
    private void verifyColumnValues(IndexContext context, Map<Integer, Long> expected) throws Exception
    {
        int rowsWithValueSeen = 0;
        int sstables = 0;
        for (SSTableIndex sstableIndex : context.getView().getIndexes())
        {
            sstables++;
            assertTrue("GA numeric index must track a COLUMN_VALUES component",
                       sstableIndex.usedPerIndexComponents().has(IndexComponentType.COLUMN_VALUES));

            for (Segment segment : sstableIndex.getSegments())
            {
                SegmentMetadata metadata = segment.metadata;
                try (PrimaryKeyMap primaryKeyMap = segment.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                     ColumnValuesReader reader = ColumnValuesReader.open(segment.indexFiles, metadata))
                {
                    assertNotNull("GA segment must have COLUMN_VALUES metadata", reader);
                    for (long sstableRowId = metadata.minSSTableRowId; sstableRowId <= metadata.maxSSTableRowId; sstableRowId++)
                    {
                        PrimaryKey primaryKey = primaryKeyMap.primaryKeyFromRowId(sstableRowId);
                        int pk = Int32Type.instance.compose(primaryKey.partitionKey().getKey());
                        assertTrue("unexpected partition key " + pk, expected.containsKey(pk));
                        Long expectedValue = expected.get(pk);

                        int segmentRowId = metadata.toSegmentRowId(sstableRowId);
                        if (expectedValue == null)
                        {
                            assertFalse("pk " + pk + " has no value but the forward index has one",
                                        reader.hasValue(segmentRowId));
                        }
                        else
                        {
                            assertTrue("pk " + pk + " should have a value in the forward index",
                                       reader.hasValue(segmentRowId));
                            ByteBuffer raw = ColumnValuesReader.toRawValue(reader.get(segmentRowId), LongType.instance);
                            assertEquals("pk " + pk, expectedValue, LongType.instance.compose(raw));
                            rowsWithValueSeen++;
                        }
                    }
                }
            }
        }

        assertTrue("expected at least one sstable index", sstables > 0);
        long expectedRowsWithValue = expected.values().stream().filter(java.util.Objects::nonNull).count();
        assertEquals(expectedRowsWithValue, rowsWithValueSeen);
    }
}
