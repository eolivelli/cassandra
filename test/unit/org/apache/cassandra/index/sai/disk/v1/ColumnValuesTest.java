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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.lucene.store.IndexInput;

/**
 * Unit tests for the {@code COLUMN_VALUES} forward index writer/reader ({@link ColumnValuesWriter} /
 * {@link ColumnValuesReader}) on synthetic segments.
 */
public class ColumnValuesTest extends SaiRandomizedTest
{
    @Before
    public void setVersion()
    {
        SAIUtil.setCurrentVersion(Version.GA);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testWriterReaderRoundTrip() throws Exception
    {
        // values include negatives and extremes; some rowIds have no value (null/missing)
        int numRows = randomIntBetween(1_000, 5_000);
        Map<Integer, Long> expected = new HashMap<>();
        for (int rowId = 0; rowId < numRows; rowId++)
        {
            if (randomIntBetween(0, 4) == 0)
                continue; // missing value

            long value;
            switch (randomIntBetween(0, 4))
            {
                case 0: value = Long.MIN_VALUE; break;
                case 1: value = Long.MAX_VALUE; break;
                case 2: value = 0L; break;
                default: value = randomLong(); break;
            }
            expected.put(rowId, value);
        }
        // ensure the last row has a value so that valueCount is deterministic
        expected.put(numRows - 1, -1L);

        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), LongType.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, numRows - 1, null))
        {
            assertNotNull("GA numeric index must write COLUMN_VALUES", writer);
            byte[] buffer = new byte[TypeUtil.fixedSizeOf(LongType.instance)];
            for (Map.Entry<Integer, Long> entry : expected.entrySet())
            {
                TypeUtil.toComparableBytes(LongType.instance.decompose(entry.getValue()), LongType.instance, buffer);
                writer.add(entry.getKey(), buffer, buffer.length);
            }
            writer.complete(metadataMap);
        }

        SegmentMetadata.ComponentMetadata componentMetadata = metadataMap.get(IndexComponentType.COLUMN_VALUES);
        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        try (ColumnValuesReader reader = new ColumnValuesReader(file, componentMetadata))
        {
            assertEquals(numRows, reader.valueCount());
            for (int rowId = 0; rowId < numRows; rowId++)
            {
                Long value = expected.get(rowId);
                if (value == null)
                {
                    assertFalse("rowId " + rowId + " should have no value", reader.hasValue(rowId));
                }
                else
                {
                    assertTrue("rowId " + rowId + " should have a value", reader.hasValue(rowId));
                    ByteBuffer raw = ColumnValuesReader.toRawValue(reader.get(rowId), LongType.instance);
                    assertEquals("rowId " + rowId, value, LongType.instance.compose(raw));
                }
            }
            // beyond the value count there are no values
            assertFalse(reader.hasValue(numRows));
            assertFalse(reader.hasValue(-1));
            assertEquals(0, reader.get(numRows));
        }

        validateWholeFileChecksum(components);
    }

    @Test
    public void testMultiSegmentAppend() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        int segments = randomIntBetween(2, 4);
        int rowsPerSegment = randomIntBetween(100, 500);
        SegmentMetadata.ComponentMetadataMap[] metadataMaps = new SegmentMetadata.ComponentMetadataMap[segments];
        int[][] values = new int[segments][rowsPerSegment];

        byte[] buffer = new byte[TypeUtil.fixedSizeOf(Int32Type.instance)];
        for (int segment = 0; segment < segments; segment++)
        {
            metadataMaps[segment] = new SegmentMetadata.ComponentMetadataMap();
            try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, rowsPerSegment - 1, null))
            {
                assertNotNull(writer);
                for (int rowId = 0; rowId < rowsPerSegment; rowId++)
                {
                    values[segment][rowId] = randomInt();
                    TypeUtil.toComparableBytes(Int32Type.instance.decompose(values[segment][rowId]), Int32Type.instance, buffer);
                    writer.add(rowId, buffer, buffer.length);
                }
                writer.complete(metadataMaps[segment]);
            }
        }

        for (int segment = 0; segment < segments; segment++)
        {
            FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
            try (ColumnValuesReader reader = new ColumnValuesReader(file, metadataMaps[segment].get(IndexComponentType.COLUMN_VALUES)))
            {
                assertEquals(rowsPerSegment, reader.valueCount());
                for (int rowId = 0; rowId < rowsPerSegment; rowId++)
                {
                    assertTrue(reader.hasValue(rowId));
                    ByteBuffer raw = ColumnValuesReader.toRawValue(reader.get(rowId), Int32Type.instance);
                    assertEquals(Integer.valueOf(values[segment][rowId]), Int32Type.instance.compose(raw));
                }
            }
        }

        // The whole appended file (header+values+bitmap+footer per segment) must still pass standard SAI
        // validation, both structural and checksummed.
        validateWholeFileChecksum(components);
    }

    @Test
    public void testStaleDuplicateRowIdLastValueWins() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(Int32Type.instance)];
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, 0, null))
        {
            assertNotNull(writer);
            TypeUtil.toComparableBytes(Int32Type.instance.decompose(1), Int32Type.instance, buffer);
            writer.add(0, buffer, buffer.length);
            TypeUtil.toComparableBytes(Int32Type.instance.decompose(42), Int32Type.instance, buffer);
            writer.add(0, buffer, buffer.length);
            writer.complete(metadataMap);
        }

        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        try (ColumnValuesReader reader = new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES)))
        {
            assertTrue(reader.hasValue(0));
            assertEquals(Integer.valueOf(42),
                         Int32Type.instance.compose(ColumnValuesReader.toRawValue(reader.get(0), Int32Type.instance)));
        }
    }

    /**
     * The scan cursor (opensearch-catchup PERF-FU2) must agree with the random-access {@code hasValue}/{@code get}
     * over every access shape the metric fold produces: a full ascending pass, a sparse ascending pass (postings
     * subsets), and per-term restarts (each term's postings restart at a lower rowId), including null rows and
     * out-of-range rowIds.
     */
    @Test
    public void testCursorMatchesRandomAccess() throws Exception
    {
        int numRows = randomIntBetween(2_000, 6_000);
        Map<Integer, Long> expected = new HashMap<>();
        for (int rowId = 0; rowId < numRows; rowId++)
        {
            if (randomIntBetween(0, 4) == 0)
                continue; // missing value
            expected.put(rowId, randomLong());
        }
        expected.put(numRows - 1, -42L); // deterministic valueCount

        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), LongType.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, numRows - 1, null))
        {
            assertNotNull(writer);
            byte[] buffer = new byte[TypeUtil.fixedSizeOf(LongType.instance)];
            for (Map.Entry<Integer, Long> entry : expected.entrySet())
            {
                TypeUtil.toComparableBytes(LongType.instance.decompose(entry.getValue()), LongType.instance, buffer);
                writer.add(entry.getKey(), buffer, buffer.length);
            }
            writer.complete(metadataMap);
        }

        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        try (ColumnValuesReader reader = new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES)))
        {
            // full ascending pass
            ColumnValuesReader.Cursor cursor = reader.cursor();
            for (int rowId = 0; rowId < numRows; rowId++)
            {
                assertEquals("hasValue(" + rowId + ')', reader.hasValue(rowId), cursor.hasValue(rowId));
                assertEquals("get(" + rowId + ')', reader.get(rowId), cursor.get(rowId));
            }

            // sparse ascending pass (a random postings-like subset), fresh cursor
            cursor = reader.cursor();
            for (int rowId = nextInt(50); rowId < numRows; rowId += 1 + nextInt(500))
            {
                assertEquals("sparse hasValue(" + rowId + ')', reader.hasValue(rowId), cursor.hasValue(rowId));
                assertEquals("sparse get(" + rowId + ')', reader.get(rowId), cursor.get(rowId));
            }

            // per-term restarts: several ascending runs, each restarting at a random (possibly lower) rowId,
            // on the same cursor - correctness must not depend on global monotonicity
            cursor = reader.cursor();
            for (int run = 0; run < 10; run++)
            {
                int rowId = nextInt(numRows);
                for (int step = 0; step < 100 && rowId < numRows; step++, rowId += 1 + nextInt(3))
                {
                    assertEquals("restart hasValue(" + rowId + ')', reader.hasValue(rowId), cursor.hasValue(rowId));
                    assertEquals("restart get(" + rowId + ')', reader.get(rowId), cursor.get(rowId));
                }
            }

            // out-of-range rowIds behave like the random-access methods
            assertFalse(cursor.hasValue(-1));
            assertFalse(cursor.hasValue(numRows));
            assertEquals(0, cursor.get(-1));
            assertEquals(0, cursor.get(numRows));
        }
    }

    /**
     * Pins the I/O reduction of the cursor (opensearch-catchup PERF-FU2), not just its correctness: a full
     * ascending presence pass over the bitmap must perform exactly one 64-bit word read per 64 rowIds, counted by
     * a wrapper on the underlying input (the random-access {@code hasValue} performs one read per rowId).
     */
    @Test
    public void testCursorReadsOneBitmapWordPer64Rows() throws Exception
    {
        int numRows = 4_096 + randomIntBetween(1, 63); // deliberately not word-aligned
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(Int32Type.instance)];
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, numRows - 1, null))
        {
            assertNotNull(writer);
            for (int rowId = 0; rowId < numRows; rowId++)
            {
                if (rowId % 3 == 0 && rowId != numRows - 1)
                    continue; // some nulls, so the pass exercises both bit values
                TypeUtil.toComparableBytes(Int32Type.instance.decompose(rowId), Int32Type.instance, buffer);
                writer.add(rowId, buffer, buffer.length);
            }
            writer.complete(metadataMap);
        }

        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        CountingIndexFileUtils counting = new CountingIndexFileUtils(file);
        IndexFileUtils.setOverrideInstance(counting);
        try (ColumnValuesReader reader = new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES)))
        {
            // the reader constructor opens the values input first and the presence bitmap input second
            assertEquals(2, counting.inputs.size());
            CountingIndexFileUtils.CountingInput bitmapInput = counting.inputs.get(1);

            long before = bitmapInput.readLongs;
            ColumnValuesReader.Cursor cursor = reader.cursor();
            int present = 0;
            for (int rowId = 0; rowId < numRows; rowId++)
                present += cursor.hasValue(rowId) ? 1 : 0;
            assertTrue("the pass must have observed both present and missing rows",
                       present > 0 && present < numRows);

            long wordReads = bitmapInput.readLongs - before;
            assertEquals("sequential presence access must read exactly one bitmap word per 64 rowIds",
                         (numRows + 63) / 64, wordReads);

            // reference: the random-access path reads one word per rowId
            before = bitmapInput.readLongs;
            for (int rowId = 0; rowId < numRows; rowId++)
                reader.hasValue(rowId);
            assertEquals(numRows, bitmapInput.readLongs - before);
        }
        finally
        {
            IndexFileUtils.setOverrideInstance(null);
        }
    }

    /**
     * An {@link IndexFileUtils} override that counts the {@code readLong} calls of every input it opens over a
     * target file handle, pinning the cursor's I/O pattern.
     */
    private static class CountingIndexFileUtils extends IndexFileUtils
    {
        private final FileHandle target;
        private final List<CountingInput> inputs = new ArrayList<>();

        CountingIndexFileUtils(FileHandle target)
        {
            super(IndexFileUtils.DEFAULT_WRITER_OPTION);
            this.target = target;
        }

        @Override
        public IndexInputReader openInput(FileHandle handle)
        {
            if (handle != target)
                return super.openInput(handle);
            CountingInput input = new CountingInput(handle.createReader());
            inputs.add(input);
            return input;
        }

        static class CountingInput extends IndexInputReader
        {
            long readLongs;

            CountingInput(RandomAccessReader reader)
            {
                super(reader, () -> {});
            }

            @Override
            public long readLong() throws java.io.IOException
            {
                readLongs++;
                return super.readLong();
            }
        }
    }

    @Test
    public void testEncodeDecodeRoundTripPerType()
    {
        for (int i = 0; i < 1_000; i++)
        {
            assertEncodeDecode(Int32Type.instance, Int32Type.instance.decompose(randomInt()));
            assertEncodeDecode(LongType.instance, LongType.instance.decompose(randomLong()));
            assertEncodeDecode(DoubleType.instance, DoubleType.instance.decompose(randomDouble() * (randomBoolean() ? -1 : 1)));
            assertEncodeDecode(FloatType.instance, FloatType.instance.decompose((float) randomGaussian()));
            assertEncodeDecode(TimestampType.instance, TimestampType.instance.decompose(new java.util.Date(randomLong() % (1L << 48))));
        }
        assertEncodeDecode(Int32Type.instance, Int32Type.instance.decompose(Integer.MIN_VALUE));
        assertEncodeDecode(Int32Type.instance, Int32Type.instance.decompose(Integer.MAX_VALUE));
        assertEncodeDecode(LongType.instance, LongType.instance.decompose(Long.MIN_VALUE));
        assertEncodeDecode(LongType.instance, LongType.instance.decompose(Long.MAX_VALUE));
        assertEncodeDecode(DoubleType.instance, DoubleType.instance.decompose(Double.MAX_VALUE));
        assertEncodeDecode(DoubleType.instance, DoubleType.instance.decompose(-Double.MAX_VALUE));
    }

    private static void assertEncodeDecode(AbstractType<?> type, ByteBuffer raw)
    {
        int size = TypeUtil.fixedSizeOf(type);
        byte[] buffer = new byte[size];
        TypeUtil.toComparableBytes(raw.duplicate(), type, buffer);
        long encoded = ColumnValuesWriter.encode(buffer, size);
        ByteBuffer decoded = ColumnValuesReader.toRawValue(encoded, type);
        assertEquals("Round trip failed for type " + type + " value " + type.getString(raw), 0, type.compare(raw, decoded));
    }

    @Test
    public void testEligibility()
    {
        // eligible: numeric, non-collection types whose index encoding fits in a long
        assertTrue(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), Int32Type.instance)));
        assertTrue(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), LongType.instance)));
        assertTrue(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), DoubleType.instance)));
        assertTrue(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), FloatType.instance)));
        assertTrue(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), TimestampType.instance)));

        // not eligible: literals, wide/truncated encodings, vectors, collections
        assertFalse(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), UTF8Type.instance)));
        assertFalse(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), BooleanType.instance)));
        assertFalse(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), UUIDType.instance)));
        assertFalse(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), InetAddressType.instance)));
        assertFalse(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), IntegerType.instance)));
        assertFalse(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), DecimalType.instance)));
        assertFalse(V9OnDiskFormat.supportsColumnValues(SAITester.createIndexContext(newIndex(), VectorType.getInstance(FloatType.instance, 3))));
        assertFalse(V9OnDiskFormat.supportsColumnValues(collectionIndexContext(newIndex(), ListType.getInstance(Int32Type.instance, true))));
        assertFalse(V9OnDiskFormat.supportsColumnValues(null));

        // and the component sets must agree with the predicate
        assertTrue(V9OnDiskFormat.instance.perIndexComponentTypes(SAITester.createIndexContext(newIndex(), Int32Type.instance))
                                          .contains(IndexComponentType.COLUMN_VALUES));
        assertFalse(V9OnDiskFormat.instance.perIndexComponentTypes(SAITester.createIndexContext(newIndex(), UTF8Type.instance))
                                           .contains(IndexComponentType.COLUMN_VALUES));
        assertFalse(V9OnDiskFormat.instance.perIndexComponentTypes(collectionIndexContext(newIndex(), ListType.getInstance(Int32Type.instance, true)))
                                           .contains(IndexComponentType.COLUMN_VALUES));
    }

    @Test
    public void testWriterNotCreatedOnPreAggregationVersions() throws Exception
    {
        // on the latest pre-GA version (FA), numeric indexes must not declare or write the component
        SAIUtil.setCurrentVersion(Version.LATEST);
        try
        {
            IndexDescriptor indexDescriptor = newIndexDescriptor();
            IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
            assertEquals(Version.LATEST, indexContext.version());
            IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
            assertFalse(components.expectedComponentsForVersion().contains(IndexComponentType.COLUMN_VALUES));
            try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, 0, null))
            {
                assertNull(writer);
            }
        }
        finally
        {
            SAIUtil.setCurrentVersion(Version.GA);
        }
    }

    @Test
    public void testMemoryAccountingChargedDuringBuildAndReleasedOnComplete() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        NamedMemoryLimiter limiter = new NamedMemoryLimiter(1L << 20, "test-column-values");
        // large enough rowId space that the writer starts with the sparse (map) representation
        int maxRowId = 200_000;
        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(Int32Type.instance)];
        try (ColumnValuesWriter writer = new ColumnValuesWriter(components, maxRowId, limiter))
        {
            assertFalse(writer.isDense());
            long initialCharge = limiter.currentBytesUsed();
            assertTrue("buffer must be charged to the limiter on creation", initialCharge > 0);
            assertEquals(writer.accountedBytes(), initialCharge);

            for (int rowId = 0; rowId < 10_000; rowId += 3)
            {
                TypeUtil.toComparableBytes(Int32Type.instance.decompose(rowId), Int32Type.instance, buffer);
                writer.add(rowId, buffer, buffer.length);
            }
            assertTrue("charge must grow with the buffered values", limiter.currentBytesUsed() > initialCharge);
            assertEquals(writer.accountedBytes(), limiter.currentBytesUsed());

            writer.complete(metadataMap);
            assertEquals("charge must be released once the buffer is streamed to disk", 0, limiter.currentBytesUsed());
            assertEquals(0, writer.accountedBytes());
        }
        // close() after complete() must not double-release
        assertEquals(0, limiter.currentBytesUsed());

        // and the written data is intact
        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        try (ColumnValuesReader reader = new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES)))
        {
            assertTrue(reader.hasValue(9999));
            assertFalse(reader.hasValue(9998));
            assertEquals(Integer.valueOf(9999),
                         Int32Type.instance.compose(ColumnValuesReader.toRawValue(reader.get(9999), Int32Type.instance)));
        }
    }

    @Test
    public void testMemoryAccountingReleasedOnCloseWithoutComplete() throws Exception
    {
        // simulates the failure path: the writer is closed (by try-with-resources at the call sites) without
        // complete() ever running; the limiter charge must still be released
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        NamedMemoryLimiter limiter = new NamedMemoryLimiter(1L << 20, "test-column-values");
        ColumnValuesWriter writer = new ColumnValuesWriter(components, 200_000, limiter);
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(Int32Type.instance)];
        for (int rowId = 0; rowId < 5_000; rowId++)
        {
            TypeUtil.toComparableBytes(Int32Type.instance.decompose(rowId), Int32Type.instance, buffer);
            writer.add(rowId, buffer, buffer.length);
        }
        assertTrue(limiter.currentBytesUsed() > 0);
        writer.close();
        assertEquals("charge must be released when the writer is closed without completing", 0, limiter.currentBytesUsed());
        writer.close(); // idempotent
        assertEquals(0, limiter.currentBytesUsed());
    }

    @Test
    public void testSparseToDenseMigrationRoundTrip() throws Exception
    {
        // enough values that the sparse map would outgrow the dense representation, forcing a migration mid-build
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), LongType.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        NamedMemoryLimiter limiter = new NamedMemoryLimiter(1L << 20, "test-column-values");
        int maxRowId = 40_000;
        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        Map<Integer, Long> expected = new HashMap<>();
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(LongType.instance)];
        try (ColumnValuesWriter writer = new ColumnValuesWriter(components, maxRowId, limiter))
        {
            assertFalse("must start sparse for a large rowId space", writer.isDense());
            for (int rowId = 0; rowId <= maxRowId; rowId++)
            {
                if (rowId % 7 == 0)
                    continue; // missing value
                long value = randomLong();
                expected.put(rowId, value);
                TypeUtil.toComparableBytes(LongType.instance.decompose(value), LongType.instance, buffer);
                writer.add(rowId, buffer, buffer.length);
            }
            assertTrue("the map footprint must have triggered migration to the dense representation", writer.isDense());
            assertEquals(writer.accountedBytes(), limiter.currentBytesUsed());
            writer.complete(metadataMap);
        }
        assertEquals(0, limiter.currentBytesUsed());

        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        try (ColumnValuesReader reader = new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES)))
        {
            assertEquals(maxRowId + 1, reader.valueCount());
            for (int rowId = 0; rowId <= maxRowId; rowId++)
            {
                Long value = expected.get(rowId);
                if (value == null)
                {
                    assertFalse("rowId " + rowId + " should have no value", reader.hasValue(rowId));
                }
                else
                {
                    assertTrue("rowId " + rowId + " should have a value", reader.hasValue(rowId));
                    assertEquals("rowId " + rowId, value,
                                 LongType.instance.compose(ColumnValuesReader.toRawValue(reader.get(rowId), LongType.instance)));
                }
            }
        }
        validateWholeFileChecksum(components);
    }

    @Test
    public void testSparseSegmentStaysSparse() throws Exception
    {
        // few values over a huge rowId space: the writer must keep the map representation, whose footprint stays
        // far below the ~8.125 bytes/slot of the dense representation
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        NamedMemoryLimiter limiter = new NamedMemoryLimiter(1L << 20, "test-column-values");
        int maxRowId = 1_000_000;
        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(Int32Type.instance)];
        int step = 1999;
        int lastRowId = -1;
        try (ColumnValuesWriter writer = new ColumnValuesWriter(components, maxRowId, limiter))
        {
            for (int rowId = 0; rowId <= maxRowId; rowId += step)
            {
                TypeUtil.toComparableBytes(Int32Type.instance.decompose(rowId), Int32Type.instance, buffer);
                writer.add(rowId, buffer, buffer.length);
                lastRowId = rowId;
            }
            assertFalse("a sparse segment must not allocate the dense representation", writer.isDense());
            assertTrue("sparse footprint must stay well below the dense footprint (~8MB here)",
                       writer.accountedBytes() < 1L << 17);
            writer.complete(metadataMap);
        }
        assertEquals(0, limiter.currentBytesUsed());

        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        try (ColumnValuesReader reader = new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES)))
        {
            assertEquals(lastRowId + 1, reader.valueCount());
            assertTrue(reader.hasValue(0));
            assertTrue(reader.hasValue(lastRowId));
            assertFalse(reader.hasValue(1));
            assertFalse(reader.hasValue(lastRowId - 1));
            assertEquals(Integer.valueOf(step),
                         Int32Type.instance.compose(ColumnValuesReader.toRawValue(reader.get(step), Int32Type.instance)));
        }
    }

    @Test
    public void testReaderClosesValuesWhenBitmapOpenFails() throws Exception
    {
        // write a small valid component
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), Int32Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(Int32Type.instance)];
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, 9, null))
        {
            assertNotNull(writer);
            for (int rowId = 0; rowId < 10; rowId++)
            {
                TypeUtil.toComparableBytes(Int32Type.instance.decompose(rowId), Int32Type.instance, buffer);
                writer.add(rowId, buffer, buffer.length);
            }
            writer.complete(metadataMap);
        }

        // the reader constructor opens two inputs over the same file handle: the block-packed values LongArray
        // (via BlockPackedReader.open -> IndexFileUtils.openInput) and then the presence bitmap input. Fail the
        // second open and verify the first is closed rather than leaked.
        FileHandle file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        TrackingIndexFileUtils tracking = new TrackingIndexFileUtils(file, 2);
        IndexFileUtils.setOverrideInstance(tracking);
        try
        {
            try
            {
                new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES));
                fail("expected the injected openInput failure");
            }
            catch (RuntimeException e)
            {
                assertEquals("injected openInput failure", e.getMessage());
            }
            assertEquals("exactly one input must have been opened before the failure", 1, tracking.closedFlags.size());
            assertTrue("the values LongArray opened before the failure must be closed", tracking.closedFlags.get(0).get());
        }
        finally
        {
            IndexFileUtils.setOverrideInstance(null);
            file.close();
        }
    }

    /**
     * An {@link IndexFileUtils} override that tracks the close state of every input it opens over a target file
     * handle and fails the n-th open, to exercise the reader's partial-construction cleanup.
     */
    private static class TrackingIndexFileUtils extends IndexFileUtils
    {
        private final FileHandle target;
        private final int failOnNthOpen;
        private final List<AtomicBoolean> closedFlags = new ArrayList<>();
        private int opens = 0;

        TrackingIndexFileUtils(FileHandle target, int failOnNthOpen)
        {
            super(IndexFileUtils.DEFAULT_WRITER_OPTION);
            this.target = target;
            this.failOnNthOpen = failOnNthOpen;
        }

        @Override
        public IndexInputReader openInput(FileHandle handle)
        {
            if (handle != target)
                return super.openInput(handle);
            if (++opens == failOnNthOpen)
                throw new RuntimeException("injected openInput failure");
            RandomAccessReader reader = handle.createReader();
            AtomicBoolean closed = new AtomicBoolean();
            closedFlags.add(closed);
            return IndexInputReader.create(reader, () -> closed.set(true));
        }
    }

    private static IndexContext collectionIndexContext(String name, AbstractType<?> collectionType)
    {
        return new IndexContext("test_ks",
                                "test_cf",
                                TableId.generate(),
                                UTF8Type.instance,
                                new ClusteringComparator(),
                                ColumnMetadata.regularColumn("sai", "internal", name, collectionType),
                                IndexTarget.Type.VALUES,
                                IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, null),
                                MockSchema.newCFS("test_ks"));
    }

    private static void validateWholeFileChecksum(IndexComponents.ForWrite components) throws IOException
    {
        try (IndexInput input = components.get(IndexComponentType.COLUMN_VALUES).openInput())
        {
            SAICodecUtils.validate(input);
        }
        try (IndexInput input = components.get(IndexComponentType.COLUMN_VALUES).openInput())
        {
            SAICodecUtils.validateChecksum(input, components.version());
        }
    }
}
