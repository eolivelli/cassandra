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
import java.util.HashMap;
import java.util.Map;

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
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileHandle;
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
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components))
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
            try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components))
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
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components))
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
            try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components))
            {
                assertNull(writer);
            }
        }
        finally
        {
            SAIUtil.setCurrentVersion(Version.GA);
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
