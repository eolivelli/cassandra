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

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.carrotsearch.hppc.IntLongHashMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v1.bitpack.BlockPackedWriter;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesWriter;
import org.apache.cassandra.index.sai.disk.v1.kdtree.MutableOneDimPointValues;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.lucene.util.BytesRef;

/**
 * Writes the per-index {@link IndexComponentType#COLUMN_VALUES} forward index (a "doc values" analog): a
 * segmentRowId -> encoded-long store for the indexed value of a numeric (kd-tree indexed, non-collection) column.
 * <p>
 * On-disk layout, appended to the shared per-index {@code COLUMN_VALUES} file once per segment (exactly like
 * {@link org.apache.cassandra.index.sai.disk.v1.trie.DocLengthsWriter} appends to {@code DOC_LENGTHS}):
 * <ol>
 *     <li>the standard SAI codec header;</li>
 *     <li>one block-packed long per segment rowId in {@code [0, maxRowIdWithValue]}, in rowId order, written with
 *         the existing {@link BlockPackedWriter} bitpack machinery (the same rowId -> long pattern used by
 *         {@code TOKEN_VALUES}). Rows without an indexed value store {@code 0};</li>
 *     <li>a presence bitmap of {@code ceil(valueCount / 64)} raw 64-bit words, one bit per rowId (bit
 *         {@code rowId & 63} of word {@code rowId >>> 6}), distinguishing real values from missing/null rows.
 *         This is the null-handling choice: a sentinel alone is impossible because every long is a legal encoded
 *         value, so a companion bitmap is written after the (compressed) values;</li>
 *     <li>the standard SAI codec footer (so whole-file checksum validation keeps working).</li>
 * </ol>
 * The block-packed metadata offset, block size, value count and bitmap offset are recorded as attributes of the
 * {@code COLUMN_VALUES} entry of the segment's {@link SegmentMetadata.ComponentMetadataMap}, from which
 * {@link ColumnValuesReader} can reopen the segment.
 * <p>
 * Values are encoded as "raw indexable longs": the fixed-width byte-comparable encoding that the kd-tree stores for
 * the value (see {@link org.apache.cassandra.index.sai.utils.TypeUtil#toComparableBytes}), interpreted as an
 * unsigned big-endian integer and zero-extended to a long. This is lossless and order-preserving for all numeric
 * types whose index encoding is at most 8 bytes; eligibility is decided by
 * {@link org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat#supportsColumnValues}.
 * <p>
 * If (stale memtable index entries) the same rowId is seen with multiple values, the last visited value wins
 * (values are visited in term order, so this is the greatest indexed term for the rowId). Consumers requiring
 * exactness under updates must resolve such rows from the reconciled row data (see docs/sai-parity/aggregations.md,
 * section 1.4).
 */
@NotThreadSafe
public class ColumnValuesWriter implements Closeable
{
    /** Attribute keys of the {@code COLUMN_VALUES} entry in the segment {@link SegmentMetadata.ComponentMetadataMap} */
    public static final String ATTR_VALUE_COUNT = "valueCount";
    public static final String ATTR_BLOCK_SIZE = "blockSize";
    public static final String ATTR_BLOCK_META_OFFSET = "blockMetaOffset";
    public static final String ATTR_BITMAP_OFFSET = "presenceBitmapOffset";

    private final IndexOutputWriter output;
    private final long startOffset;
    private final int blockSize;
    private final IntLongHashMap values = new IntLongHashMap();
    private int maxRowId = -1;
    private boolean completed = false;

    /**
     * Creates a writer if (and only if) the on-disk format of the provided components declares the
     * {@code COLUMN_VALUES} component for the index being written; this is the case for numeric, non-collection
     * indexes on versions at least {@link org.apache.cassandra.index.sai.disk.format.Version#AGGREGATION_EARLIEST}.
     * Using the declared component set as the single source of truth keeps the write path in exact agreement with
     * component discovery and validation.
     *
     * @return a writer, or {@code null} if the component is not written for this index/version.
     */
    public static @Nullable ColumnValuesWriter createIfExpected(IndexComponents.ForWrite components) throws IOException
    {
        return components.expectedComponentsForVersion().contains(IndexComponentType.COLUMN_VALUES)
               ? new ColumnValuesWriter(components)
               : null;
    }

    public ColumnValuesWriter(IndexComponents.ForWrite components) throws IOException
    {
        this(components, NumericValuesWriter.BLOCK_SIZE);
    }

    public ColumnValuesWriter(IndexComponents.ForWrite components, int blockSize) throws IOException
    {
        this.output = components.addOrGet(IndexComponentType.COLUMN_VALUES).openOutput(true);
        this.startOffset = output.getFilePointer();
        this.blockSize = blockSize;
        SAICodecUtils.writeHeader(output);
    }

    /**
     * Wraps the given point values so that every (rowId, packedValue) pair visited while the kd-tree is written is
     * also recorded by this writer. This mirrors {@link SegmentMetadataBuilder#intercept(MutableOneDimPointValues)}.
     */
    public MutableOneDimPointValues intercept(MutableOneDimPointValues values)
    {
        return new PointValuesInterceptor(values, this);
    }

    /**
     * Records the indexed value of the provided segment rowId. May be called multiple times for the same rowId
     * (stale index entries); the last call wins.
     *
     * @param segmentRowId the segment rowId
     * @param packedValue the fixed-width byte-comparable encoding of the value, as stored by the kd-tree; at most
     *                    8 bytes
     */
    public void add(int segmentRowId, byte[] packedValue, int length)
    {
        assert segmentRowId >= 0 : "Illegal segment row id: " + segmentRowId;
        values.put(segmentRowId, encode(packedValue, length));
        maxRowId = Math.max(maxRowId, segmentRowId);
    }

    /**
     * Encodes at most 8 bytes of a fixed-width byte-comparable value as an unsigned big-endian, zero-extended long.
     */
    public static long encode(byte[] packedValue, int length)
    {
        assert length <= Long.BYTES : "Cannot encode " + length + " bytes as a long";
        long encoded = 0;
        for (int i = 0; i < length; i++)
            encoded = (encoded << 8) | (packedValue[i] & 0xFFL);
        return encoded;
    }

    /**
     * The inverse of {@link #encode}: writes the low {@code length} bytes of the encoded long, big-endian, into a
     * fixed-width byte-comparable buffer.
     */
    public static byte[] decode(long encoded, int length)
    {
        assert length <= Long.BYTES : "Cannot decode " + length + " bytes from a long";
        byte[] bytes = new byte[length];
        for (int i = length - 1; i >= 0; i--)
        {
            bytes[i] = (byte) (encoded & 0xFF);
            encoded >>>= 8;
        }
        return bytes;
    }

    /**
     * Writes the recorded values and presence bitmap to the component file and records the segment's
     * {@code COLUMN_VALUES} metadata in the provided map. Must be called at most once, after all values have been
     * added (i.e. after the kd-tree writer consumed the intercepted point values).
     */
    public void complete(SegmentMetadata.ComponentMetadataMap componentsMetadata) throws IOException
    {
        assert !completed : "ColumnValuesWriter already completed";
        completed = true;

        long valueCount = maxRowId + 1L;

        BlockPackedWriter writer = new BlockPackedWriter(output, blockSize);
        for (int rowId = 0; rowId <= maxRowId; rowId++)
            writer.add(values.getOrDefault(rowId, 0L));
        long blockMetaOffset = writer.finish();

        long bitmapOffset = output.getFilePointer();
        int numWords = Math.toIntExact((valueCount + 63) >>> 6);
        for (int w = 0; w < numWords; w++)
        {
            long word = 0;
            int base = w << 6;
            for (int bit = 0; bit < 64 && base + bit <= maxRowId; bit++)
            {
                if (values.containsKey(base + bit))
                    word |= 1L << bit;
            }
            output.writeLong(word);
        }

        SAICodecUtils.writeFooter(output);

        Map<String, String> attributes = new HashMap<>(4);
        attributes.put(ATTR_VALUE_COUNT, Long.toString(valueCount));
        attributes.put(ATTR_BLOCK_SIZE, Integer.toString(blockSize));
        attributes.put(ATTR_BLOCK_META_OFFSET, Long.toString(blockMetaOffset));
        attributes.put(ATTR_BITMAP_OFFSET, Long.toString(bitmapOffset));

        long length = output.getFilePointer() - startOffset;
        componentsMetadata.put(IndexComponentType.COLUMN_VALUES, -1, startOffset, length, attributes);
    }

    @Override
    public void close() throws IOException
    {
        output.close();
    }

    /**
     * Delegates every call to the wrapped {@link MutableOneDimPointValues} and records visited points, following
     * the pattern of {@code SegmentMetadataBuilder.MutableOneDimPointValuesInterceptor}.
     */
    private static class PointValuesInterceptor extends MutableOneDimPointValues
    {
        private final MutableOneDimPointValues values;
        private final ColumnValuesWriter writer;

        private PointValuesInterceptor(MutableOneDimPointValues values, ColumnValuesWriter writer)
        {
            this.values = values;
            this.writer = writer;
        }

        @Override
        public int getDocCount()
        {
            return values.getDocCount();
        }

        @Override
        public long size()
        {
            return values.size();
        }

        @Override
        public void getValue(int i, BytesRef packedValue)
        {
            values.getValue(i, packedValue);
        }

        @Override
        public byte getByteAt(int i, int k)
        {
            return values.getByteAt(i, k);
        }

        @Override
        public int getDocID(int i)
        {
            return values.getDocID(i);
        }

        @Override
        public void swap(int i, int j)
        {
            values.swap(i, j);
        }

        @Override
        public byte[] getMinPackedValue()
        {
            return values.getMinPackedValue();
        }

        @Override
        public byte[] getMaxPackedValue()
        {
            return values.getMaxPackedValue();
        }

        @Override
        public int getNumDimensions()
        {
            return values.getNumDimensions();
        }

        @Override
        public int getBytesPerDimension()
        {
            return values.getBytesPerDimension();
        }

        @Override
        public int getNumIndexDimensions() throws IOException
        {
            return values.getNumIndexDimensions();
        }

        @Override
        public PointTree getPointTree() throws IOException
        {
            return values.getPointTree();
        }

        @Override
        public void intersect(IntersectVisitor visitor) throws IOException
        {
            values.intersect((docID, packedValue) -> {
                writer.add(docID, packedValue, packedValue.length);
                visitor.visit(docID, packedValue);
            });
        }
    }
}
