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
import java.nio.ByteBuffer;
import java.util.Map;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.disk.v1.bitpack.AbstractBlockPackedReader;
import org.apache.cassandra.index.sai.disk.v1.bitpack.BlockPackedReader;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesMeta;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Reads the per-segment {@link IndexComponentType#COLUMN_VALUES} forward index written by
 * {@link ColumnValuesWriter}: a segmentRowId -> encoded-long store plus a presence bitmap distinguishing rows with
 * a value from rows without one (null/missing value, or a row that was simply not indexed).
 * <p>
 * The reader is opened from the per-index components of a segment via {@link #open(PerIndexFiles, SegmentMetadata)},
 * and takes ownership of the provided {@link FileHandle} (it is closed when the reader is closed).
 */
@NotThreadSafe
public class ColumnValuesReader implements Closeable
{
    private final FileHandle file;
    private final AbstractBlockPackedReader values;
    private final IndexInputReader bitmapInput;
    private final long bitmapOffset;
    private final long valueCount;

    /**
     * @param file the {@code COLUMN_VALUES} file handle; the reader takes ownership and closes it with the reader.
     * @param componentMetadata the segment's {@code COLUMN_VALUES} component metadata, as written by
     *                          {@link ColumnValuesWriter#complete}.
     */
    public ColumnValuesReader(FileHandle file, SegmentMetadata.ComponentMetadata componentMetadata) throws IOException
    {
        this.file = file;
        Map<String, String> attributes = componentMetadata.attributes;
        this.valueCount = Long.parseLong(attributes.get(ColumnValuesWriter.ATTR_VALUE_COUNT));
        int blockSize = Integer.parseInt(attributes.get(ColumnValuesWriter.ATTR_BLOCK_SIZE));
        long blockMetaOffset = Long.parseLong(attributes.get(ColumnValuesWriter.ATTR_BLOCK_META_OFFSET));
        this.bitmapOffset = Long.parseLong(attributes.get(ColumnValuesWriter.ATTR_BITMAP_OFFSET));
        this.values = new BlockPackedReader(file, new NumericValuesMeta(valueCount, blockSize, blockMetaOffset)).open();
        try
        {
            this.bitmapInput = IndexFileUtils.instance().openInput(file);
        }
        catch (Throwable t)
        {
            // the LongArray wraps its own reader over the file handle, which only LongArray.close() closes;
            // without this, a failed second open would leak it (the recovery path in open() and external callers
            // only close the FileHandle, which does not close readers created from it)
            FileUtils.closeQuietly(values);
            throw t;
        }
    }

    /**
     * Opens a reader over the {@code COLUMN_VALUES} component of the provided segment.
     *
     * @return the reader, or {@code null} if the segment has no {@code COLUMN_VALUES} component (e.g. it was
     *         written before {@link org.apache.cassandra.index.sai.disk.format.Version#AGGREGATION_EARLIEST}, or the
     *         index type is not eligible).
     */
    public static @Nullable ColumnValuesReader open(PerIndexFiles indexFiles, SegmentMetadata metadata) throws IOException
    {
        SegmentMetadata.ComponentMetadata componentMetadata = metadata.componentMetadatas.getOptional(IndexComponentType.COLUMN_VALUES);
        if (componentMetadata == null)
            return null;

        FileHandle file = indexFiles.columnValues();
        try
        {
            return new ColumnValuesReader(file, componentMetadata);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(file);
            throw t;
        }
    }

    /**
     * @return the number of value slots in this segment, i.e. one plus the greatest segment rowId that has a value.
     *         RowIds at or beyond this count have no value.
     */
    public long valueCount()
    {
        return valueCount;
    }

    /**
     * @return true if the provided segment rowId has an indexed value (i.e. the row's indexed column was non-null).
     */
    public boolean hasValue(int segmentRowId) throws IOException
    {
        if (segmentRowId < 0 || segmentRowId >= valueCount)
            return false;

        bitmapInput.seek(bitmapOffset + ((segmentRowId >>> 6) * 8L));
        return (bitmapInput.readLong() & (1L << (segmentRowId & 63))) != 0;
    }

    /**
     * Returns the encoded value of the provided segment rowId: the fixed-width byte-comparable index encoding of
     * the column value, zero-extended to a long (see {@link ColumnValuesWriter#encode}). Returns {@code 0} for rows
     * without a value; use {@link #hasValue} to distinguish a real zero from a missing value.
     */
    public long get(int segmentRowId) throws IOException
    {
        if (segmentRowId < 0 || segmentRowId >= valueCount)
            return 0;

        return values.get(segmentRowId);
    }

    /**
     * Opens a scan cursor over this reader: a batched access path optimized for (mostly) ascending rowId
     * streams, such as the per-term posting lists the metric-aggregation fold consumes (opensearch-catchup
     * PERF-FU2). Any access order is <em>correct</em>, but clustered/ascending access is what the caching is
     * designed for:
     * <ul>
     *   <li>the presence bitmap is read in cached 64-bit words — one {@code seek+readLong} per 64 consecutive
     *       rowIds instead of one per rowId (see {@link #hasValue});</li>
     *   <li>the packed values are read through a block-caching view of the block-packed store: the block decoder
     *       state is resolved once per block and every rowId inside the block is served through it (see
     *       {@link AbstractBlockPackedReader#blockCachingReader()}). Values are decoded on demand rather than
     *       eagerly buffered per block: eager whole-block buffering measured strictly slower at every access
     *       density (the per-block decoder is itself buffer-backed), see the PERF-FU2 microbenchmark.</li>
     * </ul>
     * The cursor shares the reader's inputs (the reader is {@link NotThreadSafe} as a whole) and holds no
     * resources of its own; it must simply not outlive the reader. The random-access {@link #hasValue(int)} /
     * {@link #get(int)} methods are untouched and can be interleaved freely (both seek before every read).
     */
    public Cursor cursor()
    {
        return new Cursor();
    }

    /** See {@link #cursor()}. */
    @NotThreadSafe
    public final class Cursor
    {
        /** Index of the cached presence-bitmap word, or -1 if none is cached. */
        private long cachedWordIndex = -1;
        private long cachedWord;

        private final AbstractBlockPackedReader.BlockCachingReader blockValues = values.blockCachingReader();

        private Cursor()
        {
        }

        /**
         * Same as {@link ColumnValuesReader#hasValue(int)}, reading the presence bitmap through the cursor's
         * cached word.
         */
        public boolean hasValue(int segmentRowId) throws IOException
        {
            if (segmentRowId < 0 || segmentRowId >= valueCount)
                return false;

            long wordIndex = segmentRowId >>> 6;
            if (wordIndex != cachedWordIndex)
            {
                bitmapInput.seek(bitmapOffset + wordIndex * 8L);
                cachedWord = bitmapInput.readLong();
                cachedWordIndex = wordIndex;
            }
            return (cachedWord & (1L << (segmentRowId & 63))) != 0;
        }

        /**
         * Same as {@link ColumnValuesReader#get(int)}, reading the value through the cursor's block-caching view.
         */
        public long get(int segmentRowId)
        {
            if (segmentRowId < 0 || segmentRowId >= valueCount)
                return 0;

            return blockValues.get(segmentRowId);
        }
    }

    /**
     * Decodes an encoded value returned by {@link #get} back to the raw serialized value of the given type.
     */
    public static ByteBuffer toRawValue(long encoded, AbstractType<?> type)
    {
        byte[] bytes = ColumnValuesWriter.decode(encoded, TypeUtil.fixedSizeOf(type));
        return TypeUtil.fromComparableBytes(ByteComparable.preencoded(TypeUtil.BYTE_COMPARABLE_VERSION, bytes),
                                            type,
                                            TypeUtil.BYTE_COMPARABLE_VERSION);
    }

    @Override
    public void close() throws IOException
    {
        try
        {
            FileUtils.close(values, bitmapInput);
        }
        finally
        {
            FileUtils.closeQuietly(file);
        }
    }
}
