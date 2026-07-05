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

package org.apache.cassandra.test.microbench.index.sai.v1;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.aggregation.GroupMetrics;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.ColumnValuesReader;
import org.apache.cassandra.index.sai.disk.v1.ColumnValuesWriter;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Compares the per-rowid random-access read path of the {@code COLUMN_VALUES} forward index
 * ({@link ColumnValuesReader#hasValue}/{@link ColumnValuesReader#get}: a file seek + 8-byte read into the
 * presence bitmap plus a random block-packed lookup per row) with the batched sequential cursor
 * ({@link ColumnValuesReader#cursor()}: cached bitmap words, block-decoded values) that the metric-aggregation
 * fold uses since opensearch-catchup PERF-FU2, and the end-to-end metric fold (cursor + accumulate into a
 * {@link GroupMetrics.Partial}) before and after the primitive-space accumulation of opensearch-catchup
 * PERF-FU5 ({@code cursorFoldAddRaw}: per-row ByteBuffer allocation + type-dispatched deserialize +
 * comparator min/max, vs {@code cursorFoldAddEncoded}: allocation-free primitive fold). One invocation folds a
 * full ascending pass over a large segment, at posting strides emulating dense (stride 1) and selective
 * (stride 16) group postings.
 */
@Fork(value = 1)
@Warmup(iterations = 2, time = 3)
@Measurement(iterations = 3, time = 3)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
public class ColumnValuesScanBench
{
    @Param({ "5000000" })
    public int numRows;

    /** Distance between consecutive posting rowIds of the emulated scan. */
    @Param({ "1", "16" })
    public int stride;

    private java.io.File tempDir;
    private FileHandle file;
    private ColumnValuesReader reader;

    @Setup(Level.Trial)
    public void setup() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        SAIUtil.setCurrentVersion(Version.AGGREGATION_EARLIEST);

        tempDir = Files.createTempDirectory("jmh-column-values").toFile();
        Descriptor descriptor = new Descriptor(new File(tempDir), "ks", "cv_bench", Util.newUUIDGen().get());
        IndexDescriptor indexDescriptor = IndexDescriptor.empty(descriptor);
        IndexContext indexContext = SAITester.createIndexContext("cv_bench_idx", LongType.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        Random random = new Random(42);
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(LongType.instance)];
        try (ColumnValuesWriter writer = ColumnValuesWriter.createIfExpected(components, numRows - 1, null))
        {
            if (writer == null)
                throw new IllegalStateException("COLUMN_VALUES not expected for this version/index");
            for (int rowId = 0; rowId < numRows; rowId++)
            {
                if (random.nextInt(10) == 0)
                    continue; // ~10% null rows, exercising the presence bitmap
                TypeUtil.toComparableBytes(LongType.instance.decompose((long) random.nextInt(100_000)), LongType.instance, buffer);
                writer.add(rowId, buffer, buffer.length);
            }
            writer.complete(metadataMap);
        }

        file = components.get(IndexComponentType.COLUMN_VALUES).createFileHandle();
        reader = new ColumnValuesReader(file, metadataMap.get(IndexComponentType.COLUMN_VALUES));
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException
    {
        if (reader != null)
            reader.close(); // also closes the file handle
        if (tempDir != null)
            FileUtils.deleteRecursive(new File(tempDir));
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    public void perRowIdFold(Blackhole bh) throws IOException
    {
        for (int rowId = 0; rowId < numRows; rowId += stride)
        {
            if (reader.hasValue(rowId))
                bh.consume(reader.get(rowId));
        }
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    public void batchedCursorFold(Blackhole bh) throws IOException
    {
        ColumnValuesReader.Cursor cursor = reader.cursor();
        for (int rowId = 0; rowId < numRows; rowId += stride)
        {
            if (cursor.hasValue(rowId))
                bh.consume(cursor.get(rowId));
        }
    }

    /**
     * End-to-end metric fold before opensearch-catchup PERF-FU5: batched cursor reads accumulated through the
     * ByteBuffer path (a fresh raw buffer per row, type-dispatched deserialize for the sum, comparator-based
     * min/max).
     */
    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    public void cursorFoldAddRaw(Blackhole bh) throws IOException
    {
        GroupMetrics.Partial partial = new GroupMetrics.Partial(LongType.instance);
        ColumnValuesReader.Cursor cursor = reader.cursor();
        for (int rowId = 0; rowId < numRows; rowId += stride)
        {
            if (cursor.hasValue(rowId))
                partial.addRaw(ColumnValuesReader.toRawValue(cursor.get(rowId), LongType.instance));
        }
        bh.consume(partial.serialize());
    }

    /**
     * End-to-end metric fold since opensearch-catchup PERF-FU5: batched cursor reads accumulated through the
     * allocation-free primitive path ({@link GroupMetrics.Partial#addEncoded}).
     */
    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    public void cursorFoldAddEncoded(Blackhole bh) throws IOException
    {
        GroupMetrics.Partial partial = new GroupMetrics.Partial(LongType.instance);
        ColumnValuesReader.Cursor cursor = reader.cursor();
        for (int rowId = 0; rowId < numRows; rowId += stride)
        {
            if (cursor.hasValue(rowId))
                partial.addEncoded(cursor.get(rowId));
        }
        bh.consume(partial.serialize());
    }
}
