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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ForkJoinPool;
import java.util.stream.IntStream;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Makes small segments, and compares the files of a store with what they were made of.
 */
final class StoreTester
{
    static final String NONCE = "0123456789abcdeffedcba9876543210";
    /** A record has the NVQ vector from this dimension on, and the full one with fewer. */
    static final int NVQ_DIMENSION = 32;
    static final int SMALL_DIMENSION = 4;

    private StoreTester()
    {
    }

    static VectorStoreFiles.Options options(int dimension)
    {
        return options(dimension, MemoryLocker.NONE);
    }

    static VectorStoreFiles.Options options(int dimension, MemoryLocker locker)
    {
        // what is released is closed at once, for the tests to look at
        return new VectorStoreFiles.Options(NONCE, dimension, COSINE, locker, Runnable::run, Runnable::run);
    }

    static StoreDirectory directory(Path path, int dimension, VectorSimilarityFunction similarity)
    {
        return new StoreDirectory(path, new StoreId(NONCE, 1), dimension, similarity, MemoryLocker.NONE, Runnable::run, Runnable::run);
    }

    static final class Source implements VectorSource
    {
        final long[] ids;
        final long[] tokens;
        final Bytes[] keys;
        final VectorFloat<?>[] vectors;

        private Source(int count)
        {
            ids = new long[count];
            tokens = new long[count];
            keys = new Bytes[count];
            vectors = new VectorFloat<?>[count];
        }

        @Override
        public int size()
        {
            return ids.length;
        }

        @Override
        public long id(int ordinal)
        {
            return ids[ordinal];
        }

        int ordinal(long id)
        {
            return Arrays.binarySearch(ids, id);
        }

        @Override
        public long token(int ordinal)
        {
            return tokens[ordinal];
        }

        @Override
        public Bytes key(int ordinal)
        {
            return keys[ordinal];
        }

        @Override
        public ByteBuffer stored(int ordinal)
        {
            return new StoredVectors(vectors[ordinal].length()).encode(vectors[ordinal]);
        }

        @Override
        public boolean areUnitLength()
        {
            for (VectorFloat<?> vector : vectors)
            {
                if (!StoredVectors.isUnitLength(vector))
                    return false;
            }
            return true;
        }
    }

    /** @return vectors with ids from the given one on, with holes, and keys of different lengths, one of them empty */
    static Source source(int count, int dimension, long firstId)
    {
        Source source = new Source(count);
        Random random = new Random(firstId);
        for (int i = 0; i < count; i++)
        {
            source.ids[i] = firstId + i * 3L;
            source.tokens[i] = random.nextLong();
            source.keys[i] = i == 5 ? Bytes.wrap() : Bytes.wrap(("key" + "x".repeat(i % 40) + i).getBytes(StandardCharsets.UTF_8));
            float[] values = new float[dimension];
            for (int d = 0; d < dimension; d++)
                values[d] = (float) random.nextGaussian();
            source.vectors[i] = VectorData.unit(values);
        }
        return source;
    }

    static ImmutableGraphIndex graph(Source source) throws IOException
    {
        return graph(source, COSINE, IntStream.range(0, source.size()).toArray());
    }

    /** @param ordinals those that get a node */
    static ImmutableGraphIndex graph(Source source, VectorSimilarityFunction similarity, int... ordinals) throws IOException
    {
        return VectorData.build(BuildScoreProvider.randomAccessScoreProvider(VectorData.values(source.vectors), similarity),
                                VectorData.values(source.vectors), ForkJoinPool.commonPool(), ordinals, false, false);
    }

    static ProductQuantization quantization(Source source, boolean isCentered)
    {
        return ProductQuantization.compute(VectorData.values(source.vectors), source.vectors[0].length() / 2, 256, isCentered);
    }

    static PQVectors encode(ProductQuantization quantization, Source source)
    {
        return (PQVectors) quantization.encodeAll(VectorData.values(source.vectors), ForkJoinPool.commonPool());
    }

    static VectorSegment write(VectorStoreFiles store, Source source) throws IOException
    {
        return store.newSegment(source, graph(source)).write();
    }

    static void append(VectorLog log, Source source) throws IOException
    {
        for (int i = 0; i < source.size(); i++)
        {
            if (log.kind() == VectorLog.Kind.RECENT)
                log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
            else
                log.append(source.ids[i], source.tokens[i], source.keys[i], source.stored(i), StoredVectors.isUnitLength(source.vectors[i]));
        }
    }

    /** Replays a log and compares it with the first vectors of the source: the stored ones for a bulk log. */
    static VectorLog.Scan replay(VectorLog log, Source source, int count) throws IOException
    {
        List<Long> positions = new ArrayList<>();
        VectorLog.Scan replay = log.replay((record, position) -> {
            assertIs(record, source, positions.size());
            positions.add(position);
        });
        assertThat(positions).hasSize(count);
        assertThat(replay.records).isEqualTo(count);
        VectorLog.Reader reader = log.newReader();
        for (int i = 0; i < count; i++)
        {
            if (log.kind() == VectorLog.Kind.RECENT)
                assertThat(reader.vector(positions.get(i))).isEqualTo(source.vectors[i]);
            else
                assertThat(reader.stored(positions.get(i))).isEqualTo(source.stored(i));
            assertIs(log.read(positions.get(i)), source, i);
        }
        return replay;
    }

    static void assertIs(VectorLog.Record record, Source source, int ordinal)
    {
        assertThat(record.id).isEqualTo(source.ids[ordinal]);
        assertThat(record.token).isEqualTo(source.tokens[ordinal]);
        assertThat(record.key).isEqualTo(source.keys[ordinal]);
        assertThat(record.isUnitLength).isEqualTo(StoredVectors.isUnitLength(source.vectors[ordinal]));
        if (record.stored == null)
            assertThat(record.vector).isEqualTo(source.vectors[ordinal]);
        else
            assertThat(record.stored).isEqualTo(source.stored(ordinal));
    }

    /** Makes the first vectors copies of one, in the order of token then key, as a run has to be. */
    static void makeCopies(Source source, int copies)
    {
        for (int i = 0; i < copies; i++)
        {
            source.vectors[i] = source.vectors[0];
            source.tokens[i] = i / 3;
            source.keys[i] = Bytes.wrap(new byte[]{ (byte) (100 + i) });
        }
    }

    /** Compares everything by ordinal, as it is read. */
    static void assertHolds(VectorSegment segment, Source source) throws IOException
    {
        assertThat(segment.size()).isEqualTo(source.size());
        VectorSource read = segment.newSource();
        for (int i = 0; i < source.size(); i++)
        {
            assertThat(read.id(i)).isEqualTo(source.ids[i]);
            assertThat(read.token(i)).isEqualTo(source.tokens[i]);
            assertThat(read.key(i)).isEqualTo(source.keys[i]);
            assertThat(read.stored(i)).isEqualTo(source.stored(i));
            assertThat(segment.ids().checksum(i)).isEqualTo(StoredVectors.checksum(source.stored(i)));
            assertThat(segment.ids().find(source.ids[i])).isEqualTo(i);
            assertThat(segment.ids().find(source.ids[i] + 1)).isEqualTo(-2 - i);
        }
        read.finish();
        assertThat(segment.ids().find(source.ids[0] - 1)).isEqualTo(-1);
    }

    /** The mappings of this process and its open files, to compare before and after. */
    static String openResources(Path directory) throws IOException
    {
        long mappings = 0;
        for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class))
        {
            if (pool.getName().startsWith("mapped"))
                mappings += pool.getCount();
        }
        StringBuilder open = new StringBuilder(mappings + " mappings");
        Path descriptors = Paths.get("/proc/self/fd");
        if (!Files.isDirectory(descriptors))
            return open.toString();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(descriptors))
        {
            for (Path descriptor : stream)
            {
                // that of the stream itself is closed again
                String target = Files.isSymbolicLink(descriptor) ? Files.readSymbolicLink(descriptor).toString() : "";
                if (target.startsWith(directory.toString()))
                    open.append(", ").append(target);
            }
        }
        return open.toString();
    }
}
