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

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;
import java.util.stream.IntStream;

import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

/**
 * Vectors of unit length, their exact neighbours, and graphs built as the vector stores are to build them.
 */
final class VectorData
{
    static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();
    static final VectorSimilarityFunction COSINE = VectorSimilarityFunction.COSINE;
    static final int DEGREE = 32;
    static final int CONSTRUCTION_BEAM = 100;

    private VectorData()
    {
    }

    /**
     * Points around centres that are themselves in groups, so that neighbours are found within and across clusters.
     */
    static VectorFloat<?>[] clustered(int count, int dimension, long seed)
    {
        // the centres do not depend on the seed, so that queries fall among the vectors
        Random random = new Random(1);
        int clusters = 100;
        float[][] centres = new float[clusters][dimension];
        for (int c = 0; c < clusters; c++)
        {
            for (int d = 0; d < dimension; d++)
                centres[c][d] = (float) random.nextGaussian() + (c < 10 ? 0 : centres[c % 10][d]);
        }
        random = new Random(seed);
        VectorFloat<?>[] vectors = new VectorFloat<?>[count];
        for (int i = 0; i < count; i++)
        {
            float[] centre = centres[random.nextInt(clusters)];
            float[] values = new float[dimension];
            for (int d = 0; d < dimension; d++)
                values[d] = centre[d] + (float) random.nextGaussian();
            vectors[i] = unit(values);
        }
        return vectors;
    }

    static VectorFloat<?> unit(float[] values)
    {
        VectorFloat<?> vector = TYPES.createFloatVector(values);
        VectorUtil.l2normalize(vector);
        return vector;
    }

    /**
     * @param file in the format "fvecs": before each vector its dimension, little endian
     * @param dimension the first components that are taken
     */
    static VectorFloat<?>[] read(Path file, int count, int dimension) throws IOException
    {
        VectorFloat<?>[] vectors = new VectorFloat<?>[count];
        try (FileChannel channel = FileChannel.open(file))
        {
            ByteBuffer head = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
            if (channel.read(head, 0) != Integer.BYTES || head.getInt(0) < dimension)
                throw new IOException("No vectors of dimension " + dimension + " in " + file);
            ByteBuffer buffer = ByteBuffer.allocateDirect(Integer.BYTES + head.getInt(0) * Float.BYTES)
                                          .order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < count; i++)
            {
                buffer.clear();
                while (buffer.hasRemaining())
                {
                    if (channel.read(buffer) < 0)
                        throw new EOFException();
                }
                buffer.position(Integer.BYTES);
                float[] values = new float[dimension];
                buffer.asFloatBuffer().get(values);
                vectors[i] = unit(values);
            }
        }
        return vectors;
    }

    static RandomAccessVectorValues values(VectorFloat<?>[] vectors)
    {
        return new ListRandomAccessVectorValues(Arrays.asList(vectors), vectors[0].length());
    }

    /**
     * @return for each query the similarity of the k-th best accepted vector: a result is one of the k best when it is
     * at least as similar, whichever of several equal vectors it is
     */
    static float[] kthSimilarities(VectorFloat<?>[] vectors, VectorFloat<?>[] queries, int k, Bits accepted, ForkJoinPool pool)
    {
        float[] kth = new float[queries.length];
        parallel(pool, queries.length, q -> {
            float[] similarities = new float[vectors.length];
            for (int i = 0; i < vectors.length; i++)
                similarities[i] = accepted.get(i) ? COSINE.compare(queries[q], vectors[i]) : -1;
            Arrays.sort(similarities);
            kth[q] = similarities[vectors.length - k];
        });
        return kth;
    }

    static void parallel(ForkJoinPool pool, int count, IntConsumer task)
    {
        pool.submit(() -> IntStream.range(0, count).parallel().forEach(task)).join();
    }

    /**
     * Inserts the vectors in the order of their ordinals, as they would come from a log, by all the threads of the pool.
     */
    static ImmutableGraphIndex build(BuildScoreProvider scores, VectorFloat<?>[] vectors, ForkJoinPool pool) throws IOException
    {
        return build(scores, values(vectors), pool);
    }

    static ImmutableGraphIndex build(BuildScoreProvider scores, RandomAccessVectorValues vectors, ForkJoinPool pool)
    throws IOException
    {
        return build(scores, vectors, pool, IntStream.range(0, vectors.size()).toArray(), false, false);
    }

    /**
     * @param order the ordinals to insert, in this order; the graph has no node for the others
     * @param isHierarchical whether some of the nodes are in upper levels too, where the walks then begin
     * @param isRefined whether the edges are improved at the end, which jvector only does with upper levels
     */
    @SuppressWarnings("deprecation")
    static ImmutableGraphIndex build(BuildScoreProvider scores, RandomAccessVectorValues vectors, ForkJoinPool pool,
                                     int[] order, boolean isHierarchical, boolean isRefined) throws IOException
    {
        try (GraphIndexBuilder builder = new GraphIndexBuilder(scores, vectors.dimension(), DEGREE, CONSTRUCTION_BEAM,
                                                               1.2f, 1.2f, isHierarchical, isRefined, pool, pool))
        {
            AtomicInteger next = new AtomicInteger();
            parallel(pool, pool.getParallelism(), thread -> {
                RandomAccessVectorValues own = vectors.isValueShared() ? vectors.copy() : vectors;
                for (int i = next.getAndIncrement(); i < order.length; i = next.getAndIncrement())
                    builder.addGraphNode(order[i], own.getVector(order[i]));
            });
            builder.cleanup();
            return builder.getGraph();
        }
    }
}
