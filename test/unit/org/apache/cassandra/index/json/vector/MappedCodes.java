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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;

import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.ASHVectors;
import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorUtilSupport;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

/**
 * The codes of the vectors of a segment in a file of our own, by ordinal, and the scores of a query against the mapping
 * of that file. jvector's {@code PQVectors} and {@code ASHVectors} keep the codes in heap arrays. Its kernels take
 * arrays too, so the codes of the neighbours of a node are copied into a small buffer before they are scored.
 * <p>
 * The file is one mapping, so it has at most 2 GB.
 */
abstract class MappedCodes
{
    private static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();
    /** The codes that are copied at once: the neighbours of a node. */
    private static final int BATCH = 32;

    final int codeBytes;
    private final ByteBuffer mapping;

    private MappedCodes(ByteBuffer mapping, int codeBytes)
    {
        this.mapping = mapping;
        this.codeBytes = codeBytes;
    }

    abstract ScoreFunction.ApproximateScoreFunction scoreFunction(VectorFloat<?> query);

    /** @return a hash of the code of the vector: copies have the same one */
    long hash(int node)
    {
        long hash = 0;
        int position = node * codeBytes;
        int end = position + codeBytes;
        for (; position + Long.BYTES <= end; position += Long.BYTES)
            hash = mix(hash ^ mapping.getLong(position));
        for (; position < end; position++)
            hash = mix(hash ^ mapping.get(position));
        return hash;
    }

    private static long mix(long value)
    {
        long mixed = (value ^ value >>> 32) * 0x9E3779B97F4A7C15L;
        return mixed ^ mixed >>> 29;
    }

    /**
     * Scores codes that were copied to the heap.
     */
    private interface Kernel
    {
        float similarity(int offset);
    }

    /**
     * @param codes the buffer of the kernel
     */
    private ScoreFunction.ApproximateScoreFunction scoreFunction(byte[] codes, Kernel kernel)
    {
        ByteBuffer source = mapping.duplicate();
        return new ScoreFunction.ApproximateScoreFunction()
        {
            private void copy(int node, int to)
            {
                source.position(node * codeBytes);
                source.get(codes, to, codeBytes);
            }

            @Override
            public float similarityTo(int node)
            {
                copy(node, 0);
                return kernel.similarity(0);
            }

            @Override
            public boolean supportsBatchScoring()
            {
                return true;
            }

            @Override
            public void similarityTo(int[] nodes, int count, float[] scores)
            {
                for (int first = 0; first < count; first += BATCH)
                {
                    int batch = Math.min(BATCH, count - first);
                    for (int i = 0; i < batch; i++)
                        copy(nodes[first + i], i * codeBytes);
                    for (int i = 0; i < batch; i++)
                        scores[first + i] = kernel.similarity(i * codeBytes);
                }
            }
        };
    }

    static void write(PQVectors vectors, FileChannel file) throws IOException
    {
        ByteBuffer buffer = ByteBuffer.allocateDirect(1 << 20);
        for (int i = 0; i < vectors.count(); i++)
        {
            ByteSequence<?> code = vectors.get(i);
            if (buffer.remaining() < code.length())
                drain(buffer, file);
            buffer.put((byte[]) code.get(), code.offset(), code.length());
        }
        drain(buffer, file);
    }

    private static void drain(ByteBuffer buffer, FileChannel file) throws IOException
    {
        buffer.flip();
        while (buffer.hasRemaining())
            file.write(buffer);
        buffer.clear();
    }

    /**
     * Product quantization compared by cosine, without a global centroid.
     */
    static MappedCodes cosine(ProductQuantization pq, FileChannel file) throws IOException
    {
        int subspaces = pq.getSubspaceCount();
        int clusters = pq.getClusterCount();
        // jvector has the same table, in a method that is not public
        VectorFloat<?> squaredLengths = TYPES.createFloatVector(subspaces * clusters);
        for (int m = 0; m < subspaces; m++)
        {
            VectorFloat<?> codebook = pq.getCodebookVector(m);
            int size = pq.getSubvectorSize(m);
            for (int c = 0; c < clusters; c++)
                squaredLengths.set(m * clusters + c, VectorUtil.dotProduct(codebook, c * size, codebook, c * size, size));
        }
        return new MappedCodes(file.map(FileChannel.MapMode.READ_ONLY, 0, file.size()), subspaces)
        {
            @Override
            ScoreFunction.ApproximateScoreFunction scoreFunction(VectorFloat<?> query)
            {
                VectorFloat<?> sums = TYPES.createFloatVector(subspaces * clusters);
                pq.calculatePartialSums(query, VectorSimilarityFunction.DOT_PRODUCT, sums);
                float squaredLength = VectorUtil.dotProduct(query, query);
                int[] scratch = new int[VectorUtil.gatherScratchLength()];
                byte[] codes = new byte[BATCH * codeBytes];
                ByteSequence<?> sequence = TYPES.createByteSequence(codes);
                return super.scoreFunction(codes, offset ->
                    (1 + VectorUtil.pqDecodedCosineSimilarity(sequence, offset, subspaces, clusters, sums, squaredLengths,
                                                              squaredLength, scratch)) / 2);
            }
        };
    }

    /**
     * Each code is its scale and its offset as floats, then its body.
     */
    static void write(ASHVectors vectors, FileChannel file) throws IOException
    {
        ByteBuffer buffer = ByteBuffer.allocateDirect(1 << 20).order(ByteOrder.BIG_ENDIAN);
        for (int i = 0; i < vectors.count(); i++)
        {
            AsymmetricHashing.QuantizedVector code = vectors.get(i);
            if (buffer.remaining() < 2 * Float.BYTES + code.extraBits.length)
                drain(buffer, file);
            buffer.putFloat(code.scale).putFloat(code.offset).put(code.extraBits);
        }
        drain(buffer, file);
    }

    /**
     * Asymmetric hashing by cosine, with codes of two or four bits for each dimension and one landmark.
     */
    static MappedCodes cosine(AsymmetricHashing ash, FileChannel file) throws IOException
    {
        int dimensions = ash.quantizedDim;
        int bits = ash.bitsPerDimension;
        int header = 2 * Float.BYTES;
        int bytes = header + AsymmetricHashing.QuantizedVector.bodyBytesForDims(dimensions, bits);
        VectorUtilSupport kernels = VectorizationProvider.getInstance().getVectorUtilSupport();
        return new MappedCodes(file.map(FileChannel.MapMode.READ_ONLY, 0, file.size()), bytes)
        {
            @Override
            ScoreFunction.ApproximateScoreFunction scoreFunction(VectorFloat<?> query)
            {
                VectorFloat<?> unit = query.copy();
                VectorUtil.l2normalize(unit);
                float[] values = new float[unit.length()];
                for (int i = 0; i < values.length; i++)
                    values[i] = unit.get(i);
                float[] projected = new float[dimensions];
                ash.stiefelTransform.projectQuery(values, projected);
                float ofLandmark = VectorUtil.dotProduct(unit, ash.landmarks[0]);
                float[] prepared = kernels.supportsAshProjectionScoring()
                                   ? kernels.ashPrepareProjectionQuery(projected, dimensions, bits)
                                   : null;
                byte[] codes = new byte[BATCH * codeBytes];
                ByteBuffer headers = ByteBuffer.wrap(codes);
                return super.scoreFunction(codes, offset -> {
                    float dot = prepared == null
                                ? kernels.ashProjectionDot(projected, codes, offset + header, dimensions, bits)
                                : kernels.ashProjectionDotPrepared(prepared, codes, offset + header, dimensions, bits);
                    return (1 + headers.getFloat(offset) * dot + ofLandmark + headers.getFloat(offset + Float.BYTES)) / 2;
                });
            }
        };
    }
}
