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
import java.util.Objects;

import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

/**
 * The codes of the vectors of a segment, by ordinal, one after the other behind the header of their file, and the scores
 * of a query against the mapping of that file. jvector's {@code PQVectors} keep the codes in heap arrays. Its kernels
 * take arrays too, so the codes of the neighbours of a node are copied into a small buffer before they are scored.
 */
public abstract class MappedCodes
{
    private static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();
    /** The codes that are copied at once: the neighbours of a node. */
    static final int BATCH = 32;

    final int codeBytes;
    private final MappedFile file;
    private final int size;

    MappedCodes(MappedFile file, int codeBytes)
    {
        this.file = file;
        this.codeBytes = codeBytes;
        this.size = Math.toIntExact((file.length() - VectorFileHeader.BYTES) / codeBytes);
    }

    static MappedCodes open(ReadFile file, Codebook codebook, VectorSimilarityFunction similarity,
                            int size) throws IOException
    {
        if (file.size() != VectorFileHeader.BYTES + size * (long) codebook.codeBytes())
            throw new CorruptVectorFileException(file.path() + " has " + file.size() + " bytes, which are not " + size
                                                 + " codes of " + codebook.codeBytes() + " bytes");
        return pq(new MappedFile(file), codebook.quantization(), similarity);
    }

    MappedFile file()
    {
        return file;
    }

    public int codeBytes()
    {
        return codeBytes;
    }

    /** Copies the code of a vector. */
    public void get(int ordinal, byte[] target, int offset)
    {
        file.get(position(ordinal), target, offset, codeBytes);
    }

    private long position(int ordinal)
    {
        return VectorFileHeader.BYTES + Objects.checkIndex(ordinal, size) * (long) codeBytes;
    }

    /** @return the scores of the query, for one thread */
    public abstract ScoreFunction.ApproximateScoreFunction scoreFunction(VectorFloat<?> query);

    /**
     * Scores codes that were copied to the heap.
     */
    interface Kernel
    {
        float similarity(int offset);
    }

    /**
     * @param codes the buffer of the kernel, for {@link #BATCH} codes
     */
    ScoreFunction.ApproximateScoreFunction scoreFunction(byte[] codes, Kernel kernel)
    {
        MappedFile.Copier copier = file.new Copier();
        return new ScoreFunction.ApproximateScoreFunction()
        {
            @Override
            public float similarityTo(int node)
            {
                copier.get(position(node), codes, 0, codeBytes);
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
                        copier.get(position(nodes[first + i]), codes, i * codeBytes, codeBytes);
                    for (int i = 0; i < batch; i++)
                        scores[first + i] = kernel.similarity(i * codeBytes);
                }
            }
        };
    }

    /**
     * Product quantization, with the scores of jvector's {@code PQDecoder}.
     */
    static MappedCodes pq(MappedFile file, ProductQuantization pq, VectorSimilarityFunction similarity)
    {
        int subspaces = pq.getSubspaceCount();
        int clusters = pq.getClusterCount();
        VectorFloat<?> squaredLengths = similarity == VectorSimilarityFunction.COSINE ? squaredLengths(pq) : null;
        return new MappedCodes(file, subspaces)
        {
            @Override
            public ScoreFunction.ApproximateScoreFunction scoreFunction(VectorFloat<?> query)
            {
                VectorFloat<?> sums = TYPES.createFloatVector(subspaces * clusters);
                pq.calculateCenteredPartialSums(query,
                                                similarity == VectorSimilarityFunction.EUCLIDEAN
                                                ? VectorSimilarityFunction.EUCLIDEAN
                                                : VectorSimilarityFunction.DOT_PRODUCT,
                                                sums);
                int[] scratch = new int[VectorUtil.gatherScratchLength()];
                byte[] codes = new byte[BATCH * codeBytes];
                ByteSequence<?> sequence = TYPES.createByteSequence(codes);
                switch (similarity)
                {
                    case COSINE:
                        VectorFloat<?> centroid = pq.getGlobalCentroid();
                        float squaredLength = centroid == null ? VectorUtil.dotProduct(query, query)
                                                               : VectorUtil.squareL2Distance(query, centroid);
                        return scoreFunction(codes, offset ->
                            (1 + VectorUtil.pqDecodedCosineSimilarity(sequence, offset, subspaces, clusters, sums,
                                                                      squaredLengths, squaredLength, scratch)) / 2);
                    case DOT_PRODUCT:
                        return scoreFunction(codes, offset ->
                            (1 + VectorUtil.assembleAndSum(sums, clusters, sequence, offset, subspaces, scratch)) / 2);
                    case EUCLIDEAN:
                        return scoreFunction(codes, offset ->
                            1 / (1 + VectorUtil.assembleAndSum(sums, clusters, sequence, offset, subspaces, scratch)));
                    default:
                        throw new IllegalArgumentException("No scores of codes by " + similarity);
                }
            }
        };
    }

    /** @return the squared lengths of the centroids; jvector has the same table, in a method that is not public */
    private static VectorFloat<?> squaredLengths(ProductQuantization pq)
    {
        int subspaces = pq.getSubspaceCount();
        int clusters = pq.getClusterCount();
        VectorFloat<?> lengths = TYPES.createFloatVector(subspaces * clusters);
        for (int m = 0; m < subspaces; m++)
        {
            VectorFloat<?> codebook = pq.getCodebookVector(m);
            int width = pq.getSubvectorSize(m);
            for (int c = 0; c < clusters; c++)
                lengths.set(m * clusters + c, VectorUtil.dotProduct(codebook, c * width, codebook, c * width, width));
        }
        return lengths;
    }
}
