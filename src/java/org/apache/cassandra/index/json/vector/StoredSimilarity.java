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

import io.github.jbellis.jvector.quantization.NVQScorer;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

/**
 * The similarity of a query to stored vectors. Every similarity that leaves a replica, or puts rows in order, comes from
 * here, wherever the vector was found, so that the same bytes give the same number: jvector's scorers of full vectors and
 * of records can differ from it in the last bits.
 * <p>
 * For one thread.
 */
public final class StoredSimilarity
{
    private final VectorFloat<?> query;
    private final VectorSimilarityFunction similarity;
    private final StoredVectors vectors;
    private final NVQScorer.NVQScoreFunction quantized;
    private final NVQuantization.QuantizedVector loaded;

    public StoredSimilarity(VectorFloat<?> query, VectorSimilarityFunction similarity)
    {
        this.query = query;
        this.similarity = similarity;
        this.vectors = new StoredVectors(query.length());
        NVQuantization quantization = vectors.quantization();
        this.quantized = new NVQScorer(quantization).scoreFunctionFor(query, similarity);
        this.loaded = NVQuantization.QuantizedVector.createEmpty(quantization.subvectorSizesAndOffsets,
                                                                 quantization.bitsPerDimension);
    }

    /**
     * @param stored a stored vector, from the position on, which does not change
     * @return the similarity, on the scale of the index
     * @throws CorruptVectorFileException when the bytes cannot be those of a vector
     */
    public float similarityTo(ByteBuffer stored) throws IOException
    {
        float result;
        if (vectors.isQuantized())
        {
            vectors.load(stored, loaded);
            result = quantized.similarityTo(loaded);
        }
        else
        {
            result = similarity.compare(query, vectors.decode(stored));
        }
        if (Float.isNaN(result))
            throw new CorruptVectorFileException("A stored vector has no similarity to the query");
        return result;
    }
}
