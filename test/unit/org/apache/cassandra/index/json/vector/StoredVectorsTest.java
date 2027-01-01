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
import java.util.Arrays;
import java.util.Random;

import org.junit.Test;

import io.github.jbellis.jvector.disk.ByteBufferIndexWriter;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.TYPES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;

/**
 * The bytes of stored vectors, and the similarities that they give.
 */
public class StoredVectorsTest
{
    private final Random random = new Random(11);

    private VectorFloat<?> vector(int dimension)
    {
        float[] values = new float[dimension];
        for (int i = 0; i < dimension; i++)
            values[i] = (float) random.nextGaussian();
        return VectorData.unit(values);
    }

    private static float difference(VectorFloat<?> left, VectorFloat<?> right)
    {
        float difference = 0;
        for (int i = 0; i < left.length(); i++)
            difference = Math.max(difference, Math.abs(left.get(i) - right.get(i)));
        return difference;
    }

    @Test
    public void testFullVectorWhereItIsNotLarger() throws IOException
    {
        for (int dimension = 1; dimension <= 12; dimension++)
        {
            StoredVectors vectors = new StoredVectors(dimension);
            assertThat(vectors.isQuantized()).isEqualTo(dimension > 10);
            assertThat(vectors.bytes()).isEqualTo(dimension > 10 ? dimension + 32 : dimension * 4);
            VectorFloat<?> vector = vector(dimension);
            ByteBuffer stored = vectors.encode(vector);
            assertThat(stored.remaining()).isEqualTo(vectors.bytes());
            if (dimension <= 10)
                assertThat(vectors.decode(stored)).isEqualTo(vector);
            else
                assertThat(difference(vectors.decode(stored), vector)).isLessThan(0.01f);
        }
        assertThatThrownBy(() -> new StoredVectors(4).encode(vector(5))).isInstanceOf(IllegalArgumentException.class);
    }

    /** They are the format of jvector, which can read them in a record. */
    @Test
    public void testBytesAreThoseOfJvector() throws IOException
    {
        for (int dimension : new int[]{ 11, 64, 1536 })
        {
            VectorFloat<?> vector = vector(dimension);
            StoredVectors vectors = new StoredVectors(dimension);
            ByteBuffer expected = ByteBuffer.allocate(vectors.bytes());
            NVQuantization.create(TYPES.createFloatVector(dimension), 1).encode(vector).write(new ByteBufferIndexWriter(expected));
            assertThat(expected.hasRemaining()).isFalse();
            ByteBuffer stored = vectors.encode(vector);
            assertThat(stored).isEqualTo(expected.flip());
            assertThat(vectors.encode(vector)).isEqualTo(stored);
        }
    }

    /** What the kernels of jvector compute from the bytes is what the decoded vector gives, and near the full one. */
    @Test
    public void testSimilarityIsThatOfTheDecodedVector() throws IOException
    {
        for (int dimension : new int[]{ 3, 10, 11, 33, 768 })
        {
            StoredVectors vectors = new StoredVectors(dimension);
            for (VectorSimilarityFunction similarity : VectorSimilarityFunction.values())
            {
                for (int i = 0; i < 20; i++)
                    assertSimilar(vectors, vector(dimension), vector(dimension), similarity, 2e-3f);
            }
        }
    }

    private static void assertSimilar(StoredVectors vectors, VectorFloat<?> query, VectorFloat<?> vector,
                                      VectorSimilarityFunction similarity, float precision) throws IOException
    {
        ByteBuffer stored = vectors.encode(vector);
        float actual = new StoredSimilarity(query, similarity).similarityTo(stored);
        assertThat(actual).isEqualTo(similarity.compare(query, vectors.decode(stored)), offset(precision));
        assertThat(actual).isEqualTo(similarity.compare(query, vector), offset(precision));
    }

    /** Components that are equal, or nearly, have no range, for which jvector gives no number. */
    @Test
    public void testVectorsWithoutARange() throws IOException
    {
        for (int dimension : new int[]{ 11, 64, 1000 })
        {
            StoredVectors vectors = new StoredVectors(dimension);
            float unit = (float) (1 / Math.sqrt(dimension));
            for (float value : new float[]{ unit, -unit })
            {
                for (float change : new float[]{ 0, Math.ulp(value), 1e-6f, 1e-3f * unit, unit / 65, unit / 63, unit / 50, unit / 10 })
                {
                    float[] values = new float[dimension];
                    Arrays.fill(values, value);
                    values[dimension / 2] += change;
                    values[dimension - 1] -= change / 2;
                    VectorFloat<?> vector = TYPES.createFloatVector(values);
                    for (VectorSimilarityFunction similarity : VectorSimilarityFunction.values())
                    {
                        assertSimilar(vectors, vector, vector, similarity, 2e-3f);
                        assertSimilar(vectors, vector(dimension), vector, similarity, 2e-3f);
                    }
                }
            }
        }
    }

    /** The cosine of a vector of zeros is not a number, as that of the full one: the index refuses such vectors. */
    @Test
    public void testZeros() throws IOException
    {
        StoredVectors vectors = new StoredVectors(20);
        VectorFloat<?> zeros = TYPES.createFloatVector(20);
        ByteBuffer stored = vectors.encode(zeros);
        assertThat(difference(vectors.decode(stored), zeros)).isLessThan(1e-20f);
        VectorFloat<?> query = vector(20);
        assertThat(new StoredSimilarity(query, VectorSimilarityFunction.DOT_PRODUCT).similarityTo(stored)).isEqualTo(0.5f, offset(1e-6f));
        assertThat(new StoredSimilarity(query, VectorSimilarityFunction.EUCLIDEAN).similarityTo(stored)).isEqualTo(0.5f, offset(1e-6f));
    }

    /** The curve is what keeps the small ones apart. */
    @Test
    public void testOneLargeComponent() throws IOException
    {
        float[] values = new float[1024];
        for (int i = 0; i < values.length; i++)
            values[i] = (float) random.nextGaussian();
        values[17] = 300;
        VectorFloat<?> vector = VectorData.unit(values);
        StoredVectors vectors = new StoredVectors(1024);
        float[] others = values.clone();
        others[17] = 0;
        VectorFloat<?> query = VectorData.unit(others);
        assertSimilar(vectors, query, vector, VectorSimilarityFunction.COSINE, 5e-3f);
    }

    /** Wherever the bytes are. */
    @Test
    public void testEqualBytesGiveEqualSimilarities() throws IOException
    {
        for (int dimension : new int[]{ 5, 100 })
        {
            StoredVectors vectors = new StoredVectors(dimension);
            VectorFloat<?> query = vector(dimension);
            ByteBuffer stored = vectors.encode(vector(dimension));
            ByteBuffer direct = ByteBuffer.allocateDirect(stored.remaining() + 7);
            direct.position(7);
            direct.put(stored.duplicate()).position(7);
            ByteBuffer inner = ByteBuffer.allocate(stored.remaining() + 50).position(3);
            inner.put(stored.duplicate()).position(3);
            for (VectorSimilarityFunction similarity : VectorSimilarityFunction.values())
            {
                StoredSimilarity first = new StoredSimilarity(query, similarity);
                // with the state that other vectors have left
                first.similarityTo(vectors.encode(vector(dimension)));
                float expected = first.similarityTo(stored);
                for (ByteBuffer bytes : Arrays.asList(stored, direct, inner, direct.asReadOnlyBuffer(), inner.asReadOnlyBuffer()))
                {
                    int position = bytes.position();
                    assertThat(new StoredSimilarity(query, similarity).similarityTo(bytes)).isEqualTo(expected);
                    assertThat(bytes.position()).isEqualTo(position);
                }
            }
        }
    }

    @Test
    public void testUnitLength()
    {
        for (int dimension : new int[]{ 2, 300 })
        {
            VectorFloat<?> vector = vector(dimension);
            for (float length : new float[]{ 0.9985f, 0.9995f, 1, 1.0005f, 1.0015f, 0, 7 })
            {
                VectorFloat<?> scaled = vector.copy();
                for (int i = 0; i < dimension; i++)
                    scaled.set(i, vector.get(i) * length);
                assertThat(StoredVectors.isUnitLength(scaled)).as("%s", length).isEqualTo(Math.abs(length - 1) < 1e-3);
            }
        }
    }

    @Test
    public void testBytesThatAreNoVector() throws IOException
    {
        int dimension = 20;
        StoredVectors vectors = new StoredVectors(dimension);
        ByteBuffer stored = vectors.encode(vector(dimension));
        StoredSimilarity similarity = new StoredSimilarity(vector(dimension), VectorSimilarityFunction.COSINE);
        for (int position : new int[]{ 0, 4, 24, 28 })
        {
            ByteBuffer damaged = ByteBuffer.wrap(stored.array().clone());
            damaged.putInt(position, damaged.getInt(position) + 1);
            assertThatThrownBy(() -> similarity.similarityTo(damaged)).isInstanceOf(CorruptVectorFileException.class);
            assertThatThrownBy(() -> vectors.decode(damaged)).isInstanceOf(CorruptVectorFileException.class);
        }
        // its range is not a number
        ByteBuffer damaged = ByteBuffer.wrap(stored.array().clone());
        damaged.putFloat(8, Float.NaN);
        assertThatThrownBy(() -> similarity.similarityTo(damaged)).isInstanceOf(CorruptVectorFileException.class);
        ByteBuffer cut = stored.duplicate().limit(stored.limit() - 1);
        assertThatThrownBy(() -> vectors.decode(cut)).isInstanceOf(CorruptVectorFileException.class);
    }
}
