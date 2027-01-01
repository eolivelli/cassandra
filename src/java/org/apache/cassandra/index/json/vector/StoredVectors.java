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
import java.util.zip.CRC32C;

import io.github.jbellis.jvector.disk.ByteBufferReader;
import io.github.jbellis.jvector.disk.IndexWriter;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

/**
 * The form in which the segments keep the vectors of one dimension: jvector's NVQ, one byte for each component and 32
 * more, or the components themselves where that is not larger. A vector is encoded once, and then its bytes are copied.
 * They depend on the vector alone, for one JVM and processor. All numbers are big endian:
 * <pre>
 *  0  1, the number of parts of the vector
 *  4  8, the bits of a component
 *  8  the lowest and the highest component, the growth rate and the midpoint of the curve, 4 bytes each
 * 24  the dimension, twice, 4 bytes each
 * 32  the components
 * </pre>
 * Thread-safe.
 */
public final class StoredVectors
{
    private static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();
    /** How far from 1 the length of a vector can be for it to count as 1. */
    private static final double UNIT_LENGTH_TOLERANCE = 1e-3;
    private static final int PARTS = 1;
    private static final int BITS = 8;
    private static final int COMPONENTS = 32;
    /** That of a curve which is nearly a line, as jvector has it where no other one is better. */
    private static final float LEAST_GROWTH_RATE = 1e-2f;
    /** The curve loses its precision when the range of the components is smaller than this part of the largest one. */
    private static final float LEAST_RANGE = 1f / 64;
    private static final float LEAST_RANGE_OF_ZEROS = 1e-30f;

    private final int dimension;
    private final boolean isQuantized;
    private final NVQuantization quantization;
    /** A vector of length 1 with equal components. */
    private final ByteBuffer placeholder;

    public StoredVectors(int dimension)
    {
        this.dimension = dimension;
        // the mean of the vectors would need a pass over them, and the same vector would not always have the same bytes
        this.quantization = NVQuantization.create(TYPES.createFloatVector(dimension), PARTS);
        this.isQuantized = quantization.compressedVectorSize() < dimension * Float.BYTES;
        float[] equal = new float[dimension];
        Arrays.fill(equal, (float) (1 / Math.sqrt(dimension)));
        this.placeholder = encode(TYPES.createFloatVector(equal));
    }

    /** @return the bytes of each vector */
    public int bytes()
    {
        return isQuantized ? quantization.compressedVectorSize() : dimension * Float.BYTES;
    }

    /** @return the bytes that stand for a damaged vector: a score against them is a number, which says nothing */
    ByteBuffer likeNoOther()
    {
        return placeholder.duplicate();
    }

    /** @return whether the encoding loses something */
    boolean isQuantized()
    {
        return isQuantized;
    }

    NVQuantization quantization()
    {
        return quantization;
    }

    /** @return whether the length of a full vector is 1, but for rounding */
    public static boolean isUnitLength(VectorFloat<?> vector)
    {
        return Math.abs(Math.sqrt(VectorUtil.dotProduct(vector, vector)) - 1) <= UNIT_LENGTH_TOLERANCE;
    }

    /** @return the checksum of a stored vector, which is a hash of it too */
    static int checksum(ByteBuffer stored)
    {
        CRC32C crc = new CRC32C();
        crc.update(stored.duplicate());
        return (int) crc.getValue();
    }

    /** @return the stored vector of a full one */
    public ByteBuffer encode(VectorFloat<?> vector)
    {
        if (vector.length() != dimension)
            throw new IllegalArgumentException("A vector has the dimension " + vector.length() + ", not " + dimension);
        ByteBuffer stored = ByteBuffer.allocate(bytes());
        if (isQuantized)
        {
            quantize(vector, stored);
        }
        else
        {
            for (int i = 0; i < dimension; i++)
                stored.putFloat(vector.get(i));
        }
        stored.flip();
        return stored;
    }

    private void quantize(VectorFloat<?> vector, ByteBuffer stored)
    {
        float lowest = VectorUtil.min(vector);
        float highest = VectorUtil.max(vector);
        float leastRange = Math.max(Math.max(Math.abs(lowest), Math.abs(highest)) * LEAST_RANGE, LEAST_RANGE_OF_ZEROS);
        float growthRate;
        float midpoint;
        ByteSequence<?> components;
        if (highest - lowest < leastRange)
        {
            // jvector takes the range as it is, and gives no number for equal components
            highest = lowest + leastRange;
            growthRate = LEAST_GROWTH_RATE;
            midpoint = 0;
            components = TYPES.createByteSequence(dimension);
            VectorUtil.nvqQuantize8bit(vector, growthRate, midpoint, lowest, highest, components);
        }
        else
        {
            NVQuantization.QuantizedSubVector quantized = quantization.encode(vector).subVectors[0];
            lowest = quantized.minValue;
            highest = quantized.maxValue;
            growthRate = quantized.growthRate;
            midpoint = quantized.midpoint;
            components = quantized.bytes;
        }
        stored.putInt(PARTS).putInt(BITS).putFloat(lowest).putFloat(highest).putFloat(growthRate).putFloat(midpoint)
              .putInt(dimension).putInt(dimension);
        for (int i = 0; i < dimension; i++)
            stored.put(components.get(i));
    }

    /**
     * @param stored from its position on
     * @throws CorruptVectorFileException when the bytes cannot be those of a vector of the dimension. Other damage is seen
     * by the checksum only
     */
    private void check(ByteBuffer stored) throws CorruptVectorFileException
    {
        int start = stored.position();
        if (stored.remaining() < bytes()
            || isQuantized && (stored.getInt(start) != PARTS || stored.getInt(start + 4) != BITS
                               || stored.getInt(start + 24) != dimension || stored.getInt(start + 28) != dimension))
            throw new CorruptVectorFileException("These are not the bytes of a vector of dimension " + dimension);
    }

    /**
     * @param stored from its position on, which does not change
     * @return a vector near the one that was encoded, or the same where nothing is lost. The same bytes always give the same
     * vector
     */
    public VectorFloat<?> decode(ByteBuffer stored) throws IOException
    {
        check(stored);
        int start = stored.position();
        float[] vector = new float[dimension];
        if (isQuantized)
        {
            Curve curve = new Curve(stored.getFloat(start + 8), stored.getFloat(start + 12), stored.getFloat(start + 16),
                                    stored.getFloat(start + 20));
            for (int i = 0; i < dimension; i++)
                vector[i] = curve.component(stored.get(start + COMPONENTS + i) & 0xFF);
        }
        else
        {
            for (int i = 0; i < dimension; i++)
                vector[i] = stored.getFloat(start + i * Float.BYTES);
        }
        return TYPES.createFloatVector(vector);
    }

    /** Loads a stored vector for the kernels of jvector. */
    void load(ByteBuffer stored, NVQuantization.QuantizedVector target) throws IOException
    {
        check(stored);
        NVQuantization.QuantizedVector.loadInto(new ByteBufferReader(stored.duplicate()), target);
    }

    /** @return the feature of a graph file that puts the stored vectors into the records, each given as a {@link Record} */
    Feature newFeature()
    {
        return isQuantized ? new Quantized(quantization) : new Full(dimension);
    }

    /** Writes the stored vector of one record. */
    interface Record extends Feature.State
    {
        /** @return the stored vector that was written, from its position on */
        ByteBuffer write() throws IOException;
    }

    private static final class Quantized extends NVQ
    {
        private Quantized(NVQuantization quantization)
        {
            super(quantization);
        }

        @Override
        public void writeInline(IndexWriter out, Feature.State state) throws IOException
        {
            ((Record) state).write();
        }
    }

    private final class Full extends InlineVectors
    {
        private Full(int dimension)
        {
            super(dimension);
        }

        @Override
        public void writeInline(IndexWriter out, Feature.State state) throws IOException
        {
            recordWritten(decode(((Record) state).write()));
        }
    }

    /**
     * Turns the byte of a component into its value, as jvector's kernels do while they compare: it has no function that
     * gives the value. The logistic function and its inverse are approximated by taking the exponent of a float for the
     * whole part of a power of 2, and its mantissa for the rest.
     */
    private static final class Curve
    {
        private final float inverseRate;
        private final float midpoint;
        private final float scale;
        private final float bias;

        private Curve(float lowest, float highest, float growthRate, float midpoint)
        {
            float range = highest - lowest;
            float rate = growthRate / range;
            this.midpoint = midpoint * range;
            this.inverseRate = 1 / rate;
            this.bias = logistic(lowest, rate, this.midpoint);
            this.scale = (logistic(highest, rate, this.midpoint) - bias) / 255;
        }

        private static float logistic(float value, float rate, float midpoint)
        {
            float power = Math.fma(value, rate, -rate * midpoint);
            int whole = Math.round(power + 0.5f);
            int mantissa = Float.floatToIntBits(Math.fma(power - whole, 0.5f, 1));
            float result = Float.intBitsToFloat(mantissa + (whole << 23));
            return result / (result + 1);
        }

        private float component(int quantized)
        {
            float value = Math.fma(scale, quantized, bias);
            float odds = value / (1 - value);
            int bits = Float.floatToIntBits(odds);
            float exponent = ((bits & 0x7f800000) >> 23) - 128;
            float mantissa = Float.intBitsToFloat((bits & 0x007fffff) + 0x3f800000);
            return Math.fma(mantissa + exponent, inverseRate, midpoint);
        }
    }
}
