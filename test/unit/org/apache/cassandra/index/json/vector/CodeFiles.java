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
import java.nio.channels.FileChannel;
import java.nio.file.Path;

import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.ASHVectors;
import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorUtilSupport;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;

/**
 * Files of codes outside a store, with an empty header, also of a kind of code that the stores do not have.
 */
final class CodeFiles
{
    private CodeFiles()
    {
    }

    static void write(PQVectors vectors, FileChannel file) throws IOException
    {
        ByteBuffer buffer = start();
        for (int i = 0; i < vectors.count(); i++)
        {
            ByteSequence<?> code = vectors.get(i);
            if (buffer.remaining() < code.length())
                drain(buffer, file);
            for (int b = 0; b < code.length(); b++)
                buffer.put(code.get(b));
        }
        drain(buffer, file);
    }

    /**
     * Each code is its scale and its offset as floats, then its body.
     */
    static void write(ASHVectors vectors, FileChannel file) throws IOException
    {
        ByteBuffer buffer = start();
        for (int i = 0; i < vectors.count(); i++)
        {
            AsymmetricHashing.QuantizedVector code = vectors.get(i);
            if (buffer.remaining() < 2 * Float.BYTES + code.extraBits.length)
                drain(buffer, file);
            buffer.putFloat(code.scale).putFloat(code.offset).put(code.extraBits);
        }
        drain(buffer, file);
    }

    private static ByteBuffer start()
    {
        return ByteBuffer.allocateDirect(1 << 20).position(VectorFileHeader.BYTES);
    }

    private static void drain(ByteBuffer buffer, FileChannel file) throws IOException
    {
        buffer.flip();
        while (buffer.hasRemaining())
            file.write(buffer);
        buffer.clear();
    }

    static MappedCodes cosine(ProductQuantization pq, Path path) throws IOException
    {
        return MappedCodes.pq(map(path), pq, COSINE);
    }

    private static MappedFile map(Path path) throws IOException
    {
        try (ReadFile file = new ReadFile(path))
        {
            return new MappedFile(file);
        }
    }

    /** @return a hash of the code of the vector: copies have the same one */
    static long hash(MappedCodes codes, int ordinal)
    {
        ByteBuffer code = ByteBuffer.allocate(codes.codeBytes());
        codes.get(ordinal, code.array(), 0);
        long hash = 0;
        while (code.remaining() >= Long.BYTES)
            hash = mix(hash ^ code.getLong());
        while (code.hasRemaining())
            hash = mix(hash ^ code.get());
        return hash;
    }

    private static long mix(long value)
    {
        long mixed = (value ^ value >>> 32) * 0x9E3779B97F4A7C15L;
        return mixed ^ mixed >>> 29;
    }

    /**
     * Asymmetric hashing by cosine, with codes of two or four bits for each dimension and one landmark.
     */
    static MappedCodes cosine(AsymmetricHashing ash, Path path) throws IOException
    {
        int dimensions = ash.quantizedDim;
        int bits = ash.bitsPerDimension;
        int header = 2 * Float.BYTES;
        int bytes = header + AsymmetricHashing.QuantizedVector.bodyBytesForDims(dimensions, bits);
        VectorUtilSupport kernels = VectorizationProvider.getInstance().getVectorUtilSupport();
        return new MappedCodes(map(path), bytes)
        {
            @Override
            public ScoreFunction.ApproximateScoreFunction scoreFunction(VectorFloat<?> query)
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
                byte[] codes = new byte[MappedCodes.BATCH * codeBytes];
                ByteBuffer headers = ByteBuffer.wrap(codes);
                return scoreFunction(codes, offset -> {
                    float dot = prepared == null
                                ? kernels.ashProjectionDot(projected, codes, offset + header, dimensions, bits)
                                : kernels.ashProjectionDotPrepared(prepared, codes, offset + header, dimensions, bits);
                    return (1 + headers.getFloat(offset) * dot + ofLandmark + headers.getFloat(offset + Float.BYTES)) / 2;
                });
            }
        };
    }
}
