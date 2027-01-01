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
package org.apache.cassandra.index.json.document;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;

import javax.annotation.Nullable;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.sai.disk.vector.VectorValidation;

/**
 * The path of a vector index, and how its vector is read from a document: an array of numbers, or a {@code $binary} with
 * the base64 of big-endian floats.
 */
public final class VectorPath
{
    private final String nonce;
    private final List<String> segments;
    private final int dimension;
    private final VectorSimilarityFunction similarity;
    private final LongAdder invalidValues = new LongAdder();

    /**
     * @param nonce of the index
     * @param path escaped, without a wildcard
     */
    public VectorPath(String nonce, String path, int dimension, VectorSimilarityFunction similarity)
    {
        this.nonce = nonce;
        this.segments = EscapedPaths.split(path);
        this.dimension = dimension;
        this.similarity = similarity;
    }

    public String nonce()
    {
        return nonce;
    }

    /**
     * @return the vector, {@code null} when the document has none: also when it has a value that the index refuses, as a
     * row that was not validated can have. Those are counted
     */
    @Nullable
    public float[] vectorOf(ParsedDocument document)
    {
        JsonValue value = document.root();
        for (String segment : segments)
        {
            if (!(value instanceof JsonValue.ObjectValue))
                return null;
            value = ((JsonValue.ObjectValue) value).get(segment);
        }
        if (value == null || value.kind() == JsonValue.Kind.NULL)
            return null;
        float[] vector = value.kind() == JsonValue.Kind.ARRAY ? numbers((JsonValue.ArrayValue) value)
                                                              : value.kind() == JsonValue.Kind.BINARY
                                                                ? floats((JsonValue.TextValue) value)
                                                                : null;
        if (vector == null || !isIndexable(vector))
        {
            invalidValues.increment();
            return null;
        }
        return vector;
    }

    @Nullable
    private float[] numbers(JsonValue.ArrayValue array)
    {
        if (array.size() != dimension)
            return null;
        float[] vector = new float[dimension];
        for (int i = 0; i < dimension; i++)
        {
            JsonValue element = array.value(i);
            Number number = element.kind() == JsonValue.Kind.NUMBER ? ((JsonValue.NumberValue) element).canonical() : null;
            if (number == null)
                return null;
            vector[i] = number.floatValue();
        }
        return vector;
    }

    @Nullable
    private float[] floats(JsonValue.TextValue base64)
    {
        byte[] bytes;
        try
        {
            bytes = Base64.getDecoder().decode(base64.text());
        }
        catch (IllegalArgumentException e)
        {
            return null;
        }
        if (bytes.length != dimension * (long) Float.BYTES)
            return null;
        float[] vector = new float[dimension];
        ByteBuffer.wrap(bytes).asFloatBuffer().get(vector);
        return vector;
    }

    private boolean isIndexable(float[] vector)
    {
        try
        {
            VectorValidation.validateIndexable(vector, similarity);
            return true;
        }
        catch (InvalidRequestException e)
        {
            return false;
        }
    }

    /** @return the values that were taken for no vector because the index refuses them */
    public long invalidValues()
    {
        return invalidValues.sum();
    }
}
