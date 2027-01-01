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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.base.Preconditions;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.TextToken;
import org.apache.cassandra.index.json.model.Encodings;

/**
 * What the indexes on single paths add to a document: vectors and analyzed text.
 */
public final class PathIndexValues
{
    public static final PathIndexValues NONE = builder().build();

    /** The vector id of a document without a vector. */
    public static final long NO_VECTOR = -1;

    final List<FieldValue> vectorFields;
    /** The nonces of the indexes in {@link #vectorFields}. */
    final Set<String> vectorIndexes;
    final List<FieldValue> textFields;
    /** The marks of the indexes for which some text is not analyzed. */
    final List<Bytes> analysisCuts;

    private PathIndexValues(Builder builder)
    {
        vectorFields = List.copyOf(builder.vectorFields);
        vectorIndexes = Set.copyOf(builder.vectorIndexes);
        textFields = List.copyOf(builder.textFields);
        analysisCuts = List.copyOf(builder.analysisCuts);
    }

    /**
     * @return the vector fields of a document, as a placeholder that replaces it keeps them
     */
    public static PathIndexValues vectorsOf(DocumentDescription document)
    {
        Builder builder = builder();
        for (FieldValue value : document.values())
        {
            String name = value.field().name();
            if (name.startsWith(FieldDescription.VECTOR_ID_PREFIX))
            {
                builder.addVectorIndex(name.substring(FieldDescription.VECTOR_ID_PREFIX.length()));
                builder.vectorFields.add(value);
            }
            else if (name.startsWith(FieldDescription.VECTOR_HASH_PREFIX))
            {
                builder.vectorFields.add(value);
            }
        }
        return builder.build();
    }

    /** @return whether the document has the id of a vector, which is not the same as having the field */
    public boolean hasVector(String nonce)
    {
        return vectorId(nonce) != NO_VECTOR;
    }

    /** @return the id of the vector, {@link #NO_VECTOR} when the document has none or not the field */
    public long vectorId(String nonce)
    {
        return valueOf(FieldDescription.vectorId(nonce));
    }

    /** @return the hash of the vector of a document that {@linkplain #hasVector has one} */
    public long vectorHash(String nonce)
    {
        return valueOf(FieldDescription.vectorHash(nonce));
    }

    private long valueOf(FieldDescription field)
    {
        for (FieldValue value : vectorFields)
        {
            if (value.field().equals(field))
                return value.longValue();
        }
        return NO_VECTOR;
    }

    /** @return the values of both, which are of different indexes */
    PathIndexValues with(PathIndexValues other)
    {
        Builder builder = builder();
        for (PathIndexValues values : List.of(this, other))
        {
            for (String nonce : values.vectorIndexes)
                builder.addVectorIndex(nonce);
            builder.vectorFields.addAll(values.vectorFields);
            builder.textFields.addAll(values.textFields);
            builder.analysisCuts.addAll(values.analysisCuts);
        }
        return builder.build();
    }

    /** @return the vector ids and hashes */
    public List<FieldValue> vectorFields()
    {
        return vectorFields;
    }

    static FieldValue noVector(String nonce)
    {
        return FieldValue.ofLong(FieldDescription.vectorId(nonce), NO_VECTOR);
    }

    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * An index is given by its nonce.
     */
    public static final class Builder
    {
        private final List<FieldValue> vectorFields = new ArrayList<>();
        private final Set<String> vectorIndexes = new HashSet<>();
        private final List<FieldValue> textFields = new ArrayList<>();
        private final List<Bytes> analysisCuts = new ArrayList<>();

        private Builder()
        {
        }

        /**
         * @param hash the {@link Encodings#vectorHash}
         */
        public Builder vector(String nonce, long id, long hash)
        {
            Preconditions.checkArgument(id != NO_VECTOR, "%s is not the id of a vector", id);
            addVectorIndex(nonce);
            vectorFields.add(FieldValue.ofLong(FieldDescription.vectorId(nonce), id));
            vectorFields.add(FieldValue.ofLong(FieldDescription.vectorHash(nonce), hash));
            return this;
        }

        public Builder noVector(String nonce)
        {
            addVectorIndex(nonce);
            vectorFields.add(PathIndexValues.noVector(nonce));
            return this;
        }

        private void addVectorIndex(String nonce)
        {
            Preconditions.checkArgument(vectorIndexes.add(nonce), "Vector index %s is given twice", nonce);
        }

        /**
         * @param tokens of all the paths of the index
         * @param tokensByPath the same tokens as {@link Encodings#pathTokenTerm}, or empty when the index has one path
         * @param isCut whether there are more tokens in the document
         */
        public Builder text(String nonce, List<TextToken> tokens, List<TextToken> tokensByPath, boolean isCut)
        {
            if (!tokens.isEmpty())
                textFields.add(FieldValue.ofTokens(Fields.text(nonce), tokens));
            if (!tokensByPath.isEmpty())
                textFields.add(FieldValue.ofTokens(Fields.textByPath(nonce), tokensByPath));
            if (isCut)
                analysisCuts.add(DocumentSettings.analysisCut(nonce));
            return this;
        }

        public PathIndexValues build()
        {
            return new PathIndexValues(this);
        }
    }
}
