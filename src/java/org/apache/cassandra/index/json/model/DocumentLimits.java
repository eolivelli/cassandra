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

package org.apache.cassandra.index.json.model;

import java.nio.ByteBuffer;

/**
 * The limits on the documents of one table.
 */
public final class DocumentLimits
{
    /** The traversal of a document is recursive up to this depth, so the stack of a thread must be enough for it. */
    static final int MAX_DEPTH = 100;

    public final int maxDocumentBytes;
    public final int maxDepth;
    public final int maxProperties;
    public final int maxArrayLength;
    public final int maxPathLength;
    public final int maxNumberLength;
    public final int maxIndexedValues;
    public final int maxParsedValues;

    private DocumentLimits(Builder builder)
    {
        maxDocumentBytes = builder.maxDocumentBytes;
        maxDepth = builder.maxDepth;
        maxProperties = builder.maxProperties;
        maxArrayLength = builder.maxArrayLength;
        maxPathLength = builder.maxPathLength;
        maxNumberLength = builder.maxNumberLength;
        maxIndexedValues = builder.maxIndexedValues;
        maxParsedValues = builder.maxParsedValues;
    }

    boolean isTooLarge(ByteBuffer utf8)
    {
        return utf8.remaining() > maxDocumentBytes;
    }

    /**
     * @return a builder that starts from the default of every limit
     */
    public static Builder builder()
    {
        return new Builder();
    }

    public static final class Builder
    {
        private int maxDocumentBytes = 4_000_000;
        private int maxDepth = 16;
        private int maxProperties = 2_000;
        private int maxArrayLength = 1_000;
        private int maxPathLength = 1_000;
        private int maxNumberLength = 100;
        private int maxIndexedValues = 10_000;
        private int maxParsedValues = 100_000;

        private Builder()
        {
        }

        /** Bytes of the stored text. */
        public Builder maxDocumentBytes(int limit)
        {
            maxDocumentBytes = limit;
            return this;
        }

        /** Nested containers, empty ones included; the root is 1. */
        public Builder maxDepth(int limit)
        {
            maxDepth = limit;
            return this;
        }

        /** Object members in the whole document. */
        public Builder maxProperties(int limit)
        {
            maxProperties = limit;
            return this;
        }

        /** Elements of one array. */
        public Builder maxArrayLength(int limit)
        {
            maxArrayLength = limit;
            return this;
        }

        /** Characters of the member names on a path, plus one dot between two names. */
        public Builder maxPathLength(int limit)
        {
            maxPathLength = limit;
            return this;
        }

        /** Characters of one number. */
        public Builder maxNumberLength(int limit)
        {
            maxNumberLength = limit;
            return this;
        }

        /** Scalars and containers, array elements included. */
        public Builder maxIndexedValues(int limit)
        {
            maxIndexedValues = limit;
            return this;
        }

        /** Values of the whole text as written, those that are not indexed included. */
        public Builder maxParsedValues(int limit)
        {
            maxParsedValues = limit;
            return this;
        }

        /**
         * @throws IllegalArgumentException if a limit is not positive, the one on the depth is over 100, or the one on
         * the elements of an array or on the indexed values is over the one on the parsed values, which include them
         */
        public DocumentLimits build()
        {
            checkPositive("maxDocumentBytes", maxDocumentBytes);
            checkPositive("maxDepth", maxDepth);
            checkPositive("maxProperties", maxProperties);
            checkPositive("maxArrayLength", maxArrayLength);
            checkPositive("maxPathLength", maxPathLength);
            checkPositive("maxNumberLength", maxNumberLength);
            checkPositive("maxIndexedValues", maxIndexedValues);
            checkPositive("maxParsedValues", maxParsedValues);
            if (maxDepth > MAX_DEPTH)
                throw new IllegalArgumentException("maxDepth must be at most " + MAX_DEPTH + ", but was " + maxDepth);
            checkAtMostParsedValues("maxArrayLength", maxArrayLength);
            checkAtMostParsedValues("maxIndexedValues", maxIndexedValues);
            return new DocumentLimits(this);
        }

        private void checkAtMostParsedValues(String name, int limit)
        {
            if (limit > maxParsedValues)
                throw new IllegalArgumentException(name + " must be at most maxParsedValues (" + maxParsedValues +
                                                   "), but was " + limit);
        }

        private static void checkPositive(String name, int limit)
        {
            if (limit < 1)
                throw new IllegalArgumentException(name + " must be positive, but was " + limit);
        }
    }
}
