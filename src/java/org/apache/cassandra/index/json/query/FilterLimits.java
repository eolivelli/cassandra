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

package org.apache.cassandra.index.json.query;

/**
 * The limits on the filter of one expression, as it is written, and on the text of its sort. They are settings of a
 * node, below maxima that are the same on every node.
 */
public final class FilterLimits
{
    private static final int MAX_IN_VALUES = 1_000;
    private static final int MAX_PROPERTIES = 100;
    private static final int MAX_OBJECTS = 1_000;
    private static final int MAX_PATTERNS = 16;
    private static final int MAX_PATTERN_BYTES = 1_000;
    private static final int MAX_SORT_WORDS = TextQuery.MAX_TOKENS;

    /**
     * For an expression that another node has checked with its own settings. Each {@code $and}, {@code $or} and
     * {@code $not} is in a filter object of its own, so the maximum of the objects is also the one of the depth.
     */
    static final FilterLimits MAXIMA = builder().maxInValues(MAX_IN_VALUES)
                                                .maxProperties(MAX_PROPERTIES)
                                                .maxObjects(MAX_OBJECTS)
                                                .maxDepth(MAX_OBJECTS)
                                                .maxPatterns(MAX_PATTERNS)
                                                .maxPatternBytes(MAX_PATTERN_BYTES)
                                                .maxSortWords(MAX_SORT_WORDS)
                                                .build();

    public final int maxInValues;
    public final int maxProperties;
    public final int maxObjects;
    public final int maxDepth;
    public final int maxPatterns;
    public final int maxPatternBytes;
    public final int maxSortWords;

    private FilterLimits(Builder builder)
    {
        maxInValues = builder.maxInValues;
        maxProperties = builder.maxProperties;
        maxObjects = builder.maxObjects;
        maxDepth = builder.maxDepth;
        maxPatterns = builder.maxPatterns;
        maxPatternBytes = builder.maxPatternBytes;
        maxSortWords = builder.maxSortWords;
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
        private int maxInValues = 100;
        private int maxProperties = 64;
        private int maxObjects = 256;
        private int maxDepth = 16;
        private int maxPatterns = 4;
        private int maxPatternBytes = 256;
        private int maxSortWords = 64;

        private Builder()
        {
        }

        /** Values of one {@code $in}, {@code $nin} or {@code $all}: at most 1,000. */
        public Builder maxInValues(int limit)
        {
            maxInValues = limit;
            return this;
        }

        /** Operators, each implicit {@code $eq} included: at most 100. */
        public Builder maxProperties(int limit)
        {
            maxProperties = limit;
            return this;
        }

        /**
         * Filter objects: the whole filter, each member of an {@code $and} or {@code $or}, the operand of each
         * {@code $not}. At most 1,000.
         */
        public Builder maxObjects(int limit)
        {
            maxObjects = limit;
            return this;
        }

        /** Nested {@code $and}, {@code $or} and {@code $not}. The number of objects limits them too. */
        public Builder maxDepth(int limit)
        {
            maxDepth = limit;
            return this;
        }

        /** Operators with a pattern, which count among all the operators too: at most 16. */
        public Builder maxPatterns(int limit)
        {
            maxPatterns = limit;
            return this;
        }

        /** Bytes of one pattern as it is written, in UTF-8: at most 1,000. */
        public Builder maxPatternBytes(int limit)
        {
            maxPatternBytes = limit;
            return this;
        }

        /** Words of the text of a sort by score, as its analyzer gives them: at most 512. */
        public Builder maxSortWords(int limit)
        {
            maxSortWords = limit;
            return this;
        }

        /**
         * @throws IllegalArgumentException if a limit is not positive or is above its maximum
         */
        public FilterLimits build()
        {
            checkRange("maxInValues", maxInValues, MAX_IN_VALUES);
            checkRange("maxProperties", maxProperties, MAX_PROPERTIES);
            checkRange("maxObjects", maxObjects, MAX_OBJECTS);
            checkRange("maxDepth", maxDepth, Integer.MAX_VALUE);
            checkRange("maxPatterns", maxPatterns, MAX_PATTERNS);
            checkRange("maxPatternBytes", maxPatternBytes, MAX_PATTERN_BYTES);
            checkRange("maxSortWords", maxSortWords, MAX_SORT_WORDS);
            return new FilterLimits(this);
        }

        private static void checkRange(String name, int limit, int maximum)
        {
            if (limit < 1 || limit > maximum)
                throw new IllegalArgumentException(name + " must be between 1 and " + maximum + ", but was " + limit);
        }
    }
}
