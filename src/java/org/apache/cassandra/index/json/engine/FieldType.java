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

package org.apache.cassandra.index.json.engine;

/**
 * How a field is indexed. A field name has one type in the whole shard, see {@link ShardEngine#apply}. Terms are never
 * tokenized and have no frequencies, positions or norms, except those of {@link #TEXT} and {@link #TEXT_WITHOUT_NORMS}.
 */
public enum FieldType
{
    /** The partition key: a term, and the full key as a binary value. Only {@link FieldDescription#KEY} has it. */
    KEY(Values.BYTES, true, true, false),

    /** Terms with the single value {@code 01}: the document has the mark or not. */
    MARK(Values.MARK, true, true, true),

    /** Terms. */
    TERMS(Values.BYTES, false, true, false),

    /** Terms, and the same values per document, so that a range or a large set can be verified on a candidate. */
    KEYWORD(Values.BYTES, false, true, false),

    /** One of the terms {@code 00} (false) and {@code 01} (true), and the same value per document. */
    BOOLEAN(Values.BOOLEAN, true, true, false),

    /** A term, and the same value per document, by which documents can be sorted. */
    SORT_KEY(Values.BYTES, true, true, true),

    /** Analyzed text: tokens with frequencies, positions and norms. */
    TEXT(Values.TOKENS, true, true, false),

    /** Analyzed text: tokens with frequencies and positions. */
    TEXT_WITHOUT_NORMS(Values.TOKENS, true, true, false),

    /** Points, and the same values per document. */
    LONG(Values.LONG, false, false, false),

    /** Points, and the same values per document. */
    DOUBLE(Values.DOUBLE, false, false, false),

    /** Points, and the same values per document. */
    INT(Values.INT, false, false, false),

    /** A point, and the same single value per document. */
    INDEXED_LONG_VALUE(Values.LONG, true, false, true),

    /** Points of {@link FieldType#POINT_LENGTH} bytes in one dimension, in the order of unsigned bytes. */
    BYTES_POINT(Values.POINT, false, false, false),

    /** One value per document, not indexed. */
    LONG_VALUE(Values.LONG, true, false, true),

    /** Values per document, not indexed. */
    LONG_VALUES(Values.LONG, false, false, false),

    /** Values per document, not indexed. */
    DOUBLE_VALUES(Values.DOUBLE, false, false, false),

    /** A set of values per document, not indexed. */
    BYTES_VALUES(Values.BYTES, false, false, false),

    /** The version of the document: one binary value, not indexed, in a format that is read at every lookup. */
    VERSION(Values.BYTES, true, false, true);

    public static final int POINT_LENGTH = 16;

    /** The Java type of the values of a field. */
    enum Values
    {
        MARK, BYTES, BOOLEAN, POINT, LONG, INT, DOUBLE, TOKENS
    }

    final Values values;
    private final boolean singleValued;
    private final boolean hasTerms;
    private final boolean readable;

    FieldType(Values values, boolean singleValued, boolean hasTerms, boolean readable)
    {
        this.values = values;
        this.singleValued = singleValued;
        this.hasTerms = hasTerms;
        this.readable = readable;
    }

    /**
     * @return true when a document has at most one value of the field
     */
    public boolean isSingleValued()
    {
        return singleValued;
    }

    /**
     * @return true when the field can be queried by term and by range of terms
     */
    public boolean hasTerms()
    {
        return hasTerms;
    }

    /**
     * @return true when the value of one document can be read through {@link StoredDocument}
     */
    public boolean isReadable()
    {
        return readable;
    }
}
