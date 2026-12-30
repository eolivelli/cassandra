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

import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldType;

/**
 * The fields of a document that do not belong to one path. Those of a path are in {@link DedicatedPath} and
 * {@link SortPath}; the key, the token and the mark of a tombstone are written by the engine.
 * <p>
 * <b>The names and the types are part of the format of the index</b>: a change needs a new version of the format.
 */
public final class Fields
{
    /** The version of the row the document was made from. */
    public static final FieldDescription VERSION = FieldDescription.of("_ver", FieldType.VERSION);

    /** When the row expires or was deleted, in seconds; {@code Long.MAX_VALUE} for neither. */
    public static final FieldDescription LOCAL_DELETION_TIME = indexedLong("_ldt");

    /** The time from which the retention of a deleted or expired row is counted, in seconds. */
    public static final FieldDescription PURGE_BASE = indexedLong("_pb");

    /** The epoch of the memtable that holds the version, 0 for none. */
    public static final FieldDescription EPOCH = indexedLong("_epoch");

    /** The JSON is valid, or was not parsed to the end because it is too large. */
    public static final FieldDescription DOCUMENT = mark("_doc");

    /** The document is a candidate of every query. */
    public static final FieldDescription RECHECK = mark("_recheck");

    /** The document has to be made again from the row. */
    public static final FieldDescription REINDEX = mark("_reindex");

    /** The document may have been accepted after a deletion that is no longer known. */
    public static final FieldDescription LATE = mark("_late");

    /** What is not indexed. */
    public static final FieldDescription CUTS = terms("_trunc");

    /** The indexes with an analyzer that looked for text in the document, whether they found any or not. */
    public static final FieldDescription ANALYZED = terms("_analyzed");

    /** The paths that are present. */
    public static final FieldDescription EXISTS = terms("_exists");

    /** The paths that hold {@code null}. */
    public static final FieldDescription NULLS = terms("_null");

    /** The values, the elements and the lengths of arrays at the paths that are not dedicated. */
    public static final FieldDescription CATCH_ALL = terms("_any");

    /** The numbers and the dates at the paths that are not dedicated. */
    public static final FieldDescription CATCH_ALL_POINTS = FieldDescription.of("_anyn", FieldType.BYTES_POINT);

    /** The partition key, when it has one column and an order: the first bytes of a string. */
    public static final FieldDescription ID_STRING = FieldDescription.of("s:_id", FieldType.KEYWORD);

    /** The {@code double} nearest to a number. */
    public static final FieldDescription ID_NUMBER = FieldDescription.of("d:_id", FieldType.DOUBLE);

    /** An integer that a {@code double} may not hold exactly. */
    public static final FieldDescription ID_LARGE_LONG = FieldDescription.of("l:_id", FieldType.LONG);

    public static final FieldDescription ID_DATE = FieldDescription.of("t:_id", FieldType.LONG);

    public static final FieldDescription ID_BOOLEAN = FieldDescription.of("b:_id", FieldType.BOOLEAN);

    /** The key by which documents are sorted on the partition key. */
    public static final FieldDescription ID_SORT_KEY = FieldDescription.of("o:_id", FieldType.SORT_KEY);

    private Fields()
    {
    }

    private static FieldDescription indexedLong(String name)
    {
        return FieldDescription.of(name, FieldType.INDEXED_LONG_VALUE);
    }

    private static FieldDescription mark(String name)
    {
        return FieldDescription.of(name, FieldType.MARK);
    }

    private static FieldDescription terms(String name)
    {
        return FieldDescription.of(name, FieldType.TERMS);
    }

    /**
     * The tokens of all the paths of an index with an analyzer.
     *
     * @param nonce of that index
     */
    public static FieldDescription text(String nonce)
    {
        return FieldDescription.of("x:" + nonce, FieldType.TEXT);
    }

    /**
     * The tokens by path of an index with an analyzer that lists several paths.
     *
     * @param nonce of that index
     */
    public static FieldDescription textByPath(String nonce)
    {
        return FieldDescription.of("xp:" + nonce, FieldType.TEXT_WITHOUT_NORMS);
    }
}
