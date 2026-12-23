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

import java.io.IOException;

/**
 * Read access to a document of a {@link ShardReader}. The values are read when they are asked for. It can be used until
 * its reader is closed, by one thread at a time.
 */
public interface StoredDocument
{
    long token() throws IOException;

    /**
     * @return the full key
     */
    Bytes key() throws IOException;

    boolean isTombstone() throws IOException;

    /**
     * @return true when the document has a value of the field; for a mark, when it has the mark
     * @throws IllegalArgumentException when the type of the field is not {@link FieldType#isReadable readable}
     */
    boolean hasValue(FieldDescription field) throws IOException;

    /**
     * @param field of type {@link FieldType#LONG_VALUE} or {@link FieldType#INDEXED_LONG_VALUE}
     * @throws IllegalStateException when the document has no value of the field
     */
    long longValue(FieldDescription field) throws IOException;

    /**
     * @param field of type {@link FieldType#VERSION} or {@link FieldType#SORT_KEY}
     * @throws IllegalStateException when the document has no value of the field
     */
    Bytes bytesValue(FieldDescription field) throws IOException;
}
