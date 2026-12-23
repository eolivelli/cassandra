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

package org.apache.cassandra.index.json.fault;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.SortedMap;

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

/** The rows that a full scan of a table, or of an index, finds. */
public interface RowSource
{
    /**
     * @return the {@link #digest} of each row by its key, which has the form of {@link TableScan#key}. A source that
     * finds a key twice must throw.
     */
    SortedMap<String, String> scan() throws IOException;

    /**
     * @param columns the serialized values by column name, null for a column without value
     * @return a digest that depends on the names and the values, in the order of the names
     */
    static String digest(SortedMap<String, ByteBuffer> columns)
    {
        Hasher hasher = Hashing.sha256().newHasher();
        for (Map.Entry<String, ByteBuffer> column : columns.entrySet())
        {
            byte[] name = column.getKey().getBytes(StandardCharsets.UTF_8);
            hasher.putInt(name.length).putBytes(name);
            ByteBuffer value = column.getValue();
            hasher.putInt(value == null ? -1 : value.remaining());
            if (value != null)
                hasher.putBytes(value.duplicate());
        }
        return hasher.hash().toString();
    }
}
