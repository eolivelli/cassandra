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

import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * The sort of an expression as it is written, with the keys that go with it. {@link QuerySort} checks it against the
 * table and converts its cursor.
 */
final class Sort
{
    static final String SORT = "sort";
    static final String AFTER = "after";
    static final String SKIP = "skip";

    /** In the order in which they are compared, at least one, each path once. */
    final List<Key> keys;
    final long skip;
    /** A value for each key, then the partition key; {@code null} for the first page. */
    @Nullable
    final ArrayValue after;

    Sort(List<Key> keys, long skip, @Nullable ArrayValue after)
    {
        this.keys = Collections.unmodifiableList(keys);
        this.skip = skip;
        this.after = after;
    }

    static final class Key
    {
        /** In the form of {@link org.apache.cassandra.index.json.model.EscapedPaths}. */
        final String path;
        final boolean isId;
        final boolean isDescending;
        /** The words whose score is the order, null for a sort path. Such a key is the only one. */
        @Nullable
        final TextQuery text;
        /** The place in the expression. */
        final ValuePath position;

        Key(String path, boolean isId, boolean isDescending, ValuePath position)
        {
            this(path, isId, isDescending, null, position);
        }

        /**
         * @param paths as they are written
         */
        Key(String paths, TextQuery text, ValuePath position)
        {
            this(paths, false, true, text, position);
        }

        private Key(String path, boolean isId, boolean isDescending, @Nullable TextQuery text, ValuePath position)
        {
            this.path = path;
            this.isId = isId;
            this.isDescending = isDescending;
            this.text = text;
            this.position = position;
        }
    }
}
