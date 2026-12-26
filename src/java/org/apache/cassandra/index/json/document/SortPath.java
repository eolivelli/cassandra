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

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldType;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.model.TypedValueEncoder;

/**
 * A path by which documents are sorted and aggregated, and its fields. Their values are read from the document and not
 * from its walk, whose limits do not apply to them.
 * <p>
 * <b>The names and the types of the fields are part of the format of the index</b>: a change needs a new version of the
 * format.
 */
public final class SortPath
{
    /** The sort key of the value, also when it is missing. */
    public final FieldDescription sortKeys;
    /** The {@code double} nearest to each number at the path, those in arrays included, as for the next two. */
    public final FieldDescription numbers;
    /** Dates. */
    public final FieldDescription dates;
    /** The typed value of every scalar but {@code null}. */
    public final FieldDescription scalars;

    private final String path;
    private final List<String> segments;

    /**
     * @param nonce of the index that declares the path
     * @param path in the form of {@link EscapedPaths}
     */
    public SortPath(String nonce, String path)
    {
        this.path = path;
        this.segments = EscapedPaths.split(path);
        String name = nonce + ':' + path;
        this.sortKeys = FieldDescription.of("o:" + name, FieldType.SORT_KEY);
        this.numbers = FieldDescription.of("an:" + name, FieldType.DOUBLE_VALUES);
        this.dates = FieldDescription.of("at:" + name, FieldType.LONG_VALUES);
        this.scalars = FieldDescription.of("as:" + name, FieldType.BYTES_VALUES);
    }

    /**
     * @return the path in the form of {@link EscapedPaths}
     */
    public String path()
    {
        return path;
    }

    boolean isIn(PathTree paths)
    {
        PathTree node = paths;
        for (int i = 0; i < segments.size() && node != null; i++)
            node = node.child(segments.get(i));
        return node != null && node.isPath();
    }

    void addMissing(List<FieldValue> values)
    {
        addSortKey(null, 0, values);
    }

    /**
     * @param maxAggregated the scalars above which the others are left out of the aggregations
     * @return whether some are
     */
    boolean addValues(ObjectValue root,
                      int maxStringBytes,
                      int maxAggregated,
                      TypedValueEncoder encoder,
                      List<FieldValue> values)
    {
        JsonValue value = find(root);
        addSortKey(value, maxStringBytes, values);
        return value != null && addScalars(value, maxAggregated, encoder, values);
    }

    /**
     * @return the sort key of the value of the document, or that of a missing one
     */
    Bytes sortKey(ObjectValue root, int maxStringBytes)
    {
        return Bytes.wrap(Encodings.sortKey(find(root), maxStringBytes));
    }

    /**
     * An array on the way ends the path.
     */
    @Nullable
    private JsonValue find(ObjectValue root)
    {
        JsonValue value = root;
        for (int i = 0; i < segments.size() && value != null; i++)
            value = value.kind() == Kind.OBJECT ? ((ObjectValue) value).get(segments.get(i)) : null;
        return value;
    }

    private void addSortKey(@Nullable JsonValue value, int maxStringBytes, List<FieldValue> values)
    {
        values.add(FieldValue.ofBytes(sortKeys, Bytes.wrap(Encodings.sortKey(value, maxStringBytes))));
    }

    /**
     * Not recursive: see {@link JsonValue}.
     */
    private boolean addScalars(JsonValue value, int maxAggregated, TypedValueEncoder encoder, List<FieldValue> values)
    {
        if (value.kind() != Kind.ARRAY)
        {
            if (isAggregated(value))
                addScalar(value, encoder, values);
            return false;
        }

        int aggregated = 0;
        Deque<OpenArray> open = new ArrayDeque<>();
        open.push(new OpenArray((ArrayValue) value));
        while (!open.isEmpty())
        {
            OpenArray current = open.peek();
            if (current.next == current.array.size())
            {
                open.pop();
                continue;
            }
            JsonValue element = current.array.element(current.next++);
            if (element.kind() == Kind.ARRAY)
            {
                open.push(new OpenArray((ArrayValue) element));
            }
            else if (isAggregated(element))
            {
                if (aggregated == maxAggregated)
                    return true;
                addScalar(element, encoder, values);
                aggregated++;
            }
        }
        return false;
    }

    /**
     * Every scalar that has a typed value, but {@code null}.
     */
    private static boolean isAggregated(JsonValue value)
    {
        switch (value.kind())
        {
            case NULL:
            case BINARY:
            case OBJECT:
                return false;
            case NUMBER:
                return ((NumberValue) value).canonical() != null;
            default:
                return true;
        }
    }

    private void addScalar(JsonValue value, TypedValueEncoder encoder, List<FieldValue> values)
    {
        if (value.kind() == Kind.NUMBER)
            values.add(FieldValue.ofDouble(numbers, ((NumberValue) value).canonical().doubleValue()));
        else if (value.kind() == Kind.DATE)
            values.add(FieldValue.ofLong(dates, ((DateValue) value).millis()));
        values.add(FieldValue.ofBytes(scalars, Bytes.wrap(encoder.typedValue(value))));
    }

    private static final class OpenArray
    {
        private final ArrayValue array;
        private int next;

        private OpenArray(ArrayValue array)
        {
            this.array = array;
        }
    }
}
