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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * The position of a document in a sort: its sort keys, its token and its partition key, or the hash of a long one.
 */
public final class SortCursor
{
    private static final String MISSING = "$missing";
    private static final String TYPE = "$type";

    private final List<byte[]> sortKeys;
    private final KeyLiterals.Position key;

    private SortCursor(List<byte[]> sortKeys, KeyLiterals.Position key)
    {
        this.sortKeys = Collections.unmodifiableList(sortKeys);
        this.key = key;
    }

    /**
     * @param sort with a cursor, which has a value for each of its keys and one more
     */
    static SortCursor of(Sort sort, KeyLiterals literals, int sortKeyBytes) throws InvalidExpressionException
    {
        ArrayValue after = sort.after;
        ValuePath path = ValuePath.ROOT.member(Sort.AFTER);
        int size = sort.keys.size();
        List<byte[]> sortKeys = new ArrayList<>(size);
        for (int i = 0; i < size; i++)
        {
            JsonValue value = after.element(i);
            ValuePath position = path.element(i);
            sortKeys.add(sort.keys.get(i).isId
                         ? literals.id(position).sortValue(literals.number(value, position), position)
                                   .sortKey(sortKeyBytes)
                         : sortKey(value, position, literals, sortKeyBytes));
        }
        KeyLiterals.Position key = literals.position(after.element(size), path.element(size));
        for (int i = 0; i < size && key.key != null; i++)
        {
            if (!sort.keys.get(i).isId)
                continue;
            // a string can be cut after the bytes that are compared, so it is not compared with the key itself
            ValuePath position = path.element(i);
            if (!Arrays.equals(sortKeys.get(i), literals.id(position).value(key.key).sortKey(sortKeyBytes)))
                throw InvalidExpressionException.at(position, "Not the partition key of the cursor");
        }
        return new SortCursor(sortKeys, key);
    }

    private static byte[] sortKey(JsonValue value, ValuePath position, KeyLiterals literals, int sortKeyBytes)
    throws InvalidExpressionException
    {
        JsonValue literal = literals.number(value, position);
        if (literal.kind() == Kind.OBJECT && literal.size() == 1)
        {
            JsonValue content = ((ObjectValue) literal).value(0);
            switch (((ObjectValue) literal).name(0))
            {
                case MISSING:
                    if (content.kind() == Kind.BOOLEAN && ((BooleanValue) content).value())
                        return Encodings.sortKey(null, sortKeyBytes);
                    break;
                case TYPE:
                    String type = content.kind() == Kind.STRING ? ((TextValue) content).text() : "";
                    if (type.equals("object"))
                        return Encodings.containerSortKey(Kind.OBJECT);
                    if (type.equals("array"))
                        return Encodings.containerSortKey(Kind.ARRAY);
                    break;
                default:
                    break;
            }
        }
        if (literal.isContainer() || literal.kind() == Kind.BINARY)
            throw InvalidExpressionException.at(position, "Not a sort key: a scalar, {\"$missing\": true}, " +
                                                          "{\"$type\": \"object\"} or {\"$type\": \"array\"}");
        return Encodings.sortKey(literal, sortKeyBytes);
    }

    /**
     * @return for each key of the sort, the bytes that have its order, as {@link Encodings#sortKey} gives them; they
     * must not be modified
     */
    public List<byte[]> sortKeys()
    {
        return sortKeys;
    }

    public long token()
    {
        return key.token;
    }

    /**
     * @return the serialized partition key, or {@code null} when the cursor has its hash only
     */
    @Nullable
    public ByteBuffer key()
    {
        return key.key == null ? null : key.key.duplicate();
    }

    /**
     * @return the 16 bytes of the hash of the partition key, or {@code null} when the cursor has the key
     */
    @Nullable
    public byte[] keyHash()
    {
        return key.hash;
    }
}
