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
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.primitives.Longs;

import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Hex;

/**
 * The partition key in a cursor: a literal for each column of the key, or its hash and its token.
 */
final class KeyLiterals
{
    private static final String NUMBER = "$number";
    private static final String HASH = "$hash";
    private static final String TOKEN = "$token";
    private static final int HASH_BYTES = 16;

    private final TableMetadata table;
    private final int maxNumberLength;
    /** One for each column of the partition key. */
    private final List<IdType> types = new ArrayList<>();

    /**
     * @param idFormat {@link IdFormat#CQL} for a key of several columns
     */
    KeyLiterals(TableMetadata table, int maxNumberLength, IdFormat idFormat)
    {
        this.table = table;
        this.maxNumberLength = maxNumberLength;
        for (ColumnMetadata column : table.partitionKeyColumns())
            types.add(new IdType(column.type, maxNumberLength, idFormat));
    }

    /**
     * @return the type of {@code _id}, for a use of it at this place
     */
    IdType id(ValuePath path) throws InvalidExpressionException
    {
        if (types.size() > 1)
            throw IdConditions.severalColumns(path);
        return types.get(0);
    }

    /**
     * @return the number of {@code {"$number": "<text>"}}, any other value as it is
     */
    JsonValue number(JsonValue value, ValuePath path) throws InvalidExpressionException
    {
        if (value.kind() != Kind.OBJECT || value.size() != 1 || !((ObjectValue) value).name(0).equals(NUMBER))
            return value;
        JsonValue text = ((ObjectValue) value).value(0);
        NumberValue number = text.kind() == Kind.STRING
                             ? NumberValue.parse(((TextValue) text).text(), maxNumberLength) : null;
        if (number == null)
            throw InvalidExpressionException.at(path.member(NUMBER), "Not a string with a number");
        return number;
    }

    Position position(JsonValue value, ValuePath path) throws InvalidExpressionException
    {
        if (value.kind() == Kind.OBJECT && ((ObjectValue) value).get(HASH) != null)
            return hash((ObjectValue) value, path);

        ByteBuffer key;
        if (types.size() == 1)
        {
            key = types.get(0).key(number(value, path), path);
        }
        else
        {
            if (value.kind() != Kind.ARRAY || value.size() != types.size())
                throw InvalidExpressionException.at(path, "Not an array with the " + types.size() +
                                                          " columns of the partition key");
            ByteBuffer[] columns = new ByteBuffer[types.size()];
            for (int i = 0; i < columns.length; i++)
            {
                ValuePath position = path.element(i);
                columns[i] = types.get(i).key(number(((ArrayValue) value).element(i), position), position);
            }
            key = CompositeType.build(ByteBufferAccessor.instance, columns);
            IdType.checkSize(key, path);
        }
        if (!key.hasRemaining())
            throw InvalidExpressionException.at(path, "Empty partition key");
        return new Position(table.partitioner.getToken(key).getLongValue(), key, null);
    }

    private static Position hash(ObjectValue value, ValuePath path) throws InvalidExpressionException
    {
        JsonValue hash = value.get(HASH);
        JsonValue token = value.get(TOKEN);
        if (value.size() == 2 && token != null && hash.kind() == Kind.STRING && token.kind() == Kind.STRING)
        {
            String digits = ((TextValue) hash).text();
            String text = ((TextValue) token).text();
            Long parsed = Longs.tryParse(text);
            if (digits.length() == 2 * HASH_BYTES && IdType.HEXADECIMAL.matchesAllOf(digits)
                && parsed != null && parsed.toString().equals(text))
                return new Position(parsed, null, Hex.hexToBytes(digits));
        }
        throw InvalidExpressionException.at(path, "Not the hash of a partition key: {\"$hash\": \"<" + 2 * HASH_BYTES +
                                                  " hexadecimal digits>\", \"$token\": \"<token>\"}");
    }

    /**
     * Of a partition: its token, and its key or the hash of its key.
     */
    static final class Position
    {
        final long token;
        @Nullable
        final ByteBuffer key;
        @Nullable
        final byte[] hash;

        private Position(long token, @Nullable ByteBuffer key, @Nullable byte[] hash)
        {
            this.token = token;
            this.key = key;
            this.hash = hash;
        }
    }
}
