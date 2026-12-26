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
import java.nio.charset.StandardCharsets;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.primitives.Longs;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * What the partition key holds, for the order of {@code _id}.
 */
public enum IdFormat
{
    /** A value of the CQL type of the key. */
    CQL,

    /**
     * The {@code _id} of a document of the Data API, as a {@code tuple<tinyint, text>} of the code of its type and its
     * text. A {@code $uuid} or an {@code $objectId} is the string of its text. The order is that of the values of a
     * document: null, numbers, strings, booleans, dates.
     */
    DATA_API;

    private static final byte STRING = 1;
    private static final byte NUMBER = 2;
    private static final byte BOOLEAN = 3;
    private static final byte NULL = 4;
    private static final byte DATE = 5;

    /** How much longer the text of a {@code BigDecimal} can be than that of the JSON number it was read from. */
    private static final int NUMBER_GROWTH = 4;

    /**
     * @return whether the keys of this type can have the format
     */
    public boolean accepts(AbstractType<?> type)
    {
        return this == CQL
               || (type.isTuple() && !type.isUDT()
                   && ((TupleType) type).subTypes().equals(List.of(ByteType.instance, UTF8Type.instance)));
    }

    /**
     * @param key a serialized {@code tuple<tinyint, text>}
     * @return the {@code _id}, or {@link IdValue#NONE} when the key is not one that the Data API writes
     */
    static IdValue dataApiValue(TupleType type, ByteBuffer key, int maxNumberLength)
    {
        ByteBuffer[] components = type.split(ByteBufferAccessor.instance, key);
        if (components.length < 2 || components[0] == null || components[0].remaining() != 1 || components[1] == null)
            return IdValue.NONE;

        byte code = components[0].get(components[0].position());
        if (code == STRING)
            return new IdValue(Kind.STRING, ByteBufferUtil.getArray(components[1]));
        if (code == NULL)
            return new IdValue(Kind.NULL, null);
        // the text of a value is ASCII; the type accepts some bytes that are not well-formed UTF-8 and have no string
        String text = new String(ByteBufferUtil.getArray(components[1]), StandardCharsets.US_ASCII);
        IdValue value = parse(code, text, dataApiNumberLength(maxNumberLength));
        return value == null ? IdValue.NONE : value;
    }

    /**
     * @param maxNumberLength the characters above which a number of a document is unrepresentable
     * @return those above which the number of a key is
     */
    static int dataApiNumberLength(int maxNumberLength)
    {
        return maxNumberLength + NUMBER_GROWTH;
    }

    @Nullable
    private static IdValue parse(byte code, String text, int maxNumberLength)
    {
        switch (code)
        {
            case NUMBER:
                NumberValue number = NumberValue.parse(text, maxNumberLength);
                return number == null ? null : new IdValue(Kind.NUMBER, number.canonical());
            case BOOLEAN:
                return text.equals("true") || text.equals("false") ? new IdValue(Kind.BOOLEAN, text.equals("true"))
                                                                   : null;
            case DATE:
                Long millis = Longs.tryParse(text);
                return millis == null ? null : new IdValue(Kind.DATE, millis);
            default:
                return null;
        }
    }
}
