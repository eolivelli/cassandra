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

import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.Numbers;

/**
 * A partition key, or the bound of a range on it, as the value that has its order. It is a value as those of a
 * document, and is indexed and sorted as they are.
 */
public final class IdValue
{
    /** Of a key without the format declared for the keys: outside every range, and the first in the order. */
    static final IdValue NONE = new IdValue(null, null);

    @Nullable
    private final JsonValue.Kind kind;
    @Nullable
    private final Object value;

    IdValue(@Nullable JsonValue.Kind kind, @Nullable Object value)
    {
        this.kind = kind;
        this.value = value;
    }

    /**
     * @return {@link JsonValue.Kind#STRING}, {@link JsonValue.Kind#NUMBER}, {@link JsonValue.Kind#BOOLEAN} or
     * {@link JsonValue.Kind#DATE}. With {@link IdFormat#DATA_API} it changes from key to key, and can also be
     * {@link JsonValue.Kind#NULL}, or {@code null} for a key that does not have the format
     */
    @Nullable
    public JsonValue.Kind kind()
    {
        return kind;
    }

    /**
     * @return the bytes of a string, as they are in the key: they have its order, and may not be well-formed UTF-8. They
     * must not be modified
     */
    public byte[] utf8()
    {
        return (byte[]) value;
    }

    /**
     * @return a canonical value of {@link Numbers}, or {@code null} when the number is unrepresentable: outside every
     * range, and after all the others in the order. Never {@code null} for a bound
     */
    @Nullable
    public Number number()
    {
        return (Number) value;
    }

    public boolean bool()
    {
        return (Boolean) value;
    }

    /**
     * @return the milliseconds of a date
     */
    public long millis()
    {
        return (Long) value;
    }

    /**
     * @param maxStringBytes the bytes of a string that are compared
     * @return the bytes that have the order of the keys, as {@link Encodings#sortKey} for the values of a document
     */
    public byte[] sortKey(int maxStringBytes)
    {
        if (kind == null)
            return Encodings.sortKey(null, maxStringBytes);
        switch (kind)
        {
            case NULL:
                return Encodings.nullSortKey();
            case STRING:
                return Encodings.stringSortKey(utf8(), maxStringBytes);
            case NUMBER:
                return Encodings.numberSortKey(number());
            case BOOLEAN:
                return Encodings.booleanSortKey(bool());
            case DATE:
                return Encodings.dateSortKey(millis());
            default:
                throw new IllegalStateException("Not the kind of an ordered key: " + kind);
        }
    }
}
