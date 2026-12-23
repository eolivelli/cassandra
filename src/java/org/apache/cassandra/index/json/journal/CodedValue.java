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

package org.apache.cassandra.index.json.journal;

import javax.annotation.Nullable;

/**
 * The value of a field that holds an enumeration: a code, which a later minor format may add, and the value of this
 * release that it stands for, when there is one. A code that this release does not know is kept, and written again.
 */
public final class CodedValue<E extends Enum<E> & Coded> extends JournalValue
{
    private final Class<E> type;
    private final int code;
    @Nullable
    private final E known;

    private CodedValue(Class<E> type, int code, @Nullable E known)
    {
        this.type = type;
        this.code = code;
        this.known = known;
    }

    public static <E extends Enum<E> & Coded> CodedValue<E> of(E value)
    {
        return new CodedValue<>(value.getDeclaringClass(), value.code(), value);
    }

    /**
     * @param code not negative
     */
    public static <E extends Enum<E> & Coded> CodedValue<E> of(Class<E> type, int code)
    {
        if (code < 0)
            throw new IllegalArgumentException("A negative code: " + code);
        for (E value : type.getEnumConstants())
        {
            if (value.code() == code)
                return new CodedValue<>(type, code, value);
        }
        return new CodedValue<>(type, code, null);
    }

    public int code()
    {
        return code;
    }

    /**
     * @return {@code null} for a code that this release does not know
     */
    @Nullable
    public E known()
    {
        return known;
    }

    public boolean is(E value)
    {
        return known == value;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "type", type.getSimpleName(), "code", code };
    }

    @Override
    public String toString()
    {
        return known == null ? type.getSimpleName() + '#' + code : known.name();
    }
}
