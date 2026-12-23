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

package org.apache.cassandra.index.json.model;

import java.util.Collection;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * A value of a parsed document. An extended value is one scalar, not the object it is written as.
 * <p>
 * A tree has up to {@link DocumentParser#MAX_NESTING} levels whatever the limits of the index are, also in a document
 * that was accepted: inside the value of a vector index or a reserved field the depth is not limited. That is too much
 * for the stack of a thread of the node, so <b>code that goes through a whole tree must not be recursive</b>.
 * <p>
 * Values that are equal can be one instance, in one tree or in several. A map by identity is right for what depends on
 * the content only, as a hash, and wrong for what depends on the position.
 */
public abstract class JsonValue
{
    public enum Kind
    {
        NULL, BOOLEAN, NUMBER, STRING, DATE, UUID, OBJECT_ID, BINARY, ARRAY, OBJECT
    }

    // no field: a small text can have a very large number of values
    private JsonValue()
    {
    }

    public abstract Kind kind();

    public final boolean isContainer()
    {
        return kind() == Kind.ARRAY || kind() == Kind.OBJECT;
    }

    /**
     * @return the number of elements of an array or of members of an object, 0 for a scalar
     */
    public int size()
    {
        return 0;
    }

    public static final class NullValue extends JsonValue
    {
        static final NullValue INSTANCE = new NullValue();

        private NullValue()
        {
        }

        @Override
        public Kind kind()
        {
            return Kind.NULL;
        }
    }

    public static final class BooleanValue extends JsonValue
    {
        static final BooleanValue TRUE = new BooleanValue(true);
        static final BooleanValue FALSE = new BooleanValue(false);

        private final boolean value;

        private BooleanValue(boolean value)
        {
            this.value = value;
        }

        @Override
        public Kind kind()
        {
            return Kind.BOOLEAN;
        }

        public boolean value()
        {
            return value;
        }
    }

    public static final class NumberValue extends JsonValue
    {
        /** {@code null} when it is the text of the canonical value. */
        @Nullable
        private final String text;
        @Nullable
        private final Number canonical;

        NumberValue(String text, @Nullable Number canonical)
        {
            this.text = canonical instanceof Long && text.equals(canonical.toString()) ? null : text;
            this.canonical = canonical;
        }

        @Override
        public Kind kind()
        {
            return Kind.NUMBER;
        }

        /**
         * @return the number as it is written in the document
         */
        public String text()
        {
            return text == null ? canonical.toString() : text;
        }

        /**
         * @return a {@link Long} or a {@link Double}, or {@code null} when the number is unrepresentable
         */
        @Nullable
        public Number canonical()
        {
            return canonical;
        }
    }

    /**
     * A {@link Kind#STRING}, {@link Kind#UUID}, {@link Kind#OBJECT_ID} or {@link Kind#BINARY}.
     */
    public static final class TextValue extends JsonValue
    {
        private final Kind kind;
        private final String text;

        TextValue(Kind kind, String text)
        {
            this.kind = kind;
            this.text = text;
        }

        @Override
        public Kind kind()
        {
            return kind;
        }

        /**
         * @return the string, well-formed; in lower case for a {@code $uuid} or an {@code $objectId}, and the base64
         * text as it is written for a {@code $binary}
         */
        public String text()
        {
            return text;
        }
    }

    public static final class DateValue extends JsonValue
    {
        private final long millis;

        DateValue(long millis)
        {
            this.millis = millis;
        }

        @Override
        public Kind kind()
        {
            return Kind.DATE;
        }

        public long millis()
        {
            return millis;
        }
    }

    public static final class ArrayValue extends JsonValue
    {
        private static final ArrayValue EMPTY = new ArrayValue(new JsonValue[0]);

        private final JsonValue[] elements;

        private ArrayValue(JsonValue[] elements)
        {
            this.elements = elements;
        }

        static ArrayValue of(Collection<JsonValue> elements)
        {
            return elements.isEmpty() ? EMPTY : new ArrayValue(elements.toArray(new JsonValue[0]));
        }

        @Override
        public Kind kind()
        {
            return Kind.ARRAY;
        }

        @Override
        public int size()
        {
            return elements.length;
        }

        public JsonValue element(int position)
        {
            return elements[position];
        }
    }

    /**
     * The members are in document order; of duplicate members only the last one is kept, at its own position.
     */
    public static final class ObjectValue extends JsonValue
    {
        /** Objects up to this size are searched member by member. */
        static final int MAX_SCANNED_MEMBERS = 8;

        private static final ObjectValue EMPTY = new ObjectValue(new String[0], new JsonValue[0], null);

        private final String[] names;
        private final JsonValue[] values;
        @Nullable
        private final Map<String, JsonValue> membersByName;

        private ObjectValue(String[] names, JsonValue[] values, @Nullable Map<String, JsonValue> membersByName)
        {
            this.names = names;
            this.values = values;
            this.membersByName = membersByName;
        }

        /**
         * @param members in document order; the map is kept, and must not change
         */
        static ObjectValue of(Map<String, JsonValue> members)
        {
            if (members.isEmpty())
                return EMPTY;
            return new ObjectValue(members.keySet().toArray(new String[0]),
                                   members.values().toArray(new JsonValue[0]),
                                   members.size() > MAX_SCANNED_MEMBERS ? members : null);
        }

        @Override
        public Kind kind()
        {
            return Kind.OBJECT;
        }

        @Override
        public int size()
        {
            return names.length;
        }

        public String name(int position)
        {
            return names[position];
        }

        public JsonValue value(int position)
        {
            return values[position];
        }

        /**
         * @return the value of the member, or {@code null} when there is none
         */
        @Nullable
        public JsonValue get(String name)
        {
            if (membersByName != null)
                return membersByName.get(name);
            for (int i = 0; i < names.length; i++)
            {
                if (names[i].equals(name))
                    return values[i];
            }
            return null;
        }
    }
}
