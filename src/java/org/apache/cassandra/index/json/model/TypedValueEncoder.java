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

import java.util.Arrays;

import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;

/**
 * The bytes of a <i>typed value</i>, a tag and a payload, and of the terms that hold one. Two values that are equal
 * have the same bytes, and two that are not have different ones, but for strings with the same first bytes, for the
 * collisions of the hashes of arrays and objects, and for an unrepresentable number in an array or an object, which
 * equals nothing but is hashed as its text. Values of one tag are in their order, arrays and objects excepted.
 * <p>
 * An encoder is immutable, and can be shared. The hash of an array or an object is kept in the value, so all the hashes
 * of a document cost one pass, whatever the order in which they are asked for.
 * <p>
 * <b>All of it is part of the format of the index</b>: a change needs a new version of the format.
 */
public final class TypedValueEncoder
{
    private static final byte NULL = 0x10;
    private static final byte BOOLEAN = 0x20;
    private static final byte LONG = 0x30;
    private static final byte DOUBLE = 0x31;
    /** In hashes only. */
    private static final byte UNREPRESENTABLE = 0x3F;
    private static final byte DATE = 0x40;
    private static final byte STRING = 0x50;
    private static final byte ARRAY = 0x60;
    private static final byte OBJECT = 0x61;

    private static final byte KIND_VALUE = 0x01;
    private static final byte KIND_ELEMENT = 0x02;
    private static final byte KIND_ARRAY_LENGTH = 0x03;
    private static final byte KIND_MEMBER = 0x04;
    /** Between the tag of strings and the next one. */
    private static final byte AFTER_STRINGS = STRING + 1;
    /** In the terms of the values of members only: of a string that is hashed whole. */
    private static final byte HASHED_STRING = 0x51;
    private static final int CATCH_ALL_PREFIX_LENGTH = Encodings.HASH_LENGTH + 1;

    private static final int INITIAL_NESTING = 16;

    private final int maxExactBytes;

    /**
     * @param maxExactBytes the bytes of a string that a typed value holds
     */
    public TypedValueEncoder(int maxExactBytes)
    {
        this.maxExactBytes = maxExactBytes;
    }

    /**
     * The term of a value or of an element at a dedicated path.
     *
     * @throws IllegalArgumentException if the value has no typed value: a {@code $binary} or an unrepresentable number
     */
    public byte[] typedValue(JsonValue value)
    {
        return typedValue(value, 0);
    }

    /**
     * The term of a value at a catch-all path.
     *
     * @param pathHash the {@link Encodings#pathHash} of the path
     * @throws IllegalArgumentException as {@link #typedValue(JsonValue)}
     */
    public byte[] catchAllValue(byte[] pathHash, JsonValue value)
    {
        return withPrefix(typedValue(value, CATCH_ALL_PREFIX_LENGTH), pathHash, KIND_VALUE);
    }

    /**
     * The term of an element of the array at a catch-all path.
     *
     * @param pathHash the {@link Encodings#pathHash} of the array
     * @throws IllegalArgumentException as {@link #typedValue(JsonValue)}
     */
    public byte[] catchAllElement(byte[] pathHash, JsonValue element)
    {
        return withPrefix(typedValue(element, CATCH_ALL_PREFIX_LENGTH), pathHash, KIND_ELEMENT);
    }

    /**
     * The term of the length of the array at a catch-all path.
     *
     * @param pathHash the {@link Encodings#pathHash} of the array
     */
    public static byte[] catchAllLength(byte[] pathHash, int length)
    {
        byte[] term = new byte[CATCH_ALL_PREFIX_LENGTH + Integer.BYTES];
        Encodings.putInt(term, CATCH_ALL_PREFIX_LENGTH, length);
        return withPrefix(term, pathHash, KIND_ARRAY_LENGTH);
    }

    /**
     * The term of the value of a member, whatever its name, of the object at a value path. It is exact for a string of
     * any length but for the collisions of its hash, since no shorter one tells the whole value.
     *
     * @param pathHash the {@link Encodings#pathHash} of the object
     * @throws IllegalArgumentException as {@link #typedValue(JsonValue)}
     */
    public byte[] memberValue(byte[] pathHash, JsonValue value)
    {
        byte[] term;
        if (isString(value))
        {
            String text = ((TextValue) value).text();
            boolean isHashed = Utf8.length(text) > Encodings.HASH_LENGTH;
            byte[] string = isHashed ? Sha256.start().putUtf8(text).finish()
                                     : Encodings.stringTerm(text, Encodings.HASH_LENGTH);
            term = tagged(isHashed ? HASHED_STRING : STRING, CATCH_ALL_PREFIX_LENGTH, string.length);
            System.arraycopy(string, 0, term, CATCH_ALL_PREFIX_LENGTH + 1, string.length);
        }
        else
        {
            term = typedValue(value, CATCH_ALL_PREFIX_LENGTH);
        }
        return withPrefix(term, pathHash, KIND_MEMBER);
    }

    /**
     * The term of a boolean at a catch-all path, the same as its {@link #catchAllValue}.
     *
     * @param pathHash the {@link Encodings#pathHash} of the path
     */
    public static byte[] catchAllBoolean(byte[] pathHash, boolean value)
    {
        byte[] term = tagged(BOOLEAN, CATCH_ALL_PREFIX_LENGTH, 1);
        term[CATCH_ALL_PREFIX_LENGTH + 1] = Encodings.booleanByte(value);
        return withPrefix(term, pathHash, KIND_VALUE);
    }

    /**
     * The term of a number that is a {@code long} at a catch-all path, the same as its {@link #catchAllValue}. These
     * terms are in the order of the numbers.
     *
     * @param pathHash the {@link Encodings#pathHash} of the path
     */
    public static byte[] catchAllLong(byte[] pathHash, long value)
    {
        return withPrefix(taggedLong(LONG, CATCH_ALL_PREFIX_LENGTH, Encodings.sortable(value)), pathHash, KIND_VALUE);
    }

    /**
     * The start, inclusive, of the terms of all the strings at a catch-all path. The term of a string is the
     * {@link #catchAllValue}.
     *
     * @param pathHash the {@link Encodings#pathHash} of the path
     */
    public static byte[] catchAllStringsStart(byte[] pathHash)
    {
        return withPrefix(tagged(STRING, CATCH_ALL_PREFIX_LENGTH, 0), pathHash, KIND_VALUE);
    }

    /**
     * The end, exclusive, of the terms of all the strings at a catch-all path.
     *
     * @param pathHash the {@link Encodings#pathHash} of the path
     */
    public static byte[] catchAllStringsEnd(byte[] pathHash)
    {
        return withPrefix(tagged(AFTER_STRINGS, CATCH_ALL_PREFIX_LENGTH, 0), pathHash, KIND_VALUE);
    }

    /**
     * The start, inclusive, of the terms of all the strings that are elements of the array at a catch-all path. The
     * term of a string is the {@link #catchAllElement}.
     *
     * @param pathHash the {@link Encodings#pathHash} of the array
     */
    public static byte[] catchAllStringElementsStart(byte[] pathHash)
    {
        return withPrefix(tagged(STRING, CATCH_ALL_PREFIX_LENGTH, 0), pathHash, KIND_ELEMENT);
    }

    /**
     * The start, inclusive, of the typed values of all the strings.
     */
    public static byte[] stringsStart()
    {
        return tagged(STRING, 0, 0);
    }

    private static boolean isString(JsonValue value)
    {
        return value.kind() == Kind.STRING || value.kind() == Kind.UUID || value.kind() == Kind.OBJECT_ID;
    }

    private static byte[] withPrefix(byte[] term, byte[] pathHash, byte kind)
    {
        System.arraycopy(pathHash, 0, term, 0, Encodings.HASH_LENGTH);
        term[Encodings.HASH_LENGTH] = kind;
        return term;
    }

    /**
     * @param offset the bytes to leave free before the typed value
     */
    private byte[] typedValue(JsonValue value, int offset)
    {
        switch (value.kind())
        {
            case NULL:
                return tagged(NULL, offset, 0);
            case BOOLEAN:
            {
                byte[] bytes = tagged(BOOLEAN, offset, 1);
                bytes[offset + 1] = Encodings.booleanByte(((BooleanValue) value).value());
                return bytes;
            }
            case NUMBER:
            {
                Number canonical = ((NumberValue) value).canonical();
                if (canonical == null)
                    throw new IllegalArgumentException("An unrepresentable number has no typed value");
                return taggedLong(tag(canonical), offset, sortable(canonical));
            }
            case DATE:
                return taggedLong(DATE, offset, Encodings.sortable(((DateValue) value).millis()));
            case STRING:
            case UUID:
            case OBJECT_ID:
            {
                byte[] bytes = Encodings.cappedString(((TextValue) value).text(), maxExactBytes, offset + 1);
                bytes[offset] = STRING;
                return bytes;
            }
            case ARRAY:
            case OBJECT:
            {
                ContainerValue container = (ContainerValue) value;
                computeHash(container);
                byte[] bytes = tagged(containerTag(value), offset, Encodings.HASH_LENGTH);
                Encodings.putLong(bytes, offset + 1, container.hashStart());
                Encodings.putLong(bytes, offset + 1 + Long.BYTES, container.hashEnd());
                return bytes;
            }
            default:
                throw new IllegalArgumentException("No typed value for the kind " + value.kind());
        }
    }

    private static byte[] tagged(byte tag, int offset, int payloadLength)
    {
        byte[] bytes = new byte[offset + 1 + payloadLength];
        bytes[offset] = tag;
        return bytes;
    }

    private static byte[] taggedLong(byte tag, int offset, long payload)
    {
        byte[] bytes = tagged(tag, offset, Long.BYTES);
        Encodings.putLong(bytes, offset + 1, payload);
        return bytes;
    }

    private static byte tag(Number canonical)
    {
        return canonical instanceof Long ? LONG : DOUBLE;
    }

    private static long sortable(Number canonical)
    {
        return canonical instanceof Long ? Encodings.sortable((long) canonical)
                                         : Encodings.sortable((double) canonical);
    }

    private static byte containerTag(JsonValue value)
    {
        return value.kind() == Kind.ARRAY ? ARRAY : OBJECT;
    }

    /**
     * Sets the hash of the container, unless it is set. It needs those of the containers in it, so they are computed
     * from the bottom up. Not recursive: see {@link JsonValue}.
     */
    static void computeHash(ContainerValue container)
    {
        if (container.hasHash())
            return;

        ContainerValue[] open = new ContainerValue[INITIAL_NESTING];
        // the position in each open container of the next value to look at
        int[] next = new int[INITIAL_NESTING];
        int depth = 0;
        open[0] = container;
        while (depth >= 0)
        {
            ContainerValue current = open[depth];
            int position = nextWithoutHash(current, next[depth]);
            if (position == current.size())
            {
                hashContent(current);
                depth--;
                continue;
            }

            next[depth] = position + 1;
            depth++;
            if (depth == open.length)
            {
                open = Arrays.copyOf(open, 2 * depth);
                next = Arrays.copyOf(next, 2 * depth);
            }
            open[depth] = (ContainerValue) current.value(position);
            next[depth] = 0;
        }
    }

    /**
     * @return the first position from the given one of a container whose hash is not set, or the size
     */
    private static int nextWithoutHash(ContainerValue container, int position)
    {
        int size = container.size();
        while (position < size)
        {
            JsonValue value = container.value(position);
            if (value.isContainer() && !((ContainerValue) value).hasHash())
                break;
            position++;
        }
        return position;
    }

    /**
     * The length goes before everything of variable length, so two contents that differ have different bytes.
     */
    private static void hashContent(ContainerValue container)
    {
        boolean isObject = container.kind() == Kind.OBJECT;
        int size = container.size();
        Sha256 sha256 = Sha256.start().put(containerTag(container)).putInt(size);
        for (int i = 0; i < size; i++)
        {
            if (isObject)
                putString(sha256, ((ObjectValue) container).name(i));
            putValue(sha256, container.value(i));
        }
        sha256.finish(container);
    }

    /**
     * Inside a hash a {@code $binary} is the object it is written as.
     */
    private static void putBinary(Sha256 sha256, String text)
    {
        Sha256 object = sha256.startNested().put(OBJECT).putInt(1);
        putString(object, SpecialNames.BINARY);
        putString(object.put(STRING), text);
        sha256.put(OBJECT).putHash(object);
    }

    /**
     * As the typed value, but with strings in full.
     */
    private static void putValue(Sha256 sha256, JsonValue value)
    {
        switch (value.kind())
        {
            case NULL:
                sha256.put(NULL);
                break;
            case BOOLEAN:
                sha256.put(BOOLEAN).put(Encodings.booleanByte(((BooleanValue) value).value()));
                break;
            case NUMBER:
                Number canonical = ((NumberValue) value).canonical();
                if (canonical == null)
                    putString(sha256.put(UNREPRESENTABLE), ((NumberValue) value).text());
                else
                    sha256.put(tag(canonical)).putLong(sortable(canonical));
                break;
            case DATE:
                sha256.put(DATE).putLong(Encodings.sortable(((DateValue) value).millis()));
                break;
            case STRING:
            case UUID:
            case OBJECT_ID:
                putString(sha256.put(STRING), ((TextValue) value).text());
                break;
            case BINARY:
                putBinary(sha256, ((TextValue) value).text());
                break;
            case ARRAY:
            case OBJECT:
                ContainerValue container = (ContainerValue) value;
                sha256.put(containerTag(value)).putLong(container.hashStart()).putLong(container.hashEnd());
                break;
            default:
                throw new IllegalArgumentException("Unknown kind of value: " + value.kind());
        }
    }

    private static void putString(Sha256 sha256, String string)
    {
        sha256.putInt(Utf8.length(string)).putUtf8(string);
    }
}
