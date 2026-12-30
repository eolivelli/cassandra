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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import javax.annotation.Nullable;

import com.google.common.io.BaseEncoding;

import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * The bytes of the terms, the points and the sort keys of the index, but for those that hold a typed value, which are
 * in {@link TypedValueEncoder}. They are ordered as unsigned bytes, and the numbers in them are big-endian. The two
 * terms of a boolean at a dedicated path are not here, but in the value of its field.
 * <p>
 * <b>All of it is part of the format of the index</b>: a change needs a new version of the format.
 */
public final class Encodings
{
    /** The bytes of a hash: the first ones of the SHA-256. */
    public static final int HASH_LENGTH = 16;

    /** The longest serialized partition key that is a term; of a longer one the term is the hash. */
    static final int MAX_KEY_LENGTH = 1024;
    /** The longest path, in bytes, that is a term; of a longer one the term is the hash. */
    static final int MAX_PATH_LENGTH = 64;

    private static final byte WHOLE_KEY = 0x00;
    private static final byte HASHED_KEY = 0x01;

    /** Never occurs in UTF-8, so the term of a hashed path cannot be that of another path. */
    private static final byte HASHED_PATH = (byte) 0xFF;

    private static final byte CUT_AT = 0x01;
    private static final byte CUT_BELOW = 0x02;
    private static final byte ANALYSIS_CUT = 0x03;

    /** The largest position of a path that fits before a token. */
    private static final int MAX_PATH_POSITION = 0xFFFF;

    /** The bytes of the hash of the path in a point; the last bit of them is replaced by the type. */
    private static final int POINT_PREFIX_LENGTH = 8;
    private static final int DATE_BIT = 1;

    private static final byte SORT_MISSING = 0x10;
    private static final byte SORT_NULL = 0x18;
    private static final byte SORT_NUMBER = 0x20;
    private static final byte SORT_STRING = 0x28;
    private static final byte SORT_OBJECT = 0x30;
    private static final byte SORT_ARRAY = 0x38;
    private static final byte SORT_BOOLEAN = 0x40;
    private static final byte SORT_DATE = 0x48;
    /** In the place of the number, above that of every {@code double}. */
    private static final long SORT_UNREPRESENTABLE = -1L;

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

    private Encodings()
    {
    }

    /**
     * The term of a partition key.
     *
     * @param key the serialized key; its position is not changed
     */
    public static byte[] keyTerm(ByteBuffer key)
    {
        if (isKeyHashed(key))
            return withHash(HASHED_KEY, Sha256.start().put(key).finish());

        int length = key.remaining();
        byte[] term = new byte[1 + length];
        term[0] = WHOLE_KEY;
        key.duplicate().get(term, 1, length);
        return term;
    }

    /**
     * @return whether the term of the key is a hash, which other keys may have too
     */
    public static boolean isKeyHashed(ByteBuffer key)
    {
        return key.remaining() > MAX_KEY_LENGTH;
    }

    /**
     * The term that says that a path exists or is {@code null}.
     *
     * @param path in the form of {@link EscapedPaths}
     */
    public static byte[] pathTerm(String path)
    {
        return pathTerm(path, 0);
    }

    /**
     * The same as {@link #pathTerm(String)}, with the hash that the path keeps.
     */
    public static byte[] pathTerm(ValuePath path)
    {
        return isTerm(path.escaped()) ? cappedString(path.escaped(), MAX_PATH_LENGTH, 0)
                                      : withHash(HASHED_PATH, path.hash());
    }

    private static boolean isTerm(String path)
    {
        return Utf8.length(path, MAX_PATH_LENGTH + 1) <= MAX_PATH_LENGTH;
    }

    /**
     * @param offset the bytes to leave free before the term
     */
    private static byte[] pathTerm(String path, int offset)
    {
        if (isTerm(path))
            return cappedString(path, MAX_PATH_LENGTH, offset);

        byte[] term = new byte[offset + 1 + HASH_LENGTH];
        term[offset] = HASHED_PATH;
        System.arraycopy(pathHash(path), 0, term, offset + 1, HASH_LENGTH);
        return term;
    }

    /**
     * The hash of a path, which is the start of the terms and of the points of the catch-all fields. It is computed at
     * every call; {@link ValuePath#hash} keeps it.
     *
     * @param path in the form of {@link EscapedPaths}
     */
    public static byte[] pathHash(String path)
    {
        return Sha256.start().putUtf8(path).finish();
    }

    /**
     * The term of a mark on a document of which a part is not indexed.
     */
    public static byte[] cutTerm(Cut cut)
    {
        byte[] term = pathTerm(cut.path(), 1);
        term[0] = cut.kind() == Cut.Kind.AT ? CUT_AT : CUT_BELOW;
        return term;
    }

    /**
     * The term of the mark on a document of which some text is not analyzed.
     *
     * @param nonce of the index with the analyzer, 32 hexadecimal digits in lower case
     */
    public static byte[] analysisCutTerm(String nonce)
    {
        return withHash(ANALYSIS_CUT, nonceTerm(nonce));
    }

    /** The term of an index, given by its nonce. */
    public static byte[] nonceTerm(String nonce)
    {
        byte[] bytes = BaseEncoding.base16().lowerCase().decode(nonce);
        if (bytes.length != HASH_LENGTH)
            throw new IllegalArgumentException("A nonce has 32 hexadecimal digits, but this one has " + nonce.length());
        return bytes;
    }

    /**
     * The term of a token in an index with an analyzer that lists several paths.
     *
     * @param pathPosition the position in the list, from 0, of the path where the token is
     */
    public static byte[] pathTokenTerm(int pathPosition, byte[] token)
    {
        checkArgument(pathPosition >= 0 && pathPosition <= MAX_PATH_POSITION, "Position of a path: %s", pathPosition);
        byte[] term = new byte[Short.BYTES + token.length];
        term[0] = (byte) (pathPosition >> Byte.SIZE);
        term[1] = (byte) pathPosition;
        System.arraycopy(token, 0, term, Short.BYTES, token.length);
        return term;
    }

    /**
     * The hash by which a change of a vector is found: eight bytes, as a number.
     */
    public static long vectorHash(float[] vector)
    {
        Sha256 sha256 = Sha256.start();
        for (float component : vector)
            sha256.putInt(Float.floatToIntBits(component));
        return sha256.finishLong();
    }

    private static byte[] withHash(byte first, byte[] hash)
    {
        byte[] term = new byte[1 + HASH_LENGTH];
        term[0] = first;
        System.arraycopy(hash, 0, term, 1, HASH_LENGTH);
        return term;
    }

    /**
     * The point of a number at a catch-all path, or a bound of a range on it.
     *
     * @param pathHash the {@link #pathHash}
     * @param number the {@code double} nearest to a canonical value, or an infinity as an open bound
     */
    public static byte[] numberPoint(byte[] pathHash, double number)
    {
        checkArgument(!Double.isNaN(number), "NaN as a point");
        return point(pathHash, 0, sortable(number));
    }

    /**
     * The point of a date at a catch-all path, or a bound of a range on it.
     *
     * @param pathHash the {@link #pathHash}
     */
    public static byte[] datePoint(byte[] pathHash, long millis)
    {
        return point(pathHash, DATE_BIT, sortable(millis));
    }

    private static byte[] point(byte[] pathHash, int typeBit, long sortable)
    {
        byte[] point = new byte[POINT_PREFIX_LENGTH + Long.BYTES];
        System.arraycopy(pathHash, 0, point, 0, POINT_PREFIX_LENGTH);
        int last = POINT_PREFIX_LENGTH - 1;
        point[last] = (byte) ((point[last] & ~DATE_BIT) | typeBit);
        putLong(point, POINT_PREFIX_LENGTH, sortable);
        return point;
    }

    /**
     * The key by which a value is sorted: missing, null, numbers, strings, objects, arrays, booleans, dates. Numbers
     * have the order of {@link Numbers#compare}, with the unrepresentable ones after all the others.
     *
     * @param value {@code null} when the path is missing
     * @param maxStringBytes the bytes of a string that are compared
     */
    public static byte[] sortKey(@Nullable JsonValue value, int maxStringBytes)
    {
        if (value == null)
            return new byte[]{ SORT_MISSING };

        switch (value.kind())
        {
            case NULL:
                return nullSortKey();
            case NUMBER:
                return numberSortKey(((NumberValue) value).canonical());
            case STRING:
            case UUID:
            case OBJECT_ID:
                return stringSortKey(((TextValue) value).text(), maxStringBytes);
            // no filter can name a $binary, which sorts as the object it is written as
            case BINARY:
            case OBJECT:
                return containerSortKey(JsonValue.Kind.OBJECT);
            case ARRAY:
                return containerSortKey(JsonValue.Kind.ARRAY);
            case BOOLEAN:
                return booleanSortKey(((BooleanValue) value).value());
            case DATE:
                return dateSortKey(((DateValue) value).millis());
            default:
                throw new IllegalArgumentException("Unknown kind of value: " + value.kind());
        }
    }

    /**
     * The {@link #sortKey} of {@code null}.
     */
    public static byte[] nullSortKey()
    {
        return new byte[]{ SORT_NULL };
    }

    /**
     * The {@link #sortKey} of every object, or of every array.
     */
    public static byte[] containerSortKey(JsonValue.Kind kind)
    {
        return new byte[]{ kind == JsonValue.Kind.OBJECT ? SORT_OBJECT : SORT_ARRAY };
    }

    /**
     * The {@link #sortKey} of a number.
     *
     * @param canonical a canonical value of {@link Numbers}, {@code null} for an unrepresentable number
     */
    public static byte[] numberSortKey(@Nullable Number canonical)
    {
        if (canonical == null)
            return tagged(SORT_NUMBER, SORT_UNREPRESENTABLE);

        // rounded down: the nearest double of the largest long is 2^63, so both would have the same first bytes, and
        // the long would be sorted after 2^63
        byte[] key = tagged(SORT_NUMBER, sortable(Numbers.floorToDouble(canonical)));
        if (!Numbers.isLargeLong(canonical))
            return key;
        int length = key.length;
        key = Arrays.copyOf(key, length + Long.BYTES);
        putLong(key, length, sortable((long) canonical));
        return key;
    }

    /**
     * The {@link #sortKey} of a string.
     *
     * @param maxBytes the bytes of the string that are compared
     */
    public static byte[] stringSortKey(String string, int maxBytes)
    {
        byte[] key = cappedString(string, maxBytes, 1);
        key[0] = SORT_STRING;
        return key;
    }

    /**
     * The {@link #sortKey} of a string given by its bytes, which may not be well-formed UTF-8.
     */
    public static byte[] stringSortKey(byte[] utf8, int maxBytes)
    {
        int length = Math.min(utf8.length, maxBytes);
        byte[] key = new byte[1 + length];
        key[0] = SORT_STRING;
        System.arraycopy(utf8, 0, key, 1, length);
        return key;
    }

    /**
     * The {@link #sortKey} of a boolean.
     */
    public static byte[] booleanSortKey(boolean value)
    {
        return new byte[]{ SORT_BOOLEAN, booleanByte(value) };
    }

    /**
     * The {@link #sortKey} of a date.
     */
    public static byte[] dateSortKey(long millis)
    {
        return tagged(SORT_DATE, sortable(millis));
    }

    /**
     * @param maxExactBytes the bytes of a string that a term holds
     * @return whether longer strings can have the same term as this one, which has as many bytes as a term or more
     */
    public static boolean isCapped(String string, int maxExactBytes)
    {
        return Utf8.length(string, maxExactBytes) == maxExactBytes;
    }

    /**
     * The term of a string at a dedicated path.
     *
     * @return the first bytes of its UTF-8 form, cut at a byte and not at a character
     */
    public static byte[] stringTerm(String string, int maxExactBytes)
    {
        return cappedString(string, maxExactBytes, 0);
    }

    /**
     * The term of a string given by its bytes, which may not be well-formed UTF-8.
     */
    public static byte[] stringTerm(byte[] utf8, int maxExactBytes)
    {
        return Arrays.copyOf(utf8, Math.min(utf8.length, maxExactBytes));
    }

    /**
     * @param offset the bytes to leave free before the string
     */
    static byte[] cappedString(String string, int maxBytes, int offset)
    {
        byte[] bytes = new byte[offset + Utf8.length(string, maxBytes)];
        Utf8.write(string, 0, string.length(), bytes, offset, bytes.length);
        return bytes;
    }

    private static byte[] tagged(byte tag, long value)
    {
        byte[] bytes = new byte[1 + Long.BYTES];
        bytes[0] = tag;
        putLong(bytes, 1, value);
        return bytes;
    }

    static byte booleanByte(boolean value)
    {
        return (byte) (value ? 1 : 0);
    }

    /**
     * @return the bits that have, as unsigned bytes, the order of the numbers
     */
    static long sortable(long value)
    {
        return value ^ Long.MIN_VALUE;
    }

    /**
     * @return the bits that have, as unsigned bytes, the order of the numbers
     */
    static long sortable(double value)
    {
        long bits = Double.doubleToLongBits(value);
        // the magnitude of a negative number is inverted
        return sortable(bits ^ ((bits >> 63) & Long.MAX_VALUE));
    }

    static void putInt(byte[] bytes, int offset, int value)
    {
        INT.set(bytes, offset, value);
    }

    static int getInt(byte[] bytes, int offset)
    {
        return (int) INT.get(bytes, offset);
    }

    static void putLong(byte[] bytes, int offset, long value)
    {
        LONG.set(bytes, offset, value);
    }

    static long getLong(byte[] bytes, int offset)
    {
        return (long) LONG.get(bytes, offset);
    }
}
