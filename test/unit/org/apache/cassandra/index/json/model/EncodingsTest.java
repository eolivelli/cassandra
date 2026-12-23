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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.lucene.util.NumericUtils;

import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.assertHex;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.concat;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.hash;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.utf8;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.value;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class EncodingsTest
{
    private static final int SORT_KEY_BYTES = 256;
    private static final String NONCE = "00112233445566778899aabbccddeeff";

    @Test
    public void testPublishedBytes()
    {
        String a64 = Strings.repeat("a", 64);
        assertHex(Encodings.pathTerm(a64), Strings.repeat("61", 64));
        assertHex(Encodings.pathTerm(a64 + 'a'), "ff635361c48bb9eab14198e76ea8ab7f1a");
        assertHex(Encodings.pathTerm(Strings.repeat("\u20ac", 22)), "ff74a8bf7b466fc00cf247cc7331de32bb");

        assertHex(Encodings.cutTerm(Cut.AT_ROOT), "01");
        assertHex(Encodings.cutTerm(new Cut(Cut.Kind.BELOW, a64 + 'a')), "02ff635361c48bb9eab14198e76ea8ab7f1a");

        byte[] status = Encodings.pathHash("status");
        assertHex(status, "073c1634c496cdb649d1afe0a312bbb4");
        assertHex(Encodings.numberPoint(status, 5), "073c1634c496cdb6" + "c014000000000000");
        assertHex(Encodings.datePoint(status, 5), "073c1634c496cdb7" + "8000000000000005");

        assertHex(sortKey("5"), "20c014000000000000");
        assertHex(sortKey("9223372036854775807"), "20c3dfffffffffffffffffffffffffffff");
        assertHex(sortKey("9223372036854775808"), "20c3e0000000000000");
        assertHex(sortKey("-5"), "203febffffffffffff");
        assertHex(sortKey("-9007199254740993"), "203cbffffffffffffe7fdfffffffffffff");
        assertHex(sortKey("-9223372036854775808"), "203c1fffffffffffff0000000000000000");

        assertHex(Encodings.keyTerm(ByteBuffer.allocate(1025)), "01c55b90509b8cb9bac53fbdddfc93d4e5");
        assertHex(Encodings.pathTokenTerm(0, utf8("cat")), "0000636174");
        assertHex(Encodings.pathTokenTerm(1, utf8("cat")), "0001636174");
        assertThat(Encodings.vectorHash(new float[]{ 1.0f, -0.5f })).isEqualTo(0x83dd752cc4341589L);
    }

    /**
     * The length that counts is that of the UTF-8 form with the escapes.
     */
    @Test
    public void testPathTermAroundTheLongestPath()
    {
        String[] endings = { "a", "\u00e9", "\u20ac", "\ud83d\ude00", ".", "&.", "&&" };
        for (String ending : endings)
        {
            int length = utf8(ending).length;
            for (int total = 60; total <= 70; total++)
            {
                String path = Strings.repeat("p", total - length) + ending;
                byte[] utf8 = utf8(path);
                assertThat(utf8).hasSize(total);
                byte[] expected = total <= 64 ? utf8 : concat(new byte[]{ (byte) 0xff }, hash(utf8));
                assertThat(Encodings.pathTerm(path)).as(path).isEqualTo(expected);
                ValuePath names = ValuePath.ROOT;
                for (String name : EscapedPaths.split(path))
                    names = names.member(name);
                assertThat(Encodings.pathTerm(names)).as(path).isEqualTo(expected);
                for (Cut.Kind kind : Cut.Kind.values())
                {
                    byte[] tag = { (byte) (kind == Cut.Kind.AT ? 1 : 2) };
                    assertThat(Encodings.cutTerm(new Cut(kind, path)))
                    .as(path).isEqualTo(concat(tag, expected));
                }
                assertThat(Encodings.pathHash(path)).as(path).isEqualTo(hash(utf8));
            }
        }
        assertThat(Encodings.pathTerm("")).isEmpty();
        assertThat(Encodings.pathHash("")).isEqualTo(hash(new byte[0]));
        assertHex(Encodings.cutTerm(new Cut(Cut.Kind.BELOW, "")), "02");
    }

    @Test
    public void testAnalysisCutTerm()
    {
        assertHex(Encodings.analysisCutTerm(NONCE), "03" + NONCE);
        for (String nonce : List.of("", NONCE + "00", NONCE.substring(2), NONCE.toUpperCase(),
                                    'g' + NONCE.substring(1)))
            assertThatThrownBy(() -> Encodings.analysisCutTerm(nonce)).as(nonce)
                                                                      .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testKeyTerm()
    {
        Random random = new Random(1);
        for (int length : new int[]{ 0, 1, 16, 17, 1023, 1024, 1025, 65535 })
        {
            byte[] key = new byte[length];
            random.nextBytes(key);
            byte[] expected = length <= 1024 ? concat(new byte[]{ 0 }, key)
                                             : concat(new byte[]{ 1 }, hash(key));

            ByteBuffer slice = ByteBuffer.allocate(length + 10);
            slice.position(3);
            slice.put(key).flip().position(3);
            ByteBuffer direct = ByteBuffer.allocateDirect(length);
            direct.put(key).flip();
            for (ByteBuffer buffer : List.of(ByteBuffer.wrap(key), slice, slice.asReadOnlyBuffer(), direct))
            {
                assertThat(Encodings.keyTerm(buffer)).as("%d bytes", length).isEqualTo(expected);
                assertThat(Encodings.isKeyHashed(buffer)).isEqualTo(length > 1024);
                assertThat(buffer.remaining()).isEqualTo(length);
            }
        }
    }

    @Test
    public void testKeyTermOfEveryType() throws Exception
    {
        Map<AbstractType<?>, String> bytesOfKeys = new LinkedHashMap<>();
        Map<AbstractType<?>, ByteBuffer> keys = new LinkedHashMap<>();
        addKey(keys, bytesOfKeys, UTF8Type.instance, "a\u20ac", "61e282ac");
        addKey(keys, bytesOfKeys, AsciiType.instance, "a", "61");
        addKey(keys, bytesOfKeys, ByteType.instance, (byte) -1, "ff");
        addKey(keys, bytesOfKeys, ShortType.instance, (short) -2, "fffe");
        addKey(keys, bytesOfKeys, Int32Type.instance, 1, "00000001");
        addKey(keys, bytesOfKeys, LongType.instance, -1L, "ffffffffffffffff");
        addKey(keys, bytesOfKeys, FloatType.instance, -0.0f, "80000000");
        addKey(keys, bytesOfKeys, DoubleType.instance, 0.1, "3fb999999999999a");
        addKey(keys, bytesOfKeys, IntegerType.instance, BigInteger.valueOf(255), "00ff");
        addKey(keys, bytesOfKeys, DecimalType.instance, new BigDecimal("1.10"), "000000026e");
        addKey(keys, bytesOfKeys, BooleanType.instance, true, "01");
        addKey(keys, bytesOfKeys, TimestampType.instance, new Date(5), "0000000000000005");
        addKey(keys, bytesOfKeys, UUIDType.instance, UUID.fromString("01234567-89ab-cdef-0123-456789abcdef"),
               "0123456789abcdef0123456789abcdef");
        addKey(keys, bytesOfKeys, TimeUUIDType.instance,
               TimeUUID.fromString("01234567-89ab-1def-8123-456789abcdef"), "0123456789ab1def8123456789abcdef");
        addKey(keys, bytesOfKeys, SimpleDateType.instance, Integer.MIN_VALUE, "80000000");
        addKey(keys, bytesOfKeys, TimeType.instance, 1L, "0000000000000001");
        addKey(keys, bytesOfKeys, InetAddressType.instance, InetAddress.getByName("127.0.0.1"), "7f000001");
        addKey(keys, bytesOfKeys, BytesType.instance, ByteBuffer.wrap(new byte[]{ 0, 1 }), "0001");

        SetType<Integer> set = SetType.getInstance(Int32Type.instance, false);
        MapType<String, Integer> map = MapType.getInstance(UTF8Type.instance, Int32Type.instance, false);
        ListType<Integer> list = ListType.getInstance(Int32Type.instance, false);
        addKey(keys, bytesOfKeys, list, List.of(1, 2), "00000002" + "0000000400000001" + "0000000400000002");
        addKey(keys, bytesOfKeys, set, Set.of(1), "00000001" + "0000000400000001");
        addKey(keys, bytesOfKeys, map, Map.of("a", 1), "00000001" + "0000000161" + "0000000400000001");

        List<AbstractType<?>> fields = List.of(Int32Type.instance, UTF8Type.instance);
        ByteBuffer one = Int32Type.instance.decompose(1);
        ByteBuffer a = UTF8Type.instance.decompose("a");
        String tuple = "0000000400000001" + "0000000161";
        AbstractType<?> tupleType = new TupleType(fields);
        keys.put(tupleType, TupleType.buildValue(one, a));
        bytesOfKeys.put(tupleType, tuple);
        AbstractType<?> userType = new UserType("ks", UTF8Type.instance.decompose("t"),
                                                List.of(FieldIdentifier.forUnquoted("x"),
                                                        FieldIdentifier.forUnquoted("y")), fields, false);
        keys.put(userType, TupleType.buildValue(one, a));
        bytesOfKeys.put(userType, tuple);
        AbstractType<?> composite = CompositeType.getInstance(fields);
        keys.put(composite, CompositeType.build(ByteBufferAccessor.instance, one, a));
        bytesOfKeys.put(composite, "00040000000100" + "00016100");

        for (CQL3Type.Native type : CQL3Type.Native.values())
        {
            // a partition key cannot have these types
            if (type == CQL3Type.Native.COUNTER || type == CQL3Type.Native.DURATION || type == CQL3Type.Native.EMPTY)
                continue;
            assertThat(keys).containsKey(type.getType());
        }
        for (Map.Entry<AbstractType<?>, ByteBuffer> key : keys.entrySet())
        {
            String expected = "00" + bytesOfKeys.get(key.getKey());
            assertThat(Hex.bytesToHex(Encodings.keyTerm(key.getValue()))).as("%s", key.getKey()).isEqualTo(expected);
            assertThat(Encodings.isKeyHashed(key.getValue())).isFalse();
        }
    }

    private static <T> void addKey(Map<AbstractType<?>, ByteBuffer> keys,
                                   Map<AbstractType<?>, String> bytesOfKeys,
                                   AbstractType<T> type,
                                   T value,
                                   String bytes)
    {
        keys.put(type, type.decompose(value));
        bytesOfKeys.put(type, bytes);
    }

    /**
     * What counts is the length of the serialized key: in a composite one each part has two bytes before and one after.
     */
    @Test
    public void testLongCompositeKey()
    {
        for (int length : new int[]{ 1024 - 10 - 1, 1024 - 10, 1024 - 10 + 1 })
        {
            ByteBuffer key = CompositeType.build(ByteBufferAccessor.instance,
                                                 Int32Type.instance.decompose(1),
                                                 UTF8Type.instance.decompose("a".repeat(length)));
            assertThat(key.remaining()).isEqualTo(length + 10);
            byte[] bytes = ByteBufferUtil.getArray(key);
            byte[] expected = length <= 1024 - 10 ? concat(new byte[]{ 0 }, bytes)
                                                  : concat(new byte[]{ 1 }, hash(bytes));
            assertThat(Encodings.keyTerm(key)).isEqualTo(expected);
            assertThat(Encodings.isKeyHashed(key)).isEqualTo(length > 1024 - 10);
        }
    }

    @Test
    public void testPathTokenTerm()
    {
        assertHex(Encodings.pathTokenTerm(0, new byte[0]), "0000");
        assertHex(Encodings.pathTokenTerm(0x80, new byte[]{ (byte) 0xff }), "0080ff");
        assertHex(Encodings.pathTokenTerm(0xfffe, utf8("a")), "fffe61");
        assertHex(Encodings.pathTokenTerm(0xffff, utf8("a")), "ffff61");
        for (int position : new int[]{ -1, 0x10000 })
            assertThatThrownBy(() -> Encodings.pathTokenTerm(position, new byte[0]))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testVectorHash()
    {
        Random random = new Random(1);
        for (int dimension : new int[]{ 0, 1, 255, 256, 257, 1536 })
        {
            float[] vector = new float[dimension];
            ByteBuffer bytes = ByteBuffer.allocate(dimension * Float.BYTES);
            for (int i = 0; i < dimension; i++)
            {
                vector[i] = random.nextFloat() - 0.5f;
                bytes.putFloat(vector[i]);
            }
            assertThat(Encodings.vectorHash(vector)).isEqualTo(ByteBuffer.wrap(hash(bytes.array())).getLong());
        }
        // the bits count, not the value
        assertThat(Encodings.vectorHash(new float[]{ 0.0f })).isNotEqualTo(Encodings.vectorHash(new float[]{ -0.0f }));
    }

    @Test
    public void testIsCapped()
    {
        for (String ending : List.of("a", "\u20ac", "\ud83d\ude00"))
        {
            for (int length : new int[]{ 1023, 1024, 1025 })
            {
                String string = "a".repeat(length - utf8(ending).length) + ending;
                assertThat(Encodings.isCapped(string, 1024)).isEqualTo(length >= 1024);
            }
        }
        assertThat(Encodings.isCapped("", 1024)).isFalse();
    }

    @Test
    public void testStringTerm()
    {
        assertThat(Encodings.stringTerm("", 1024)).isEmpty();
        assertHex(Encodings.stringTerm("a\u20ac", 1024), "61e282ac");
        assertHex(Encodings.stringTerm("a\u20ac", 3), "61e282");
        // bytes that no string has
        byte[] utf8 = Hex.hexToBytes("61c080");
        assertHex(Encodings.stringTerm(utf8, 3), "61c080");
        assertHex(Encodings.stringTerm(utf8, 2), "61c0");
    }

    /**
     * Only the last bit of the prefix depends on the type, whatever it is in the hash of the path.
     */
    @Test
    public void testPrefixOfPoints()
    {
        Set<Integer> lastBits = new HashSet<>();
        for (int i = 0; i < 20; i++)
        {
            byte[] pathHash = Encodings.pathHash("p" + i);
            byte[] unchanged = pathHash.clone();
            byte[] number = Encodings.numberPoint(pathHash, i + 0.5);
            byte[] date = Encodings.datePoint(pathHash, i);
            assertThat(pathHash).isEqualTo(unchanged);

            assertThat(number).hasSize(16).startsWith(Arrays.copyOf(pathHash, 7));
            assertThat(date).hasSize(16).startsWith(Arrays.copyOf(pathHash, 7));
            assertThat(number[7]).isEqualTo((byte) (pathHash[7] & 0xfe));
            assertThat(date[7]).isEqualTo((byte) (pathHash[7] | 1));
            lastBits.add(pathHash[7] & 1);
        }
        assertThat(lastBits).containsExactlyInAnyOrder(0, 1);
    }

    @Test
    public void testNoPointOfNaN()
    {
        assertThatThrownBy(() -> Encodings.numberPoint(Encodings.pathHash("p"), Double.NaN))
        .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * The library that reads the points and the terms has the same encoding of numbers.
     */
    @Test
    public void testOrderOfPoints()
    {
        byte[] pathHash = Encodings.pathHash("p");
        byte[] previous = Encodings.numberPoint(pathHash, Double.NEGATIVE_INFINITY);
        double previousNumber = Double.NEGATIVE_INFINITY;
        for (Number canonical : NumbersTest.numbers(5_000))
        {
            double number = canonical.doubleValue();
            byte[] point = Encodings.numberPoint(pathHash, number);
            byte[] sortable = new byte[Long.BYTES];
            NumericUtils.longToSortableBytes(NumericUtils.doubleToSortableLong(number), sortable, 0);
            assertThat(Arrays.copyOfRange(point, 8, 16)).as("%s", number).isEqualTo(sortable);
            assertThat(Integer.signum(Arrays.compareUnsigned(previous, point)))
            .as("%s and %s", previousNumber, number).isEqualTo(Double.compare(previousNumber, number));
            previous = point;
            previousNumber = number;
        }
        assertThat(Arrays.compareUnsigned(previous, Encodings.numberPoint(pathHash, Double.POSITIVE_INFINITY)))
        .isNegative();

        long[] dates = { Long.MIN_VALUE, Long.MIN_VALUE + 1, -256, -1, 0, 1, 255, 256, 1L << 53, Long.MAX_VALUE };
        for (int i = 0; i < dates.length; i++)
        {
            byte[] sortable = new byte[Long.BYTES];
            NumericUtils.longToSortableBytes(dates[i], sortable, 0);
            byte[] point = Encodings.datePoint(pathHash, dates[i]);
            assertThat(Arrays.copyOfRange(point, 8, 16)).isEqualTo(sortable);
            if (i > 0)
                assertThat(Arrays.compareUnsigned(Encodings.datePoint(pathHash, dates[i - 1]), point)).isNegative();
        }
    }

    @Test
    public void testSortKeyOfEveryKind()
    {
        assertHex(Encodings.sortKey(null, SORT_KEY_BYTES), "10");
        assertHex(sortKey("null"), "18");
        assertHex(sortKey("1e400"), "20ffffffffffffffff");
        assertHex(sortKey("-1e400"), "20ffffffffffffffff");
        assertHex(sortKey("\"\""), "28");
        assertHex(sortKey("\"a\u20ac\""), "2861e282ac");
        assertHex(sortKey("{\"$objectId\":\"0123456789ABCDEF01234567\"}"),
                  "28" + Hex.bytesToHex(utf8("0123456789abcdef01234567")));
        assertHex(sortKey("{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}"),
                  "28" + Hex.bytesToHex(utf8("01234567-89ab-cdef-0123-456789abcdef")));
        assertHex(sortKey("{}"), "30");
        assertHex(sortKey("{\"a\":1}"), "30");
        assertHex(sortKey("{\"$binary\":\"QQ==\"}"), "30");
        assertHex(sortKey("[]"), "38");
        assertHex(sortKey("[1]"), "38");
        assertHex(sortKey("false"), "4000");
        assertHex(sortKey("true"), "4001");
        assertHex(sortKey("{\"$date\":-1}"), "487fffffffffffffff");

        // without a parsed value
        assertHex(Encodings.numberSortKey(null), "20ffffffffffffffff");
        assertHex(Encodings.numberSortKey(5L), "20c014000000000000");
        assertHex(Encodings.stringSortKey("a\u20ac", 3), "2861e282");
        assertHex(Encodings.stringSortKey(Hex.hexToBytes("61c080"), 3), "2861c080");
        assertHex(Encodings.stringSortKey(Hex.hexToBytes("61c080"), 2), "2861c0");
        assertHex(Encodings.booleanSortKey(false), "4000");
        assertHex(Encodings.booleanSortKey(true), "4001");
        assertHex(Encodings.dateSortKey(-1), "487fffffffffffffff");
    }

    @Test
    public void testOrderOfSortKeys()
    {
        // two values on one line have the same key
        String[][] ordered = { { "null" },
                               { "-1e308" }, { "-9223372036854775809", "-9223372036854775808" },
                               { "-9223372036854775807" }, { "-9007199254740993" }, { "-9007199254740992" },
                               { "-9007199254740991" }, { "-0.1" }, { "0", "-0.0", "1e-400" }, { "4.9e-324" },
                               { "1", "1.0" }, { "1.5" }, { "9007199254740991" }, { "9007199254740992" },
                               { "9007199254740993" }, { "9223372036854775806" }, { "9223372036854775807" },
                               { "9223372036854775808" }, { "1.7976931348623157e308" }, { "1e400", "-1e400" },
                               { "\"\"" }, { "\"\\u0000\"" }, { "\"A\"" }, { "\"a\"" },
                               { "\"a\\u0000\"" }, { "\"ab\"" },
                               { "\"\u00e9\"" }, { "\"\uffff\"" }, { "\"\ud83d\ude00\"" },
                               { "{}", "{\"a\":1}", "{\"$binary\":\"\"}" }, { "[]", "[1]" },
                               { "false" }, { "true" },
                               { "{\"$date\":-1}" }, { "{\"$date\":0}" }, { "{\"$date\":1}", "{\"$date\":1.0}" } };
        byte[] previous = Encodings.sortKey(null, SORT_KEY_BYTES);
        for (String[] equal : ordered)
        {
            byte[] key = sortKey(equal[0]);
            assertThat(Arrays.compareUnsigned(previous, key)).as(equal[0]).isNegative();
            for (String text : equal)
                assertThat(sortKey(text)).as(text).isEqualTo(key);
            previous = key;
        }
    }

    @Test
    public void testSortKeyOfNumberIsReversible()
    {
        for (Number number : NumbersTest.numbers(5_000))
        {
            byte[] key = NumbersTest.sortKey(number);
            ByteBuffer bytes = ByteBuffer.wrap(key, 1, key.length - 1);
            double floor = NumericUtils.sortableLongToDouble(bytes.getLong() ^ Long.MIN_VALUE);
            Number decoded = bytes.hasRemaining() ? (Number) (bytes.getLong() ^ Long.MIN_VALUE)
                                                  : Numbers.canonical(floor);
            assertThat(decoded).isEqualTo(number);
            assertThat(new BigDecimal(floor)).isLessThanOrEqualTo(NumbersTest.exact(number));
        }
    }

    @Test
    public void testSortKeyOfLongString()
    {
        String string = Strings.repeat("a", 15) + '\u20ac';
        JsonValue value = value('"' + string + '"');
        for (int max = 14; max <= 20; max++)
        {
            byte[] expected = Arrays.copyOf(utf8(string), Math.min(max, 18));
            assertThat(Encodings.sortKey(value, max))
            .isEqualTo(concat(new byte[]{ 0x28 }, expected));
        }
    }

    /**
     * Written as the library of the platform does, and cut at any byte.
     */
    @Test
    public void testRandomStrings()
    {
        Random random = new Random(1);
        for (int i = 0; i < 2_000; i++)
        {
            String string = randomString(random, random.nextInt(12));
            byte[] utf8 = string.getBytes(StandardCharsets.UTF_8);
            assertThat(Utf8.length(string)).as(string).isEqualTo(utf8.length);
            for (int max = 0; max <= utf8.length + 1; max++)
                assertThat(Encodings.stringTerm(string, max)).as(string)
                                                            .isEqualTo(Arrays.copyOf(utf8, Math.min(max, utf8.length)));
        }
        // the longest strings are longer than the buffer of the hash
        for (int length = 300; length < 1_100; length++)
        {
            String string = randomString(random, length);
            assertThat(Encodings.pathHash(string)).as(string).isEqualTo(hash(utf8(string)));
            String wide = "a".repeat(length % 4) + "\ud83d\ude00".repeat(length);
            assertThat(Encodings.pathHash(wide)).isEqualTo(hash(utf8(wide)));
        }
    }

    @Test
    public void testLoneSurrogateIsRefused()
    {
        for (String string : List.of("\ud800", "a\ud800", "\ud800a", "\udc00", "\udc00\ud800",
                                     "a".repeat(1_000) + "\ud800"))
        {
            assertThatThrownBy(() -> Encodings.pathTerm(string)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> Encodings.pathHash(string)).isInstanceOf(IllegalArgumentException.class);
            // nothing is left of the hash that failed
            assertThat(Encodings.pathHash("a")).isEqualTo(hash(utf8("a")));
        }
    }

    private static String randomString(Random random, int length)
    {
        int[] limits = { 0x80, 0x800, 0x10000, Character.MAX_CODE_POINT + 1 };
        StringBuilder string = new StringBuilder();
        while (string.length() < length)
        {
            int codePoint = random.nextInt(limits[random.nextInt(limits.length)]);
            if (codePoint < Character.MIN_SURROGATE || codePoint > Character.MAX_SURROGATE)
                string.appendCodePoint(codePoint);
        }
        return string.toString();
    }

    private static byte[] sortKey(String json)
    {
        return Encodings.sortKey(value(json), SORT_KEY_BYTES);
    }
}
