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

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.google.common.base.Strings;
import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import org.junit.Test;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.utils.Hex;
import org.apache.lucene.util.NumericUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TypedValueEncoderTest
{
    private static final int MAX_NUMBER_LENGTH = 100;
    private static final int MAX_EXACT_BYTES = 1024;

    @Test
    public void testPublishedBytes()
    {
        assertTypedValue("5.0", "308000000000000005");
        assertTypedValue("0.1", "31bfb999999999999a");
        assertTypedValue("-1", "307fffffffffffffff");
        assertTypedValue("-0.1", "314046666666666665");
        assertTypedValue("9223372036854775808", "31c3e0000000000000");
        assertTypedValue("{\"$date\": 5}", "408000000000000005");
        assertTypedValue("[]", "60" + "48bfe6d7a4da65ee726ac13429cac11a");
        assertTypedValue("{}", "61" + "8de8cd75798aab2cec56bcc45f463021");
        assertTypedValue("[1]", "60" + "70903b08d343e7dc1d11eeb3fa0fe67f");
        assertTypedValue("{\"a\":\"x\"}", "61" + "fbcb1e14387813c733c15e6169d80f15");
        assertTypedValue("[1,[\"x\"],{}]", "60" + "f410c41a08677480c10808ab08c0434e");
        assertTypedValue("[1e400]", "60" + "1c8bfe03e8e787af46126e86fa356046");
        assertTypedValue("[null,true,{\"$date\":5},0.1,\"\u20ac\"]", "60" + "8f69b07698db278990746394717c929a");
        assertTypedValue("{\"a.b\":-1}", "61" + "15bb701853107e3c0a55978498c117b9");
        assertTypedValue("[{\"$binary\":\"QQ==\"}]", "60" + "187441891e2c8129b694534db1024d74");

        byte[] status = Encodings.pathHash("status");
        String pathHash = "073c1634c496cdb649d1afe0a312bbb4";
        assertHex(encoder().catchAllValue(status, value("\"active\"")), pathHash + "01" + "50616374697665");
        assertHex(encoder().catchAllElement(status, value("null")), pathHash + "02" + "10");
        assertHex(TypedValueEncoder.catchAllLength(status, 3), pathHash + "03" + "00000003");
        assertHex(TypedValueEncoder.catchAllStringsStart(status), pathHash + "01" + "50");
        assertHex(TypedValueEncoder.catchAllStringsEnd(status), pathHash + "01" + "51");
        assertHex(TypedValueEncoder.catchAllStringElementsStart(status), pathHash + "02" + "50");
        assertHex(TypedValueEncoder.stringsStart(), "50");
    }

    @Test
    public void testEveryKind()
    {
        assertTypedValue("null", "10");
        assertTypedValue("false", "2000");
        assertTypedValue("true", "2001");
        assertTypedValue("{\"$date\": -1.0}", "407fffffffffffffff");
        assertTypedValue("\"\"", "50");
        assertTypedValue("\"\u20ac\"", "50e282ac");
        assertSame("{\"$uuid\":\"01234567-89AB-CDEF-0123-456789abcdef\"}", "\"01234567-89ab-cdef-0123-456789abcdef\"");
        assertSame("{\"$objectId\":\"0123456789ABCDEF01234567\"}", "\"0123456789abcdef01234567\"");
        // in an array too
        assertSame("[{\"$objectId\":\"0123456789ABCDEF01234567\"}]", "[\"0123456789abcdef01234567\"]");
        // the text of a $uuid is a string, and nothing else is changed to lower case
        assertDiffer("\"01234567-89AB-CDEF-0123-456789abcdef\"", "\"01234567-89ab-cdef-0123-456789abcdef\"");
    }

    @Test
    public void testValuesWithoutTypedValue()
    {
        for (String json : List.of("1e400", "-1e400", Strings.repeat("1", 101), "{\"$binary\":\"QQ==\"}"))
            assertThatThrownBy(() -> encoder().typedValue(value(json))).as(json)
                                                                       .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testHashOfValuesWithoutTypedValue()
    {
        byte[] number = concat(hex("3f00000005"), utf8("1E400"));
        assertTypedValue("[1E400]", "60" + Hex.bytesToHex(hash(concat(hex("6000000001"), number))));
        // the same number, but another text
        assertDiffer("[1E400]", "[1e400]");
        assertDiffer("[1e400]", "[\"1e400\"]");

        byte[] binary = concat(hex("6100000001"), hex("00000007"), utf8("$binary"), hex("5000000004"), utf8("QQ=="));
        assertTypedValue("[{\"$binary\":\"QQ==\"}]",
                         "60" + Hex.bytesToHex(hash(concat(hex("6000000001"), hex("61"), hash(binary)))));
        assertDiffer("[{\"$binary\":\"QQ==\"}]", "[{\"$binary\":\"QQ\"}]");
    }

    @Test
    public void testLongStrings()
    {
        String[] strings = { Strings.repeat("a", 1023), Strings.repeat("a", 1024), Strings.repeat("a", 1025),
                             Strings.repeat("a", 1023) + '\u20ac', Strings.repeat("a", 1022) + '\u20ac',
                             Strings.repeat("a", 1021) + '\u20ac', Strings.repeat("a", 1022) + "\ud83d\ude00" };
        for (String string : strings)
        {
            byte[] utf8 = utf8(string);
            byte[] capped = Arrays.copyOf(utf8, Math.min(utf8.length, 1024));
            assertThat(encoder().typedValue(value('"' + string + '"'))).isEqualTo(concat(hex("50"), capped));
        }
        // the end that is cut in a term is not cut in a hash
        assertSame('"' + Strings.repeat("a", 1024) + "b\"", '"' + Strings.repeat("a", 1024) + "c\"");
        assertDiffer("[\"" + Strings.repeat("a", 1024) + "b\"]", "[\"" + Strings.repeat("a", 1024) + "c\"]");

        JsonValue value = value("[\"abc\"]");
        assertThat(new TypedValueEncoder(2).typedValue(value)).isEqualTo(encoder().typedValue(value));
        assertThat(new TypedValueEncoder(2).typedValue(value("\"abc\""))).isEqualTo(hex("506162"));
    }

    @Test
    public void testCatchAllTerms()
    {
        byte[] pathHash = Encodings.pathHash("a.0");
        byte[] unchanged = pathHash.clone();
        TypedValueEncoder encoder = encoder();
        for (String json : List.of("null", "true", "5", "0.5", "\"a\u20ac\"", "{\"$date\":1}", "[1]", "{\"a\":1}"))
        {
            JsonValue value = value(json);
            byte[] typedValue = encoder.typedValue(value);
            assertThat(encoder.catchAllValue(pathHash, value)).isEqualTo(concat(pathHash, hex("01"), typedValue));
            assertThat(encoder.catchAllElement(pathHash, value)).isEqualTo(concat(pathHash, hex("02"), typedValue));
        }
        assertThat(TypedValueEncoder.catchAllBoolean(pathHash, true)).isEqualTo(encoder.catchAllValue(pathHash,
                                                                                                     value("true")));
        assertThat(TypedValueEncoder.catchAllBoolean(pathHash, false)).isEqualTo(encoder.catchAllValue(pathHash,
                                                                                                      value("false")));
        assertThat(TypedValueEncoder.catchAllLength(pathHash, 0)).isEqualTo(concat(pathHash, hex("0300000000")));
        assertThat(TypedValueEncoder.catchAllLength(pathHash, 1_000_000))
        .isEqualTo(concat(pathHash, hex("03000f4240")));
        assertThat(pathHash).isEqualTo(unchanged);
    }

    @Test
    public void testRangeOfAllStrings()
    {
        byte[] pathHash = Encodings.pathHash("a");
        byte[] start = TypedValueEncoder.catchAllStringsStart(pathHash);
        byte[] end = TypedValueEncoder.catchAllStringsEnd(pathHash);
        TypedValueEncoder encoder = encoder();
        for (String json : List.of("\"\"", "\"a\"", '"' + Strings.repeat("\uffff", 400) + '"', "\"\udbff\udfff\""))
        {
            byte[] term = encoder.catchAllValue(pathHash, value(json));
            assertThat(Arrays.compareUnsigned(start, term)).as(json).isLessThanOrEqualTo(0);
            assertThat(Arrays.compareUnsigned(term, end)).as(json).isNegative();
            assertThat(Arrays.compareUnsigned(end, encoder.catchAllElement(pathHash, value(json)))).isNegative();
        }
        for (String json : List.of("true", "1", "0.5", "{\"$date\":9223372036854775807}"))
            assertThat(Arrays.compareUnsigned(encoder.catchAllValue(pathHash, value(json)), start)).isNegative();
        for (String json : List.of("[]", "{}"))
            assertThat(Arrays.compareUnsigned(encoder.catchAllValue(pathHash, value(json)), end)).isPositive();
    }

    @Test
    public void testDifferentContainers()
    {
        List<String> texts = List.of("[]", "{}", "[[]]", "[{}]", "[null]", "[null,null]", "[[],[]]", "[[[]]]",
                                     "[false]", "[0]", "[\"\"]", "[\"0\"]", "[1,2]", "[2,1]", "[[1,2]]", "[[1],2]",
                                     "[1,[2]]",
                                     "[\"a\",\"b\"]", "[\"ab\"]", "[\"a\",\"b\",\"\"]", "[1]", "[{\"$date\":1}]",
                                     "[1.5]",
                                     "{\"a\":null}", "{\"\":null}", "{\"a\":1,\"b\":2}", "{\"b\":2,\"a\":1}",
                                     "{\"a\":\"b\"}", "{\"ab\":\"\"}", "{\"\":\"ab\"}", "{\"a.b\":1}", "{\"a&.b\":1}",
                                     "{\"a\":{\"b\":1}}", "{\"a\":[1]}", "{\"a\":1}");
        Map<String, String> textOf = new HashMap<>();
        for (String text : texts)
            assertThat(textOf.put(Hex.bytesToHex(encoder().typedValue(value(text))), text)).as(text).isNull();

        assertSame("[1, 1.0, 1e0]", "[1.0,1,10e-1]");
        assertSame("{\"a\":1,\"b\":2,\"a\":3}", "{\"b\":2,\"a\":3}");
    }

    @Test
    public void testAnyOrderOfRequests()
    {
        ArrayValue outer = (ArrayValue) value("[[1,[2]],{\"a\":[2]},[]]");
        JsonValue inner = outer.element(0);
        TypedValueEncoder encoder = encoder();
        for (JsonValue value : List.of(inner, outer, inner, outer.element(1), outer.element(2), outer))
            assertThat(encoder.typedValue(value)).isEqualTo(reference(value, false));
    }

    /**
     * One pass sets the hash of every container below, and it is not computed again.
     */
    @Test
    public void testHashesAreKept()
    {
        ArrayValue outer = (ArrayValue) value("[[1],{\"a\":[2]}]");
        ContainerValue array = (ContainerValue) outer.element(0);
        ContainerValue object = (ContainerValue) outer.element(1);
        ContainerValue nested = (ContainerValue) object.value(0);
        for (ContainerValue container : List.of(outer, array, object, nested))
            assertThat(container.hasHash()).isFalse();
        encoder().typedValue(outer);
        for (ContainerValue container : List.of(outer, array, object, nested))
            assertThat(container.hasHash()).isTrue();

        array.setHash(1, 2);
        assertHex(encoder().typedValue(array), "60" + "0000000000000001" + "0000000000000002");
    }

    /**
     * As the literals of a filter that is kept.
     */
    @Test
    public void testThreadsHashTheSameValue() throws Exception
    {
        int threads = 4;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try
        {
            for (int i = 0; i < 500; i++)
            {
                JsonValue value = value("[[" + i + ",[{}]],{\"a\":[2,[]]},[[[" + i + "]]]]");
                byte[] expected = reference(value, false);
                TypedValueEncoder encoder = encoder();
                CyclicBarrier start = new CyclicBarrier(threads);
                List<Future<byte[]>> results = new ArrayList<>();
                for (int thread = 0; thread < threads; thread++)
                    results.add(executor.submit(() -> {
                        start.await();
                        return encoder.typedValue(value);
                    }));
                for (Future<byte[]> result : results)
                    assertThat(result.get()).isEqualTo(expected);
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void testDeepValue()
    {
        // far above what the stack of a thread allows, and above the levels that the parser accepts
        int depth = 200_000;
        JsonValue value = value("[]");
        byte[] expected = reference(value, false);
        for (int i = 0; i < depth; i++)
        {
            value = ArrayValue.of(List.of(value));
            expected = concat(hex("60"), hash(concat(hex("6000000001"), expected)));
        }
        assertThat(encoder().typedValue(value)).isEqualTo(expected);
    }

    /**
     * Values that are equal can be one instance: it is hashed once, before the first container that needs it.
     */
    @Test
    public void testSharedValues()
    {
        JsonValue value = value("[1]");
        byte[] expected = reference(value, false);
        for (int i = 0; i < 100; i++)
        {
            // the value is both a sibling and inside the next one
            value = ArrayValue.of(List.of(value, ArrayValue.of(List.of(value)), value));
            byte[] nested = concat(hex("60"), hash(concat(hex("6000000001"), expected)));
            expected = concat(hex("60"), hash(concat(hex("6000000003"), expected, nested, expected)));
        }
        assertThat(encoder().typedValue(value)).isEqualTo(expected);
    }

    /**
     * Against a direct transcription of the definition. Equal values have the same bytes and the others do not, and the
     * bytes of a scalar give it back.
     */
    @Test
    public void testRandomValues()
    {
        Map<String, String> textByBytes = new HashMap<>();
        Map<String, String> bytesByText = new HashMap<>();
        int equal = 0;
        int containers = 0;
        for (int seed = 0; seed < 100_000; seed++)
        {
            String json = randomValue(new Random(seed), 3);
            String description = "seed " + seed + ": " + json;
            JsonValue value = value(json);
            byte[] bytes = encoder().typedValue(value);
            assertThat(bytes).as(description).isEqualTo(reference(value, false));

            // two values are equal when this text is the same
            String text = normalized(value);
            String hex = Hex.bytesToHex(bytes);
            String known = textByBytes.putIfAbsent(hex, text);
            assertThat(known == null ? text : known).as(description).isEqualTo(text);
            String knownBytes = bytesByText.putIfAbsent(text, hex);
            assertThat(knownBytes == null ? hex : knownBytes).as(description).isEqualTo(hex);
            equal += known == null ? 0 : 1;

            if (value.isContainer())
                containers++;
            else
                assertThat(normalizedScalar(bytes)).as(description).isEqualTo(text);
        }
        assertThat(equal).isGreaterThan(10_000);
        assertThat(textByBytes.size()).isGreaterThan(10_000);
        assertThat(containers).isGreaterThan(20_000);
    }

    @Test
    public void testNumbersAreReversible()
    {
        TypedValueEncoder encoder = encoder();
        for (Number number : NumbersTest.numbers(5_000))
        {
            byte[] bytes = encoder.typedValue(new NumberValue(number.toString(), number));
            assertThat(normalizedScalar(bytes)).isEqualTo(normalized(number));
        }
    }

    /**
     * The order of a typed value is that of the value only among those with the same tag: the integers in the range of
     * a {@code long} come before all the other numbers.
     */
    @Test
    public void testOrderOfOneTag()
    {
        TypedValueEncoder encoder = encoder();
        Number previousLong = null;
        Number previousDouble = null;
        for (Number number : NumbersTest.numbers(5_000))
        {
            Number previous = number instanceof Long ? previousLong : previousDouble;
            if (previous != null)
                assertThat(Integer.signum(Arrays.compareUnsigned(typedValue(encoder, previous),
                                                                 typedValue(encoder, number))))
                .as("%s and %s", previous, number).isEqualTo(Numbers.compare(previous, number));
            if (number instanceof Long)
                previousLong = number;
            else
                previousDouble = number;
        }
        assertThat(previousLong).isNotNull();
        assertThat(previousDouble).isNotNull();
        assertThat(Arrays.compareUnsigned(typedValue(encoder, 5L), typedValue(encoder, -0.1))).isNegative();

        List<List<String>> ordered = List.of(List.of("false", "true"),
                                             List.of("{\"$date\":-9223372036854775808}", "{\"$date\":-1}",
                                                     "{\"$date\":0}", "{\"$date\":256}",
                                                     "{\"$date\":9223372036854775807}"),
                                             // not the order of String.compareTo at the end
                                             List.of("\"\"", "\"\\u0000\"", "\"A\"", "\"a\"", "\"a\\u0000\"", "\"aa\"",
                                                     "\"b\"", "\"\u00e9\"", "\"\uffff\"", "\"\ud83d\ude00\""));
        for (List<String> texts : ordered)
            for (int i = 1; i < texts.size(); i++)
                assertThat(Arrays.compareUnsigned(encoder.typedValue(value(texts.get(i - 1))),
                                                  encoder.typedValue(value(texts.get(i)))))
                .as(texts.get(i)).isNegative();
    }

    private static byte[] typedValue(TypedValueEncoder encoder, Number number)
    {
        return encoder.typedValue(new NumberValue(number.toString(), number));
    }

    private static void assertTypedValue(String json, String expected)
    {
        assertThat(Hex.bytesToHex(encoder().typedValue(value(json)))).as(json).isEqualTo(expected);
    }

    static void assertHex(byte[] bytes, String expected)
    {
        assertThat(Hex.bytesToHex(bytes)).isEqualTo(expected);
    }

    private static void assertSame(String left, String right)
    {
        assertThat(encoder().typedValue(value(left))).isEqualTo(encoder().typedValue(value(right)));
    }

    private static void assertDiffer(String left, String right)
    {
        assertThat(encoder().typedValue(value(left))).isNotEqualTo(encoder().typedValue(value(right)));
    }

    private static TypedValueEncoder encoder()
    {
        return new TypedValueEncoder(MAX_EXACT_BYTES);
    }

    static JsonValue value(String json)
    {
        try
        {
            ByteBuffer expression = ByteBuffer.wrap(utf8("{\"value\":" + json + '}'));
            return DocumentParser.parseExpression(expression, MAX_NUMBER_LENGTH).root().get("value");
        }
        catch (InvalidJsonException e)
        {
            throw new AssertionError(json, e);
        }
    }

    /**
     * @param isInHash whether the bytes are for the hash of the container of the value
     */
    private static byte[] reference(JsonValue value, boolean isInHash)
    {
        switch (value.kind())
        {
            case NULL:
                return hex("10");
            case BOOLEAN:
                return hex(((BooleanValue) value).value() ? "2001" : "2000");
            case NUMBER:
                Number number = ((NumberValue) value).canonical();
                if (number == null)
                    return concat(hex("3f"), withLength(((NumberValue) value).text()));
                if (number instanceof Long)
                    return concat(hex("30"), sortable((Long) number));
                return concat(hex("31"), sortable(NumericUtils.doubleToSortableLong((Double) number)));
            case DATE:
                return concat(hex("40"), sortable(((DateValue) value).millis()));
            case STRING:
            case UUID:
            case OBJECT_ID:
                String text = ((TextValue) value).text();
                return concat(hex("50"), isInHash ? withLength(text) : utf8(text));
            case BINARY:
                return concat(hex("61"), hash(concat(hex("6100000001"), withLength("$binary"),
                                                     hex("50"), withLength(((TextValue) value).text()))));
            default:
                boolean isArray = value.kind() == Kind.ARRAY;
                byte[] tag = hex(isArray ? "60" : "61");
                ByteArrayOutputStream content = new ByteArrayOutputStream();
                content.writeBytes(tag);
                content.writeBytes(Ints.toByteArray(value.size()));
                for (int i = 0; i < value.size(); i++)
                {
                    if (!isArray)
                        content.writeBytes(withLength(((ObjectValue) value).name(i)));
                    content.writeBytes(reference(isArray ? ((ArrayValue) value).element(i)
                                                         : ((ObjectValue) value).value(i), true));
                }
                return concat(tag, hash(content.toByteArray()));
        }
    }

    private static byte[] withLength(String text)
    {
        byte[] utf8 = utf8(text);
        return concat(Ints.toByteArray(utf8.length), utf8);
    }

    private static byte[] sortable(long value)
    {
        byte[] bytes = new byte[Long.BYTES];
        NumericUtils.longToSortableBytes(value, bytes, 0);
        return bytes;
    }

    /**
     * @return a text that is the same for two values only when they are equal
     */
    private static String normalized(JsonValue value)
    {
        switch (value.kind())
        {
            case NULL:
                return "null";
            case BOOLEAN:
                return Boolean.toString(((BooleanValue) value).value());
            case NUMBER:
                Number number = ((NumberValue) value).canonical();
                return number == null ? "unrepresentable " + ((NumberValue) value).text() : normalized(number);
            case DATE:
                return "date " + ((DateValue) value).millis();
            case STRING:
            case UUID:
            case OBJECT_ID:
                return quoted(((TextValue) value).text());
            case BINARY:
                return "{\"$binary\":" + quoted(((TextValue) value).text()) + '}';
            case ARRAY:
                List<String> elements = new ArrayList<>();
                for (int i = 0; i < value.size(); i++)
                    elements.add(normalized(((ArrayValue) value).element(i)));
                return elements.toString();
            default:
                List<String> members = new ArrayList<>();
                for (int i = 0; i < value.size(); i++)
                    members.add(quoted(((ObjectValue) value).name(i)) + ':'
                                + normalized(((ObjectValue) value).value(i)));
                return '{' + String.join(",", members) + '}';
        }
    }

    private static String normalized(Number number)
    {
        BigDecimal exact = NumbersTest.exact(number);
        return "number " + (exact.signum() == 0 ? "0" : exact.stripTrailingZeros().toString());
    }

    private static String quoted(String text)
    {
        return '"' + text.replace("\"", "\\\"") + '"';
    }

    private static String normalizedScalar(byte[] typedValue)
    {
        ByteBuffer bytes = ByteBuffer.wrap(typedValue);
        switch (bytes.get())
        {
            case 0x10:
                return "null";
            case 0x20:
                return bytes.get() == 0 ? "false" : "true";
            case 0x30:
                return normalized(bytes.getLong() ^ Long.MIN_VALUE);
            case 0x31:
                return normalized(NumericUtils.sortableLongToDouble(bytes.getLong() ^ Long.MIN_VALUE));
            case 0x40:
                return "date " + (bytes.getLong() ^ Long.MIN_VALUE);
            case 0x50:
                return quoted(StandardCharsets.UTF_8.decode(bytes).toString());
            default:
                throw new AssertionError("Not the tag of a scalar: " + typedValue[0]);
        }
    }

    private static final String[] NAMES = { "a", "b", "", "a.b", "&", "0", "\u20ac", "\ud83d\ude00" };
    private static final String[] SCALARS = { "null", "true", "false", "0", "-0.0", "1", "1.0", "1e0",
                                              "9007199254740993", "9007199254740993.0", "9007199254740992",
                                              "\"\"", "\"a\"", "\"b\"", "\"\u20ac\\u0000\"", "\"\ud83d\ude00\"",
                                              "{\"$date\":1}", "{\"$date\":1.0}",
                                              "{\"$objectId\":\"0123456789abcdef01234567\"}",
                                              "{\"$objectId\":\"0123456789ABCDEF01234567\"}",
                                              "\"0123456789abcdef01234567\"" };
    /** Not at the top, since they have no typed value. */
    private static final String[] HASHED_SCALARS = { "1e400", "1E400", "{\"$binary\":\"QQ==\"}",
                                                     "{\"$binary\":\"QQ\"}" };

    private static String randomValue(Random random, int depth)
    {
        int choice = random.nextInt(8);
        if (depth > 0 && choice < 4)
        {
            boolean isArray = choice < 2;
            StringBuilder container = new StringBuilder(isArray ? "[" : "{");
            int size = random.nextInt(4);
            for (int i = 0; i < size; i++)
            {
                container.append(i == 0 ? "" : ",");
                if (!isArray)
                    container.append('"').append(NAMES[random.nextInt(NAMES.length)]).append("\":");
                container.append(random.nextInt(10) == 0 ? HASHED_SCALARS[random.nextInt(HASHED_SCALARS.length)]
                                                         : randomValue(random, depth - 1));
            }
            return container.append(isArray ? ']' : '}').toString();
        }
        return choice == 4 ? NumbersTest.randomNumberInRange(random) : SCALARS[random.nextInt(SCALARS.length)];
    }

    static byte[] hash(byte[] bytes)
    {
        try
        {
            return Arrays.copyOf(MessageDigest.getInstance("SHA-256").digest(bytes), 16);
        }
        catch (NoSuchAlgorithmException e)
        {
            throw new AssertionError(e);
        }
    }

    static byte[] utf8(String text)
    {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    static byte[] concat(byte[]... parts)
    {
        return Bytes.concat(parts);
    }

    private static byte[] hex(String hex)
    {
        return Hex.hexToBytes(hex);
    }

    /** Of a string it has all the bytes, or their hash when it is longer than a hash. */
    @Test
    public void testValuesOfMembers()
    {
        byte[] pathHash = Encodings.pathHash("m");
        TypedValueEncoder encoder = new TypedValueEncoder(8);
        byte[] prefix = concat(pathHash, hex("04"));
        assertThat(encoder.memberValue(pathHash, value("\"red\""))).isEqualTo(concat(prefix, hex("50726564")));
        assertThat(encoder.memberValue(pathHash, value('"' + "a".repeat(16) + '"')))
        .isEqualTo(concat(prefix, hex("50"), utf8("a".repeat(16))));
        assertThat(encoder.memberValue(pathHash, value('"' + "a".repeat(17) + '"')))
        .isEqualTo(concat(prefix, hex("51b860666ee2966dd8f903be44ee605c6e")));
        // the bytes count, not the characters
        assertThat(encoder.memberValue(pathHash, value("\"aaaaaaaaaaaaaa\u20ac\"")))
        .isEqualTo(concat(prefix, hex("51"), hash(utf8("aaaaaaaaaaaaaa\u20ac"))));
        for (String json : List.of("null", "true", "5", "0.5", "{\"$date\":1}", "[1]", "{\"a\":1}"))
        {
            JsonValue value = value(json);
            assertThat(encoder.memberValue(pathHash, value)).isEqualTo(concat(prefix, encoder.typedValue(value)));
        }
        for (String json : List.of("1e400", "{\"$binary\":\"" + "QUFB".repeat(8) + "\"}"))
            assertThatThrownBy(() -> encoder.memberValue(pathHash, value(json)))
            .as(json).isInstanceOf(IllegalArgumentException.class);
    }
}
