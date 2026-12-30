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
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Hex;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class QuerySortTest
{
    private static final int MAX_NUMBER_LENGTH = 30;
    private static final int SORT_KEY_BYTES = 16;
    private static final TupleType TUPLE = new TupleType(List.of(ByteType.instance, UTF8Type.instance));
    private static final Map<String, String> SORT_PATHS = Map.of("a.b", "nonce1", "c&.d", "nonce2");

    @Test
    public void testDeclaredPaths() throws Exception
    {
        QuerySort order = order("{\"sort\": {\"c&.d\": -1, \"a.b\": 1, \"_id\": -1}, \"skip\": 7}", UTF8Type.instance);
        assertThat(order.keys()).hasSize(3);
        assertKey(order.keys().get(0), "c&.d", "nonce2", true);
        assertKey(order.keys().get(1), "a.b", "nonce1", false);
        assertKey(order.keys().get(2), "_id", null, true);
        assertThat(order.nonces()).containsExactly("nonce1", "nonce2");
        assertThat(order.skip()).isEqualTo(7);
        assertThat(order.after()).isNull();
        assertThat(order("{\"filter\": {\"a\": 1}}", UTF8Type.instance)).isNull();

        assertInvalid("{\"sort\": {\"a.b\": 1, \"c.d\": 1}}", "Not a sort path of the table, at path 'sort.c&.d'",
                      UTF8Type.instance);
        assertInvalid("{\"sort\": {\"a\": 1}}", "Not a sort path of the table, at path 'sort.a'", UTF8Type.instance);
        assertInvalid("{\"sort\": {\"_id\": 1}}",
                      "Partition keys of type uuid have no order: only equality is accepted, at path 'sort._id'",
                      UUIDType.instance);
        assertInvalid("{\"sort\": {\"_id\": 1}}",
                      "_id is not accepted on a table whose partition key has several columns, at path 'sort._id'",
                      UTF8Type.instance, Int32Type.instance);
    }

    private static void assertKey(QuerySort.Key key, String path, String nonce, boolean isDescending)
    {
        assertThat(key.path()).isEqualTo(path);
        assertThat(key.nonce()).isEqualTo(nonce);
        assertThat(key.isDescending()).isEqualTo(isDescending);
    }

    /** The keys of a cursor are those that the documents with these values have in the index. */
    @Test
    public void testSortKeysOfACursor() throws Exception
    {
        String bytes15 = "123456789012345";
        for (String value : List.of("null", "5", "-0.5", "9007199254740993", "1e400", "1234567890123456789012345678901",
                                    '"' + bytes15 + "6\"", '"' + bytes15 + "67\"", '"' + bytes15 + "\u20ac\"",
                                    "\"text\"", "\"a string of more than 16 bytes\"", "true", "{\"$date\": 5}",
                                    "{\"$uuid\": \"00112233-4455-6677-8899-aabbccddeeff\"}"))
            assertThat(sortKey(value)).as(value).isEqualTo(documentKey("{\"v\": " + value + '}'));

        assertThat(sortKey("{\"$missing\": true}")).isEqualTo(documentKey("{}"));
        assertThat(sortKey("{\"$type\": \"object\"}")).isEqualTo(documentKey("{\"v\": {\"x\": 1}}"));
        assertThat(sortKey("{\"$type\": \"array\"}")).isEqualTo(documentKey("{\"v\": [1]}"));
        for (String number : List.of("9007199254740993", "-1.5e3", "0", "1e400"))
            assertThat(sortKey("{\"$number\": \"" + number + "\"}")).as(number)
                                                                 .isEqualTo(documentKey("{\"v\": " + number + '}'));

        for (String value : List.of("{}", "[1]", "{\"x\": 1}", "{\"$missing\": false}", "{\"$type\": \"string\"}",
                                    "{\"$type\": 1}", "{\"$missing\": true, \"x\": 1}", "{\"$binary\": \"AAAA\"}"))
            assertThatThrownBy(() -> sortKey(value)).as(value)
                                                    .isInstanceOf(InvalidExpressionException.class)
                                                    .hasMessageStartingWith("Not a sort key")
                                                    .hasMessageEndingWith("at path 'after.0'");
        for (String number : List.of("\"\"", "\"01\"", "\"1.\"", "\" 1\"", "\"NaN\"", "\"1f\"", "1"))
            assertThatThrownBy(() -> sortKey("{\"$number\": " + number + '}'))
            .as(number)
            .isInstanceOf(InvalidExpressionException.class)
            .hasMessage("Not a string with a number, at path 'after.0.$number'");
    }

    private static byte[] sortKey(String value) throws Exception
    {
        String expression = "{\"sort\": {\"a.b\": 1}, \"after\": [" + value + ", \"k\"]}";
        SortCursor after = order(expression, UTF8Type.instance).after();
        assertThat(after.sortKeys()).hasSize(1);
        return after.sortKeys().get(0);
    }

    private static byte[] documentKey(String document) throws Exception
    {
        JsonValue value = DocumentParser.parseExpression(utf8(document), MAX_NUMBER_LENGTH).root().get("v");
        return Encodings.sortKey(value, SORT_KEY_BYTES);
    }

    @Test
    public void testSortKeyOfId() throws Exception
    {
        // as text, a number that is too long to be represented
        String digits = "1".repeat(MAX_NUMBER_LENGTH + 1);
        assertThat(idSortKey("{\"$number\": \"" + digits + "\"}", DecimalType.instance))
        .isEqualTo(Encodings.numberSortKey(null));
        assertThat(idSortKey("7", LongType.instance)).isEqualTo(Encodings.numberSortKey(7L));
        assertThat(idSortKey("\"a key longer than the sort keys\"", UTF8Type.instance))
        .isEqualTo(Encodings.stringSortKey("a key longer than the sort keys", SORT_KEY_BYTES));
        assertInvalid("{\"sort\": {\"_id\": 1}, \"after\": [\"a\", 1]}",
                      "Not a value of the partition key, of type bigint, at path 'after.0'", LongType.instance);
    }

    /** The sort key of a cursor is that of the document of the key, for every type with an order. */
    @Test
    public void testSortKeyOfIdOfEachType() throws Exception
    {
        // only one of the texts of the literal and of the key is too long to be represented
        assertIdSortKey(DecimalType.instance, "0." + "0".repeat(39) + '1');
        assertIdSortKey(DecimalType.instance, "9".repeat(26) + "e-35");
        assertIdSortKey(DecimalType.instance, "9".repeat(28) + "e5");
        assertIdSortKey(DecimalType.instance, "1e400");
        assertIdSortKey(DecimalType.instance, "-0.50");
        assertIdSortKey(IntegerType.instance, "9007199254740993");
        assertIdSortKey(IntegerType.instance, "1".repeat(MAX_NUMBER_LENGTH + 1));
        assertIdSortKey(LongType.instance, "9223372036854775807");
        assertIdSortKey(Int32Type.instance, "-7");
        assertIdSortKey(ShortType.instance, "7");
        assertIdSortKey(ByteType.instance, "-128");
        assertIdSortKey(FloatType.instance, "0.1");
        assertIdSortKey(DoubleType.instance, "-0.0");
        assertIdSortKey(DoubleType.instance, "0." + "1".repeat(MAX_NUMBER_LENGTH));
        assertIdSortKey(BooleanType.instance, "true");
        assertIdSortKey(TimestampType.instance, "{\"$date\": -5}");
        assertIdSortKey(AsciiType.instance, "\"key\"");
        assertIdSortKey(UTF8Type.instance, "\"12345678901234\u20ac\"");
    }

    private static void assertIdSortKey(AbstractType<?> type, String key) throws Exception
    {
        SortCursor after = order("{\"sort\": {\"_id\": 1}, \"after\": [" + key + ", " + key + "]}", type).after();
        assertThat(after.sortKeys()).hasSize(1);
        assertThat(after.sortKeys().get(0)).as(key)
                                           .isEqualTo(new IdType(type, MAX_NUMBER_LENGTH).value(after.key())
                                                                                         .sortKey(SORT_KEY_BYTES));
    }

    /** The keys that no literal names: the page after them has the hash of the key, and a number over the range. */
    @Test
    public void testCursorOfAKeyWithoutALiteral() throws Exception
    {
        String hash = "{\"$hash\": \"00112233445566778899aabbccddeeff\", \"$token\": \"5\"}";
        for (AbstractType<?> type : List.of(DoubleType.instance, FloatType.instance))
        {
            for (String value : List.of("NaN", "Infinity", "-Infinity"))
            {
                for (String literal : List.of("1e400", "{\"$number\": \"1e400\"}"))
                {
                    SortCursor after = order("{\"sort\": {\"_id\": 1}, \"after\": [" + literal + ", " + hash + "]}",
                                             type).after();
                    byte[] ofDocument = new IdType(type, MAX_NUMBER_LENGTH).value(type.fromString(value))
                                                                           .sortKey(SORT_KEY_BYTES);
                    assertThat(after.sortKeys().get(0)).as(value).isEqualTo(ofDocument);
                }
            }
        }
        assertInvalid("{\"sort\": {\"_id\": 1}, \"after\": [1e39, " + hash + "]}",
                      "Not a value of the partition key, of type float, at path 'after.0'", FloatType.instance);
    }

    @Test
    public void testSortValueOfAnotherKey() throws Exception
    {
        assertInvalid("{\"sort\": {\"a.b\": 1, \"_id\": 1}, \"after\": [1, \"zzz\", \"a\"]}",
                      "Not the partition key of the cursor, at path 'after.1'", UTF8Type.instance);
        assertInvalid("{\"sort\": {\"_id\": 1}, \"after\": [1e400, 5]}",
                      "Not the partition key of the cursor, at path 'after.0'", DoubleType.instance);
        // a client can cut the string after the bytes that are compared
        SortCursor after = order("{\"sort\": {\"_id\": 1}, \"after\": [\"0123456789abcdef\", \"0123456789abcdefgh\"]}",
                                 UTF8Type.instance).after();
        assertThat(after.key()).isEqualTo(utf8("0123456789abcdefgh"));
    }

    private static byte[] idSortKey(String key, AbstractType<?> type) throws Exception
    {
        SortCursor after = order("{\"sort\": {\"_id\": 1}, \"after\": [" + key + ", " + key + "]}", type).after();
        return after.sortKeys().get(0);
    }

    @Test
    public void testPartitionKeyOfACursor() throws Exception
    {
        assertPosition(after("7", Int32Type.instance), Int32Type.instance.decompose(7));
        assertPosition(after("{\"$number\": \"9007199254740993\"}", LongType.instance),
                       LongType.instance.decompose(9007199254740993L));
        assertPosition(after("[\"x\", {\"$number\": \"7\"}]", UTF8Type.instance, Int32Type.instance),
                       CompositeType.build(ByteBufferAccessor.instance, utf8("x"), Int32Type.instance.decompose(7)));
        // of several columns, one can be empty
        assertPosition(after("[\"\", 7]", UTF8Type.instance, Int32Type.instance),
                       CompositeType.build(ByteBufferAccessor.instance, utf8(""), Int32Type.instance.decompose(7)));

        // a type without an order
        assertPosition(after("\"(1, 'x')\"", TUPLE),
                       TupleType.buildValue(ByteType.instance.decompose((byte) 1), utf8("x")));
        assertInvalid("{\"sort\": {\"_id\": 1}}",
                      "Partition keys of type tuple<tinyint, text> have no order: only equality is accepted, at path " +
                      "'sort._id'", TUPLE);

        String hash = "00112233445566778899aabbccddeeff";
        for (AbstractType<?>[] types : List.of(new AbstractType<?>[]{ UTF8Type.instance },
                                               new AbstractType<?>[]{ UTF8Type.instance, Int32Type.instance }))
        {
            SortCursor after = after("{\"$hash\": \"" + hash + "\", \"$token\": \"-9223372036854775807\"}", types);
            assertThat(after.key()).isNull();
            assertThat(after.keyHash()).isEqualTo(Hex.hexToBytes(hash));
            assertThat(after.token()).isEqualTo(-9223372036854775807L);
        }
        for (String key : List.of("{\"$hash\": \"" + hash + "\"}",
                                  "{\"$hash\": \"" + hash + "\", \"$token\": 5}",
                                  "{\"$hash\": \"" + hash + "\", \"$token\": \"x\"}",
                                  "{\"$hash\": \"0011\", \"$token\": \"5\"}",
                                  "{\"$hash\": \"zz112233445566778899aabbccddeeff\", \"$token\": \"5\"}",
                                  "{\"$hash\": \"\u65e5\u672c\", \"$token\": \"5\"}",
                                  "{\"$hash\": \"" + "\u65e5".repeat(32) + "\", \"$token\": \"5\"}",
                                  "{\"$hash\": \"" + hash + "\", \"$token\": \"+5\"}",
                                  "{\"$hash\": \"" + hash + "\", \"$token\": \"05\"}",
                                  "{\"$hash\": \"" + hash + "\", \"$token\": \"\u0665\"}",
                                  "{\"$hash\": \"" + hash + "\", \"$token\": \"5\", \"x\": 1}"))
            assertThatThrownBy(() -> after(key, UTF8Type.instance)).as(key)
                                                                   .isInstanceOf(InvalidExpressionException.class)
                                                                   .hasMessageStartingWith("Not the hash of a " +
                                                                                           "partition key");

        String after = "{\"sort\": {\"a.b\": 1}, \"after\": [null, ";
        assertInvalid(after + "\"\"]}", "Empty partition key, at path 'after.1'", UTF8Type.instance);
        assertInvalid(after + "\"x\"]}", "Not a value of the partition key, of type int, at path 'after.1'",
                      Int32Type.instance);
        assertInvalid(after + "1e400]}", "Not a value of the partition key, of type double, at path 'after.1'",
                      DoubleType.instance);
        for (String key : List.of("7", "[7]", "[\"x\", 7, 7]"))
            assertInvalid(after + key + "]}", "Not an array with the 2 columns of the partition key, at path 'after.1'",
                          UTF8Type.instance, Int32Type.instance);
        assertInvalid(after + "[\"x\", null]]}", "Not a value of the partition key, of type int, at path 'after.1.1'",
                      UTF8Type.instance, Int32Type.instance);
    }

    private static SortCursor after(String key, AbstractType<?>... types) throws Exception
    {
        return order("{\"sort\": {\"a.b\": 1}, \"after\": [null, " + key + "]}", types).after();
    }

    /** The key of a cursor can be any that a table has, also one that no range accepts. */
    @Test
    public void testCursorOfDataApiKeys() throws Exception
    {
        for (String id : new String[]{ "(1, 'a')", "(2, '9.0')", "(3, 'true')", "(4, '')", "(5, '9')", "(2, 'abc')" })
        {
            SortCursor after = order(IdFormat.DATA_API,
                                     "{\"sort\": {\"_id\": -1}, \"after\": [\"" + id + "\", \"" + id + "\"]}",
                                     TUPLE).after();
            assertPosition(after, TUPLE.fromString(id.substring(1, id.length() - 1).replace(", ", ":")
                                                            .replace("'", "")));
        }
    }

    private static void assertPosition(SortCursor after, ByteBuffer key)
    {
        assertThat(after.key()).isEqualTo(key);
        assertThat(after.keyHash()).isNull();
        assertThat(after.token()).isEqualTo(Murmur3Partitioner.instance.getToken(key).getLongValue());
    }

    private static void assertInvalid(String expression, String message, AbstractType<?>... types)
    {
        assertThatThrownBy(() -> order(expression, types)).as(expression)
                                                          .isInstanceOf(InvalidExpressionException.class)
                                                          .hasMessage(message);
    }

    private static QuerySort order(String expression, AbstractType<?>... types) throws InvalidExpressionException
    {
        return order(IdFormat.CQL, expression, types);
    }

    private static QuerySort order(IdFormat format, String expression, AbstractType<?>... types)
    throws InvalidExpressionException
    {
        TableMetadata.Builder table = TableMetadata.builder("ks", "docs").partitioner(Murmur3Partitioner.instance)
                                                   .addRegularColumn("doc", UTF8Type.instance);
        for (int i = 0; i < types.length; i++)
            table.addPartitionKeyColumn("k" + i, types[i]);
        QueryExpression parsed = QueryExpressionParser.parseStatement(utf8(expression), MAX_NUMBER_LENGTH,
                                                                      PathTree.EMPTY,
                                                                      IndexedPaths.EVERYTHING, TextIndexes.NONE,
                                                                      FilterLimits.builder().build());
        return QuerySort.of(parsed, table.build(), SORT_PATHS, SORT_KEY_BYTES, format);
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }
}
