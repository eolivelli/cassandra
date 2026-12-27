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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import com.google.common.base.Strings;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DocumentValidatorTest
{
    private static final DocumentLimits DEFAULTS = DocumentLimits.builder().build();
    private static final PathTree VECTORS = PathTree.of(List.of("image.embedding", "v"));

    @Test
    public void testDefaults()
    {
        assertThat(DEFAULTS.maxDocumentBytes).isEqualTo(4_000_000);
        assertThat(DEFAULTS.maxDepth).isEqualTo(16);
        assertThat(DEFAULTS.maxProperties).isEqualTo(2_000);
        assertThat(DEFAULTS.maxArrayLength).isEqualTo(1_000);
        assertThat(DEFAULTS.maxPathLength).isEqualTo(1_000);
        assertThat(DEFAULTS.maxNumberLength).isEqualTo(100);
        assertThat(DEFAULTS.maxIndexedValues).isEqualTo(10_000);
        assertThat(DEFAULTS.maxParsedValues).isEqualTo(100_000);
    }

    @Test
    public void testRangesOfTheLimits()
    {
        assertThat(DocumentLimits.builder().maxDepth(100).build().maxDepth).isEqualTo(100);
        assertThat(DocumentLimits.builder().maxIndexedValues(100_000).build().maxIndexedValues).isEqualTo(100_000);
        assertThat(DocumentLimits.builder().maxArrayLength(100_000).build().maxArrayLength).isEqualTo(100_000);
        assertThat(DocumentLimits.builder().maxParsedValues(10_000).build().maxParsedValues).isEqualTo(10_000);
        for (DocumentLimits.Builder limits : List.of(DocumentLimits.builder().maxDepth(101),
                                                     DocumentLimits.builder().maxDepth(0),
                                                     DocumentLimits.builder().maxDocumentBytes(0),
                                                     DocumentLimits.builder().maxProperties(-1),
                                                     DocumentLimits.builder().maxArrayLength(0),
                                                     DocumentLimits.builder().maxPathLength(0),
                                                     DocumentLimits.builder().maxNumberLength(0),
                                                     DocumentLimits.builder().maxIndexedValues(0),
                                                     DocumentLimits.builder().maxParsedValues(0),
                                                     DocumentLimits.builder().maxIndexedValues(100_001),
                                                     DocumentLimits.builder().maxArrayLength(100_001),
                                                     DocumentLimits.builder().maxParsedValues(9_999),
                                                     DocumentLimits.builder().maxParsedValues(999).maxIndexedValues(1)))
            assertThatIllegalArgumentException().isThrownBy(limits::build);
    }

    @Test
    public void testMaxParsedValues() throws Exception
    {
        // what the other limits do not count
        for (String text : List.of("{\"_id\":[1,2]}", "{\"$vector\":[1,2]}", "{\"v\":[1,2]}", "{\"\":[1,2]}"))
        {
            accept(text, DocumentLimits.builder().maxParsedValues(4).maxIndexedValues(2).maxArrayLength(2));
            accept(text, DocumentLimits.builder().maxParsedValues(3).maxIndexedValues(2).maxArrayLength(2));
            reject(text, DocumentLimits.builder().maxParsedValues(2).maxIndexedValues(2).maxArrayLength(2),
                   "more than 2 values");
        }
    }

    @Test
    public void testTextOfTheMessages()
    {
        reject("{\"x\nERROR\":1}", "not valid JSON");
        reject("{\"x\\nERROR \u202e\":1e400}", "at path 'x\\u000aERROR \\u202e'");
        reject("{\"$x\":1}", "starts with $ at the root");
    }

    @Test
    public void testAccepted() throws Exception
    {
        accept("{}");
        accept("{\"_id\":1,\"a\":[1,{\"b\":null}],\"\":[1,2],\"c.d\":{\"$date\":5},\"e\":{\"$binary\":\"QQ==\"}," +
               "\"$vector\":[1],\"$vectorize\":\"x\",\"$lexical\":\"y\"}");
    }

    @Test
    public void testNotJson()
    {
        reject("", "The text is empty");
        reject("[]", "not an object");
        reject("{", "not valid JSON");
    }

    @Test
    public void testMaxDocumentBytes() throws Exception
    {
        // 11 bytes and 9 characters
        String text = "{\"\u20ac\":1}  ";
        accept(text, DocumentLimits.builder().maxDocumentBytes(12));
        accept(text, DocumentLimits.builder().maxDocumentBytes(11));
        reject(text, DocumentLimits.builder().maxDocumentBytes(10), "11 bytes");
        // tested before parsing
        reject("not JSON", DocumentLimits.builder().maxDocumentBytes(7), "8 bytes");
    }

    @Test
    public void testMaxDepth() throws Exception
    {
        for (String text : List.of("{\"a\":[1,{\"b\":1}]}", "{\"a\":[[]]}", "{\"a\":{\"b\":{}}}", "{\"\":[{}]}"))
        {
            accept(text, DocumentLimits.builder().maxDepth(4));
            accept(text, DocumentLimits.builder().maxDepth(3));
            reject(text, DocumentLimits.builder().maxDepth(2), "2 nested containers");
        }
        accept("{\"a\":1}", DocumentLimits.builder().maxDepth(1));
        reject("{\"\":{}}", DocumentLimits.builder().maxDepth(1), "1 nested containers");
    }

    @Test
    public void testMaxProperties() throws Exception
    {
        for (String text : List.of("{\"a\":1,\"b\":[{\"c\":1}]}", "{\"\":{\"a\":1,\"b\":1}}",
                                   "{\"a\":{\"$date\":1},\"b\":1,\"c\":1}",
                                   "{\"$vector\":{\"x\":1,\"y\":2},\"b\":1,\"c\":1}"))
        {
            accept(text, DocumentLimits.builder().maxProperties(4));
            accept(text, DocumentLimits.builder().maxProperties(3));
            reject(text, DocumentLimits.builder().maxProperties(2), "2 object members");
        }
    }

    @Test
    public void testMaxArrayLength() throws Exception
    {
        for (String text : List.of("{\"a\":[1,2,3]}", "{\"a\":[[1,2,3]]}", "{\"\":[1,2,3]}"))
        {
            accept(text, DocumentLimits.builder().maxArrayLength(4));
            accept(text, DocumentLimits.builder().maxArrayLength(3));
            reject(text, DocumentLimits.builder().maxArrayLength(2), "3 elements");
        }
    }

    @Test
    public void testMaxPathLength() throws Exception
    {
        // names and one dot between two names; neither positions nor escapes; UTF-16 units
        for (String text : List.of("{\"abc\":1}", "{\"a\":{\"b\":1}}", "{\"a\":[[{\"b\":1}]]}", "{\"a.b\":[1]}",
                                   "{\"\":{\"ab\":1}}", "{\"\ud83d\ude00&\":1}", "{\"\":{\"\":{\"\":{\"\":1}}}}"))
        {
            accept(text, DocumentLimits.builder().maxPathLength(4));
            accept(text, DocumentLimits.builder().maxPathLength(3));
            reject(text, DocumentLimits.builder().maxPathLength(2), "more than 2 characters");
        }
        // reserved fields and vectors have a path like any other member
        reject("{\"$vector\":1}", DocumentLimits.builder().maxPathLength(6), "more than 6 characters");
        accept("{\"$vector\":1}", DocumentLimits.builder().maxPathLength(7));
        reject("{\"image\":{\"embedding\":1}}", DocumentLimits.builder().maxPathLength(14), "more than 14 characters");
    }

    @Test
    public void testMaxNumberLength() throws Exception
    {
        String text = "{\"a\":[-123.0]}";
        accept(text, DocumentLimits.builder().maxNumberLength(7));
        accept(text, DocumentLimits.builder().maxNumberLength(6));
        reject(text, DocumentLimits.builder().maxNumberLength(5), "at path 'a.0'");
    }

    @Test
    public void testMaxIndexedValues() throws Exception
    {
        for (String text : List.of("{\"a\":1,\"b\":[null]}", "{\"a\":{\"b\":{},\"c\":[]}}", "{\"\":[1,2,3]}",
                                   "{\"a\":[{\"$date\":1},{\"$binary\":\"\"}]}",
                                   "{\"v\":[1,2,3,4],\"$vector\":[1,2],\"a\":1}",
                                   "{\"_id\":[1,2],\"a\":[1,2]}"))
        {
            accept(text, DocumentLimits.builder().maxIndexedValues(4));
            accept(text, DocumentLimits.builder().maxIndexedValues(3));
            reject(text, DocumentLimits.builder().maxIndexedValues(2), "2 values");
        }
    }

    @Test
    public void testDuplicateMembers()
    {
        reject("{\"a\":1,\"a\":1}", "Duplicate member name at path 'a'");
        reject("{\"b\":[{\"a\":1,\"a\":2}]}", "at path 'b.0.a'");
        // everywhere, unlike the other rules
        reject("{\"_id\":{\"a\":1,\"a\":2}}", "Duplicate");
        reject("{\"$vector\":{\"a\":1,\"a\":2}}", "Duplicate");
        reject("{\"_id\":1,\"_id\":1}", "Duplicate");
    }

    @Test
    public void testLoneSurrogates()
    {
        reject("{\"a\":[\"\\ud800\"]}", "lone surrogate at path 'a.0'");
        reject("{\"_id\":\"\\ud800\"}", "lone surrogate");
        reject("{\"$lexical\":\"\\ud800\"}", "lone surrogate");
        reject("{\"\\ud800\":1}", "not valid JSON");
    }

    @Test
    public void testDollarNames()
    {
        for (String name : List.of("$", "$a", "$Vector", "$date", "$uuid", "$objectId", "$binary"))
            reject("{\"" + name + "\":5}", "starts with $");
        // reserved at the top level only
        for (String name : List.of("$vector", "$vectorize", "$lexical"))
        {
            reject("{\"a\":{\"" + name + "\":5}}", "starts with $ at path 'a'");
            reject("{\"\":{\"" + name + "\":5}}", "starts with $");
        }
        reject("{\"a\":{\"$date\":5,\"b\":1}}", "starts with $");
        reject("{\"a\":{\"b\":1,\"$x\":1}}", "starts with $");
    }

    @Test
    public void testInvalidExtendedValues()
    {
        reject("{\"a\":{\"$date\":1.5}}", "Object that is not a valid $date value at path 'a'");
        reject("{\"a\":{\"$date\":{\"$date\":5}}}", "Object that is not a valid $date value");
        reject("{\"a\":[{\"$uuid\":\"x\"}]}", "Object that is not a valid $uuid value at path 'a.0'");
        reject("{\"a\":{\"$objectId\":\"x\"}}", "Object that is not a valid $objectId value");
        reject("{\"a\":{\"$binary\":\"x\"}}", "Object that is not a valid $binary value");
    }

    @Test
    public void testUnrepresentableNumbers()
    {
        reject("{\"a\":1e400}", "Number out of range");
        reject("{\"\":-1e400}", "Number out of range");
    }

    @Test
    public void testIdAndReservedFieldsAreNotChecked() throws Exception
    {
        String content = "{\"$x\":1e400,\"d\":{\"$date\":\"x\"},\"long name\":[[[[1,2,3]]]]}";
        DocumentLimits.Builder limits = DocumentLimits.builder().maxDepth(1).maxArrayLength(1).maxPathLength(10)
                                                      .maxIndexedValues(1).maxProperties(1);
        for (String name : List.of("_id", "$vector", "$vectorize", "$lexical"))
            accept("{\"" + name + "\":" + content + '}', limits);
        // no property and no value
        accept("{\"_id\":1,\"a\":1}", limits);
        reject("{\"$vector\":1,\"a\":1}", limits, "1 object members");
        // only at the top level
        reject("{\"a\":{\"_id\":1e400}}", "at path 'a._id'");
    }

    @Test
    public void testVectorIsOneScalar() throws Exception
    {
        DocumentLimits.Builder limits = DocumentLimits.builder().maxDepth(3).maxArrayLength(1).maxProperties(2)
                                                      .maxIndexedValues(2);
        accept("{\"image\":{\"embedding\":[[1,[2]],{\"a\":1,\"b\":2}]}}", limits);
        accept("{\"image\":{\"embedding\":{\"$binary\":\"QQ==\"}}}", limits);
        reject("{\"image\":{\"other\":[1,2]}}", limits, "2 elements");
        // the path of a value inside an array has the position
        reject("{\"image\":[{\"embedding\":[1,2]}]}", DocumentLimits.builder().maxArrayLength(1), "2 elements");
    }

    @Test
    public void testRulesInsideAVector()
    {
        reject("{\"v\":1e400}", "characters at path 'v'");
        reject("{\"v\":[[1e400]]}", "characters at path 'v'");
        reject("{\"v\":{\"$binary\":\"x\"}}", "Object that is not a valid $binary value at path 'v'");
        reject("{\"v\":[{\"a\":1,\"$x\":1}]}", "starts with $ at path 'v'");
    }

    @Test
    public void testLongPathInTheMessage()
    {
        String name = Strings.repeat("n", 999);
        assertThatThrownBy(() -> accept("{\"" + name + "\":1e400}"))
        .hasMessageEndingWith("at path '" + name.substring(0, 200) + "...'");
    }

    @Test
    public void testLimitsDoNotApplyToExcludedValues() throws Exception
    {
        DocumentLimits limits = DocumentLimits.builder().maxArrayLength(2).maxDepth(3).maxIndexedValues(3)
                                              .maxProperties(3).maxPathLength(5).maxNumberLength(5)
                                              .build();
        IndexedPaths others = IndexedPaths.allBut(List.of("a.x"));
        for (String value : List.of("[1,2,3,4]", "[[[[[]]]]]", "{\"b\":1,\"c\":2,\"d\":3,\"e\":4}", "{\"long name\":1}",
                                    "1234567", "1e400", "{\"$y\":1}", "{\"$date\":\"\"}"))
        {
            DocumentValidator.validate(utf8("{\"a\":{\"x\":" + value + "}}"), limits, VECTORS, others);
            assertThatThrownBy(() -> DocumentValidator.validate(utf8("{\"a\":{\"y\":" + value + "}}"), limits, VECTORS,
                                                                others))
            .as(value).isInstanceOf(InvalidJsonException.class);
        }
        for (String text : List.of("{\"a\":{\"x\":{\"b\":1,\"b\":2}}}", "{\"a\":{\"x\":\"\\ud800\"}}"))
            assertThatThrownBy(() -> DocumentValidator.validate(utf8(text), limits, VECTORS, others))
            .as(text).isInstanceOf(InvalidJsonException.class);
        // the value of $date is valid, the object is not
        assertThatThrownBy(() -> DocumentValidator.validate(utf8("{\"a\":{\"x\":1,\"$date\":5}}"), limits, VECTORS,
                                                            others))
        .isInstanceOf(InvalidJsonException.class)
        .hasMessageContaining("Object that is not a valid $date value at path 'a'");
        // what bounds the memory of the parser
        assertThatThrownBy(() -> DocumentValidator.validate(utf8("{\"a\":{\"x\":[1,2,3]}}"),
                                                            DocumentLimits.builder().maxParsedValues(4).maxIndexedValues(4)
                                                                          .maxArrayLength(4).build(),
                                                            VECTORS, others))
        .isInstanceOf(TooManyValuesException.class);
        assertThatThrownBy(() -> DocumentValidator.validate(utf8("{\"a\":{\"x\":[1,2,3]}}"),
                                                            DocumentLimits.builder().maxDocumentBytes(10).build(),
                                                            VECTORS, others))
        .hasMessage("The document has 19 bytes, more than 10");
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static void accept(String text) throws InvalidJsonException
    {
        accept(text, DocumentLimits.builder());
    }

    private static void accept(String text, DocumentLimits.Builder limits) throws InvalidJsonException
    {
        DocumentValidator.validate(ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)), limits.build(), VECTORS,
                                   IndexedPaths.EVERYTHING);
    }

    private static void reject(String text, String message)
    {
        reject(text, DocumentLimits.builder(), message);
    }

    private static void reject(String text, DocumentLimits.Builder limits, String message)
    {
        assertThatThrownBy(() -> accept(text, limits)).as(text)
                                                      .isInstanceOf(InvalidJsonException.class)
                                                      .hasMessageContaining(message);
    }
}
