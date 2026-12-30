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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathTree;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ReplicaExpressionTest
{
    private static final String NONCE = "00112233445566778899aabbccddeeff";
    private static final String A = Strings.repeat("a", 32);
    private static final String B = Strings.repeat("b", 32);

    @Test
    public void testLayout() throws Exception
    {
        assertThat(encode("{}")).isEqualTo("1:" + NONCE + "{}").hasSize(36);
        // in ascending order, each once
        assertThat(encode(" {}", B, A, B)).isEqualTo("1:" + NONCE + ':' + A + ':' + B + " {}");
    }

    @Test
    public void testDecode() throws Exception
    {
        ByteBuffer text = utf8("xx{\"filter\":{\"\u20ac\":1}}");
        text.position(2);
        ByteBuffer value = ReplicaExpression.encode(NONCE, List.of(B, A), text);
        assertThat(text.position()).isEqualTo(2);

        ReplicaExpression expression = ReplicaExpression.decode(value);
        assertThat(value.position()).isZero();
        assertThat(expression.documentIndexNonce()).isEqualTo(NONCE);
        assertThat(expression.pathIndexNonces()).containsExactly(A, B);
        assertThat(expression.text()).isEqualTo(text);
        // each call gives a buffer of its own
        expression.text().get();
        assertThat(expression.text()).isEqualTo(text);

        QueryExpression parsed = QueryExpressionParser.parseReplica(expression, 100, IndexedPaths.EVERYTHING,
                                                                    TextIndexes.NONE);
        assertThat(((Filter.Condition) parsed.filter()).path()).isEqualTo("\u20ac");

        assertThat(ReplicaExpression.decode(utf8("1:" + NONCE)).text().remaining()).isZero();
    }

    @Test
    public void testValueWithoutNonces()
    {
        for (String value : List.of("", "1", "1:", "{}", " {}", "1{}", ':' + NONCE + "{}", "2:" + NONCE + "{}",
                                    "11:" + NONCE + "{}", "1:" + NONCE.substring(1) + "{}", "1:" + NONCE + ":{}",
                                    "1:" + NONCE + ':', "1:" + NONCE.toUpperCase() + "{}",
                                    "1:" + NONCE + ':' + A.replace('a', 'g') + "{}",
                                    "1:" + NONCE + ':' + B + ':' + A + "{}", "1:" + NONCE + ':' + A + ':' + A + "{}"))
            assertThat(ReplicaExpression.decode(utf8(value))).as(value).isNull();
    }

    @Test
    public void testNonceIsChecked()
    {
        for (String nonce : List.of("", NONCE.substring(1), NONCE + '0', NONCE.toUpperCase()))
        {
            assertThatThrownBy(() -> ReplicaExpression.encode(nonce, Collections.emptyList(), utf8("{}")))
            .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> ReplicaExpression.encode(NONCE, List.of(nonce), utf8("{}")))
            .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> ReplicaExpression.encode(A, List.of(B, A), utf8("{}")))
        .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testSize() throws Exception
    {
        // the nonces count: 34 bytes for the version and the first one, 33 for each of the others
        assertThat(encode(textOf(65_501))).hasSize(65_535);
        assertTooLarge(65_502, 65_501);
        assertThat(encode(textOf(65_435), A, B)).hasSize(65_535);
        assertTooLarge(65_436, 65_435, A, B);
    }

    /**
     * A client cannot give the nonces, and an expression that would not fit is refused before it is parsed.
     */
    @Test
    public void testTextOfAStatement() throws Exception
    {
        for (String prefix : List.of("1:" + NONCE, "1:" + NONCE + ':' + A, "2:" + NONCE, "1:", "12:abc"))
            assertThatThrownBy(() -> parseStatement(prefix + "{}")).isInstanceOf(InvalidExpressionException.class)
                                                                   .hasMessageContaining("identity of an index")
                                                                   .hasMessageNotContaining(prefix);
        assertThatThrownBy(() -> parseStatement("1")).hasMessageContaining("not an object");
        assertThatThrownBy(() -> parseStatement(":{}")).hasMessageContaining("not valid JSON");

        assertThat(parseStatement(textOf(65_501)).filter().kind()).isEqualTo(Filter.Kind.EVERY_DOCUMENT);
        assertThatThrownBy(() -> parseStatement(textOf(65_502).replace('}', 'x')))
        .isInstanceOf(InvalidExpressionException.class)
        .hasMessage("The expression has 65502 bytes, more than 65501");
    }

    private static void assertTooLarge(int size, int limit, String... pathIndexes)
    {
        assertThatThrownBy(() -> encode(textOf(size), pathIndexes))
        .isInstanceOf(InvalidExpressionException.class)
        .hasMessage("The expression has " + size + " bytes, more than " + limit);
    }

    private static String textOf(int size)
    {
        return '{' + Strings.repeat(" ", size - 2) + '}';
    }

    private static QueryExpression parseStatement(String text) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(utf8(text), 100, PathTree.EMPTY,
                                                    IndexedPaths.EVERYTHING, TextIndexes.NONE,
                                                    FilterLimits.builder().build());
    }

    private static String encode(String text, String... pathIndexes) throws InvalidExpressionException
    {
        ByteBuffer value = ReplicaExpression.encode(NONCE, Arrays.asList(pathIndexes), utf8(text));
        return StandardCharsets.UTF_8.decode(value).toString();
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }
}
