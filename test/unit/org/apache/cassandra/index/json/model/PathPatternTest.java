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
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;

import static org.assertj.core.api.Assertions.assertThat;

public class PathPatternTest
{
    private static void assertOverlap(String first, String second, boolean expected)
    {
        PathPattern one = PathPattern.parse(first);
        PathPattern other = PathPattern.parse(second);
        assertThat(one.overlaps(other)).as("%s and %s", first, second).isEqualTo(expected);
        assertThat(other.overlaps(one)).as("%s and %s", second, first).isEqualTo(expected);
    }

    @Test
    public void testOverlaps()
    {
        assertOverlap("a", "a", true);
        assertOverlap("a", "b", false);
        assertOverlap("a", "a.b", false);
        assertOverlap("a.*", "a.b", true);
        assertOverlap("a.*", "a.b.c", false);
        // the elements of an array are at its path, and under the wildcard
        assertOverlap("a.*", "a", true);
        assertOverlap("a.*.*", "a", false);
        assertOverlap("a.*.c", "a.b.*", true);
        assertOverlap("a.*.c", "a.b.d", false);
        assertOverlap("*", "a", true);
        assertOverlap("*.*", "a", true);
        assertOverlap("*.*.*", "a", false);
        // a name with an asterisk is no wildcard
        assertOverlap("a.&*", "a.b", false);
        assertOverlap("a.&*", "a.*", true);
        // no wildcard finds a reserved field
        assertOverlap("*", "$lexical", false);
    }

    @Test
    public void testStrings() throws Exception
    {
        String document = "{\"a\":\"1\",\"_id\":\"id\",\"$lexical\":\"2\",\"b\":{\"a\":\"3\",\"_id\":\"4\"," +
                          "\"c\":[\"5\",6,[\"7\"],{\"a\":\"8\"},\"9\"]},\"*\":\"10\",\"c\":{\"$date\":5}," +
                          "\"d\":{\"$objectId\":\"0123456789abcdef01234567\"}}";
        assertThat(strings(document, "a")).containsExactly("1");
        assertThat(strings(document, "*")).containsExactly("1", "10");
        assertThat(strings(document, "&*")).containsExactly("10");
        assertThat(strings(document, "$lexical")).containsExactly("2");
        assertThat(strings(document, "b.*")).containsExactly("3", "4", "5", "9");
        assertThat(strings(document, "*.*")).containsExactly("3", "4", "5", "9");
        assertThat(strings(document, "b.c")).containsExactly("5", "9");
        assertThat(strings(document, "b.c.*")).containsExactly("5", "7", "9");
        // neither a position nor the members of an element
        assertThat(strings(document, "b.c.0")).isEmpty();
        assertThat(strings(document, "b.c.a")).isEmpty();
        assertThat(strings(document, "a.b")).isEmpty();
        assertThat(strings(document, "d")).isEmpty();
    }

    private static List<String> strings(String document, String path) throws Exception
    {
        ByteBuffer text = ByteBuffer.wrap(document.getBytes(StandardCharsets.UTF_8));
        ObjectValue root = DocumentParser.parse(text, 100, 1_000, IndexedPaths.EVERYTHING).root();
        List<String> strings = new ArrayList<>();
        assertThat(PathPattern.parse(path).visitStrings(root, strings::add)).isTrue();
        // the first string can be the last one
        assertThat(PathPattern.parse(path).visitStrings(root, string -> false)).isEqualTo(strings.isEmpty());
        return strings;
    }

    @Test
    public void testNamesBeforeAWildcard()
    {
        assertThat(PathPattern.parse("a.b").namesBeforeWildcard()).isEqualTo(2);
        assertThat(PathPattern.parse("a.*.b").namesBeforeWildcard()).isEqualTo(1);
        assertThat(PathPattern.parse("*").namesBeforeWildcard()).isZero();
        assertThat(PathPattern.parse("a.&*").namesBeforeWildcard()).isEqualTo(2);
    }
}
