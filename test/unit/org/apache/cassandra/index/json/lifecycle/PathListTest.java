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

package org.apache.cassandra.index.json.lifecycle;

import java.util.Arrays;

import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;

import static org.apache.cassandra.index.json.lifecycle.PathList.Kind.DECLARED;
import static org.apache.cassandra.index.json.lifecycle.PathList.Kind.PATH_INDEX;
import static org.apache.cassandra.index.json.lifecycle.PathList.Kind.SCOPE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class PathListTest
{
    private static PathList declared(String value)
    {
        return PathList.parse("dedicated_paths", value, DECLARED, 1000, 16);
    }

    private static PathList path(String value)
    {
        return PathList.parse("path", value, PATH_INDEX, 1000, 16);
    }

    @Test
    public void testEntriesAreTrimmedAndNormalized()
    {
        PathList list = declared("  a.b ,c&.d,  e&,f&*g  ,h&&i, j& ");
        assertThat(list.normalized()).containsExactly("a.b", "c&.d", "e&,f&*g", "h&&i", "j& ");
        assertThat(list.escaped()).containsExactly("a.b", "c&.d", "e,f*g", "h&&i", "j ");
        assertThat(list.toOption()).isEqualTo("a.b, c&.d, e&,f&*g, h&&i, j& ");
        assertThat(list.size()).isEqualTo(5);
        assertThat(list.isEmpty()).isFalse();

        // the normalized form parses to itself
        assertThat(declared(list.toOption()).toOption()).isEqualTo(list.toOption());
        // a space inside a name stays, one at the edge of a segment inside the path is escaped
        assertThat(declared("a b. c").normalized()).containsExactly("a b.& c");
        // the empty name is a name
        assertThat(declared("a..b").escaped()).containsExactly("a..b");
    }

    @Test
    public void testListsAreComparedAsSets()
    {
        assertThat(declared("a, b")).isEqualTo(declared("b,a"));
        assertThat(declared("a, b").hashCode()).isEqualTo(declared("b,a").hashCode());
        assertThat(declared("a, b")).isNotEqualTo(declared("a"));
        assertThat(PathList.EMPTY.isEmpty()).isTrue();
    }

    @Test
    public void testRefusedEntries()
    {
        assertRefused(DECLARED, "a,,b", "has an empty entry");
        assertRefused(DECLARED, " ", "has an empty entry");
        assertRefused(DECLARED, "a, a ", "has the path 'a' twice");
        assertRefused(DECLARED, "a&b", "has an ampersand that is not followed by");
        assertRefused(DECLARED, "a&", "has an ampersand that is not followed by");
        assertRefused(DECLARED, "a, b&", "has an ampersand that is not followed by");
        assertRefused(DECLARED, "a.*", "accepts no wildcard");
        assertRefused(DECLARED, "a*", "has a star in the segment 'a*'");
        assertRefused(DECLARED, "_id", "accepts no path of _id");
        assertRefused(DECLARED, "_id.a", "accepts no path of _id");
        assertRefused(DECLARED, "a.12", "accepts no all-digit segment");
        assertRefused(DECLARED, "$lexical", "accepts no segment that starts with $");
        assertRefused(DECLARED, "a.$b", "accepts no segment that starts with $");
        assertThat(PathList.parse("path", "a, b.*", PATH_INDEX, 1000, 16).normalized()).containsExactly("a", "b.*");
        assertRefused(PATH_INDEX, "$vector, a", "accepts $vector only as its only path");
        assertRefused(PATH_INDEX, "a, $lexical", "accepts $lexical only as its only path");
        assertRefused(PATH_INDEX, "$vector.a", "accepts no segment that starts with $");

        // _id is refused as the first segment only
        assertThat(declared("a._id").normalized()).containsExactly("a._id");
        // an escaped star is a name
        assertThat(declared("a&*").escaped()).containsExactly("a*");
        // a segment that is not all digits
        assertThat(declared("a.1b").normalized()).containsExactly("a.1b");
    }

    @Test
    public void testPathIndexPaths()
    {
        assertThat(path("a.*.b").escaped()).containsExactly((String) null);
        assertThat(path("a.*.b").normalized()).containsExactly("a.*.b");
        assertThat(path("$lexical").normalized()).containsExactly("$lexical");
        assertThat(path("$vector").normalized()).containsExactly("$vector");
        assertThat(path(" a.b ").escaped()).containsExactly("a.b");
    }

    @Test
    public void testIndexedAndExcludedPaths()
    {
        PathList list = PathList.parse("indexed_paths", "_id, $vector, a.12.b, a.12, 0", SCOPE, 1000, 16);
        assertThat(list.escaped()).containsExactly("_id", "$vector", "a.12.b", "a.12", "0");
        assertThat(list.isEveryPath()).isFalse();
        assertThat(PathList.parse("indexed_paths", " * ", SCOPE, 1000, 16).isEveryPath()).isTrue();
        PathList star = PathList.parse("indexed_paths", "&*", SCOPE, 1000, 16);
        assertThat(star.isEveryPath()).isFalse();
        assertThat(star.escaped()).containsExactly("*");
        assertRefused(SCOPE, "a, *", "accepts a star only as its only path");
        assertRefused(SCOPE, "a.*", "accepts a star only as its only path");
        assertRefused(SCOPE, "a, a", "has the path 'a' twice");
        assertRefused(SCOPE, "$vector.a", "accepts no path that starts with $");
        assertRefused(SCOPE, "$other", "accepts no path that starts with $");
        // no valid document has them
        String deep = "a.".repeat(16) + "a";
        String longPath = "n".repeat(1001);
        list = PathList.parse("excluded_paths", "_id.a, a.$date, a.$b.c, " + deep + ", " + longPath, SCOPE, 1000, 16);
        assertThat(list.escaped()).containsExactly("_id.a", "a.$date", "a.$b.c", deep, longPath);
        // a name of one tab
        assertThat(PathList.parse("indexed_paths", "\t", SCOPE, 1000, 16).escaped()).containsExactly("\t");
    }

    @Test
    public void testLimits()
    {
        // length: the characters of the names and one dot between two names, a wildcard counts none
        PathList.parse("path", "ab.cd", PATH_INDEX, 5, 2);
        assertThatThrownBy(() -> PathList.parse("path", "ab.cde", PATH_INDEX, 5, 2))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("The option path has the path 'ab.cde' of 6 characters, more than max_path_length (5)");
        PathList.parse("path", "*.abcde", PATH_INDEX, 5, 2);
        assertThatThrownBy(() -> PathList.parse("path", "a.b.c", PATH_INDEX, 100, 2))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("The option path has the path 'a.b.c' of 3 segments, more than max_depth (2)");

        char[] name = new char[1000];
        Arrays.fill(name, 'x');
        PathList.parse("sort_paths", new String(name), DECLARED, 1000, 16);
        assertThatThrownBy(() -> PathList.parse("sort_paths", new String(name) + 'x', DECLARED, 1000, 16))
        .hasMessageContaining("of 1001 characters");
    }

    private static void assertRefused(PathList.Kind kind, String value, String message)
    {
        assertThatThrownBy(() -> PathList.parse("opt", value, kind, 1000, 16))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("The option opt ")
        .hasMessageContaining(message);
    }
}
