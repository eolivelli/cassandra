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

import java.util.List;

import org.junit.Test;

import org.apache.cassandra.index.json.model.IndexedPaths.Coverage;

import static org.assertj.core.api.Assertions.assertThat;

public class IndexedPathsTest
{
    private static List<IndexedPaths> find(IndexedPaths paths, String path)
    {
        return paths.find(EscapedPaths.split(path));
    }

    private static void assertIndexed(IndexedPaths paths, String... indexed)
    {
        for (String path : indexed)
            assertThat(find(paths, path)).as(path).isNotEmpty();
    }

    private static void assertNotIndexed(IndexedPaths paths, String... excluded)
    {
        for (String path : excluded)
            assertThat(find(paths, path)).as(path).isEmpty();
    }

    @Test
    public void testEverything()
    {
        assertIndexed(IndexedPaths.EVERYTHING, "a", "a.0.b", "_id", "$vector");
        assertThat(IndexedPaths.EVERYTHING.isOnTheWay(ValuePath.ROOT.member("a"))).isFalse();
    }

    @Test
    public void testOnlySomePaths()
    {
        IndexedPaths paths = IndexedPaths.only(List.of("a.b.c", "a.b", "d", "d.e", "f&.g", "h.1"));
        assertIndexed(paths, "a.b", "a.b.c", "a.b.x", "a.b.0.x", "d", "d.x", "f&.g", "h.1", "h.1.x", "_id", "$vector",
                      "$vectorize", "$lexical");
        // neither a path on the way, nor one through an array on the way
        assertNotIndexed(paths, "a", "a.x", "a.0.b", "f.g", "f", "h", "h.2", "h.0.1", "x", "1");

        assertThat(paths.isOnTheWay(ValuePath.ROOT)).isFalse();
        assertThat(paths.isOnTheWay(ValuePath.ROOT.member("a"))).isTrue();
        assertThat(paths.isOnTheWay(ValuePath.ROOT.member("a").member("b"))).isFalse();
        assertThat(paths.isOnTheWay(ValuePath.ROOT.member("d").element(0).member("x"))).isFalse();
    }

    @Test
    public void testPathsThatNoDocumentHas()
    {
        List<String> none = List.of("_id.a", "a.$date", "b.$c.d");
        assertIndexed(IndexedPaths.allBut(none), "_id", "a", "b", "b.d");
        assertNotIndexed(IndexedPaths.only(none), "a", "b", "b.d");
        assertIndexed(IndexedPaths.only(none), "_id", "$vector");
    }

    @Test
    public void testAllButSomePaths()
    {
        IndexedPaths paths = IndexedPaths.allBut(List.of("a.b", "a.b.c", "d.e", "d", "f.1", "_id", "$vector"));
        assertIndexed(paths, "a", "a.x", "a.0", "f", "f.0", "f.2", "x.b", "_id", "$vectorize");
        assertNotIndexed(paths, "a.b", "a.b.c", "a.b.x", "a.b.0", "d", "d.x", "$vector");
        // a position of an array or the name of a member
        assertNotIndexed(paths, "a.0.b", "a.0.1.b", "a.0.b.x", "f.1", "f.0.1", "f.1.x");
        assertIndexed(paths, "a.00.b", "0.a.b");
        assertThat(paths.isOnTheWay(ValuePath.ROOT.member("a"))).isFalse();
    }

    private static Coverage coverage(IndexedPaths paths, String pattern)
    {
        return paths.coverage(PathPattern.parse(pattern));
    }

    @Test
    public void testCoverageOfAPattern()
    {
        for (String pattern : List.of("*", "a.*", "a.*.b"))
            assertThat(coverage(IndexedPaths.EVERYTHING, pattern)).isEqualTo(Coverage.EVERYTHING);

        IndexedPaths some = IndexedPaths.only(List.of("a", "b.c.d"));
        for (String pattern : List.of("a.*", "a.*.*.x"))
            assertThat(coverage(some, pattern)).as(pattern).isEqualTo(Coverage.EVERYTHING);
        for (String pattern : List.of("*", "*.x", "b.*.d", "b.*.*"))
            assertThat(coverage(some, pattern)).as(pattern).isEqualTo(Coverage.PART);
        // _id is indexed, but no pattern has it
        for (String pattern : List.of("x.*", "b.*", "b.x.*", "b.*.x"))
            assertThat(coverage(some, pattern)).as(pattern).isEqualTo(Coverage.NOTHING);
        assertThat(coverage(IndexedPaths.only(List.of("$lexical")), "*")).isEqualTo(Coverage.NOTHING);

        IndexedPaths allBut = IndexedPaths.allBut(List.of("a", "b.c.d"));
        for (String pattern : List.of("a.*", "a.*.x"))
            assertThat(coverage(allBut, pattern)).as(pattern).isEqualTo(Coverage.NOTHING);
        for (String pattern : List.of("*", "b.*.d", "b.*.*"))
            assertThat(coverage(allBut, pattern)).as(pattern).isEqualTo(Coverage.PART);
        for (String pattern : List.of("x.*", "b.*", "b.x.*", "b.*.x"))
            assertThat(coverage(allBut, pattern)).as(pattern).isEqualTo(Coverage.EVERYTHING);
    }

    @Test
    public void testMembersOfAValue()
    {
        IndexedPaths paths = IndexedPaths.allBut(List.of("a.b.c", "a.0.d"));
        assertThat(IndexedPaths.member(find(paths, "a"), "b")).isNotEmpty();
        assertThat(IndexedPaths.member(IndexedPaths.member(find(paths, "a"), "b"), "c")).isEmpty();
        // a member of an element, in one of the two readings
        assertThat(IndexedPaths.member(find(paths, "a.0"), "d")).isEmpty();
        assertThat(IndexedPaths.member(IndexedPaths.member(find(paths, "a.0"), "b"), "c")).isEmpty();
        assertThat(IndexedPaths.member(find(paths, "a.0"), "x")).isNotEmpty();
    }
}
