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

package org.apache.cassandra.index.json.shard;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.document.DedicatedPath;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.journal.FormatVersion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ShardCommitDataTest
{
    private static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    static final String NONCE = "0123456789abcdef0123456789abcdef";
    private static final String OTHER_NONCE = "fedcba9876543210fedcba9876543210";

    static ShardCommitData sample(ShardRole state, Range<Token> slice)
    {
        return new ShardCommitData(NONCE, FormatVersion.V1_0, 3, Map.of("by_name", OTHER_NONCE),
                                   List.of("v:1", "w"), 7, List.of(1L, 2L), state, slice, 175,
                                   List.of(new DedicatedPath("sort", true, false),
                                           new DedicatedPath("a:b,c\u20ac", false, true),
                                           new DedicatedPath("x", true, true),
                                           new DedicatedPath("", false, false)),
                                   4, 99);
    }

    @Test
    public void testRoundTrip()
    {
        for (ShardRole state : ShardRole.values())
        {
            Token minimum = PARTITIONER.getMinimumToken();
            for (Range<Token> slice : List.of(new Range<>(minimum, minimum),
                                              new Range<Token>(new LongToken(-5), new LongToken(Long.MAX_VALUE))))
            {
                ShardCommitData data = sample(state, slice);
                CommitData commit = data.toCommitData(PARTITIONER, Set.of(OTHER_NONCE));
                assertThat(commit.maintainedVectorIndexes()).containsExactly(OTHER_NONCE);
                ShardCommitData read = ShardCommitData.read(commit, PARTITIONER);
                assertThat(read).isEqualTo(data);
                assertThat(read.dedicatedPaths())
                .extracting(DedicatedPath::toString)
                .containsExactly("sort declared", "a:b,c\u20ac both", "x declared both", "");
                assertThat(read.parents()).containsExactly(1L, 2L);
                assertThat(read.pathIndexes()).containsExactly(Map.entry("by_name", OTHER_NONCE));
                assertThat(read.valuePaths()).containsExactly("v:1", "w");
                assertThat(read.state()).isEqualTo(state);
                assertThat(read.slice()).isEqualTo(slice);
                assertThat(read.splitFactor()).isEqualTo(175);
                assertThat(read.bootCounter()).isEqualTo(4);
                assertThat(read.journalSequence()).isEqualTo(99);
            }
        }

        ShardCommitData empty = new ShardCommitData(NONCE, FormatVersion.V1_0, 0, Map.of(), List.of(), 0, List.of(),
                                                    ShardRole.BUILDING, new Range<>(new LongToken(1), new LongToken(2)),
                                                    1, List.of(), 0, 0);
        assertThat(ShardCommitData.read(empty.toCommitData(PARTITIONER, Set.of()), PARTITIONER)).isEqualTo(empty);
    }

    /** The entries are part of the format of the index. */
    @Test
    public void testEncoding()
    {
        ShardCommitData data = sample(ShardRole.SERVING, new Range<>(new LongToken(-5), new LongToken(9)));
        assertThat(data.toCommitData(PARTITIONER, Set.of()).userData())
        .containsExactlyInAnyOrderEntriesOf(Map.ofEntries(Map.entry("nonce", NONCE),
                                                          Map.entry("format", "1.0"),
                                                          Map.entry("generation", "3"),
                                                          Map.entry("path_indexes", "7:by_name32:" + OTHER_NONCE),
                                                          Map.entry("value_paths", "3:v:11:w"),
                                                          Map.entry("shard", "7"),
                                                          Map.entry("parents", "1,2"),
                                                          Map.entry("state", "serving"),
                                                          Map.entry("slice", "2:-51:9"),
                                                          Map.entry("split_factor", "175"),
                                                          Map.entry("dedicated_paths",
                                                                    "14:sort26:a:b,c\u20ac31:x00:"),
                                                          Map.entry("boot_counter", "4"),
                                                          Map.entry("journal_sequence", "99")));
    }

    @Test
    public void testNext()
    {
        ShardCommitData data = sample(ShardRole.BUILDING, new Range<>(new LongToken(1), new LongToken(2)));
        List<DedicatedPath> paths = List.of(new DedicatedPath("p", false, false));
        ShardCommitData next = data.next(data.pathIndexes(), ShardRole.SERVING, paths, 5, 100);
        assertThat(next).isEqualTo(new ShardCommitData(NONCE, FormatVersion.V1_0, 3, Map.of("by_name", OTHER_NONCE),
                                                       List.of("v:1", "w"), 7, List.of(1L, 2L), ShardRole.SERVING,
                                                       data.slice(), 175, paths, 5, 100));
    }

    @Test
    public void testEntriesOfALaterMinorAreIgnored()
    {
        ShardCommitData data = sample(ShardRole.SERVING, new Range<>(new LongToken(1), new LongToken(2)));
        Map<String, String> entries = new HashMap<>(data.toCommitData(PARTITIONER, Set.of()).userData());
        entries.put(ShardCommitData.FORMAT, "1.7");
        entries.put("later", "anything");
        ShardCommitData read = ShardCommitData.read(new CommitData(entries, Set.of()), PARTITIONER);
        assertThat(read.format()).isEqualTo(new FormatVersion(1, 7));
        assertThat(read.shard()).isEqualTo(7);
    }

    @Test
    public void testMissingEntries()
    {
        Map<String, String> entries = sample(ShardRole.SERVING, new Range<>(new LongToken(1), new LongToken(2)))
                                      .toCommitData(PARTITIONER, Set.of()).userData();
        assertThat(entries).hasSize(13);
        for (String name : entries.keySet())
        {
            Map<String, String> without = new HashMap<>(entries);
            without.remove(name);
            assertThatThrownBy(() -> ShardCommitData.read(new CommitData(without, Set.of()), PARTITIONER))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("The commit has no entry " + name);
        }
    }

    @Test
    public void testMalformedEntries()
    {
        assertMalformed(ShardCommitData.FORMAT, "1", "The entry format of the commit is malformed: 1");
        assertMalformed(ShardCommitData.FORMAT, "01.0", "The entry format of the commit is malformed: 01.0");
        assertMalformed(ShardCommitData.FORMAT, "+1.0", "The entry format of the commit is malformed: +1.0");
        assertMalformed(ShardCommitData.FORMAT, "1.65536", "The entry format of the commit is malformed: 1.65536");
        assertMalformed(ShardCommitData.FORMAT, "1.x", "The entry format of the commit is malformed: 1.x");
        assertMalformed(ShardCommitData.NONCE, "ABC", "Not a nonce: ABC");
        assertMalformed(ShardCommitData.GENERATION, "-1", "A negative generation: -1");
        assertMalformed(ShardCommitData.SHARD, "one", "The entry shard of the commit is malformed: one");
        // only the form that the writer writes
        assertMalformed(ShardCommitData.SHARD, "007", "The entry shard of the commit is malformed: 007");
        assertMalformed(ShardCommitData.SHARD, "+7", "The entry shard of the commit is malformed: +7");
        assertMalformed(ShardCommitData.PARENTS, "1,02", "The entry parents of the commit is malformed: 02");
        assertMalformed(ShardCommitData.PARENTS, "1,,2", "The entry parents of the commit is malformed: ");
        assertMalformed(ShardCommitData.STATE, "failed", "The entry state of the commit is malformed: failed");
        assertMalformed(ShardCommitData.SLICE, "1:12:2", "The entry slice of the commit is malformed: a length of 2");
        assertMalformed(ShardCommitData.SLICE, "1:11:21:3",
                        "The entry slice of the commit is malformed: more than two tokens");
        assertMalformed(ShardCommitData.SLICE, "1:x1:2", "The entry slice of the commit is malformed: ");
        assertMalformed(ShardCommitData.SLICE, "3:0091:2", "The entry slice of the commit is malformed: 009");
        assertMalformed(ShardCommitData.SLICE, "1:12:+9", "The entry slice of the commit is malformed: +9");
        assertMalformed(ShardCommitData.SPLIT_FACTOR, "-1", "A negative split_factor: -1");
        assertMalformed(ShardCommitData.SPLIT_FACTOR, "4294967296",
                        "The entry split_factor of the commit is malformed: ");
        String paths = "The entry dedicated_paths of the commit is malformed: ";
        assertMalformed(ShardCommitData.DEDICATED_PATHS, "41:a", paths + "unknown marks");
        assertMalformed(ShardCommitData.DEDICATED_PATHS, "1", paths + "a length without its end");
        assertMalformed(ShardCommitData.DEDICATED_PATHS, "1-1:a", paths + "a length of -1");
        assertMalformed(ShardCommitData.DEDICATED_PATHS, "101:a", paths + "01");
        assertMalformed(ShardCommitData.DEDICATED_PATHS, "11:a01:a", paths + "the path a is there twice");
        assertMalformed(ShardCommitData.PATH_INDEXES, "1:a32:" + OTHER_NONCE + "1:a32:" + NONCE,
                        "The entry path_indexes of the commit is malformed: the index a is not after a");
        assertMalformed(ShardCommitData.PATH_INDEXES, "1:b32:" + OTHER_NONCE + "1:a32:" + NONCE,
                        "The entry path_indexes of the commit is malformed: the index a is not after b");
        assertMalformed(ShardCommitData.PATH_INDEXES, "1:a3:abc", "Not a nonce: abc");
    }

    @Test
    public void testSplitFactorOfZeroIsRead()
    {
        // as the journal reads it
        ShardCommitData data = sample(ShardRole.SERVING, new Range<>(new LongToken(1), new LongToken(2)));
        Map<String, String> entries = new HashMap<>(data.toCommitData(PARTITIONER, Set.of()).userData());
        entries.put(ShardCommitData.SPLIT_FACTOR, "0");
        assertThat(ShardCommitData.read(new CommitData(entries, Set.of()), PARTITIONER).splitFactor()).isZero();
    }

    /** A later major is not damage: its reader is told apart. */
    @Test
    public void testLaterMajorFormat()
    {
        Map<String, String> entries = new HashMap<>();
        entries.put(ShardCommitData.FORMAT, "2.0");
        entries.put(ShardCommitData.SHARD, "written differently");
        assertThatThrownBy(() -> ShardCommitData.read(new CommitData(entries, Set.of()), PARTITIONER))
        .isInstanceOf(UnsupportedShardFormatException.class)
        .isNotInstanceOf(IllegalArgumentException.class)
        .hasMessage("The commit has the format 2.0, which this release cannot read")
        .extracting(e -> ((UnsupportedShardFormatException) e).format())
        .isEqualTo(new FormatVersion(2, 0));
    }

    private static void assertMalformed(String name, String value, String message)
    {
        ShardCommitData data = sample(ShardRole.SERVING, new Range<>(new LongToken(1), new LongToken(2)));
        Map<String, String> entries = new HashMap<>(data.toCommitData(PARTITIONER, Set.of()).userData());
        entries.put(name, value);
        assertThatThrownBy(() -> ShardCommitData.read(new CommitData(entries, Set.of()), PARTITIONER))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith(message);
    }
}
