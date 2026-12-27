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

import java.util.List;
import java.util.Map;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.json.document.DedicatedPath;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.journal.FormatVersion;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The commit data of the golden shard of format 1.0: every entry, with characters that the encoding must keep.
 */
public final class GoldenCommit
{
    private static final String NONCE = "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf";
    private static final String PATH_INDEX_NONCE = "b0b1b2b3b4b5b6b7b8b9babbbcbdbebf";

    public static final ShardCommitData DATA =
        new ShardCommitData(NONCE,
                            FormatVersion.V1_0,
                            2,
                            Map.of("by_title", PATH_INDEX_NONCE),
                            List.of("attributes", "a:b,c\uD83D\uDE00"),
                            5,
                            List.of(3L, 4L),
                            ShardRole.SERVING,
                            new Range<>(new Murmur3Partitioner.LongToken(-100), new Murmur3Partitioner.LongToken(200)),
                            175,
                            List.of(new DedicatedPath("title", true, false),
                                    new DedicatedPath("tags", true, true),
                                    new DedicatedPath("a:b,c\uD83D\uDE00", false, true),
                                    new DedicatedPath("count", false, false)),
                            7,
                            1234);

    private GoldenCommit()
    {
    }

    /**
     * Checks each field against its literal value, so that a change of the class cannot change both sides.
     */
    public static void assertRead(ShardCommitData read)
    {
        assertThat(read.nonce()).isEqualTo("a0a1a2a3a4a5a6a7a8a9aaabacadaeaf");
        assertThat(read.format().major()).isEqualTo(1);
        assertThat(read.format().minor()).isEqualTo(0);
        assertThat(read.generation()).isEqualTo(2);
        assertThat(read.pathIndexes()).containsExactly(Map.entry("by_title", "b0b1b2b3b4b5b6b7b8b9babbbcbdbebf"));
        assertThat(read.valuePaths()).containsExactly("attributes", "a:b,c\uD83D\uDE00");
        assertThat(read.shard()).isEqualTo(5);
        assertThat(read.parents()).containsExactly(3L, 4L);
        assertThat(read.state()).isEqualTo(ShardRole.SERVING);
        assertThat(read.slice().left.getTokenValue()).isEqualTo(-100L);
        assertThat(read.slice().right.getTokenValue()).isEqualTo(200L);
        assertThat(read.splitFactor()).isEqualTo(175);
        assertThat(read.dedicatedPaths()).extracting(DedicatedPath::path)
                                         .containsExactly("title", "tags", "a:b,c\uD83D\uDE00", "count");
        assertThat(read.dedicatedPaths()).extracting(DedicatedPath::isDeclared)
                                         .containsExactly(true, true, false, false);
        assertThat(read.dedicatedPaths()).extracting(DedicatedPath::isBoth)
                                         .containsExactly(false, true, true, false);
        assertThat(read.bootCounter()).isEqualTo(7);
        assertThat(read.journalSequence()).isEqualTo(1234);
    }
}
