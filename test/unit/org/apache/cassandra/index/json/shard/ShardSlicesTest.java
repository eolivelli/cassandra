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

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.db.SortedLocalRanges;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ShardSlicesTest
{
    private static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    private static final Token MIN = PARTITIONER.getMinimumToken();
    private static final Token MAX = PARTITIONER.getMaximumToken();

    @Test
    public void testInitialCount()
    {
        assertThat(ShardSlices.initialCountPerDirectory(2, 1)).isEqualTo(2);
        assertThat(ShardSlices.initialCountPerDirectory(8, 1)).isEqualTo(8);
        assertThat(ShardSlices.initialCountPerDirectory(32, 1)).isEqualTo(8);
        assertThat(ShardSlices.initialCountPerDirectory(32, 2)).isEqualTo(4);
        assertThat(ShardSlices.initialCountPerDirectory(8, 3)).isEqualTo(2);
        assertThat(ShardSlices.initialCountPerDirectory(2, 4)).isEqualTo(1);
        assertThat(ShardSlices.initialCountPerDirectory(32, 16)).isEqualTo(1);
        assertThatThrownBy(() -> ShardSlices.initialCountPerDirectory(0, 1))
        .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardSlices.initialCountPerDirectory(1, 0))
        .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testOneShardIsTheWholeRing()
    {
        List<ShardSlices.Planned> shards = ShardSlices.plan(PARTITIONER, 1, null, List.of(), 1);
        assertThat(shards).containsExactly(planned(MIN, MIN, 0));
    }

    @Test
    public void testEvenCutWithoutBoundaries()
    {
        List<ShardSlices.Planned> shards = ShardSlices.plan(PARTITIONER, 2, null, List.of(), 3);
        assertThat(shards).hasSize(6);
        checkCoversRing(shards);
        BigInteger sixth = BigInteger.valueOf(Long.MAX_VALUE).subtract(BigInteger.valueOf(Long.MIN_VALUE))
                                     .divide(BigInteger.valueOf(6));
        for (int i = 0; i < shards.size(); i++)
        {
            assertThat(shards.get(i).directory()).isEqualTo(i / 3);
            BigInteger width = width(shards.get(i).slice());
            assertThat(width.subtract(sixth).abs()).isLessThanOrEqualTo(BigInteger.valueOf(6));
        }
    }

    @Test
    public void testCutsInsideOwnedRangesOfEachDirectory()
    {
        // two owned ranges of the same width, far apart, one of them wrapping
        List<Splitter.WeightedRange> owned = List.of(weighted(-1_000_000, 1_000_000),
                                                     weighted(Long.MAX_VALUE - 1_000_000, Long.MIN_VALUE + 1_000_000));
        List<Token> positions = PARTITIONER.splitter().get()
                                           .splitOwnedRanges(2, sorted(owned), Splitter.SplitType.ALWAYS_SPLIT)
                                           .boundaries;
        List<ShardSlices.Planned> shards = ShardSlices.plan(PARTITIONER, 2, positions, owned, 2);
        assertThat(shards).hasSize(4);
        checkCoversRing(shards);

        for (ShardSlices.Planned shard : shards)
        {
            // each shard holds a quarter of what the node owns, and every owned token is in the part of its directory
            BigInteger ownedTokens = BigInteger.ZERO;
            for (Splitter.WeightedRange range : sorted(owned))
            {
                for (Range<Token> common : shard.slice().intersectionWith(range.range()))
                {
                    ownedTokens = ownedTokens.add(width(common));
                    assertThat(directoryOf(positions, common.right.equals(MIN) ? MAX : common.right))
                    .isEqualTo(shard.directory());
                }
            }
            assertThat(ownedTokens.subtract(BigInteger.valueOf(1_000_000)).abs()).isLessThanOrEqualTo(BigInteger.TEN);
        }
        assertThat(shards.get(0).directory()).isEqualTo(0);
        assertThat(shards.get(3).directory()).isEqualTo(1);
    }

    @Test
    public void testDirectoryWithoutOwnedRangeHasOneShard()
    {
        // the node owns only tokens of the first part
        List<Splitter.WeightedRange> owned = List.of(weighted(-2_000_000, -1_000_000));
        List<Token> positions = List.of(new LongToken(0), MAX);
        List<ShardSlices.Planned> shards = ShardSlices.plan(PARTITIONER, 2, positions, owned, 2);
        checkCoversRing(shards);
        assertThat(shards).hasSize(3);
        assertThat(shards.get(0).slice().right).isEqualTo(new LongToken(-1_500_000));
        assertThat(shards.get(1)).isEqualTo(planned(new LongToken(-1_500_000), new LongToken(0), 0));
        assertThat(shards.get(2)).isEqualTo(planned(new LongToken(0), MIN, 1));
    }

    @Test
    public void testBoundariesMustIncreaseToTheMaximum()
    {
        List<Splitter.WeightedRange> owned = List.of(weighted(-2_000_000, -1_000_000));
        assertThatThrownBy(() -> ShardSlices.plan(PARTITIONER, 3, List.of(new LongToken(0), new LongToken(0), MAX),
                                                  owned, 1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("The boundaries do not increase: [0, 0, 9223372036854775807]");
        List<Token> notToTheMaximum = List.of(new LongToken(0), new LongToken(5));
        assertThatThrownBy(() -> ShardSlices.plan(PARTITIONER, 2, notToTheMaximum, owned, 1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("The last boundary is not the maximum token: [0, 5]");
        assertThatThrownBy(() -> ShardSlices.plan(PARTITIONER, 2, List.of(MAX), owned, 1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("1 boundaries for 2 directories");
    }

    @Test
    public void testPlanFromDiskBoundaries()
    {
        Directories.DataDirectory[] directories = { new Directories.DataDirectory(Path.of("a")),
                                                    new Directories.DataDirectory(Path.of("b")) };
        List<Splitter.WeightedRange> owned = List.of(weighted(-1_000_000, 1_000_000));
        // a node that owns no range yet has no boundaries
        SortedLocalRanges none = SortedLocalRanges.forTesting(null, List.of());
        DiskBoundaries unjoined = new DiskBoundaries(null, directories, none, 0);
        assertThat(ShardSlices.plan(unjoined, PARTITIONER, 2))
        .isEqualTo(ShardSlices.plan(PARTITIONER, 2, null, List.of(), 2));

        List<Token> positions = List.of(new LongToken(0), MAX);
        DiskBoundaries joined = new DiskBoundaries(null, directories, positions,
                                                   SortedLocalRanges.forTesting(null, owned), 0);
        Token cut0 = new LongToken(-500_000);
        Token cut1 = new LongToken(500_000);
        assertThat(ShardSlices.plan(joined, PARTITIONER, 2))
        .isEqualTo(ShardSlices.plan(PARTITIONER, 2, positions, owned, 2))
        .containsExactly(planned(MIN, cut0, 0),
                         planned(cut0, new LongToken(0), 0),
                         planned(new LongToken(0), cut1, 1),
                         planned(cut1, MIN, 1));
    }

    @Test
    public void testRingCoverageIsChecked()
    {
        Token a = new LongToken(-10);
        Token b = new LongToken(10);
        ShardSlices.checkCoversRing(List.of(new Range<>(MIN, a), new Range<>(a, b), new Range<>(b, MIN)), PARTITIONER);
        ShardSlices.checkCoversRing(List.of(new Range<>(MIN, MIN)), PARTITIONER);

        assertRefused(List.of(), "No slice covers the ring");
        assertRefused(List.of(new Range<>(a, MIN)),
                      "The slice (-10,-9223372036854775808] should start at -9223372036854775808");
        assertRefused(List.of(new Range<>(MIN, a), new Range<>(b, MIN)),
                      "The slice (10,-9223372036854775808] should start at -10");
        assertRefused(List.of(new Range<>(MIN, b), new Range<>(b, a), new Range<>(a, MIN)),
                      "The slice (10,-10] is empty or wraps");
        assertRefused(List.of(new Range<>(MIN, a), new Range<>(a, MAX)), "should end at the end of the ring");
        // the last slice holds no token when it starts at the maximum token
        assertRefused(List.of(new Range<>(MIN, MAX), new Range<>(MAX, MIN)),
                      "The slice (9223372036854775807,-9223372036854775808] is empty or wraps");
    }

    private static void assertRefused(List<Range<Token>> slices, String message)
    {
        assertThatThrownBy(() -> ShardSlices.checkCoversRing(slices, PARTITIONER))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(message);
    }

    private static void checkCoversRing(List<ShardSlices.Planned> shards)
    {
        List<Range<Token>> slices = new ArrayList<>();
        for (ShardSlices.Planned shard : shards)
            slices.add(shard.slice());
        ShardSlices.checkCoversRing(slices, PARTITIONER);
    }

    /** As {@link DiskBoundaries}: the first position that is not below the token. */
    private static int directoryOf(List<Token> positions, Token token)
    {
        for (int i = 0; i < positions.size(); i++)
        {
            if (token.compareTo(positions.get(i)) <= 0)
                return i;
        }
        throw new AssertionError(token);
    }

    private static BigInteger width(Range<Token> range)
    {
        BigInteger width = BigInteger.ZERO;
        for (Range<Token> unwrapped : range.unwrap())
        {
            long right = unwrapped.right.equals(MIN) ? Long.MAX_VALUE : (long) unwrapped.right.getTokenValue();
            long left = (long) unwrapped.left.getTokenValue();
            width = width.add(BigInteger.valueOf(right).subtract(BigInteger.valueOf(left)));
        }
        return width;
    }

    private static List<Splitter.WeightedRange> sorted(List<Splitter.WeightedRange> ranges)
    {
        return SortedLocalRanges.forTesting(null, ranges).getRanges();
    }

    private static Splitter.WeightedRange weighted(long left, long right)
    {
        return new Splitter.WeightedRange(1.0, new Range<>(new LongToken(left), new LongToken(right)));
    }

    private static ShardSlices.Planned planned(Token left, Token right, int directory)
    {
        return new ShardSlices.Planned(new Range<>(left, right), directory);
    }
}
