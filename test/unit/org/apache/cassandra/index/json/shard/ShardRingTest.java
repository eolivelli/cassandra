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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ShardRingTest
{
    private static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    private static final Token MIN = PARTITIONER.getMinimumToken();

    @Test
    public void testRouteByToken()
    {
        List<Range<Token>> slices = new ArrayList<>(List.of(new Range<>(MIN, token(-100)),
                                                            new Range<>(token(-100), token(0)),
                                                            new Range<>(token(0), token(100)),
                                                            new Range<>(token(100), MIN)));
        Collections.shuffle(slices);
        ShardRing<Range<Token>> ring = new ShardRing<>(slices, slice -> slice, PARTITIONER);
        assertThat(ring.shards()).extracting(slice -> slice.left)
                                 .containsExactly(MIN, token(-100), token(0), token(100));

        for (long value : new long[]{ Long.MIN_VALUE + 1, -101, -100, -99, -1, 0, 1, 99, 100, 101, Long.MAX_VALUE })
        {
            Range<Token> slice = ring.route(token(value));
            assertThat(slice.contains(token(value))).describedAs("%d in %s", value, slice).isTrue();
        }
        // as Range.contains says
        assertThat(ring.route(MIN)).isEqualTo(ring.shards().get(3));
        assertThat(ring.route(MIN).contains(MIN)).isTrue();
    }

    @Test
    public void testOneShard()
    {
        ShardRing<String> ring = new ShardRing<>(List.of("all"), shard -> new Range<>(MIN, MIN), PARTITIONER);
        assertThat(ring.route(token(Long.MAX_VALUE))).isEqualTo("all");
        assertThat(ring.route(token(Long.MIN_VALUE + 1))).isEqualTo("all");
        assertThat(ring.route(MIN)).isEqualTo("all");
    }

    @Test
    public void testSlicesMustCoverTheRing()
    {
        assertThatThrownBy(() -> new ShardRing<>(List.of(new Range<>(MIN, token(0)), new Range<>(token(1), MIN)),
                                                 slice -> slice, PARTITIONER))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("should start at 0");
    }

    private static Token token(long value)
    {
        return new LongToken(value);
    }
}
