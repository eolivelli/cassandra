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

package org.apache.cassandra.index.json.builds;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;

import static org.assertj.core.api.Assertions.assertThat;

public class UnbuiltRangesTest
{
    private static TokenIntervals intervals(long... bounds)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (int i = 0; i < bounds.length; i += 2)
            intervals.add(new TokenIntervals.Interval(bounds[i], bounds[i + 1]));
        return TokenIntervals.of(intervals);
    }

    @Test
    public void testTokensOfRanges()
    {
        assertThat(UnbuiltRanges.tokensOf(List.of())).isEqualTo(TokenIntervals.NONE);
        Token minimum = Murmur3Partitioner.instance.getMinimumToken();
        assertThat(UnbuiltRanges.tokensOf(List.of(new Range<>(minimum, minimum)))).isEqualTo(TokenIntervals.ALL);
        // a range excludes its left token and includes its right one
        assertThat(UnbuiltRanges.tokensOf(List.of(range(9, 20), range(5, 10), range(30, 31))))
        .isEqualTo(intervals(6, 20, 31, 31));
        assertThat(UnbuiltRanges.tokensOf(List.of(range(9, 5))))
        .isEqualTo(intervals(Long.MIN_VALUE, 5, 10, Long.MAX_VALUE));
    }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(new LongToken(left), new LongToken(right));
    }

    /** Else nothing but the refused queries shows a stream that failed and that nothing builds. */
    @Test
    public void testRefusedTokensAreLoggedOnce()
    {
        UnbuiltRanges ranges = new UnbuiltRanges("ks.t");
        assertThat(ranges.tokens().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertThat(messages(() -> {
            ranges.set(intervals(0, 10, 20, 30), TokenIntervals.NONE);
            ranges.set(intervals(0, 10), TokenIntervals.NONE);
        })).containsExactly("The JSON index of ks.t lacks rows of 2 token ranges and refuses their queries until " +
                            "they are built: if no build does it, nodetool rebuild_index is needed");
        assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(0, 10));
        assertThat(ranges.tokens().incomplete()).isEqualTo(TokenIntervals.NONE);
        assertThat(messages(() -> {
            ranges.set(TokenIntervals.NONE, TokenIntervals.NONE);
            ranges.set(TokenIntervals.NONE, TokenIntervals.NONE);
        })).containsExactly("The JSON index of ks.t refuses no token range any more");
    }

    /** Else nothing but the warnings of the clients shows a small repair or import that failed. */
    @Test
    public void testIncompleteTokensAreLoggedOnce()
    {
        UnbuiltRanges ranges = new UnbuiltRanges("ks.t");
        assertThat(messages(() -> {
            ranges.set(TokenIntervals.NONE, intervals(0, 10, 20, 30));
            ranges.set(TokenIntervals.NONE, intervals(0, 30));
        })).containsExactly("The answers of the JSON index of ks.t can miss rows of 2 token ranges, received by a " +
                            "repair or an import, until they are built");
        assertThat(ranges.tokens().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertThat(ranges.tokens().incomplete()).isEqualTo(intervals(0, 30));
        assertThat(messages(() -> {
            ranges.set(TokenIntervals.NONE, TokenIntervals.NONE);
            ranges.set(TokenIntervals.NONE, TokenIntervals.NONE);
        })).containsExactly("The answers of the JSON index of ks.t miss no row of a repair or an import any " +
                            "more");
    }

    /** A token that is not indexed for one cause is refused, whatever it is for another. */
    @Test
    public void testTokensOfBothParts()
    {
        UnbuiltRanges ranges = new UnbuiltRanges("ks.t");
        ranges.set(intervals(5, 20), intervals(0, 10, 30, 40));
        assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(5, 20));
        assertThat(ranges.tokens().incomplete()).isEqualTo(intervals(0, 4, 30, 40));
    }

    /** The lock of a queue is held then: nothing is logged. */
    @Test
    public void testSlicesOfShardsThatDroppedWrites()
    {
        UnbuiltRanges ranges = new UnbuiltRanges("ks.t");
        assertThat(messages(() -> {
            ranges.setLossy(range(0, 10), true);
            ranges.setLossy(range(0, 10), true);
            assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(1, 10));
            ranges.setLossy(range(20, 30), true);
        })).isEmpty();
        assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(1, 10, 21, 30));
        ranges.set(intervals(5, 15), TokenIntervals.NONE);
        assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(1, 15, 21, 30));
        assertThat(ranges.unbuilt().notIndexed()).isEqualTo(intervals(5, 15));
        // received rows outside the slices stay apart
        ranges.set(intervals(5, 15), intervals(40, 50));
        assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(1, 15, 21, 30));
        assertThat(ranges.tokens().incomplete()).isEqualTo(intervals(40, 50));
        ranges.set(intervals(5, 15), TokenIntervals.NONE);
        ranges.setLossy(range(0, 10), false);
        assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(5, 15, 21, 30));
        ranges.set(TokenIntervals.NONE, TokenIntervals.NONE);
        assertThat(ranges.tokens().notIndexed()).isEqualTo(intervals(21, 30));
        ranges.setLossy(range(20, 30), false);
        assertThat(ranges.tokens().notIndexed()).isEqualTo(TokenIntervals.NONE);
    }

    private static List<String> messages(Runnable changes)
    {
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger logger = (Logger) LoggerFactory.getLogger(UnbuiltRanges.class);
        logger.addAppender(log);
        try
        {
            changes.run();
        }
        finally
        {
            logger.detachAppender(log);
        }
        assertThat(log.list).allMatch(event -> event.getLevel() == Level.INFO);
        return log.list.stream().map(ILoggingEvent::getFormattedMessage).collect(Collectors.toList());
    }
}
