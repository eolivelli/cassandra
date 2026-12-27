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
import java.util.Map;

import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;

public class UnbuiltRangesTest extends CQLTester
{
    private SSTableReader sstable(int... keys) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        for (int key : keys)
            execute("INSERT INTO %s (k, v) VALUES (?, 0)", key);
        flush();
        return getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
    }

    private static List<Token> ring(long... tokens)
    {
        List<Token> ring = new ArrayList<>();
        for (long token : tokens)
            ring.add(new LongToken(token));
        return ring;
    }

    private static TokenIntervals intervals(long... bounds)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (int i = 0; i < bounds.length; i += 2)
            intervals.add(new TokenIntervals.Interval(bounds[i], bounds[i + 1]));
        return TokenIntervals.of(intervals);
    }

    @Test
    public void testPartsOfTheRingWithAKey() throws Throwable
    {
        SSTableReader sstable = sstable(1, 2, 3);
        List<Long> tokens = new ArrayList<>();
        try (KeyIterator keys = sstable.keyIterator())
        {
            while (keys.hasNext())
                tokens.add(keys.next().getToken().getLongValue());
        }
        long a = tokens.get(0);
        long b = tokens.get(1);
        long c = tokens.get(2);
        assertThat(UnbuiltRanges.tokensOf(sstable, List.of())).isEqualTo(TokenIntervals.ALL);
        assertThat(UnbuiltRanges.tokensOf(sstable, ring(a - 10))).isEqualTo(intervals(a - 9, Long.MAX_VALUE));
        assertThat(UnbuiltRanges.tokensOf(sstable, ring(c + 10))).isEqualTo(intervals(Long.MIN_VALUE, c + 10));
        // a part excludes its left token and includes its right one
        assertThat(UnbuiltRanges.tokensOf(sstable, ring(a - 1, a, b - 2, b - 1, b + 1, b + 2, c - 1, c, c + 1)))
        .isEqualTo(intervals(a, a, b, b + 1, c, c));
        // two keys in a part
        assertThat(UnbuiltRanges.tokensOf(sstable, ring(a - 1, b + 1, c - 1)))
        .isEqualTo(intervals(a, b + 1, c, Long.MAX_VALUE));
    }

    @Test
    public void testTokensOfTwoSSTables() throws Throwable
    {
        Descriptor one = sstable(1).descriptor;
        Descriptor other = sstable(1).descriptor;
        UnbuiltRanges ranges = new UnbuiltRanges("ks.t");
        assertThat(ranges.tokens()).isEqualTo(TokenIntervals.NONE);
        ranges.add(Map.of(one, intervals(0, 10, 20, 30)));
        ranges.add(Map.of(other, intervals(5, 15)));
        assertThat(ranges.tokens()).isEqualTo(intervals(0, 15, 20, 30));
        ranges.remove(List.of(one));
        assertThat(ranges.tokens()).isEqualTo(intervals(5, 15));
        ranges.remove(List.of(one, other));
        assertThat(ranges.tokens()).isEqualTo(TokenIntervals.NONE);

        // the two kinds do not mix
        ranges.add(Map.of(one, intervals(0, 10)));
        ranges.addIncomplete(Map.of(other, intervals(5, 15)));
        assertThat(ranges.tokens()).isEqualTo(intervals(0, 10));
        assertThat(ranges.incomplete()).isEqualTo(intervals(5, 15));
        ranges.remove(List.of(other));
        assertThat(ranges.tokens()).isEqualTo(intervals(0, 10));
        assertThat(ranges.incomplete()).isEqualTo(TokenIntervals.NONE);
        ranges.remove(List.of(one));
        assertThat(ranges.tokens()).isEqualTo(TokenIntervals.NONE);
    }

    /** Else nothing but the warnings of the clients shows a repair that failed and that nothing builds. */
    @Test
    public void testIncompleteTokensAreLoggedOnce() throws Throwable
    {
        Descriptor one = sstable(1).descriptor;
        Descriptor other = sstable(1).descriptor;
        UnbuiltRanges ranges = new UnbuiltRanges("ks.t");
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger logger = (Logger) LoggerFactory.getLogger(UnbuiltRanges.class);
        logger.addAppender(log);
        try
        {
            ranges.addIncomplete(Map.of(one, intervals(0, 10, 20, 30)));
            ranges.addIncomplete(Map.of(other, intervals(5, 15)));
            ranges.remove(List.of(one));
            assertThat(log.list).extracting(ILoggingEvent::getFormattedMessage)
                                .containsExactly("The answers of the JSON index of ks.t can miss rows of 2 token " +
                                                 "ranges, those of a repair, until they are built");
            ranges.remove(List.of(other));
            ranges.remove(List.of(one, other));
            assertThat(log.list).hasSize(2)
                                .allMatch(event -> event.getLevel() == Level.INFO)
                                .last().extracting(ILoggingEvent::getFormattedMessage)
                                .isEqualTo("The answers of the JSON index of ks.t miss no row of a repair any more");
        }
        finally
        {
            logger.detachAppender(log);
        }
    }
}
