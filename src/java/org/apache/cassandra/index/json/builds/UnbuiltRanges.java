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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;

/**
 * The tokens for which the shards of a table may lack rows that the table has, or is about to have, by the sstable that
 * brings the rows. The reads report them as not indexed, or as incomplete when the sstable brings few rows.
 * <p>
 * An sstable is added before the table has it, and removed once the readers of the shards show its rows. A read that
 * takes the tokens before it acquires its readers so never misses a row without reporting it.
 */
public final class UnbuiltRanges
{
    private static final Logger logger = LoggerFactory.getLogger(UnbuiltRanges.class);

    private final String table;
    /** Guarded by this. */
    private final Map<Descriptor, TokenIntervals> bySSTable = new HashMap<>();
    /** The same for the sstables of few rows. Guarded by this. */
    private final Map<Descriptor, TokenIntervals> incompleteBySSTable = new HashMap<>();
    /** The tokens of all the sstables but those of few rows. Written with this held. */
    private volatile TokenIntervals tokens = TokenIntervals.NONE;
    /** Those of the sstables of few rows. Written with this held. */
    private volatile TokenIntervals incomplete = TokenIntervals.NONE;

    /**
     * @param table for the log
     */
    public UnbuiltRanges(String table)
    {
        this.table = table;
    }

    /**
     * @return the parts of the ring that hold a key of the sstable, whole: the ranges that nodes exchange end at the
     * tokens of the ring
     * @param ring the tokens of the ring in ascending order
     */
    public static TokenIntervals tokensOf(SSTableReader sstable, List<Token> ring)
    {
        List<TokenIntervals.Interval> parts = new ArrayList<>();
        DecoratedKey key = sstable.getFirst();
        while (key != null)
        {
            int next = Collections.binarySearch(ring, key.getToken());
            if (next < 0)
                next = -next - 1;
            // a key has a token above the minimum one, and a part excludes its left token
            long first = next == 0 ? Long.MIN_VALUE : ring.get(next - 1).getLongValue() + 1;
            if (next == ring.size())
            {
                parts.add(new TokenIntervals.Interval(first, Long.MAX_VALUE));
                break;
            }
            Token last = ring.get(next);
            parts.add(new TokenIntervals.Interval(first, last.getLongValue()));
            key = sstable.firstKeyBeyond(last.maxKeyBound());
        }
        return TokenIntervals.of(parts);
    }

    /**
     * @return the tokens in these ranges
     */
    public static TokenIntervals tokensOf(Collection<Range<Token>> ranges)
    {
        List<TokenIntervals.Interval> parts = new ArrayList<>();
        for (Range<Token> range : Range.normalize(ranges))
        {
            // a range excludes its left token, and the minimum one ends the ring
            long first = range.left.isMinimum() ? Long.MIN_VALUE : range.left.getLongValue() + 1;
            parts.add(new TokenIntervals.Interval(first, range.right.isMinimum() ? Long.MAX_VALUE
                                                                                 : range.right.getLongValue()));
        }
        return parts.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(parts);
    }

    public synchronized void add(Map<Descriptor, TokenIntervals> sstables)
    {
        bySSTable.putAll(sstables);
        tokens = union(bySSTable);
        logger.info("The JSON index of {} refuses {} token ranges until the rows of {} sstables received are built",
                    table, tokens.intervals().size(), bySSTable.size());
    }

    /**
     * @param sstables which bring few rows
     */
    public synchronized void addIncomplete(Map<Descriptor, TokenIntervals> sstables)
    {
        boolean isFirst = incompleteBySSTable.isEmpty();
        incompleteBySSTable.putAll(sstables);
        incomplete = union(incompleteBySSTable);
        if (isFirst && !incompleteBySSTable.isEmpty())
            logger.info("The answers of the JSON index of {} can miss rows of {} token ranges, those of a repair, " +
                        "until they are built", table, incomplete.intervals().size());
    }

    /**
     * @param sstables of which some may not be here
     */
    public synchronized void remove(Collection<Descriptor> sstables)
    {
        if (incompleteBySSTable.keySet().removeAll(sstables))
        {
            incomplete = union(incompleteBySSTable);
            if (incompleteBySSTable.isEmpty())
                logger.info("The answers of the JSON index of {} miss no row of a repair any more", table);
        }
        if (!bySSTable.keySet().removeAll(sstables))
            return;
        tokens = union(bySSTable);
        if (bySSTable.isEmpty())
            logger.info("The JSON index of {} refuses no token range any more", table);
    }

    private static TokenIntervals union(Map<Descriptor, TokenIntervals> bySSTable)
    {
        List<TokenIntervals.Interval> all = new ArrayList<>();
        for (TokenIntervals intervals : bySSTable.values())
            all.addAll(intervals.intervals());
        return all.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(all);
    }

    /** @return the tokens to report as not indexed */
    public TokenIntervals tokens()
    {
        return tokens;
    }

    /** @return the tokens to report as incomplete, of which {@link #tokens} may have some too */
    public TokenIntervals incomplete()
    {
        return incomplete;
    }
}
