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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.read.UnbuiltTokens;

/**
 * The tokens for which the shards of a table may lack rows that the table has, or is about to have, kept ready for the
 * reads: they report them as not indexed, or as incomplete when few rows are missing.
 * <p>
 * Tokens are here before the table has the rows, and leave once the readers of the shards show them. A read that takes
 * the tokens before it acquires its readers so never misses a row without reporting it. Thread-safe.
 */
public final class UnbuiltRanges
{
    private static final Logger logger = LoggerFactory.getLogger(UnbuiltRanges.class);

    private final String table;
    /** Of the last {@link #set}. Guarded by this. */
    private UnbuiltTokens unbuilt = UnbuiltTokens.NONE;
    /** The slices of the shards that dropped writes. Guarded by this. */
    private final Set<Range<Token>> lossy = new HashSet<>();
    /** Both of these. Written with this held. */
    private volatile UnbuiltTokens tokens = UnbuiltTokens.NONE;

    /**
     * @param table for the log
     */
    public UnbuiltRanges(String table)
    {
        this.table = table;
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

    /**
     * Logs when the first tokens of a kind come and when the last ones go. Without the lock, which a write can wait
     * for.
     *
     * @param notIndexed for which rows may be missing
     * @param ofFew for which few rows may be missing; they may have tokens of the others
     */
    public void set(TokenIntervals notIndexed, TokenIntervals ofFew)
    {
        boolean refused;
        boolean missed;
        TokenIntervals incomplete;
        synchronized (this)
        {
            refused = !unbuilt.notIndexed().intervals().isEmpty();
            missed = !unbuilt.incomplete().intervals().isEmpty();
            unbuilt = new UnbuiltTokens(notIndexed, ofFew);
            updateTokens();
            incomplete = unbuilt.incomplete();
        }
        if (notIndexed.intervals().isEmpty() == refused)
            logger.info(refused ? "The JSON index of {} refuses no token range any more"
                                : "The JSON index of {} lacks rows of {} token ranges and refuses their queries " +
                                  "until they are built: if no build does it, nodetool rebuild_index is needed",
                        table, notIndexed.intervals().size());
        if (incomplete.intervals().isEmpty() == missed)
            logger.info(missed ? "The answers of the JSON index of {} miss no row of a repair or an import any more"
                               : "The answers of the JSON index of {} can miss rows of {} token ranges, received by " +
                                 "a repair or an import, until they are built",
                        table, incomplete.intervals().size());
    }

    /** @return what {@link #set} was given last, without the slices of the shards that dropped writes */
    public synchronized UnbuiltTokens unbuilt()
    {
        return unbuilt;
    }

    /**
     * The tokens of the slice of a shard are not indexed from now on, or no more for this reason. Neither logs nor
     * waits, as the lock of a queue is held.
     *
     * @param isLossy whether the shard misses writes that it dropped
     */
    public synchronized void setLossy(Range<Token> slice, boolean isLossy)
    {
        if (isLossy ? lossy.add(slice) : lossy.remove(slice))
            updateTokens();
    }

    /** Guarded by this. */
    private void updateTokens()
    {
        tokens = lossy.isEmpty() ? unbuilt
                                 : new UnbuiltTokens(TokenIntervals.union(unbuilt.notIndexed(), tokensOf(lossy)),
                                                     unbuilt.incomplete());
    }

    /** @return the tokens to report now */
    public UnbuiltTokens tokens()
    {
        return tokens;
    }
}
