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
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;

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
    /** Written with this held. */
    private volatile TokenIntervals tokens = TokenIntervals.NONE;
    /** Written with this held. */
    private volatile TokenIntervals incomplete = TokenIntervals.NONE;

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
     * @param notIndexed for which rows may be missing
     * @param incomplete for which few rows may be missing; they may have tokens of the others
     */
    public synchronized void set(TokenIntervals notIndexed, TokenIntervals incomplete)
    {
        boolean refused = !tokens.intervals().isEmpty();
        boolean missed = !this.incomplete.intervals().isEmpty();
        tokens = notIndexed;
        this.incomplete = incomplete;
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
