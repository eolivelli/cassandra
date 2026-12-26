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

package org.apache.cassandra.index.json.engine;

import java.util.function.BooleanSupplier;

import com.google.common.base.Preconditions;

/**
 * A search for the documents that match a query.
 */
public final class SearchRequest
{
    private final QueryDescription query;
    private final TokenIntervals intervals;
    private final boolean withTombstones;
    private final boolean mayLeaveMembersOut;
    private final int maxWindowMatches;
    private final long maxVisited;
    private final BooleanSupplier stopped;

    private SearchRequest(Builder builder)
    {
        this.query = builder.query;
        this.intervals = builder.intervals;
        this.withTombstones = builder.withTombstones;
        this.mayLeaveMembersOut = builder.mayLeaveMembersOut;
        this.maxWindowMatches = builder.maxWindowMatches;
        this.maxVisited = builder.maxVisited;
        this.stopped = builder.stopped;
    }

    /**
     * @param maxWindowMatches see {@link #maxWindowMatches}
     */
    public static Builder builder(QueryDescription query, TokenIntervals intervals, int maxWindowMatches)
    {
        return new Builder(query, intervals, maxWindowMatches);
    }

    public QueryDescription query()
    {
        return query;
    }

    public TokenIntervals intervals()
    {
        return intervals;
    }

    /**
     * @return true when tombstones can match too, false (the default) when they are left out
     */
    public boolean withTombstones()
    {
        return withTombstones;
    }

    /**
     * @return true when the matches can be candidates only: a conjunction of the query may then leave out, in a
     * segment, the members for which {@link QueryDescription.And#mayBeLeftOut} is true. False (the default) when
     * nothing checks the matches of the search.
     */
    public boolean mayLeaveMembersOut()
    {
        return mayLeaveMembersOut;
    }

    /**
     * @return how many matches a window of the search holds: a window ends at the end of the token at which its matches
     * reach this number. The search holds at most twice as many at once, and more only for the matches of one token.
     */
    public int maxWindowMatches()
    {
        return maxWindowMatches;
    }

    /**
     * @return after how many documents examined the search ends, at the end of a token: it examines more by at most
     * one document per segment and the documents of one token. There is no limit by default.
     */
    public long maxVisited()
    {
        return maxVisited;
    }

    /**
     * @return asked before each window, each segment and each query on a field that the search plans, costs or opens,
     * every 64 candidates, and inside the enumeration of terms and points: the search releases what it holds and ends
     * with {@link OperationStoppedException} once it answers true. The caller answers true when the read is aborted or
     * its timeout has passed. It must be about as cheap as a volatile read, and must not throw.
     */
    public BooleanSupplier stopped()
    {
        return stopped;
    }

    public static final class Builder
    {
        private final QueryDescription query;
        private final TokenIntervals intervals;
        private final int maxWindowMatches;
        private boolean withTombstones = false;
        private boolean mayLeaveMembersOut = false;
        private long maxVisited = Long.MAX_VALUE;
        private BooleanSupplier stopped = () -> false;

        private Builder(QueryDescription query, TokenIntervals intervals, int maxWindowMatches)
        {
            Preconditions.checkArgument(maxWindowMatches > 0, "A window of %s matches", maxWindowMatches);
            this.query = Preconditions.checkNotNull(query);
            this.intervals = Preconditions.checkNotNull(intervals);
            this.maxWindowMatches = maxWindowMatches;
        }

        public Builder withTombstones()
        {
            this.withTombstones = true;
            return this;
        }

        public Builder mayLeaveMembersOut()
        {
            this.mayLeaveMembersOut = true;
            return this;
        }

        public Builder maxVisited(long maxVisited)
        {
            Preconditions.checkArgument(maxVisited > 0, "A limit of %s documents", maxVisited);
            this.maxVisited = maxVisited;
            return this;
        }

        public Builder stopped(BooleanSupplier stopped)
        {
            this.stopped = Preconditions.checkNotNull(stopped);
            return this;
        }

        public SearchRequest build()
        {
            return new SearchRequest(this);
        }
    }
}
