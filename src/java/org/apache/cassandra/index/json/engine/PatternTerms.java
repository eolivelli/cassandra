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

import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.DocIdSet;

/**
 * The terms that the patterns of one read of a shard may read, over all its patterns and segments, and what these
 * found: the terms of a pattern in a segment are read once, unless their documents do not fit in the memory of the
 * read.
 * <p>
 * A member of a conjunction that may be left out has a lower limit while it runs, see {@link #limitTo}.
 */
final class PatternTerms
{
    /** About how many terms are read in the time that reading a row and matching its document takes. */
    static final int TERMS_PER_ROW = 1_000;

    private final int termsPerRow;
    private final long most;
    /** The number of terms at which the next one is refused, at most {@link #most}. */
    private long end;
    private long read;
    /** Those of {@link #found}. */
    private long bytes;
    private final Map<Key, Found> found = new HashMap<>();

    PatternTerms(long most)
    {
        this(most, TERMS_PER_ROW);
    }

    @VisibleForTesting
    PatternTerms(long most, int termsPerRow)
    {
        this.termsPerRow = termsPerRow;
        this.most = most;
        this.end = most;
    }

    /**
     * To be called before each term is read.
     *
     * @throws TooManyTermsException when the limit is reached
     */
    void next()
    {
        if (read >= end)
            throw tooMany();
        read++;
    }

    long read()
    {
        return read;
    }

    /** @return the terms that may still be read */
    long left()
    {
        return end - read;
    }

    /**
     * @return whether a member of a conjunction may be left to the matcher when the others have that many documents:
     * their rows cost at most what the terms of a whole read do
     */
    boolean maySpare(long documents)
    {
        return documents <= most / termsPerRow;
    }

    /**
     * Lowers the limit to the terms that cost as much as the rows of some documents.
     *
     * @return the previous limit, to {@link #restore}
     */
    long limitTo(long documents)
    {
        long previous = end;
        end = Math.min(end, read + documents * termsPerRow);
        return previous;
    }

    void restore(long previous)
    {
        end = previous;
    }

    TooManyTermsException tooMany()
    {
        return new TooManyTermsException(most);
    }

    @Nullable
    Found found(LeafReader segment, QueryDescription.Wildcard query)
    {
        return found.get(new Key(segment, query));
    }

    void keep(LeafReader segment, QueryDescription.Wildcard query, Found documents)
    {
        found.put(new Key(segment, query), documents);
        bytes += documents.bytes();
    }

    /**
     * Forgets what was found.
     *
     * @return the bytes that it took
     */
    long clear()
    {
        long kept = bytes;
        found.clear();
        bytes = 0;
        return kept;
    }

    /**
     * What the terms of a pattern in a segment gave.
     */
    static final class Found
    {
        /** The documents with a string that matches, null for none. */
        @Nullable
        final DocIdSet certain;
        /** Those with the beginning of a string that can match, null for none. */
        @Nullable
        final DocIdSet uncertain;
        /** The number of terms after which the enumeration was given up, -1 when it ended. */
        final long givenUpAfter;

        Found(@Nullable DocIdSet certain, @Nullable DocIdSet uncertain)
        {
            this.certain = certain;
            this.uncertain = uncertain;
            this.givenUpAfter = -1;
        }

        Found(long givenUpAfter)
        {
            this.certain = null;
            this.uncertain = null;
            this.givenUpAfter = givenUpAfter;
        }

        long bytes()
        {
            return (certain == null ? 0 : certain.ramBytesUsed()) + (uncertain == null ? 0 : uncertain.ramBytesUsed());
        }
    }

    /** A pattern in a segment, whether its uncertain documents are wanted or not. */
    private static final class Key
    {
        private final LeafReader segment;
        private final QueryDescription.Wildcard query;

        private Key(LeafReader segment, QueryDescription.Wildcard query)
        {
            this.segment = segment;
            this.query = query;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Key && segment == ((Key) other).segment
                   && query.hasTermsOf(((Key) other).query);
        }

        @Override
        public int hashCode()
        {
            return 31 * System.identityHashCode(segment) + query.hashOfTerms();
        }
    }
}
