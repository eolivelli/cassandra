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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.DocIdSetBuilder;

/**
 * The documents of a {@link QueryDescription.Wildcard} in a segment: those of the terms that it accepts among all the
 * terms of its range, which are read one after the other and counted by the {@link PatternTerms} of the read.
 * <p>
 * Its cost before it is opened is that of the whole range, more than its documents when the pattern accepts few terms.
 */
final class WildcardPlan extends SegmentMatcher.Plan
{
    private final QueryDescription.Wildcard query;
    private final LeafReader segment;
    private final SegmentMatcher.Tracker tracker;
    private final PatternTerms patterns;
    private long cost = -1;
    private boolean dropped;

    WildcardPlan(QueryDescription.Wildcard query, LeafReader segment, SegmentMatcher.Tracker tracker)
    {
        this.query = query;
        this.segment = segment;
        this.tracker = tracker;
        this.patterns = tracker.patterns();
        tracker.charged(SegmentMatcher.LEAF_PLAN_BYTES);
    }

    @Override
    long cost() throws IOException
    {
        if (cost < 0)
        {
            tracker.check();
            cost = CountedTermsQuery.countRange(segment, LuceneQueries.between(query.range()), null);
        }
        return cost;
    }

    @Override
    SegmentMatcher open(long leadCost) throws IOException
    {
        tracker.check();
        PatternTerms.Found found = patterns.found(segment, query);
        boolean isKept = found != null && found.givenUpAfter < 0;
        if (!isKept)
        {
            // the end would be reached again
            if (found != null && patterns.left() <= found.givenUpAfter)
                throw patterns.tooMany();
            found = read();
            isKept = tracker.fits(found.bytes());
            if (isKept)
            {
                patterns.keep(segment, query, found);
                tracker.charged(found.bytes());
            }
        }
        List<DocIdSetIterator> documents = new ArrayList<>(2);
        add(documents, found.certain);
        if (!query.isCertain())
            add(documents, found.uncertain);
        return SegmentMatcher.ofDocuments(documents, isKept ? 0 : found.bytes(), tracker);
    }

    private static void add(List<DocIdSetIterator> documents, @Nullable DocIdSet set) throws IOException
    {
        DocIdSetIterator iterator = set == null ? null : set.iterator();
        if (iterator != null)
            documents.add(iterator);
    }

    private PatternTerms.Found read() throws IOException
    {
        long left = patterns.left();
        try
        {
            return readTerms();
        }
        catch (TooManyTermsException e)
        {
            patterns.keep(segment, query, new PatternTerms.Found(left));
            throw e;
        }
    }

    private PatternTerms.Found readTerms() throws IOException
    {
        Terms terms = segment.terms(query.field().name());
        if (terms == null)
            return new PatternTerms.Found(null, null);
        WildcardPattern.Steps steps = new WildcardPattern.Steps(tracker.stopped());
        TermsEnum range = LuceneQueries.between(query.range()).getTermsEnum(terms);
        DocIdSetBuilder certain = null;
        DocIdSetBuilder uncertain = null;
        PostingsEnum postings = null;
        for (BytesRef term = range.next(); term != null; term = range.next())
        {
            patterns.next();
            if (!query.accepts(term.bytes, term.offset, term.length, steps))
                continue;
            postings = range.postings(postings, PostingsEnum.NONE);
            if (query.isDecided(term.bytes, term.offset, term.length, steps))
            {
                if (certain == null)
                    certain = new DocIdSetBuilder(segment.maxDoc(), terms);
                certain.add(postings);
            }
            else
            {
                if (uncertain == null)
                    uncertain = new DocIdSetBuilder(segment.maxDoc(), terms);
                uncertain.add(postings);
            }
        }
        return new PatternTerms.Found(certain == null ? null : certain.build(),
                                      uncertain == null ? null : uncertain.build());
    }

    @Override
    void drop()
    {
        if (!dropped)
        {
            dropped = true;
            tracker.charged(-SegmentMatcher.LEAF_PLAN_BYTES);
        }
    }
}
