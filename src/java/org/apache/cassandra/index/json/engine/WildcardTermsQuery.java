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

import org.apache.lucene.index.FilteredTermsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.util.AttributeSource;
import org.apache.lucene.util.BytesRef;

/**
 * The terms of a {@link QueryDescription.Wildcard}: those that it accepts among all the terms of its range, which are
 * read one after the other.
 */
final class WildcardTermsQuery extends MultiTermQuery
{
    private final QueryDescription.Wildcard wildcard;
    private final TermsBetweenQuery range;

    /**
     * @param range the terms among which the accepted ones are
     */
    WildcardTermsQuery(QueryDescription.Wildcard wildcard, TermsBetweenQuery range)
    {
        super(range.getField(), CONSTANT_SCORE_BLENDED_REWRITE);
        this.wildcard = wildcard;
        this.range = range;
    }

    TermsBetweenQuery range()
    {
        return range;
    }

    @Override
    protected TermsEnum getTermsEnum(Terms terms, AttributeSource attributes) throws IOException
    {
        return new FilteredTermsEnum(range.getTermsEnum(terms, attributes), false)
        {
            @Override
            protected AcceptStatus accept(BytesRef term)
            {
                return wildcard.accepts(term.bytes, term.offset, term.length) ? AcceptStatus.YES : AcceptStatus.NO;
            }
        };
    }

    @Override
    public void visit(QueryVisitor visitor)
    {
        if (visitor.acceptField(getField()))
            visitor.visitLeaf(this);
    }

    @Override
    public String toString(String field)
    {
        return wildcard.toString();
    }

    @Override
    public boolean equals(Object other)
    {
        return super.equals(other) && wildcard.equals(((WildcardTermsQuery) other).wildcard);
    }

    @Override
    public int hashCode()
    {
        return 31 * super.hashCode() + wildcard.hashCode();
    }
}
