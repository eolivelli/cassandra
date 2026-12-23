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
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.lucene.index.FilteredTermsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.util.AttributeSource;
import org.apache.lucene.util.BytesRef;

/**
 * The terms of a field between two bounds, enumerated from the lower one until the upper one. Lucene's
 * {@code TermRangeQuery} builds an automaton of its bounds, which refuses bounds of about 1,000 bytes or more.
 */
final class TermsBetweenQuery extends MultiTermQuery
{
    @Nullable
    private final BytesRef lower;
    private final boolean includesLower;
    @Nullable
    private final BytesRef upper;
    private final boolean includesUpper;

    /**
     * @param lower the lowest term, or null for none
     * @param upper the highest term, or null for none
     */
    TermsBetweenQuery(String field, @Nullable BytesRef lower, boolean includesLower, @Nullable BytesRef upper,
                      boolean includesUpper)
    {
        super(field, CONSTANT_SCORE_BLENDED_REWRITE);
        this.lower = lower;
        this.includesLower = includesLower;
        this.upper = upper;
        this.includesUpper = includesUpper;
    }

    @Nullable
    BytesRef getLowerTerm()
    {
        return lower;
    }

    @Nullable
    BytesRef getUpperTerm()
    {
        return upper;
    }

    boolean includesLower()
    {
        return includesLower;
    }

    boolean includesUpper()
    {
        return includesUpper;
    }

    @Override
    protected TermsEnum getTermsEnum(Terms terms, AttributeSource attributes) throws IOException
    {
        if (lower != null && upper != null)
        {
            int order = lower.compareTo(upper);
            if (order > 0 || order == 0 && !(includesLower && includesUpper))
                return TermsEnum.EMPTY;
        }
        TermsEnum all = terms.iterator();
        return lower == null && upper == null ? all : new Between(all);
    }

    private final class Between extends FilteredTermsEnum
    {
        private Between(TermsEnum all)
        {
            super(all, lower != null);
            if (lower != null)
                setInitialSeekTerm(lower);
        }

        @Override
        protected AcceptStatus accept(BytesRef term)
        {
            if (!includesLower && lower != null && term.bytesEquals(lower))
                return AcceptStatus.NO;
            if (upper != null)
            {
                int order = term.compareTo(upper);
                if (order > 0 || order == 0 && !includesUpper)
                    return AcceptStatus.END;
            }
            return AcceptStatus.YES;
        }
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
        return (getField().equals(field) ? "" : getField() + ':') + (includesLower ? '[' : '{')
               + (lower == null ? "*" : lower.toString()) + " TO " + (upper == null ? "*" : upper.toString())
               + (includesUpper ? ']' : '}');
    }

    @Override
    public boolean equals(Object other)
    {
        if (!super.equals(other))
            return false;
        TermsBetweenQuery range = (TermsBetweenQuery) other;
        return includesLower == range.includesLower && includesUpper == range.includesUpper
               && Objects.equals(lower, range.lower) && Objects.equals(upper, range.upper);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(super.hashCode(), lower, includesLower, upper, includesUpper);
    }
}
