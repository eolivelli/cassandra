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

package org.apache.cassandra.index.json.document;

import java.util.function.Predicate;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.QueryDescription;

/**
 * Whether the description of a document matches the description of a query, as the javadoc of
 * {@link QueryDescription} defines it: on the values of the fields of one document, without an index.
 */
final class DescriptionMatcher implements QueryDescription.Visitor<Boolean, RuntimeException>
{
    private final DocumentDescription document;

    private DescriptionMatcher(DocumentDescription document)
    {
        this.document = document;
    }

    static boolean matches(QueryDescription query, DocumentDescription document)
    {
        return query.accept(new DescriptionMatcher(document));
    }

    /**
     * @return whether the document has a value of the field
     */
    static boolean has(DocumentDescription document, FieldDescription field)
    {
        for (FieldValue value : document.values())
        {
            if (value.field().equals(field))
                return true;
        }
        return false;
    }

    private boolean any(FieldDescription field, Predicate<FieldValue> test)
    {
        for (FieldValue value : document.values())
        {
            if (value.field().equals(field) && test.test(value))
                return true;
        }
        return false;
    }

    private boolean anyTerm(FieldDescription field, Predicate<Bytes> test)
    {
        if (field.equals(FieldDescription.KEY))
            return test.test(document.key().term());
        return any(field, value -> test.test(value.bytesValue()));
    }

    @Override
    public Boolean visitEveryDocument()
    {
        return true;
    }

    @Override
    public Boolean visitNoDocument()
    {
        return false;
    }

    @Override
    public Boolean visitTerms(QueryDescription.Terms query)
    {
        return anyTerm(query.field(), query.values()::contains);
    }

    @Override
    public Boolean visitTermRange(QueryDescription.TermRange query)
    {
        return anyTerm(query.field(), term -> {
            int lower = query.lower() == null ? 1 : term.compareTo(query.lower());
            int upper = query.upper() == null ? -1 : term.compareTo(query.upper());
            return (lower > 0 || (lower == 0 && query.isLowerInclusive()))
                   && (upper < 0 || (upper == 0 && query.isUpperInclusive()));
        });
    }

    @Override
    public Boolean visitWildcard(QueryDescription.Wildcard query)
    {
        return anyTerm(query.field(), term -> query.accepts(term.array(), 0, term.length()));
    }

    @Override
    public Boolean visitLongs(QueryDescription.Longs query)
    {
        return any(query.field(), value -> query.values().contains(value.longValue()));
    }

    @Override
    public Boolean visitLongRange(QueryDescription.LongRange query)
    {
        return any(query.field(), value -> query.lower() <= value.longValue() && value.longValue() <= query.upper());
    }

    @Override
    public Boolean visitDoubles(QueryDescription.Doubles query)
    {
        return any(query.field(), value -> query.values().contains(value.doubleValue()));
    }

    @Override
    public Boolean visitDoubleRange(QueryDescription.DoubleRange query)
    {
        return any(query.field(), value -> Double.compare(query.lower(), value.doubleValue()) <= 0
                                           && Double.compare(value.doubleValue(), query.upper()) <= 0);
    }

    @Override
    public Boolean visitPointRange(QueryDescription.PointRange query)
    {
        return any(query.field(), value -> query.lower().compareTo(value.bytesValue()) <= 0
                                           && value.bytesValue().compareTo(query.upper()) <= 0);
    }

    @Override
    public Boolean visitAnd(QueryDescription.And query)
    {
        for (QueryDescription member : query.members())
        {
            if (!member.accept(this))
                return false;
        }
        return true;
    }

    @Override
    public Boolean visitOr(QueryDescription.Or query)
    {
        for (QueryDescription member : query.members())
        {
            if (member.accept(this))
                return true;
        }
        return false;
    }

    @Override
    public Boolean visitAndNot(QueryDescription.AndNot query)
    {
        return query.included().accept(this) && !query.excluded().accept(this);
    }
}
