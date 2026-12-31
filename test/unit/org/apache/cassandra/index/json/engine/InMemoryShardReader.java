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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableMap;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongPredicate;
import java.util.function.Predicate;
import javax.annotation.Nullable;

/**
 * The reader of {@link InMemoryShardEngine}: every search looks at each document of its intervals.
 */
class InMemoryShardReader implements ShardReader
{
    private final NavigableMap<DocumentKey, DocumentDescription> documents;
    private volatile boolean closed;

    InMemoryShardReader(NavigableMap<DocumentKey, DocumentDescription> documents)
    {
        this.documents = documents;
    }

    private void checkOpen()
    {
        if (closed)
            throw new IllegalStateException("The reader is closed");
    }

    static boolean matches(QueryDescription query, DocumentDescription document)
    {
        return query.accept(new Matches(document));
    }

    @Override
    @Nullable
    public StoredDocument lookup(DocumentKey key)
    {
        checkOpen();
        DocumentDescription document = documents.get(key);
        return document == null ? null : new Document(document);
    }

    @Override
    public SearchCursor search(SearchRequest request)
    {
        checkOpen();
        return new Cursor(request);
    }

    @Override
    public long count(QueryDescription query, TokenIntervals intervals, long max, LongConsumer visited,
                      BooleanSupplier stopped)
    {
        long count = 0;
        Cursor cursor = new Cursor(SearchRequest.builder(query, intervals, 1).stopped(stopped).build());
        while (count < max && cursor.next())
            count++;
        visited.accept(cursor.visited());
        return count;
    }

    @Override
    public long findBest(QueryDescription query, QueryDescription sortable, TokenIntervals intervals, BestEntries best,
                         BooleanSupplier stopped)
    {
        if (count(QueryDescription.andNot(query, sortable), intervals, 1, documents -> {}, stopped) > 0)
            throw new IllegalArgumentException("The query matches a document that is not sortable");
        Cursor cursor = new Cursor(SearchRequest.builder(query, intervals, 1).stopped(stopped).build());
        while (cursor.next())
        {
            List<Bytes> sortKeys = new ArrayList<>();
            for (SortOrder.Field field : best.order().fields())
            {
                if (!cursor.hasValue(field.field()))
                    throw new MissingSortKeyException(field.field());
                sortKeys.add(cursor.bytesValue(field.field()));
            }
            SortPosition position = new SortPosition(sortKeys, cursor.token(), cursor.key());
            if (best.after() == null || best.order().compare(position, best.after()) > 0)
                best.add(position);
        }
        return cursor.visited();
    }

    @Override
    public void addStatistics(TextStatistics statistics, BooleanSupplier stopped)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public long findBest(QueryDescription query, TextStatistics statistics, TokenIntervals intervals, BestEntries best,
                         BooleanSupplier stopped)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public long documents()
    {
        checkOpen();
        return documents.size();
    }

    @Override
    public int segments()
    {
        checkOpen();
        return documents.isEmpty() ? 0 : 1;
    }

    @Override
    public long estimateMatches(QueryDescription query)
    {
        checkOpen();
        return query.accept(new Estimate());
    }

    /**
     * There is one segment, so this is its middle token.
     */
    @Override
    public OptionalLong medianToken(TokenIntervals intervals)
    {
        checkOpen();
        long[] tokens = documents.keySet().stream().mapToLong(DocumentKey::token).filter(intervals::contains).toArray();
        return tokens.length == 0 ? OptionalLong.empty() : OptionalLong.of(tokens[(tokens.length - 1) / 2]);
    }

    @Override
    public void close()
    {
        closed = true;
    }

    private class Document implements StoredDocument
    {
        @Nullable
        DocumentDescription current;

        private Document(@Nullable DocumentDescription current)
        {
            this.current = current;
        }

        private DocumentDescription current()
        {
            checkOpen();
            if (current == null)
                throw new IllegalStateException("There is no current document");
            return current;
        }

        @Override
        public long token()
        {
            return current().key().token();
        }

        @Override
        public Bytes key()
        {
            return current().key().key();
        }

        @Override
        public boolean isTombstone()
        {
            return current().isTombstone();
        }

        @Nullable
        private FieldValue find(FieldDescription field)
        {
            FieldValue.checkType(field, field.type().isReadable());
            for (FieldValue value : current().values())
            {
                if (value.field().equals(field))
                    return value;
            }
            return null;
        }

        private FieldValue get(FieldDescription field)
        {
            FieldValue value = find(field);
            if (value == null)
                throw new IllegalStateException("No value of " + field);
            return value;
        }

        @Override
        public boolean hasValue(FieldDescription field)
        {
            return field.equals(FieldDescription.TOKEN) || find(field) != null;
        }

        @Override
        public long longValue(FieldDescription field)
        {
            FieldValue.checkType(field, field.type().values == FieldType.Values.LONG);
            return field.equals(FieldDescription.TOKEN) ? token() : get(field).longValue();
        }

        @Override
        public Bytes bytesValue(FieldDescription field)
        {
            FieldValue.checkType(field, field.type().values == FieldType.Values.BYTES);
            return get(field).bytesValue();
        }
    }

    private class Cursor extends Document implements SearchCursor
    {
        private final SearchRequest request;
        private final Iterator<DocumentDescription> iterator = documents.values().iterator();
        /** The next document inside the intervals, null at the end. */
        @Nullable
        private DocumentDescription following;
        private long lastToken;
        private long visited;
        private boolean ended;
        private boolean cursorClosed;

        private Cursor(SearchRequest request)
        {
            super(null);
            this.request = request;
            findFollowing();
        }

        private void findFollowing()
        {
            following = null;
            while (following == null && iterator.hasNext())
            {
                DocumentDescription document = iterator.next();
                if (request.intervals().contains(document.key().token()))
                    following = document;
            }
        }

        private void checkCursorOpen()
        {
            checkOpen();
            if (cursorClosed)
                throw new IllegalStateException("The cursor is closed");
        }

        @Override
        public boolean next()
        {
            checkCursorOpen();
            current = null;
            while (!ended)
            {
                if (request.stopped().getAsBoolean())
                    throw new OperationStoppedException();
                if (following == null || visited >= request.maxVisited() && following.key().token() != lastToken)
                {
                    ended = true;
                    break;
                }
                DocumentDescription document = following;
                visited++;
                lastToken = document.key().token();
                findFollowing();
                if ((request.withTombstones() || !document.isTombstone())
                    && matches(request.query(), document))
                {
                    current = document;
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean isExhausted()
        {
            checkEnded(ended);
            return following == null;
        }

        @Override
        public long stopToken()
        {
            checkEnded(ended && following != null);
            return lastToken;
        }

        private void checkEnded(boolean condition)
        {
            checkCursorOpen();
            if (!condition)
                throw new IllegalStateException("The search is not in the state that this call needs");
        }

        @Override
        public long visited()
        {
            checkCursorOpen();
            return visited;
        }

        @Override
        public void close()
        {
            current = null;
            cursorClosed = true;
        }
    }

    /**
     * Tells whether a document matches a query.
     */
    private static class Matches implements QueryDescription.Visitor<Boolean, RuntimeException>
    {
        private final DocumentDescription document;
        /** The different values of the document that the query on a field accepts, when they are wanted. */
        @Nullable
        private final Set<Object> accepted;

        private Matches(DocumentDescription document)
        {
            this(document, null);
        }

        private Matches(DocumentDescription document, @Nullable Set<Object> accepted)
        {
            this.document = document;
            this.accepted = accepted;
        }

        /** @return true when no other value has to be looked at */
        private boolean accept(Object value)
        {
            if (accepted != null)
                accepted.add(value);
            return accepted == null;
        }

        private boolean anyValue(FieldDescription field, Predicate<FieldValue> test)
        {
            boolean found = false;
            for (FieldValue value : document.values())
            {
                if (!value.field().equals(field) || !test.test(value))
                    continue;
                found = true;
                if (accept(value))
                    break;
            }
            return found;
        }

        private boolean anyTerm(FieldDescription field, Predicate<Bytes> test)
        {
            if (field.equals(FieldDescription.KEY))
            {
                boolean found = test.test(document.key().term());
                if (found)
                    accept(document.key().term());
                return found;
            }
            if (field.type().values != FieldType.Values.TOKENS)
                return anyValue(field, value -> test.test(value.bytesValue()));

            boolean found = false;
            for (FieldValue value : document.values())
            {
                if (!value.field().equals(field))
                    continue;
                for (TextToken token : value.tokens())
                {
                    if (!test.test(token.term()))
                        continue;
                    found = true;
                    if (accept(token.term()))
                        return true;
                }
            }
            return found;
        }

        private boolean anyLong(FieldDescription field, LongPredicate test)
        {
            if (!field.equals(FieldDescription.TOKEN))
                return anyValue(field, value -> test.test(value.longValue()));
            boolean found = test.test(document.key().token());
            if (found)
                accept(document.key().token());
            return found;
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
                return (lower > 0 || lower == 0 && query.isLowerInclusive())
                       && (upper < 0 || upper == 0 && query.isUpperInclusive());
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
            return anyLong(query.field(), query.values()::contains);
        }

        @Override
        public Boolean visitLongRange(QueryDescription.LongRange query)
        {
            return anyLong(query.field(), value -> query.lower() <= value && value <= query.upper());
        }

        @Override
        public Boolean visitDoubles(QueryDescription.Doubles query)
        {
            return anyValue(query.field(), value -> query.values().contains(value.doubleValue()));
        }

        @Override
        public Boolean visitDoubleRange(QueryDescription.DoubleRange query)
        {
            return anyValue(query.field(), value -> Double.compare(query.lower(), value.doubleValue()) <= 0
                                                    && Double.compare(value.doubleValue(), query.upper()) <= 0);
        }

        @Override
        public Boolean visitPointRange(QueryDescription.PointRange query)
        {
            return anyValue(query.field(), value -> query.lower().compareTo(value.bytesValue()) <= 0
                                                    && value.bytesValue().compareTo(query.upper()) <= 0);
        }

        @Override
        public Boolean visitAnd(QueryDescription.And query)
        {
            return query.members().stream().allMatch(member -> member.accept(this));
        }

        @Override
        public Boolean visitOr(QueryDescription.Or query)
        {
            return query.members().stream().anyMatch(member -> member.accept(this));
        }

        @Override
        public Boolean visitAndNot(QueryDescription.AndNot query)
        {
            return query.included().accept(this) && !query.excluded().accept(this);
        }
    }

    /**
     * Counts the values accepted by each leaf, and takes the lowest count of a conjunction and the sum of a
     * disjunction.
     */
    private class Estimate implements QueryDescription.Visitor<Long, RuntimeException>
    {
        private long matches(QueryDescription query)
        {
            long sum = 0;
            for (DocumentDescription document : documents.values())
            {
                Set<Object> accepted = new HashSet<>();
                query.accept(new Matches(document, accepted));
                sum += accepted.size();
            }
            return Math.min(documents.size(), sum);
        }

        @Override
        public Long visitEveryDocument()
        {
            return (long) documents.size();
        }

        @Override
        public Long visitNoDocument()
        {
            return 0L;
        }

        @Override
        public Long visitTerms(QueryDescription.Terms query)
        {
            return matches(query);
        }

        @Override
        public Long visitTermRange(QueryDescription.TermRange query)
        {
            return matches(query);
        }

        @Override
        public Long visitWildcard(QueryDescription.Wildcard query)
        {
            return matches(query.range());
        }

        @Override
        public Long visitLongs(QueryDescription.Longs query)
        {
            return matches(query);
        }

        @Override
        public Long visitLongRange(QueryDescription.LongRange query)
        {
            return matches(query);
        }

        @Override
        public Long visitDoubles(QueryDescription.Doubles query)
        {
            return matches(query);
        }

        @Override
        public Long visitDoubleRange(QueryDescription.DoubleRange query)
        {
            return matches(query);
        }

        @Override
        public Long visitPointRange(QueryDescription.PointRange query)
        {
            return matches(query);
        }

        @Override
        public Long visitAnd(QueryDescription.And query)
        {
            return query.members().stream().mapToLong(member -> member.accept(this)).min().getAsLong();
        }

        @Override
        public Long visitOr(QueryDescription.Or query)
        {
            return Math.min(documents.size(), query.members().stream().mapToLong(member -> member.accept(this)).sum());
        }

        @Override
        public Long visitAndNot(QueryDescription.AndNot query)
        {
            return query.included().accept(this);
        }
    }
}
