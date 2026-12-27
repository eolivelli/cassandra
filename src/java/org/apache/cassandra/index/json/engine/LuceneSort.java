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
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;

/**
 * Finds the best entries of the segments of a shard among the documents that match a query. Inside a segment documents
 * are compared by the ordinals of their sort keys, and only those found the best at its end are read and given to the
 * {@link BestEntries}, whose bound then holds for the next segment.
 * <p>
 * A segment is read in one of two ways: a {@link TermWalk} reads the documents in about the order of the sort and ends
 * after the best ones, a scan examines every candidate of the query. A walk that finds few matches goes on as a scan.
 */
final class LuceneSort implements LuceneSearch.MatchVisitor, LuceneSearch.SegmentVisitor
{
    /** How the segments are read. */
    enum Way
    {
        /** As the estimates tell. */
        CHEAPEST,
        /** For tests: a walk, whatever it examines. */
        WALK,
        /** For tests: a walk that goes on as a scan after its first batch. */
        WALK_THEN_SCAN,
        SCAN
    }

    /** What finding the documents of a term costs, in documents examined, and those of the term after the last one. */
    private static final int TERM_COST = 32;
    private static final int NEXT_TERM_COST = 4;
    /** A walk goes on as a scan once it examined this many times its estimate. */
    private static final int MOST_ESTIMATES = 4;
    /** The documents examined in one pass of the query, at first and at most. */
    private static final int MIN_BATCH = 32;
    private static final int MAX_BATCH = 4096;
    /** The documents without a sort key looked for between two questions to the stop signal, a power of two. */
    private static final int DOCUMENTS_BETWEEN_CHECKS = 4096;
    /** The documents scanned between two readings of the bound, a power of two. */
    private static final int DOCUMENTS_BETWEEN_BOUNDS = 1024;

    /** The bytes of an entry of a segment beside its ordinals and those of its key: its objects and its slot. */
    private static final long ENTRY_BYTES = 112;
    /** The entries read between two questions to the stop signal, a power of two. */
    private static final int ENTRIES_BETWEEN_CHECKS = 64;

    /**
     * A document of the segment.
     */
    private static final class Entry
    {
        private final int[] ordinals;
        private final long token;
        private final Bytes key;

        private Entry(int[] ordinals, long token, Bytes key)
        {
            this.ordinals = ordinals;
            this.token = token;
            this.key = key;
        }

        private long bytes()
        {
            return ENTRY_BYTES + (long) Integer.BYTES * ordinals.length + key.length();
        }
    }

    /**
     * A position in terms of the segment: for each sort key its ordinal, or the one it would have.
     */
    private final class Bound
    {
        private final int[] ordinals;
        /** Whether the segment has the sort key; otherwise the ordinal is that of a higher one. */
        private final boolean[] present;
        private final SortPosition position;

        private Bound(SortPosition position) throws IOException
        {
            this.position = position;
            this.ordinals = new int[sortKeys.length];
            this.present = new boolean[sortKeys.length];
            for (int i = 0; i < sortKeys.length; i++)
            {
                int ordinal = sortKeys[i].lookupTerm(LuceneDocuments.ref(position.sortKeys().get(i)));
                present[i] = ordinal >= 0;
                ordinals[i] = ordinal >= 0 ? ordinal : -ordinal - 1;
            }
        }

        /**
         * @return the order of a sort key of the segment and that of the position
         */
        private int compareSortKey(int i, int ordinal)
        {
            if (ordinal == ordinals[i] && present[i])
                return 0;
            // a sort key that the segment does not have is just below the ordinal it would have
            return ordinal >= ordinals[i] == descending[i] ? -1 : 1;
        }

        /**
         * @return whether every document of the segment is before the position, or every one after it, by the first
         * sort key alone
         */
        private boolean isOutside(boolean documentsBefore)
        {
            return !present[0] && ordinals[0] == (documentsBefore == descending[0] ? 0 : sortKeys[0].getValueCount());
        }
    }

    private final BestEntries best;
    private final LuceneSearch.Memory memory;
    private final List<SortOrder.Field> fields;
    private final boolean[] descending;
    private final Way way;

    // the segment being read
    private LuceneSearch.SegmentRead segment;
    private LuceneShardReader.LeafValues values;
    private LuceneShardReader.Tokens tokens;
    /** Null for a field that no document of the segment has. */
    private final SortedDocValues[] sortKeys;
    private boolean hasSortKeys;
    @Nullable
    private Bound after;
    @Nullable
    private Bound bound;
    private FirstEntries<Entry> entries;
    /** The walk that was given up, whose documents a scan leaves out. */
    @Nullable
    private TermWalk walked;
    private int scanned;

    // the document that was last asked for
    private final int[] current;
    /** The field of the order that it does not have. */
    @Nullable
    private FieldDescription missing;

    /**
     * @param memory with the stop signal of the read. The entries are not charged to it: they have their own limit
     */
    LuceneSort(BestEntries best, LuceneSearch.Memory memory)
    {
        this(best, memory, Way.CHEAPEST);
    }

    LuceneSort(BestEntries best, LuceneSearch.Memory memory, Way way)
    {
        this.way = way;
        this.best = best;
        this.memory = memory;
        this.fields = best.order().fields();
        this.descending = new boolean[fields.size()];
        for (int i = 0; i < descending.length; i++)
            descending[i] = fields.get(i).isDescending();
        this.sortKeys = new SortedDocValues[fields.size()];
        this.current = new int[fields.size()];
    }

    @Override
    public void visit(LuceneSearch.SegmentRead segment) throws IOException
    {
        this.segment = segment;
        if (!start())
            return;
        TermWalk walk = chooseWalk();
        if (walk == null || !walk.run())
        {
            walked = walk;
            readFromTheStart();
            segment.scan(this);
        }
        end();
    }

    /**
     * Doc values are read forwards only.
     */
    private boolean readFromTheStart() throws IOException
    {
        values = new LuceneShardReader.LeafValues(segment.reader);
        tokens = new LuceneShardReader.Tokens(segment.reader);
        boolean complete = true;
        for (int i = 0; i < sortKeys.length; i++)
        {
            sortKeys[i] = segment.reader.getSortedDocValues(fields.get(i).field().name());
            complete &= sortKeys[i] != null;
        }
        return complete;
    }

    /**
     * @return false when no document of the segment can be one of the best
     */
    private boolean start() throws IOException
    {
        walked = null;
        entries = new FirstEntries<>(this::compare, Entry::bytes, best.maxEntries(), best.maxBytes());
        after = null;
        bound = null;
        // otherwise no document of the segment can be sorted, and one that matches is an error
        hasSortKeys = readFromTheStart();
        if (!hasSortKeys)
            return true;
        if (best.after() != null)
        {
            after = new Bound(best.after());
            if (after.isOutside(true))
                return false;
        }
        readBound();
        return bound == null || !bound.isOutside(false);
    }

    private void readBound() throws IOException
    {
        SortPosition position = best.bound();
        if (position != null && (bound == null || bound.position != position))
            bound = new Bound(position);
    }

    /**
     * @return null to scan the segment
     */
    @Nullable
    private TermWalk chooseWalk() throws IOException
    {
        if (way == Way.SCAN)
            return null;
        long documents = 0;
        for (int i = 0; i < segment.ranges.length; i += 2)
            documents += segment.ranges[i + 1] - segment.ranges[i];
        for (int i = 0; i < sortKeys.length; i++)
        {
            if (sortKeys[i] == null || segment.stoppable.terms(fields.get(i).field().name()) == null)
                return null;
        }
        double all = segment.reader.maxDoc();
        TermWalk walk = new TermWalk(Math.min(all, segment.plan().cost()) * (documents / all));
        return way == Way.CHEAPEST && walk.cost(0, 1) >= walk.matches ? null : walk;
    }

    @Override
    public boolean isWanted(int document) throws IOException
    {
        return isWanted(document, null);
    }

    /**
     * @param walk that reads the document, which must be in its group; null in a scan
     */
    private boolean isWanted(int document, @Nullable TermWalk walk) throws IOException
    {
        if ((++scanned & (DOCUMENTS_BETWEEN_BOUNDS - 1)) == 0 && hasSortKeys)
            readBound();
        Entry last = entries.bound();
        for (int i = 0; i < sortKeys.length; i++)
        {
            if (sortKeys[i] == null || !sortKeys[i].advanceExact(document))
            {
                missing = fields.get(i).field();
                return true;
            }
            current[i] = sortKeys[i].ordValue();
            if (i == 0 && isOutsideByFirstSortKey(last) || walk != null && !walk.isInGroup(i, current[i]))
                return false;
        }
        missing = null;
        if (walked != null && walked.hasRead(document))
            return false;
        return (after == null || compareTo(document, after) > 0)
               && (bound == null || compareTo(document, bound) < 0)
               && (last == null || compareTo(document, last) < 0);
    }

    private boolean isOutsideByFirstSortKey(@Nullable Entry last)
    {
        return after != null && after.compareSortKey(0, current[0]) < 0
               || bound != null && bound.compareSortKey(0, current[0]) > 0
               || last != null && compareOrdinals(0, current[0], last.ordinals[0]) > 0;
    }

    @Override
    public void match(int document) throws IOException
    {
        if (missing != null)
            throw new IllegalStateException("A document to sort has no value of " + missing);
        entries.add(new Entry(current.clone(), tokens.token(document), values.binary(LuceneDocuments.KEY, document)));
    }

    /**
     * Gives the best entries of the segment to those of the search.
     */
    private void end() throws IOException
    {
        if (entries.firstEvicted() != null)
            best.cutAt(position(entries.firstEvicted()));
        int read = 0;
        for (Entry entry : entries.sorted())
        {
            if ((++read & (ENTRIES_BETWEEN_CHECKS - 1)) == 0)
                memory.check();
            if (!best.add(position(entry)))
                return;
        }
    }

    private SortPosition position(Entry entry) throws IOException
    {
        Bytes[] keys = new Bytes[sortKeys.length];
        for (int i = 0; i < keys.length; i++)
            keys[i] = LuceneShardReader.LeafValues.copy(sortKeys[i].lookupOrd(entry.ordinals[i]));
        return new SortPosition(Arrays.asList(keys), entry.token, entry.key);
    }

    private int compareOrdinals(int field, int one, int other)
    {
        return descending[field] ? Integer.compare(other, one) : Integer.compare(one, other);
    }

    private int compareOrdinals(int[] ones, int[] others)
    {
        for (int i = 0; i < ones.length; i++)
        {
            if (ones[i] != others[i])
                return compareOrdinals(i, ones[i], others[i]);
        }
        return 0;
    }

    private int compare(Entry one, Entry other)
    {
        int order = compareOrdinals(one.ordinals, other.ordinals);
        if (order == 0)
            order = Long.compare(one.token, other.token);
        return order != 0 ? order : one.key.compareTo(other.key);
    }

    private int compareTo(int document, Entry entry) throws IOException
    {
        int order = compareOrdinals(current, entry.ordinals);
        return order != 0 ? order : compareTo(document, entry.token, entry.key);
    }

    private int compareTo(int document, Bound position) throws IOException
    {
        for (int i = 0; i < current.length; i++)
        {
            int order = position.compareSortKey(i, current[i]);
            if (order != 0)
                return order;
        }
        return compareTo(document, position.position.token(), position.position.key());
    }

    private int compareTo(int document, long token, Bytes key) throws IOException
    {
        int order = Long.compare(tokens.token(document), token);
        return order != 0 ? order : values.binary(LuceneDocuments.KEY, document).compareTo(key);
    }

    private enum Step
    {
        /** There can be better documents further. */
        CONTINUE,
        /** Every document further is after the bound. */
        COMPLETE,
        /** The walk examined much more than its estimate. */
        GIVEN_UP
    }

    /**
     * Reads the documents of the segment by their terms of the first sort key, in its order: the documents of a term
     * are in the order of their tokens. The documents of a term that has many are read by their terms of the next sort
     * key when that examines fewer. The query is verified on batches of them, each in the order of the segment.
     */
    private final class TermWalk
    {
        /** The documents of the segment that are expected to match, which a scan examines. */
        private final double matches;
        private final SortedDocValues[] dictionaries = new SortedDocValues[fields.size()];
        private final TermsEnum[] terms = new TermsEnum[fields.size()];
        /** Whether the terms are enumerated in the order of the walk, each with the next ordinal. */
        private final boolean[] enumerated = new boolean[fields.size()];

        /**
         * Where the walk is: the ordinals of the terms being read, up to that of {@link #level}, and the first
         * document of the last one that is not in a batch yet.
         */
        private final int[] ordinals = new int[fields.size()];
        private int level;
        private int nextDocument;
        private final boolean allHaveSortKeys;
        /** The part of the documents of the segment that the groups being read have, up to that of each sort key. */
        private final double[] shares = new double[fields.size()];

        private int[] batch = new int[MIN_BATCH];
        private int batched;
        /** The documents examined, and what finding them cost, in documents examined. */
        private long examined;
        private double mostExamined;
        /** The first batch builds the sets of documents of the query, as a scan does. */
        private long documentsNotKept = -1;
        @Nullable
        private PostingsEnum postings;

        /** The segment must have terms of every sort key. */
        private TermWalk(double matches) throws IOException
        {
            this.matches = matches;
            boolean allHaveSortKeys = true;
            for (int i = 0; i < terms.length; i++)
            {
                dictionaries[i] = sortKeys[i];
                Terms fieldTerms = segment.stoppable.terms(fields.get(i).field().name());
                allHaveSortKeys &= fieldTerms.getDocCount() == segment.reader.maxDoc();
                terms[i] = fieldTerms.iterator();
                enumerated[i] = !descending[i] && fieldTerms.size() == sortKeys[i].getValueCount();
            }
            this.allHaveSortKeys = allHaveSortKeys;
        }

        /**
         * With {@code n} entries wanted and a query that matches a part {@code d} of the documents, about
         * {@code n / d} documents are examined, more by the part of them that the group has. They are read by their
         * terms, and a term that has many is read whole or by the terms of the next sort key.
         *
         * @param share the part of the documents of the segment that a group has
         * @return what finding the entries wanted in the group by the terms of a sort key costs, in documents examined,
         * when the values of the sort keys and the matches are spread evenly
         */
        private double cost(int field, double share)
        {
            double all = segment.reader.maxDoc();
            double documents = best.maxEntries() * all / (matches * share);
            double documentsPerTerm = documentsPerTerm(field);
            if (field == fields.size() - 1 || documentsPerTerm <= MIN_BATCH)
                return documents * (1 + termCost(field) / documentsPerTerm);
            double groupCost = Math.min(documentsPerTerm, cost(field + 1, share * documentsPerTerm / all));
            return Math.max(1, documents / documentsPerTerm) * (termCost(field) + groupCost);
        }

        private int termCost(int field)
        {
            return enumerated[field] ? NEXT_TERM_COST : TERM_COST;
        }

        private double documentsPerTerm(int field)
        {
            return (double) segment.reader.maxDoc() / sortKeys[field].getValueCount();
        }

        /**
         * @return false when the documents that it did not read have to be scanned
         */
        private boolean run() throws IOException
        {
            mostExamined = MOST_ESTIMATES * Math.max(MIN_BATCH, cost(0, 1));
            Step step = readTerms(0, after != null);
            if (step == Step.GIVEN_UP)
                return false;
            examineBatch();
            if (step == Step.CONTINUE && !allHaveSortKeys)
                examineOthers();
            return true;
        }

        /**
         * After the last term, examines the documents that lack a sort key, none of which can match.
         */
        private void examineOthers() throws IOException
        {
            SortedDocValues[] keys = new SortedDocValues[fields.size()];
            for (int i = 0; i < keys.length; i++)
                keys[i] = segment.reader.getSortedDocValues(fields.get(i).field().name());
            for (int i = 0; i < segment.ranges.length; i += 2)
            {
                for (int document = segment.ranges[i]; document < segment.ranges[i + 1]; document++)
                {
                    if ((document & (DOCUMENTS_BETWEEN_CHECKS - 1)) == 0)
                        memory.check();
                    boolean hasAll = true;
                    for (int j = 0; j < keys.length && hasAll; j++)
                        hasAll = keys[j].advanceExact(document);
                    if (hasAll)
                        continue;
                    if (batched == batch.length)
                        examineBatch();
                    batch[batched++] = document;
                }
            }
            examineBatch();
        }

        /**
         * @return whether the walk read the document that was last asked for, or left it out
         */
        private boolean hasRead(int document)
        {
            for (int i = 0; i <= level; i++)
            {
                if (current[i] != ordinals[i])
                    return compareOrdinals(i, current[i], ordinals[i]) < 0;
            }
            return document < nextDocument;
        }

        /**
         * Reads the terms of a sort key, for the documents that have the current terms of the previous ones.
         *
         * @param fromStart whether these are the sort keys of the position where the search starts
         */
        private Step readTerms(int field, boolean fromStart) throws IOException
        {
            int values = dictionaries[field].getValueCount();
            int ordinal = descending[field] ? values - 1 : 0;
            if (fromStart)
                ordinal = after.ordinals[field] - (descending[field] && !after.present[field] ? 1 : 0);
            boolean isAtPrevious = false;
            for (; ordinal >= 0 && ordinal < values; ordinal += descending[field] ? -1 : 1)
            {
                moveTo(field, ordinal);
                if (isAfterBound())
                    return Step.COMPLETE;
                examined += isAtPrevious ? NEXT_TERM_COST : TERM_COST;
                if (isAtPrevious)
                    terms[field].next();
                // removed documents can have left a term without documents
                else if (!terms[field].seekExact(dictionaries[field].lookupOrd(ordinal)))
                    continue;
                isAtPrevious = enumerated[field];
                boolean isStart = fromStart && after.present[field] && ordinal == after.ordinals[field];
                Step step = readTerm(field, isStart);
                if (step != Step.CONTINUE)
                    return step;
            }
            moveTo(field, ordinal);
            return Step.CONTINUE;
        }

        private void moveTo(int field, int ordinal)
        {
            level = field;
            ordinals[field] = ordinal;
            nextDocument = 0;
        }

        /**
         * Reads the documents of the current term: all of them, or those that the terms of the next sort key give
         * first. When a scan of the segment costs less than both, the walk is given up.
         */
        private Step readTerm(int field, boolean isStart) throws IOException
        {
            int group = field == fields.size() - 1 ? 0 : terms[field].docFreq();
            if (group <= MIN_BATCH)
                return readDocuments(field, isStart);
            shares[field] = (field == 0 ? 1 : shares[field - 1]) * group / segment.reader.maxDoc();
            if (way != Way.CHEAPEST)
                return readGroup(field, isStart);
            double walkCost = Math.min(cost(field + 1, shares[field]), costToBound(field + 1, isStart));
            if (Math.min(group, walkCost) >= matches)
                return examineBatch() == Step.COMPLETE ? Step.COMPLETE : Step.GIVEN_UP;
            // the values can be spread unevenly: this group was not in the estimate of the walk
            double most = group <= walkCost ? group : MOST_ESTIMATES * walkCost;
            mostExamined = Math.max(mostExamined, Math.min(matches, examined + most));
            return group <= walkCost ? readDocuments(field, isStart) : readGroup(field, isStart);
        }

        /**
         * @param field the sort key after that of the current term
         * @return what reading its terms up to the entries found costs at most, when these have the current terms
         */
        private double costToBound(int field, boolean isStart)
        {
            int values = dictionaries[field].getValueCount();
            int first = isStart ? after.ordinals[field] : descending[field] ? values - 1 : 0;
            int most = values;
            if (bound != null && compareTo(bound) == 0)
                most = Math.min(most, Math.abs(bound.ordinals[field] - first) + 1);
            Entry last = entries.bound();
            if (last != null && compareTo(last) == 0)
                most = Math.min(most, Math.abs(last.ordinals[field] - first) + 1);
            return most * (termCost(field) + documentsPerTerm(field));
        }

        /**
         * A batch holds documents of one group: those of others are found by the same terms and left out.
         */
        private Step readGroup(int field, boolean isStart) throws IOException
        {
            Step step = examineBatch();
            if (step == Step.CONTINUE)
                step = readTerms(field + 1, isStart);
            return step == Step.CONTINUE ? examineBatch() : step;
        }

        private Step readDocuments(int field, boolean isStart) throws IOException
        {
            postings = terms[field].postings(postings, PostingsEnum.NONE);
            boolean isLast = field == fields.size() - 1;
            int first = isStart && isLast ? tokens.firstDocument(after.position.token(), 0) : 0;
            int document = -1;
            for (int i = 0; i < segment.ranges.length; i += 2)
            {
                int from = Math.max(first, segment.ranges[i]);
                if (document < from)
                    document = postings.advance(from);
                for (; document < segment.ranges[i + 1]; document = postings.nextDoc())
                {
                    if (batched == batch.length)
                    {
                        nextDocument = document;
                        Step step = examineBatch();
                        if (step != Step.CONTINUE)
                            return step;
                        if (isAfterBound() || isLast && isTokenAfterBound(document))
                            return Step.COMPLETE;
                    }
                    batch[batched++] = document;
                }
                if (document == DocIdSetIterator.NO_MORE_DOCS)
                    break;
            }
            nextDocument = DocIdSetIterator.NO_MORE_DOCS;
            return Step.CONTINUE;
        }

        /**
         * @return whether the documents of the current terms, and all the next ones, are after the bound
         */
        private boolean isAfterBound()
        {
            return bound != null && compareTo(bound) > 0 || entries.bound() != null && compareTo(entries.bound()) > 0;
        }

        private boolean isTokenAfterBound(int document) throws IOException
        {
            long token = tokens.token(document);
            Entry last = entries.bound();
            return bound != null && compareTo(bound) == 0 && token > bound.position.token()
                   || last != null && compareTo(last) == 0 && token > last.token;
        }

        private int compareTo(Bound position)
        {
            int order = 0;
            for (int i = 0; i <= level && order == 0; i++)
                order = position.compareSortKey(i, ordinals[i]);
            return order;
        }

        private int compareTo(Entry entry)
        {
            int order = 0;
            for (int i = 0; i <= level && order == 0; i++)
                order = compareOrdinals(i, ordinals[i], entry.ordinals[i]);
            return order;
        }

        private Step examineBatch() throws IOException
        {
            if (batched == 0)
                return Step.CONTINUE;
            Arrays.sort(batch, 0, batched);
            readFromTheStart();
            SegmentMatcher matcher = null;
            try
            {
                for (int i = 0; i < batched; i++)
                {
                    int document = batch[i];
                    if (!segment.visit(document) || !isWanted(document, this))
                        continue;
                    if (matcher == null)
                        matcher = segment.plan().open(batched);
                    if (matcher.check(document) == document && !LuceneSearch.isTombstone(values, document))
                        match(document);
                }
            }
            finally
            {
                if (matcher != null)
                    matcher.release();
            }
            // the sets that did not fit in the memory of the read are built again for each batch
            if (documentsNotKept >= 0)
                examined += memory.documentsNotKept() - documentsNotKept;
            documentsNotKept = memory.documentsNotKept();
            examined += batched;
            batched = 0;
            if (batch.length < MAX_BATCH)
                batch = new int[2 * batch.length];
            readBound();
            return way == Way.WALK_THEN_SCAN || way == Way.CHEAPEST && examined > mostExamined ? Step.GIVEN_UP
                                                                                               : Step.CONTINUE;
        }

        /**
         * @return whether an ordinal is that of the current term, for a sort key before the last one being read
         */
        private boolean isInGroup(int field, int ordinal)
        {
            return field >= level || ordinal == ordinals[field];
        }
    }
}
