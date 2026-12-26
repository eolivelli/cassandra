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

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SortedDocValues;

/**
 * Finds the best entries of the segments of a shard among the documents that match a query. Inside a segment documents
 * are compared by the ordinals of their sort keys, and only those found the best at its end are read and given to the
 * {@link BestEntries}, whose bound then holds for the next segment.
 */
final class LuceneSort implements LuceneSearch.MatchVisitor
{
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
         * @return the order of a sort key of the document being read and that of the position
         */
        private int compareSortKey(int i)
        {
            if (current[i] == ordinals[i] && present[i])
                return 0;
            // a sort key that the segment does not have is just below the ordinal it would have
            return current[i] >= ordinals[i] == descending[i] ? -1 : 1;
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

    // the segment being read
    private LuceneShardReader.LeafValues values;
    private LuceneShardReader.Tokens tokens;
    /** Null for a field that no document of the segment has. */
    private final SortedDocValues[] sortKeys;
    @Nullable
    private Bound after;
    @Nullable
    private Bound bound;
    private FirstEntries<Entry> entries;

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
    public boolean start(LeafReader segment, LuceneShardReader.LeafValues values) throws IOException
    {
        this.values = values;
        tokens = new LuceneShardReader.Tokens(segment);
        entries = new FirstEntries<>(this::compare, Entry::bytes, best.maxEntries(), best.maxBytes());
        after = null;
        bound = null;
        boolean complete = true;
        for (int i = 0; i < sortKeys.length; i++)
        {
            sortKeys[i] = segment.getSortedDocValues(fields.get(i).field().name());
            complete &= sortKeys[i] != null;
        }
        // then no document of the segment can be sorted, and one that matches is an error
        if (!complete)
            return true;
        if (best.after() != null)
        {
            after = new Bound(best.after());
            if (after.isOutside(true))
                return false;
        }
        SortPosition bestBound = best.bound();
        if (bestBound != null)
        {
            bound = new Bound(bestBound);
            if (bound.isOutside(false))
                return false;
        }
        return true;
    }

    @Override
    public boolean isWanted(int document) throws IOException
    {
        Entry last = entries.bound();
        for (int i = 0; i < sortKeys.length; i++)
        {
            if (sortKeys[i] == null || !sortKeys[i].advanceExact(document))
            {
                missing = fields.get(i).field();
                return true;
            }
            current[i] = sortKeys[i].ordValue();
            if (i == 0 && isOutsideByFirstSortKey(last))
                return false;
        }
        missing = null;
        return (after == null || compareTo(document, after) > 0)
               && (bound == null || compareTo(document, bound) < 0)
               && (last == null || compareTo(document, last) < 0);
    }

    private boolean isOutsideByFirstSortKey(@Nullable Entry last)
    {
        return after != null && after.compareSortKey(0) < 0
               || bound != null && bound.compareSortKey(0) > 0
               || last != null && compareOrdinals(0, current[0], last.ordinals[0]) > 0;
    }

    @Override
    public void match(int document) throws IOException
    {
        if (missing != null)
            throw new IllegalStateException("A document to sort has no value of " + missing);
        entries.add(new Entry(current.clone(), tokens.token(document), values.binary(LuceneDocuments.KEY, document)));
    }

    @Override
    public void end() throws IOException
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
            int order = position.compareSortKey(i);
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
}
