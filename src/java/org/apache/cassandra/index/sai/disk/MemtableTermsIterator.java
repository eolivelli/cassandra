/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.disk;

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;

import com.google.common.base.Preconditions;

import org.apache.cassandra.index.sai.memory.RowMapping;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Iterator over a token range bounded segment of a Memtable index. Used to flush Memtable index segments to disk.
 */
public class MemtableTermsIterator implements TermsIterator
{
    private final ByteBuffer minTerm;
    private final ByteBuffer maxTerm;
    private final Iterator<Pair<ByteComparable.Preencoded, List<RowMapping.RowIdWithFrequency>>> iterator;
    private final boolean expandOrdinals;

    private Pair<ByteComparable.Preencoded, List<RowMapping.RowIdWithFrequency>> current;

    private int maxSSTableRowId = -1;
    private int minSSTableRowId = Integer.MAX_VALUE;

    public MemtableTermsIterator(ByteBuffer minTerm,
                                 ByteBuffer maxTerm,
                                 Iterator<Pair<ByteComparable.Preencoded, List<RowMapping.RowIdWithFrequency>>> iterator)
    {
        this(minTerm, maxTerm, iterator, false);
    }

    /**
     * @param expandOrdinals when true, entries carrying element ordinals ({@link RowMapping.RowIdWithOrdinals},
     *        nested-data stage N3.2) are expanded into one posting per (rowId, ordinal) pair — repeated row ids
     *        with ascending ordinals — and the returned posting lists implement
     *        {@link PostingListWithOrdinals}, so the flush can write ordinal-bearing postings.
     */
    public MemtableTermsIterator(ByteBuffer minTerm,
                                 ByteBuffer maxTerm,
                                 Iterator<Pair<ByteComparable.Preencoded, List<RowMapping.RowIdWithFrequency>>> iterator,
                                 boolean expandOrdinals)
    {
        Preconditions.checkArgument(iterator != null);
        this.minTerm = minTerm;
        this.maxTerm = maxTerm;
        this.iterator = iterator;
        this.expandOrdinals = expandOrdinals;
    }

    @Override
    public ByteBuffer getMinTerm()
    {
        return minTerm;
    }

    @Override
    public ByteBuffer getMaxTerm()
    {
        return maxTerm;
    }

    @Override
    public void close() {}

    @Override
    public PostingList postings()
    {
        var list = current.right;

        assert list.size() > 0;

        final int minSegmentRowID = list.get(0).rowId;
        final int maxSegmentRowID = list.get(list.size() - 1).rowId;

        // Because we are working with postings from the memtable, there is only one segment, so segment row ids
        // and sstable row ids are the same.
        minSSTableRowId = Math.min(minSSTableRowId, minSegmentRowID);
        maxSSTableRowId = Math.max(maxSSTableRowId, maxSegmentRowID);

        var it = list.iterator();

        if (!expandOrdinals)
        {
            return new PostingList()
            {
                int frequency;

                @Override
                public int nextPosting()
                {
                    if (!it.hasNext())
                    {
                        return END_OF_STREAM;
                    }

                    var rowIdWithFrequency = it.next();
                    frequency = rowIdWithFrequency.frequency;
                    return rowIdWithFrequency.rowId;
                }

                @Override
                public int size()
                {
                    return list.size();
                }

                @Override
                public int frequency()
                {
                    return frequency;
                }

                @Override
                public int advance(int targetRowID)
                {
                    throw new UnsupportedOperationException();
                }
            };
        }

        // Ordinal expansion (nested-data stage N3.2): one posting per (rowId, elementOrdinal) pair, repeated
        // row ids with ascending ordinals within each row. Entries without ordinals (defensive; should not
        // happen for ordinal-carrying indexes) contribute a single posting with ordinal 0.
        int expanded = 0;
        for (RowMapping.RowIdWithFrequency entry : list)
            expanded += entry instanceof RowMapping.RowIdWithOrdinals ? ((RowMapping.RowIdWithOrdinals) entry).ordinals.length : 1;
        int size = expanded;

        return new PostingListWithOrdinals()
        {
            RowMapping.RowIdWithFrequency entry;
            int ordinalIdx;
            int ordinal;

            @Override
            public int nextPosting()
            {
                if (entry instanceof RowMapping.RowIdWithOrdinals)
                {
                    int[] ordinals = ((RowMapping.RowIdWithOrdinals) entry).ordinals;
                    if (ordinalIdx < ordinals.length)
                    {
                        ordinal = ordinals[ordinalIdx++];
                        return entry.rowId;
                    }
                }

                if (!it.hasNext())
                    return END_OF_STREAM;

                entry = it.next();
                if (entry instanceof RowMapping.RowIdWithOrdinals)
                {
                    ordinal = ((RowMapping.RowIdWithOrdinals) entry).ordinals[0];
                    ordinalIdx = 1;
                }
                else
                {
                    ordinal = 0;
                    ordinalIdx = 0;
                }
                return entry.rowId;
            }

            @Override
            public int size()
            {
                return size;
            }

            @Override
            public int frequency()
            {
                return entry == null ? 1 : Math.max(1, entry.frequency);
            }

            @Override
            public int elementOrdinal()
            {
                return ordinal;
            }

            @Override
            public int advance(int targetRowID)
            {
                throw new UnsupportedOperationException();
            }
        };
    }

    @Override
    public boolean hasNext()
    {
        return iterator.hasNext();
    }

    @Override
    public ByteComparable next()
    {
        current = iterator.next();
        return current.left;
    }

    public long getMaxSSTableRowId()
    {
        return maxSSTableRowId;
    }

    public long getMinSSTableRowId()
    {
        return minSSTableRowId;
    }
}
