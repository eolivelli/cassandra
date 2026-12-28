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

package org.apache.cassandra.index.json.journal;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The record of a transaction written in parts, and the parts read back. A record whose payload would pass
 * {@link JournalFormat#MAX_PART_BYTES} is written as records of the same type and transaction, numbered from 0, one
 * after the other with nothing between them, each holding its other fields and a part of its lists, the elements of the
 * first list before those of the second; all but the last say that more follow, and none is empty. A gap, or an added
 * sstable, too large for a part continues from the last element of a part to the first element of the next one, which
 * has the same target, or the same sstable and report: their ranges are joined. A transaction never holds two gaps of
 * one target, nor two added sstables of one id, so these are the only elements that a reader joins.
 * <p>
 * A checkpoint holds an open transaction in parts as one item per part, in the same order and with the same sequence.
 * The transaction holds only once its last part is read: parts without their last one are a torn tail, unless one of
 * them already breaks a rule, which is checked as each part arrives. The reader holds the parts of one transaction
 * until then, which the state holds anyway once they are merged.
 */
public final class TransactionParts
{
    private final List<JournalRecord.TransactionRecord> parts = new ArrayList<>();
    /** Whether the parts held have an element of the second list. */
    private boolean isSecondStarted;
    /** The targets of the gaps, or the ids of the added sstables, of the parts held. */
    private final Set<Object> identities = new HashSet<>();
    /** The last gap or added sstable of the last part held, which the first one of the next part may continue. */
    @Nullable
    private Object lastRanged;

    /**
     * @return the parts of the record to write, in order: the record alone when it fits in one
     * @throws IllegalArgumentException when one element without ranges to share out does not fit in a part, which the
     * rules of the writer exclude
     */
    public static List<JournalRecord.TransactionRecord> split(JournalRecord.TransactionRecord record)
    {
        return RecordSerializer.split(record, JournalFormat.MAX_PART_BYTES);
    }

    /**
     * Adds the next part read, after checking that it continues the parts before it, so that parts that cannot merge
     * are damage whether their last part was written or not.
     *
     * @return the whole transaction when the part is its last one, else {@code null}
     * @throws MalformedRecordException when the part does not continue the parts before it, which are kept
     */
    @Nullable
    JournalRecord.TransactionRecord add(JournalRecord.TransactionRecord part) throws MalformedRecordException
    {
        if (!parts.isEmpty())
        {
            JournalRecord.TransactionRecord first = parts.get(0);
            if (part.type() != first.type() || !part.transaction().equals(first.transaction()))
                throw new MalformedRecordException("A " + part.type() + " of transaction " + part.transaction()
                                                   + " between the parts of the " + first.type() + " of transaction "
                                                   + first.transaction());
        }
        if (part.part() != parts.size())
            throw new MalformedRecordException("Part " + part.part() + " of transaction " + part.transaction()
                                               + " where part "
                                               + parts.size() + " is expected");
        if (part.isWhole())
            return part;
        if (part.isEmpty())
            throw new MalformedRecordException("Part " + part.part() + " of transaction " + part.transaction()
                                               + " is empty");
        check(part);
        parts.add(part);
        if (part.hasMore())
            return null;
        JournalRecord.TransactionRecord whole = merge(parts);
        parts.clear();
        isSecondStarted = false;
        identities.clear();
        lastRanged = null;
        return whole;
    }

    /**
     * Checks the rules that make the parts merge: the other fields of the first part, no element of the first list
     * after one of the second, and no gap target or added sstable id twice, except the first element of a part that
     * continues the last one of the part before with the same identity, and for an added sstable the same known sstable
     * and report.
     */
    private void check(JournalRecord.TransactionRecord part) throws MalformedRecordException
    {
        List<?> first;
        List<?> second;
        switch (part.type())
        {
            case FLUSH:
            {
                JournalRecord.Flush flush = (JournalRecord.Flush) part;
                if (!parts.isEmpty())
                    same(((JournalRecord.Flush) parts.get(0)).epoch(), flush.epoch(), "epoch");
                first = flush.sstables();
                second = flush.gaps();
                checkOrder(first, second);
                checkRanged(GAP, flush.gaps());
                break;
            }
            case ADD:
            {
                JournalRecord.Add add = (JournalRecord.Add) part;
                if (!parts.isEmpty())
                    same(((JournalRecord.Add) parts.get(0)).cause(), add.cause(), "cause");
                first = add.sstables();
                second = add.notIndexed();
                checkOrder(first, second);
                checkRanged(ADDED, add.sstables());
                break;
            }
            case REPLACE:
            {
                JournalRecord.Replace replace = (JournalRecord.Replace) part;
                first = replace.inputs();
                second = replace.outputs();
                checkOrder(first, second);
                break;
            }
            case DROP:
            {
                JournalRecord.Drop drop = (JournalRecord.Drop) part;
                first = drop.ids();
                second = drop.entries();
                checkOrder(first, second);
                break;
            }
            default:
                throw new AssertionError(part.type());
        }
        isSecondStarted |= !second.isEmpty();
    }

    private void checkOrder(List<?> first, List<?> second) throws MalformedRecordException
    {
        if (isSecondStarted && !first.isEmpty())
            throw new MalformedRecordException("An element of the first list of a transaction after one of the second");
    }

    private <T> void checkRanged(Ranged<T> ranged, List<T> elements) throws MalformedRecordException
    {
        @SuppressWarnings("unchecked")
        T previous = (T) lastRanged;
        for (int i = 0; i < elements.size(); i++)
        {
            T value = elements.get(i);
            Object identity = ranged.identity(value);
            if (i == 0 && previous != null && ranged.identity(previous).equals(identity))
                ranged.checkSame(previous, value);
            else if (!identities.add(identity))
                throw new MalformedRecordException("Two elements of " + identity + " in the parts of a transaction");
        }
        lastRanged = elements.isEmpty() ? null : elements.get(elements.size() - 1);
    }

    boolean isEmpty()
    {
        return parts.isEmpty();
    }

    int size()
    {
        return parts.size();
    }

    /**
     * @return the transaction whose parts are held; {@code null} when none is
     */
    @Nullable
    TimeUUID transaction()
    {
        return parts.isEmpty() ? null : parts.get(0).transaction();
    }

    /**
     * @return the transaction of parts that {@link #check} accepted
     */
    private static JournalRecord.TransactionRecord merge(List<JournalRecord.TransactionRecord> parts)
    {
        JournalRecord.TransactionRecord first = parts.get(0);
        switch (first.type())
        {
            case FLUSH:
            {
                long epoch = ((JournalRecord.Flush) first).epoch();
                Lists<KnownSSTable, Gap> lists = new Lists<>();
                Joiner<Gap> gaps = new Joiner<>(GAP);
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Flush flush = (JournalRecord.Flush) part;
                    lists.count(flush.sstables(), flush.gaps());
                }
                lists.allocate();
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Flush flush = (JournalRecord.Flush) part;
                    lists.first.addAll(flush.sstables());
                    gaps.add(flush.gaps(), lists.second);
                }
                gaps.end(lists.second);
                return new JournalRecord.Flush(first.transaction(), epoch, lists.first, lists.second);
            }
            case ADD:
            {
                CodedValue<PendingEntry.Cause> cause = ((JournalRecord.Add) first).cause();
                Lists<AddedSSTable, Range<Token>> lists = new Lists<>();
                Joiner<AddedSSTable> added = new Joiner<>(ADDED);
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Add add = (JournalRecord.Add) part;
                    lists.count(add.sstables(), add.notIndexed());
                }
                lists.allocate();
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Add add = (JournalRecord.Add) part;
                    added.add(add.sstables(), lists.first);
                    lists.second.addAll(add.notIndexed());
                }
                added.end(lists.first);
                return new JournalRecord.Add(first.transaction(), cause, lists.first, lists.second);
            }
            case REPLACE:
            {
                Lists<SSTableId, KnownSSTable> lists = new Lists<>();
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Replace replace = (JournalRecord.Replace) part;
                    lists.count(replace.inputs(), replace.outputs());
                }
                lists.allocate();
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Replace replace = (JournalRecord.Replace) part;
                    lists.first.addAll(replace.inputs());
                    lists.second.addAll(replace.outputs());
                }
                return new JournalRecord.Replace(first.transaction(), lists.first, lists.second);
            }
            case DROP:
            {
                Lists<SSTableId, PendingEntry> lists = new Lists<>();
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Drop drop = (JournalRecord.Drop) part;
                    lists.count(drop.ids(), drop.entries());
                }
                lists.allocate();
                for (JournalRecord.TransactionRecord part : parts)
                {
                    JournalRecord.Drop drop = (JournalRecord.Drop) part;
                    lists.first.addAll(drop.ids());
                    lists.second.addAll(drop.entries());
                }
                return new JournalRecord.Drop(first.transaction(), lists.first, lists.second);
            }
            default:
                throw new AssertionError(first.type());
        }
    }

    /**
     * The two lists of a transaction being merged, sized from the parts.
     */
    private static final class Lists<A, B>
    {
        private int firstSize;
        private int secondSize;
        private List<A> first;
        private List<B> second;

        void count(List<A> firstPart, List<B> secondPart)
        {
            firstSize += firstPart.size();
            secondSize += secondPart.size();
        }

        /**
         * Makes the lists, once every part is counted.
         */
        void allocate()
        {
            first = new ArrayList<>(firstSize);
            second = new ArrayList<>(secondSize);
        }
    }

    /**
     * An element whose ranges may continue from the end of a part to the start of the next one.
     */
    interface Ranged<T>
    {
        /** @return what makes two elements of a transaction the same one: no transaction holds two of them */
        Object identity(T value);

        List<Range<Token>> ranges(T value);

        T withRanges(T value, List<Range<Token>> ranges);

        /** @throws MalformedRecordException when the other fields of the two halves of one element differ */
        void checkSame(T value, T next) throws MalformedRecordException;
    }

    /** A gap is the same as another of the same target. */
    static final Ranged<Gap> GAP = new Ranged<Gap>()
    {
        public Object identity(Gap gap)
        {
            return gap.target();
        }

        public List<Range<Token>> ranges(Gap gap)
        {
            return gap.ranges();
        }

        public Gap withRanges(Gap gap, List<Range<Token>> ranges)
        {
            return new Gap(gap.target(), ranges);
        }

        public void checkSame(Gap gap, Gap next)
        {
        }
    };

    /** An added sstable is the same as another of the same id, and then must have the same sstable and report. */
    static final Ranged<AddedSSTable> ADDED = new Ranged<AddedSSTable>()
    {
        public Object identity(AddedSSTable added)
        {
            return added.sstable().id();
        }

        public List<Range<Token>> ranges(AddedSSTable added)
        {
            return added.ranges();
        }

        public AddedSSTable withRanges(AddedSSTable added, List<Range<Token>> ranges)
        {
            return new AddedSSTable(added.sstable(), ranges, added.report());
        }

        public void checkSame(AddedSSTable added, AddedSSTable next) throws MalformedRecordException
        {
            same(added.sstable(), next.sstable(), "sstable " + added.sstable().id());
            same(added.report(), next.report(), "report of sstable " + added.sstable().id());
        }
    };

    /**
     * Joins the elements that continue from a part to the next, copying the ranges of each once: the last element read
     * waits until the next part says whether it continues.
     */
    private static final class Joiner<T>
    {
        private final Ranged<T> ranged;
        @Nullable
        private T last;
        @Nullable
        private List<Range<Token>> ranges;

        Joiner(Ranged<T> ranged)
        {
            this.ranged = ranged;
        }

        void add(List<T> part, List<T> merged)
        {
            for (int i = 0; i < part.size(); i++)
            {
                T value = part.get(i);
                if (i == 0 && last != null && ranged.identity(last).equals(ranged.identity(value)))
                {
                    if (ranges == null)
                        ranges = new ArrayList<>(ranged.ranges(last));
                    ranges.addAll(ranged.ranges(value));
                    continue;
                }
                end(merged);
                last = value;
            }
        }

        void end(List<T> merged)
        {
            if (last != null)
                merged.add(ranges == null ? last : ranged.withRanges(last, ranges));
            last = null;
            ranges = null;
        }
    }

    private static void same(Object expected, Object actual, String field) throws MalformedRecordException
    {
        if (!Objects.equals(expected, actual))
            throw new MalformedRecordException("The parts of a transaction differ in their " + field + ": " + expected
                                               + ", " + actual);
    }
}
