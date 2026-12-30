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

package org.apache.cassandra.index.json.read;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import com.google.common.primitives.Ints;

import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;

/**
 * Finds the rows of one page of a sorted query. The replicas give the positions that their indexes have: each of them
 * those of its part of the ring, and the parts can overlap. An entry is used once no replica can have one before it
 * that it has not sent. The row of each entry is then read: it takes the position that its document has now, or none
 * when it does not match any more. The page is complete when no entry that is left, sent or not, can precede its last
 * row.
 * <p>
 * An entry is only a reason to read a row, and the row of a key is read once. So those that a replica sent are used
 * also when others take its place, which start again from the start of the page.
 * <p>
 * A row written since the last refresh of its index has the place that it had before in the entries: when that is after
 * the end of the page, or when it has none, the page does not have it.
 * <p>
 * A sort by score has no position to go on from, since a replica can score a document otherwise at the next request: it
 * is asked for more entries from the first one, and those whose keys were used are passed over. When it was asked for
 * as many as it may be, the page ends where its entries do.
 * <p>
 * It holds the entries of one answer of each replica at most, since a replica is asked for more once those that it
 * sent are used.
 *
 * @param <R> a row
 */
final class SortMerge<R>
{
    /** The least entries of the first request to a replica, unless the page needs fewer in all. */
    private static final int MIN_SHARE = 32;
    /** What the first request to a replica asks for, relative to its part of the ring. */
    private static final double SHARE_FACTOR = 1.5;
    private static final int GROWTH = 4;
    private static final int MIN_MARGIN = 10;
    /** The most rows read at once before the size of a row is known. */
    private static final int FIRST_WINDOW = 32;
    /** The rows that a page may read for each one that it needs, beside the largest request. */
    private static final int MAX_READS_PER_ROW = 10;

    /** The replicas searched have old versions of most of the rows that they give. */
    static final class OldRowsException extends RuntimeException
    {
        private OldRowsException(String message)
        {
            super(message);
        }
    }

    /** The rows read in vain can be those of documents that the indexes cannot decide on: there are too many. */
    static final class TooManyUndecidedException extends RuntimeException
    {
        private TooManyUndecidedException(String message)
        {
            super(message);
        }
    }

    interface Replicas
    {
        /**
         * Searches several replicas and waits for all. The tokens that one of them does not answer for are given to
         * others, which are numbered after those there.
         *
         * @return null when the search can end without the answers, never for a page
         */
        @Nullable
        Answers search(List<Request> requests);
    }

    static final class Answers
    {
        /** For each request, in the same order; null when others take the place of the replica. */
        final List<SortAnswer> answers;
        /** The part of the ring of each replica added. */
        final List<Double> added;

        Answers(List<SortAnswer> answers, List<Double> added)
        {
            this.answers = answers;
            this.added = added;
        }
    }

    interface Rows<R>
    {
        /**
         * @return the rows of these entries that match, by the positions that their documents have now
         */
        Map<SortPosition, R> read(List<SortPosition> entries);

        /**
         * @return the bytes that the row holds
         */
        long size(R row);

        /**
         * @return the bytes of the largest row read, one that did not match included, 0 before the first
         */
        long largest();
    }

    static final class Request
    {
        /** The replica, as its place in the list of the shares. */
        final int replica;
        @Nullable
        final SortPosition continueAfter;
        final int maxEntries;
        /**
         * Whether its entries take all the bytes that a request may, in place of those that so many are expected to
         * need: they did not fit in these.
         */
        final boolean takesAllBytes;

        private Request(int replica, @Nullable SortPosition continueAfter, int maxEntries, boolean takesAllBytes)
        {
            this.replica = replica;
            this.continueAfter = continueAfter;
            this.maxEntries = maxEntries;
            this.takesAllBytes = takesAllBytes;
        }

        /**
         * @return a request that one answer ends
         */
        static Request whole(int replica)
        {
            return new Request(replica, null, 0, false);
        }
    }

    static final class Page<R>
    {
        final List<R> rows;
        /** The position of the last row, null when the page has none. */
        @Nullable
        final SortPosition end;
        /** Whether no row is known to be left, nor can be. */
        final boolean isLast;
        /** Whether the page ended because no replica may be asked for more entries. */
        final boolean lacksEntries;
        /** How many of the rows have the score of a part of their text. */
        final long cutTexts;

        private Page(TreeMap<SortPosition, R> rows, int skip, boolean isLast, boolean lacksEntries, long cutTexts)
        {
            List<R> all = new ArrayList<>(rows.values());
            this.rows = all.subList(Math.min(skip, all.size()), all.size());
            this.end = this.rows.isEmpty() ? null : rows.lastKey();
            this.isLast = isLast;
            this.lacksEntries = lacksEntries;
            this.cutTexts = cutTexts;
        }

        /**
         * @return the page of a sort that no row can match
         */
        static <R> Page<R> empty()
        {
            return new Page<>(new TreeMap<>(), 0, true, false, 0);
        }
    }

    private static final class Replica
    {
        final int number;
        int asked;
        /** Up to which it has sent its entries, null before the first answer; not changed after the last one. */
        @Nullable
        SortPosition bound;
        boolean isExhausted;
        /** Whether its last answer, by score, had no room for all the entries asked for. */
        boolean isCutByBytes;
        /** Set by the first of these answers, for all the requests after it. */
        boolean takesAllBytes;
        /** Whether they did not fit in all the bytes that it could take either. */
        boolean lacksRoom;
        /** The documents that only their rows can decide on, as its last answer that counted them says. */
        long undecided;
        final Deque<SortPosition> entries = new ArrayDeque<>();

        Replica(int number, int asked)
        {
            this.number = number;
            this.asked = asked;
        }

        /** Whether an entry that it has not sent can be the next one. */
        boolean isHoldingBack()
        {
            return entries.isEmpty() && !isExhausted;
        }
    }

    private final SortOrder order;
    private final Replicas replicas;
    private final Rows<R> rows;
    /** The rows still to pass over. */
    private int skip;
    /** The rows to find, those to skip included. */
    private int wanted;
    private final int maxWindow;
    private final int maxRequest;
    /** Beside those of the undecided documents. */
    private final long maxReads;
    private final int maxUndecidedReads;
    private final SortMemory memory;
    private final List<Replica> states = new ArrayList<>();
    /** The entries that the bounds of the replicas do not cover. */
    private final TreeSet<SortPosition> outOfPlace;
    /** The keys of the entries used. */
    private final Set<Bytes> seen = new HashSet<>();
    private final TreeMap<SortPosition, R> verified;
    @Nullable
    private final SortPosition pageStart;
    /** Where the rows passed over are. */
    private final TreeSet<SortPosition> passed;
    /** The least rows to read at once: twice the last ones, when most of these did not match. */
    private int minWindow;
    /** Whether an entry had no row that matches: more are then read than the rows still to find. */
    private boolean hasMissed;
    /** Whether a row that matches was left out because the page was full. */
    private boolean hasDropped;
    /** Whether a replica holds the next entry back and may not be asked for more. */
    private boolean lacksEntries;
    /** The keys of the entries with the score of a part of their text. */
    private final Set<Bytes> cutTexts = new HashSet<>();

    /**
     * @param shares the part of the ring of each replica
     * @param pageStart only the rows after it are wanted, null for all
     * @param skip how many rows are passed over first; they are read too, since only then is it known that they match
     * and where they are
     * @param pageSize the rows of the page, at least 1
     * @param maxWindow the most rows read at once
     * @param maxRequest the most entries asked of a replica at once
     * @param maxUndecidedReads the most rows read for the documents that the indexes cannot decide on
     * @param memory for the entries and the rows
     */
    SortMerge(SortOrder order,
              Replicas replicas,
              Rows<R> rows,
              List<Double> shares,
              @Nullable SortPosition pageStart,
              long skip,
              int pageSize,
              int maxWindow,
              int maxRequest,
              int maxUndecidedReads,
              SortMemory memory)
    {
        this.order = order;
        this.replicas = replicas;
        this.rows = rows;
        this.maxWindow = maxWindow;
        this.maxRequest = maxRequest;
        this.memory = memory;
        this.pageStart = pageStart;
        this.skip = Ints.checkedCast(skip);
        this.wanted = Ints.checkedCast(skip + pageSize);
        this.maxReads = maxRequest + (long) MAX_READS_PER_ROW * wanted;
        this.maxUndecidedReads = maxUndecidedReads;
        this.outOfPlace = new TreeSet<>(order);
        this.verified = new TreeMap<>(order);
        this.passed = new TreeSet<>(order);
        shares.forEach(this::add);
    }

    private void add(double share)
    {
        double needed = (double) wanted + margin();
        double first = Math.min(needed, Math.max(MIN_SHARE, Math.ceil(SHARE_FACTOR * needed * share)));
        states.add(new Replica(states.size(), Ints.saturatedCast((long) Math.min(first, maxRequest))));
    }

    private int margin()
    {
        return Math.max(MIN_MARGIN, wanted / 10);
    }

    /**
     * @throws IndexResultTooLargeException if the page needs too much memory
     * @throws TooManyUndecidedException if too many of the rows read are not in the page and the indexes could not
     * decide on more documents than the page may read for them
     * @throws OldRowsException if too many of the rows read are not in the page though the indexes decided on them
     */
    Page<R> run()
    {
        while (true)
        {
            passOver();
            List<SortPosition> entries = nextEntries();
            if (!entries.isEmpty())
                verify(entries);
            else if (!askForMore())
                return new Page<>(verified, skip, isExhausted() && !hasDropped, lacksEntries, countCutTexts());
        }
    }

    private long countCutTexts()
    {
        long count = 0;
        for (SortPosition row : verified.keySet())
        {
            if (cutTexts.contains(row.key()))
                count++;
        }
        return count;
    }

    /**
     * Drops the first rows that are to skip once no entry can precede them.
     */
    private void passOver()
    {
        while (skip > 0 && !verified.isEmpty())
        {
            SortPosition first = verified.firstKey();
            SortPosition next = firstEntry(firstWithEntries());
            if (next != null && order.compare(next, first) <= 0 || isHeldBack(first))
                return;
            memory.remove(rows.size(verified.pollFirstEntry().getValue()));
            passed.add(first);
            skip--;
            wanted--;
        }
    }

    /**
     * @return the first entries whose rows were not read and that no other can precede, empty when there is none or
     * when none can be in the page
     */
    private List<SortPosition> nextEntries()
    {
        int missing = wanted - verified.size();
        int size = Math.min(window(), Math.max(minWindow, hasMissed || missing == 0 ? missing + margin() : missing));
        List<SortPosition> entries = new ArrayList<>();
        while (entries.size() < size)
        {
            SortPosition entry = nextEntry();
            if (entry == null)
                break;
            // one that comes back at another place, since its document changed between two requests, is used once
            if (!seen.add(entry.key()))
                continue;
            entries.add(entry);
        }
        return entries;
    }

    /**
     * @return the most rows to read at once: those that fit beside the ones kept if each is as large as the largest one
     */
    private int window()
    {
        if (rows.largest() == 0)
            return Math.min(maxWindow, FIRST_WINDOW);
        return Ints.constrainToRange(Ints.saturatedCast(memory.free() / rows.largest()), 1, maxWindow);
    }

    @Nullable
    private SortPosition nextEntry()
    {
        Replica first = firstWithEntries();
        SortPosition next = firstEntry(first);
        if (next == null || isAfterPage(next))
            return null;
        // only to read fewer rows: the page does not end before the bounds pass its last row
        if (isHeldBack(next))
            return null;
        return outOfPlace.remove(next) ? next : first.entries.poll();
    }

    /** Whether a replica can have an entry before the position that it has not sent. */
    private boolean isHeldBack(SortPosition position)
    {
        for (Replica replica : states)
        {
            if (replica.isHoldingBack() && isBoundBefore(replica, position))
                return true;
        }
        return false;
    }

    private boolean isBoundBefore(Replica replica, SortPosition position)
    {
        return replica.bound == null || order.compare(replica.bound, position) < 0;
    }

    @Nullable
    private Replica firstWithEntries()
    {
        Replica first = null;
        for (Replica replica : states)
        {
            if (!replica.entries.isEmpty()
                && (first == null || order.compare(replica.entries.peek(), first.entries.peek()) < 0))
                first = replica;
        }
        return first;
    }

    @Nullable
    private SortPosition firstEntry(@Nullable Replica first)
    {
        SortPosition apart = outOfPlace.isEmpty() ? null : outOfPlace.first();
        if (first == null)
            return apart;
        SortPosition inPlace = first.entries.peek();
        return apart == null || order.compare(inPlace, apart) < 0 ? inPlace : apart;
    }

    private boolean isAfterPage(SortPosition position)
    {
        return verified.size() == wanted && order.compare(position, verified.lastKey()) > 0;
    }

    private void verify(List<SortPosition> entries)
    {
        checkReads();
        // the rows that are being read
        long expected = Math.min(memory.free(), rows.largest() * entries.size());
        memory.add(expected);
        Map<SortPosition, R> read = rows.read(entries);
        memory.remove(expected);
        if (read.size() < entries.size())
        {
            hasMissed = true;
            giveBack(entries, read.keySet());
        }
        minWindow = read.size() * 2 < entries.size() ? Ints.saturatedCast(entries.size() * 2L) : 0;
        for (Map.Entry<SortPosition, R> row : read.entrySet())
        {
            // a row that moved before the start of the page belongs to an earlier one
            if (pageStart != null && order.compare(row.getKey(), pageStart) <= 0)
                continue;
            if (!passed.isEmpty() && order.compare(row.getKey(), passed.last()) < 0)
            {
                // it is one of those to skip in place of the last one, which is read again
                passed.add(row.getKey());
                SortPosition last = passed.pollLast();
                seen.remove(last.key());
                outOfPlace.add(last);
                continue;
            }
            memory.add(rows.size(row.getValue()));
            verified.put(row.getKey(), row.getValue());
            if (verified.size() > wanted)
            {
                memory.remove(rows.size(verified.pollLastEntry().getValue()));
                hasDropped = true;
            }
        }
    }

    private void checkReads()
    {
        if (seen.size() <= maxReads)
            return;
        long undecided = 0;
        for (Replica replica : states)
            undecided += replica.undecided;
        long most = maxReads + Math.min(undecided, maxUndecidedReads);
        if (seen.size() <= most)
            return;
        if (undecided > maxUndecidedReads)
            throw new TooManyUndecidedException("its filter matches or not by values that the index does not have in " +
                                                "full, such as long strings, and a page of its sort may read " +
                                                "json_index.max_rejected_candidates (" + maxUndecidedReads +
                                                " on the coordinator) rows for them: add a selective condition that " +
                                                "the index can decide");
        throw new OldRowsException("read more than " + most + " rows for " + wanted + ", and the index could not " +
                                   "decide on " + undecided + " documents: many of the other rows are old versions");
    }

    /** Only the keys are kept of the entries whose rows do not match. */
    private void giveBack(List<SortPosition> entries, Set<SortPosition> matching)
    {
        Set<Bytes> keys = new HashSet<>();
        for (SortPosition row : matching)
            keys.add(row.key());
        for (SortPosition entry : entries)
        {
            if (!keys.contains(entry.key()))
                memory.remove(entry.sortKeyBytes());
        }
    }

    /**
     * Asks the replicas that hold the next entry back.
     *
     * @return false when there is none: the page is complete
     */
    private boolean askForMore()
    {
        SortPosition next = firstEntry(firstWithEntries());
        List<Replica> asked = new ArrayList<>();
        boolean isLimited = false;
        for (Replica replica : states)
        {
            if (!replica.isHoldingBack()
                || verified.size() == wanted && !isBoundBefore(replica, verified.lastKey())
                || next != null && !isBoundBefore(replica, next))
                continue;
            if (replica.lacksRoom)
                throw memory.tooLarge();
            if (order.isByScore() && replica.bound != null && replica.asked == maxRequest && !replica.isCutByBytes)
            {
                isLimited = true;
                continue;
            }
            if (replica.bound != null)
                replica.asked = Ints.saturatedCast(Math.min((long) replica.asked * GROWTH, maxRequest));
            asked.add(replica);
        }
        if (asked.isEmpty())
        {
            lacksEntries = isLimited;
            return false;
        }
        ask(asked);
        return true;
    }

    private void ask(List<Replica> asked)
    {
        List<Request> requests = new ArrayList<>(asked.size());
        for (Replica replica : asked)
            requests.add(new Request(replica.number, replica.bound, replica.asked, replica.takesAllBytes));
        Answers result = replicas.search(requests);
        for (int i = 0; i < asked.size(); i++)
        {
            Replica replica = asked.get(i);
            SortAnswer answer = result.answers.get(i);
            if (answer == null)
            {
                // the entries that it sent, if any, are still used
                replica.isExhausted = true;
                continue;
            }
            boolean isCutByBytes = answer.notes.containsKey(SortAnswer.Note.ENTRIES_THAT_FIT);
            // then another request finds no more room, and gives the same entries
            replica.lacksRoom = isCutByBytes && replica.takesAllBytes;
            replica.isCutByBytes = isCutByBytes;
            replica.takesAllBytes |= isCutByBytes;
            Long undecided = answer.notes.get(SortAnswer.Note.UNDECIDED_DOCUMENTS);
            if (undecided != null)
                replica.undecided = undecided;
            for (SortAnswer.Entry entry : answer.entries)
            {
                // a replica sends those out of place again with each answer
                if (seen.contains(entry.position.key()) || entry.isOutOfPlace && !outOfPlace.add(entry.position))
                    continue;
                if (!entry.isOutOfPlace)
                    replica.entries.add(entry.position);
                // until its row does not match, and its key until the end of the page
                memory.add(entry.position.bytes());
                if (entry.isCut)
                    cutTexts.add(entry.position.key());
            }
            if (answer.bound == null)
                replica.isExhausted = true;
            else
                replica.bound = answer.bound;
        }
        result.added.forEach(this::add);
    }

    private boolean isExhausted()
    {
        for (Replica replica : states)
        {
            if (!replica.isExhausted || !replica.entries.isEmpty())
                return false;
        }
        return outOfPlace.isEmpty();
    }
}
