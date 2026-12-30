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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * The answer of a replica to a {@link SortRequest}: positions, not rows. Those in place are candidates of the index, as
 * it was at its last refresh: the row can have changed or be deleted, or not match. The coordinator reads each row.
 */
final class SortAnswer
{
    static final Serializer serializer = new Serializer();

    /** In the order of the sort. */
    final List<Entry> entries;
    /**
     * Every document that the index has up to this position was searched, and there may be more after it; null when
     * there is none left.
     */
    @Nullable
    final SortPosition bound;
    /**
     * The tokens of the request that were not searched, once each. No entry is in them, and the bound says nothing of
     * them.
     */
    final List<Report> excluded;
    /** The tokens that were searched although incomplete, as the request accepts. */
    final List<Report> incomplete;
    /**
     * What the client is told, with a number of documents, of this request: a continuation repeats it, so that of a
     * search is the greatest one, not their sum.
     */
    final Map<Note, Long> notes;
    final Counters counters;
    /** Of a request that counts, at most the maximum of its expression; else 0. */
    final long count;

    /** The answer to a sort. */
    SortAnswer(List<Entry> entries,
               @Nullable SortPosition bound,
               List<Report> excluded,
               List<Report> incomplete,
               Map<Note, Long> notes,
               Counters counters)
    {
        this(entries, bound, excluded, incomplete, notes, counters, 0);
    }

    /** The answer to a count. */
    SortAnswer(long count, List<Report> excluded, List<Report> incomplete, Map<Note, Long> notes, Counters counters)
    {
        this(List.of(), null, excluded, incomplete, notes, counters, count);
    }

    private SortAnswer(List<Entry> entries,
                       @Nullable SortPosition bound,
                       List<Report> excluded,
                       List<Report> incomplete,
                       Map<Note, Long> notes,
                       Counters counters,
                       long count)
    {
        this.entries = Collections.unmodifiableList(entries);
        this.bound = bound;
        this.excluded = Collections.unmodifiableList(excluded);
        this.incomplete = Collections.unmodifiableList(incomplete);
        this.notes = Collections.unmodifiableMap(notes);
        this.counters = counters;
        this.count = count;
    }

    /** Written by its ordinal. */
    enum Reason
    {
        /** The index may lack any number of rows: the replica counts as down for these tokens. */
        NOT_INDEXED,
        /** The index may lack a few rows. Another replica is better, and this one is searched when there is none. */
        INCOMPLETE,
        /** The node does not replicate these tokens, or no longer. */
        NOT_OWNED,
        /** As {@link #INCOMPLETE}: the node was down, and rows written meanwhile can still come with its hints. */
        AWAITS_HINTS
    }

    /** The queries that a report is for. Written by its ordinal. */
    enum Scope
    {
        ALL_QUERIES,
        /** A filter without a sort is answered as usual. */
        SORTS_BY_PATH
    }

    /** What is wrong with the index of some tokens. */
    static final class Report
    {
        final TokenIntervals tokens;
        final Reason reason;
        final Scope scope;

        Report(TokenIntervals tokens, Reason reason, Scope scope)
        {
            this.tokens = tokens;
            this.reason = reason;
            this.scope = scope;
        }
    }

    /** Written by its ordinal. */
    enum Note
    {
        /**
         * The index cannot sort them, and their rows were not read: they were too many, or the sort is by score, which
         * only the index gives.
         */
        UNSORTED_DOCUMENTS_LEFT_OUT,
        /**
         * The index cannot tell whether they match. In a count they were too many to read their rows, and it is off by
         * as many at most. For a sort they can be among the entries; only a request that continues another says it.
         */
        UNDECIDED_DOCUMENTS,
        /** How many of them the count takes for matches, when any. */
        ESTIMATED_MATCHES,
        /**
         * The entries of a sort by score were found, but no more of them than this fit in the bytes of the request or
         * of the node.
         */
        ENTRIES_THAT_FIT
    }

    /** The work of the search, for tracing and metrics. */
    static final class Counters
    {
        static final Counters NONE = new Counters(0, 0, 0, 0, 0);

        final int segments;
        final long documentsVisited;
        final long rowsRead;
        /** The time without a thread or a slot. That of a wait for a refresh is not in it. */
        final long queuedNanos;
        final long searchedNanos;

        Counters(int segments, long documentsVisited, long rowsRead, long queuedNanos, long searchedNanos)
        {
            this.segments = segments;
            this.documentsVisited = documentsVisited;
            this.rowsRead = rowsRead;
            this.queuedNanos = queuedNanos;
            this.searchedNanos = searchedNanos;
        }
    }

    static final class Entry
    {
        final SortPosition position;
        /**
         * The index does not have the document at this position, so the entry does not depend on the bound of its
         * answer, and can be after it.
         */
        final boolean isOutOfPlace;
        /** Whether the score is that of a part of the text only, since the rest is not indexed. */
        final boolean isCut;

        Entry(SortPosition position, boolean isOutOfPlace)
        {
            this(position, isOutOfPlace, false);
        }

        /** An entry of a sort by score. */
        static Entry scored(SortPosition position, boolean isCut)
        {
            return new Entry(position, false, isCut);
        }

        private Entry(SortPosition position, boolean isOutOfPlace, boolean isCut)
        {
            this.position = position;
            this.isOutOfPlace = isOutOfPlace;
            this.isCut = isCut;
        }
    }

    static final class Serializer implements IVersionedSerializer<SortAnswer>
    {
        private static final Reason[] REASONS = Reason.values();
        private static final Scope[] SCOPES = Scope.values();
        private static final Note[] NOTES = Note.values();

        private Serializer()
        {
        }

        @Override
        public void serialize(SortAnswer answer, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(SortMessages.VERSION);
            out.writeUnsignedVInt32(answer.entries.size());
            for (Entry entry : answer.entries)
            {
                out.writeBoolean(entry.isOutOfPlace);
                out.writeBoolean(entry.isCut);
                SortMessages.writePosition(entry.position, out);
            }
            SortMessages.writePosition(answer.bound, out);
            writeReports(answer.excluded, out);
            writeReports(answer.incomplete, out);
            out.writeUnsignedVInt32(answer.notes.size());
            for (Map.Entry<Note, Long> note : answer.notes.entrySet())
            {
                out.writeByte(note.getKey().ordinal());
                out.writeUnsignedVInt(note.getValue());
            }
            Counters counters = answer.counters;
            out.writeUnsignedVInt32(counters.segments);
            out.writeUnsignedVInt(counters.documentsVisited);
            out.writeUnsignedVInt(counters.rowsRead);
            out.writeUnsignedVInt(counters.queuedNanos);
            out.writeUnsignedVInt(counters.searchedNanos);
            out.writeUnsignedVInt(answer.count);
        }

        private static void writeReports(List<Report> reports, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(reports.size());
            for (Report report : reports)
            {
                SortMessages.writeTokens(report.tokens, out);
                out.writeByte(report.reason.ordinal());
                out.writeByte(report.scope.ordinal());
            }
        }

        private static List<Report> readReports(DataInputPlus in) throws IOException
        {
            int size = in.readUnsignedVInt32();
            List<Report> reports = new ArrayList<>();
            for (int i = 0; i < size; i++)
                reports.add(new Report(SortMessages.readTokens(in),
                                       SortMessages.readEnum(in, REASONS),
                                       SortMessages.readEnum(in, SCOPES)));
            return reports;
        }

        private static long reportsSize(List<Report> reports)
        {
            long size = TypeSizes.sizeofUnsignedVInt(reports.size());
            for (Report report : reports)
                size += SortMessages.tokensSize(report.tokens) + 2;
            return size;
        }

        @Override
        public SortAnswer deserialize(DataInputPlus in, int version) throws IOException
        {
            SortMessages.checkVersion(in.readByte());
            int size = in.readUnsignedVInt32();
            List<Entry> entries = new ArrayList<>();
            for (int i = 0; i < size; i++)
            {
                boolean isOutOfPlace = in.readBoolean();
                boolean isCut = in.readBoolean();
                entries.add(new Entry(SortMessages.readPosition(in), isOutOfPlace, isCut));
            }
            SortPosition bound = SortMessages.readPosition(in);
            List<Report> excluded = readReports(in);
            List<Report> incomplete = readReports(in);
            Map<Note, Long> notes = new EnumMap<>(Note.class);
            for (int i = in.readUnsignedVInt32(); i > 0; i--)
                notes.put(SortMessages.readEnum(in, NOTES), in.readUnsignedVInt());
            Counters counters = new Counters(in.readUnsignedVInt32(),
                                             in.readUnsignedVInt(),
                                             in.readUnsignedVInt(),
                                             in.readUnsignedVInt(),
                                             in.readUnsignedVInt());
            return new SortAnswer(entries, bound, excluded, incomplete, notes, counters, in.readUnsignedVInt());
        }

        @Override
        public long serializedSize(SortAnswer answer, int version)
        {
            long size = 1 + TypeSizes.sizeofUnsignedVInt(answer.entries.size());
            for (Entry entry : answer.entries)
                size += 2 * TypeSizes.BOOL_SIZE + SortMessages.positionSize(entry.position);
            size += SortMessages.positionSize(answer.bound)
                    + reportsSize(answer.excluded)
                    + reportsSize(answer.incomplete)
                    + TypeSizes.sizeofUnsignedVInt(answer.notes.size());
            for (long count : answer.notes.values())
                size += 1 + TypeSizes.sizeofUnsignedVInt(count);
            Counters counters = answer.counters;
            return size
                   + TypeSizes.sizeofUnsignedVInt(counters.segments)
                   + TypeSizes.sizeofUnsignedVInt(counters.documentsVisited)
                   + TypeSizes.sizeofUnsignedVInt(counters.rowsRead)
                   + TypeSizes.sizeofUnsignedVInt(counters.queuedNanos)
                   + TypeSizes.sizeofUnsignedVInt(counters.searchedNanos)
                   + TypeSizes.sizeofUnsignedVInt(answer.count);
        }
    }
}
