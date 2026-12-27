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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.Bits;

/**
 * A search. It goes through the tokens in windows, and holds the matches of one window. For each window it searches the
 * segments one after the other up to the last token of the window, and merges their matches by token, then key.
 * <p>
 * The last token of a window is chosen before it is searched. The documents of the window, over all the segments, are
 * at most what is left of {@link SearchRequest#maxVisited}, plus one per segment and those of its first token: each
 * segment takes a share of them by its documents, found with one binary search on its tokens, since a segment is
 * sorted by token. The visits are checked between windows only. Within that, the window is as wide in tokens as the
 * last one was, scaled by the matches it found to half of {@link SearchRequest#maxWindowMatches}, or twice as wide
 * when it found none. The first window, and one after a window that found none over all the tokens, end where the
 * segment with the most documents, searched first, finds its share of that half.
 * <p>
 * A window also ends at the end of a token, as soon as the matches found up to that token reach
 * {@link SearchRequest#maxWindowMatches}, or the search holds as many bytes as it may. The segments searched after
 * that are searched up to that token, and the matches after it of the segments searched before are dropped: the next
 * window finds them again, and their candidates are counted again.
 * <p>
 * <b>Memory.</b> A search keeps at most a budget of bytes, {@link ShardReader} gives it: {@link #SEGMENT_BYTES} per
 * segment, the plans and the matchers of its segments, the sets of documents that these built, and the matches it
 * holds, as {@link SegmentMatcher} and {@link #MATCH_BYTES} count them. The plan of a segment and its matcher are kept
 * from one window to the next while they fit. After each segment that a window searches, while the search holds more
 * than half of the budget beside the matches of the window, the segment searched least recently that keeps a plan
 * first reads its matches ahead, up to the last token that the visits allow and up to its share of a quarter of the
 * budget, and then drops its plan and its matcher: the next windows take its matches from there, and it is planned
 * and opened again only when they are used up; inside a segment, when the budget is full, the other segments drop
 * their plans first, the matches of the window counted. A segment reads ahead as many bytes of
 * matches as it gave to the windows so far, so a search that reads a few matches reads few ahead, and what a segment
 * reads ahead doubles each time it is opened again, up to its share. So a search reads all its matches with
 * O(matches + segments × openings) work, where a segment is opened again at most log2 of its share over
 * {@link #MATCH_BYTES} times, plus once per share of matches, not once per window.
 * <p>
 * Inside a segment, while the bytes held plus those that the members open along one path of the query,
 * {@link SegmentMatcher#pathBytes}, pass the budget once no other segment keeps a plan, the members of its
 * conjunctions, disjunctions and exclusions keep only their cost once costed, and are closed after each use; a window
 * ends at the end of a token. So the search never holds more than the budget, but for the matches of one token,
 * provided that the budget holds the bytes per segment and those of one path. A segment whose matchers alone do not
 * fit gets slower, since its members are opened at each use, but it is read; such a read is told to the shard reader,
 * see {@link LuceneShardReader#readInReducedMode}.
 * <p>
 * A segment is searched only in the documents of the token intervals, which are ranges of documents. The documents
 * examined are the candidates of the clause that leads in each segment, see {@link SegmentMatcher}.
 */
final class LuceneSearch implements SearchCursor
{
    /** The bytes of a match beside those of its key: the match, its key and the slots that hold it. */
    static final long MATCH_BYTES = 96;
    /** The bytes of matches that a segment reads ahead at most, at least. */
    static final long MIN_AHEAD_BYTES = 64 << 10;
    /** What a search keeps for each segment beside its plan: its readers of values, its ranges and its state. */
    static final long SEGMENT_BYTES = 2 << 10;
    /** The candidates between two questions to the stop signal, a power of two. */
    static final int CANDIDATES_BETWEEN_CHECKS = 64;

    private static final Comparator<Match> ORDER = LuceneSearch::compare;

    /**
     * @return the order of two matches by token, then key
     */
    private static int compare(Match one, Match other)
    {
        int order = Long.compare(one.token, other.token);
        return order != 0 ? order : one.key.compareTo(other.key);
    }

    private static final class Match
    {
        private final LuceneShardReader.LeafValues values;
        private final int document;
        private final long token;
        private final Bytes key;

        private Match(LuceneShardReader.LeafValues values, int document, long token, Bytes key)
        {
            this.values = values;
            this.document = document;
            this.token = token;
            this.key = key;
        }

        private long bytes()
        {
            return MATCH_BYTES + key.length();
        }
    }

    /**
     * The bytes that a search or a count keeps, against its budget, and what it planned and opened.
     */
    static final class Memory implements SegmentMatcher.Tracker
    {
        private final long budget;
        /** The bytes that the members open along one path of the query can take beyond those held. */
        private long reserve;
        private long bytes;
        private long mostBytes;
        private int held;
        private int most;
        private long opened;
        private int weights;
        private int mostWeights;
        private long plans;
        private long closings;
        private long candidates;
        private long documentsNotKept;
        private final BooleanSupplier stopped;
        private final BooleanSupplier releaseOther;
        private final PatternTerms patterns;

        /**
         * A memory of a read that is never stopped.
         */
        @VisibleForTesting
        Memory(long budget)
        {
            this(budget, () -> false);
        }

        @VisibleForTesting
        Memory(long budget, BooleanSupplier stopped)
        {
            this(budget, new PatternTerms(Long.MAX_VALUE), stopped);
        }

        /**
         * @param patterns of the read alone
         * @param stopped the stop signal of the read, as {@link SearchRequest#stopped}
         */
        Memory(long budget, PatternTerms patterns, BooleanSupplier stopped)
        {
            this(budget, patterns, stopped, () -> false);
        }

        /**
         * @param patterns of the read alone
         * @param stopped the stop signal of the read, as {@link SearchRequest#stopped}
         * @param releaseOther releases the plan of a segment other than the one searched, and answers false when none
         * is left to release
         */
        private Memory(long budget, PatternTerms patterns, BooleanSupplier stopped, BooleanSupplier releaseOther)
        {
            this.patterns = patterns;
            this.budget = budget;
            this.stopped = stopped;
            this.releaseOther = releaseOther;
        }

        private void reserve(long reserve)
        {
            this.reserve = reserve;
        }

        private void add(long bytes)
        {
            this.bytes += bytes;
            mostBytes = Math.max(mostBytes, this.bytes);
        }

        @Override
        public void charged(long bytes)
        {
            add(bytes);
        }

        @Override
        public void planned(long bytes)
        {
            mostWeights = Math.max(mostWeights, ++weights);
            add(bytes);
        }

        @Override
        public void unplanned(long bytes)
        {
            weights--;
            add(-bytes);
        }

        @Override
        public void opened(long bytes)
        {
            opened++;
            most = Math.max(most, ++held);
            add(bytes);
        }

        @Override
        public void released(long bytes)
        {
            held--;
            add(-bytes);
        }

        /**
         * Releases the plans of the other segments, those searched least recently first, before it answers true, so
         * that the members of the segment searched are closed after their use only when it does not fit alone.
         */
        @Override
        public boolean isFull()
        {
            return !fits(0);
        }

        @Override
        public boolean fits(long more)
        {
            while (bytes + more + reserve > budget)
            {
                if (!releaseOther.getAsBoolean())
                    return false;
            }
            return true;
        }

        @Override
        public PatternTerms patterns()
        {
            return patterns;
        }

        /**
         * Releases the documents that the patterns found.
         */
        private void releasePatterns()
        {
            add(-patterns.clear());
        }

        @Override
        public BooleanSupplier stopped()
        {
            return stopped;
        }

        /**
         * @return whether the bytes held and the reserve pass the budget
         */
        private boolean exceeds()
        {
            return bytes + reserve > budget;
        }

        @Override
        public void setNotKept(long documents)
        {
            documentsNotKept += documents;
        }

        /**
         * @return the documents of the sets that were built and not kept so far
         */
        long documentsNotKept()
        {
            return documentsNotKept;
        }

        @Override
        public void closedAfterUse()
        {
            closings++;
        }

        @Override
        public void check()
        {
            if (stopped.getAsBoolean())
                throw new OperationStoppedException();
        }

        /**
         * Asks the stop signal once every {@link #CANDIDATES_BETWEEN_CHECKS} candidates.
         */
        private void candidate()
        {
            if ((++candidates & (CANDIDATES_BETWEEN_CHECKS - 1)) == 0)
                check();
        }

        /**
         * @return the members closed after their use, or dropped once costed, because the budget was full
         */
        long closings()
        {
            return closings;
        }

        private void plan()
        {
            plans++;
        }

        long budget()
        {
            return budget;
        }

        /**
         * @return the bytes held now
         */
        long bytes()
        {
            return bytes;
        }

        /**
         * @return the most bytes held at once so far
         */
        long mostBytes()
        {
            return mostBytes;
        }

        /**
         * @return the matchers of queries on fields held now
         */
        int held()
        {
            return held;
        }

        /**
         * @return the most matchers of queries on fields held at once so far
         */
        int most()
        {
            return most;
        }

        /**
         * @return the matchers of queries on fields opened so far
         */
        long total()
        {
            return opened;
        }

        /**
         * @return the weights held now
         */
        int weights()
        {
            return weights;
        }

        /**
         * @return the most weights held at once so far
         */
        int mostWeights()
        {
            return mostWeights;
        }

        /**
         * @return the plans of segments made so far
         */
        long plans()
        {
            return plans;
        }
    }

    /**
     * The candidates of a matcher inside the document ranges of a segment.
     */
    private static final class Candidates
    {
        private final SegmentMatcher matcher;
        private final int[] ranges;
        private int range;

        private Candidates(SegmentMatcher matcher, int[] ranges)
        {
            this.matcher = matcher;
            this.ranges = ranges;
        }

        /**
         * @return the first candidate inside the ranges at or after a document, {@link SegmentMatcher#END} when there
         * is none
         */
        private int moveTo(int target) throws IOException
        {
            for (; range < ranges.length; range += 2)
            {
                target = Math.max(target, ranges[range]);
                if (target >= ranges[range + 1])
                    continue;
                int document = matcher.advance(target);
                if (document == SegmentMatcher.END)
                    break;
                if (document < ranges[range + 1])
                    return document;
                target = document;
            }
            range = ranges.length;
            return SegmentMatcher.END;
        }

        /**
         * @return the candidate after the current one, which is removed or not wanted when {@code wanted} is false,
         * otherwise {@link SegmentMatcher#confirm}ed
         * @param matches set to whether the current candidate matches
         */
        private int next(int document, boolean wanted, boolean[] matches) throws IOException
        {
            if (!wanted)
            {
                matches[0] = false;
                return moveTo(document + 1);
            }
            int confirmed = matcher.confirm();
            matches[0] = confirmed == document;
            return moveTo(matches[0] ? document + 1 : confirmed);
        }
    }

    /**
     * What the search knows of a segment between two windows: its plan and its matcher while they are kept, and the
     * matches it read ahead.
     */
    private final class Segment
    {
        private final LeafReader reader;
        private final int[] ranges;
        private final LuceneShardReader.LeafValues values;
        /** The tokens of the documents examined, which go up. */
        private final LuceneShardReader.Tokens tokens;
        /** The tokens of the binary searches. */
        private final LuceneShardReader.Tokens probes;
        private final Bits live;
        @Nullable
        private SegmentMatcher.Plan plan;
        /** The candidates of the matcher of the plan, at {@link #position} or after it, while it is kept. */
        @Nullable
        private Candidates candidates;
        /** When the segment was last searched, in searches of segments. */
        private long used;
        /** Every candidate before it has been examined by a window that was kept, or read ahead. */
        private int position;
        /** No candidate is left after {@link #position}. */
        private boolean done;
        /** The token of the candidate at {@link #position}, when it was found. */
        private boolean nextKnown;
        private long nextToken;
        /** The matches read ahead, by token, that no window took yet. */
        private final ArrayDeque<Match> ahead = new ArrayDeque<>();
        private long aheadBytes;
        /** The bytes of the matches that the segment gave to windows. */
        private long delivered;
        /** Whether every match up to {@link #aheadEnd} was read ahead, and the matches after it are not. */
        private boolean aheadKnown;
        private long aheadEnd;
        /** The position, and what was read ahead, when the current window started. */
        private int windowStart;
        private boolean windowAheadKnown;
        private long windowAheadEnd;
        /** Whether the current window read matches ahead. */
        private boolean aheadInWindow;
        /** Whether the current window examined a candidate of the segment, and the token of the last one. */
        private boolean examined;
        private long lastExamined;

        /**
         * @param segment the reader of the segment
         * @param searched the reader that the plan searches, which asks the stop signal
         */
        private Segment(LeafReader segment, LeafReader searched, int[] ranges)
        {
            this.reader = searched;
            this.ranges = ranges;
            this.values = new LuceneShardReader.LeafValues(segment);
            this.tokens = new LuceneShardReader.Tokens(segment);
            this.probes = new LuceneShardReader.Tokens(segment);
            this.live = LuceneShardReader.documentsOf(segment);
        }

        private Candidates candidates() throws IOException
        {
            if (candidates == null)
            {
                if (plan == null)
                {
                    memory.check();
                    plan = query.plan(query.segment(reader, memory, false,
                                                          request.mayLeaveMembersOut() ? remaining() : -1));
                    memory.plan();
                }
                candidates = new Candidates(plan.open(Long.MAX_VALUE), ranges);
            }
            return candidates;
        }

        private void releaseMatcher()
        {
            if (candidates != null)
            {
                SegmentMatcher matcher = candidates.matcher;
                candidates = null;
                matcher.release();
            }
        }

        private void dropPlan()
        {
            releaseMatcher();
            if (plan != null)
            {
                SegmentMatcher.Plan dropped = plan;
                plan = null;
                dropped.drop();
            }
        }

        private void clearAhead()
        {
            memory.charged(-aheadBytes);
            ahead.clear();
            aheadBytes = 0;
        }

        /**
         * @return whether no match is left, read ahead or not
         */
        private boolean isFinished()
        {
            return done && ahead.isEmpty();
        }

        /**
         * @return whether the window has matches of the segment, or candidates to examine
         */
        private boolean isNeeded(long last)
        {
            if (!ahead.isEmpty() && ahead.peekFirst().token <= last)
                return true;
            return !done && !(nextKnown && nextToken > last) && !isAheadUpTo(last);
        }

        private boolean isAheadUpTo(long last)
        {
            return aheadKnown && aheadEnd >= last;
        }

        private void aheadUpTo(long token)
        {
            if (!aheadKnown || token > aheadEnd)
            {
                aheadKnown = true;
                aheadEnd = token;
            }
        }

        private boolean isLive(int document)
        {
            return live == null || live.get(document);
        }

        private void stopAt(int document, long token)
        {
            position = document;
            nextKnown = true;
            nextToken = token;
        }

        private Match match(int document, long token) throws IOException
        {
            Match match = new Match(values, document, token, values.binary(LuceneDocuments.KEY, document));
            memory.charged(match.bytes());
            return match;
        }

        /**
         * @return the documents of the ranges at or after the position
         */
        private long remaining()
        {
            long documents = 0;
            for (int range = 0; range < ranges.length; range += 2)
                documents += Math.max(0, ranges[range + 1] - Math.max(ranges[range], position));
            return documents;
        }

        /**
         * @param offset less than {@link #remaining}
         * @return the document of the ranges that many documents after the position
         */
        private int documentAt(long offset)
        {
            for (int range = 0; range < ranges.length; range += 2)
            {
                int start = Math.max(ranges[range], position);
                long size = Math.max(0, ranges[range + 1] - start);
                if (offset < size)
                    return (int) (start + offset);
                offset -= size;
            }
            throw new IllegalArgumentException("Offset beyond the documents of the segment: " + offset);
        }
    }

    /**
     * The matches of one segment in a window.
     */
    private static final class Found
    {
        private final Segment segment;
        private final List<Match> matches;

        private Found(Segment segment, List<Match> matches)
        {
            this.segment = segment;
            this.matches = matches;
        }
    }

    /**
     * The state of the window being collected.
     */
    private final class Window
    {
        /** The last token of the window. */
        private long last;
        /** The last token that the visits allow, up to which segments read ahead. */
        private final long until;
        /** The matches of each segment searched, in order. */
        private final List<Found> found = new ArrayList<>();
        private int total;
        /** The bytes of the matches found. */
        private long matchBytes;
        /** The last token after which the matches were dropped. */
        private long dropped;
        /** The matches found before the segment being searched up to the current token, counted near the limit. */
        @Nullable
        private int[] counted;
        private long before;
        @Nullable
        private Segment searching;

        private Window(long last, long until)
        {
            this.last = last;
            this.until = until;
            this.dropped = last;
        }

        /**
         * @return whether the matches up to a token, with those of the segments searched before, reach the limit or
         * the budget, so that the window ends at that token
         */
        private boolean isFull(long limit, int matches, long token) throws IOException
        {
            if (total + matches < limit && !memory.exceeds())
                return false;
            if (memory.exceeds())
            {
                fit(false, searching);
                if (memory.exceeds())
                    return true;
            }
            if (total + matches < limit)
                return false;
            if (counted == null)
                counted = new int[found.size()];
            for (int i = 0; i < counted.length; i++)
            {
                List<Match> earlier = found.get(i).matches;
                for (; counted[i] < earlier.size() && earlier.get(counted[i]).token <= token; counted[i]++)
                    before++;
            }
            return before + matches >= limit;
        }

        /**
         * Searches a segment up to the last token of the window: first its matches read ahead, then its candidates
         * after them.
         *
         * @param limit the matches found up to a token, with those of the segments searched before, at which the
         * window ends at that token
         */
        private void search(Segment segment, long limit) throws IOException
        {
            segment.used = ++searches;
            searching = segment;
            active = segment;
            counted = null;
            before = 0;
            List<Match> matches = new ArrayList<>();
            found.add(new Found(segment, matches));
            boolean any = false;
            long current = 0;
            boolean cut = false;
            while (!segment.ahead.isEmpty() && segment.ahead.peekFirst().token <= last)
            {
                Match match = segment.ahead.peekFirst();
                if (any && match.token != current && isFull(limit, matches.size(), current))
                {
                    last = current;
                    cut = true;
                    break;
                }
                segment.ahead.pollFirst();
                segment.aheadBytes -= match.bytes();
                segment.delivered += match.bytes();
                matchBytes += match.bytes();
                matches.add(match);
                any = true;
                current = match.token;
            }
            if (!cut && !segment.done && !segment.isAheadUpTo(last))
            {
                boolean[] matched = new boolean[1];
                Candidates candidates = segment.candidates();
                int document = candidates.moveTo(segment.position);
                while (true)
                {
                    if (document == SegmentMatcher.END)
                    {
                        segment.done = true;
                        break;
                    }
                    long token = segment.tokens.token(document);
                    if (token > last)
                    {
                        segment.stopAt(document, token);
                        break;
                    }
                    if (any && token != current && isFull(limit, matches.size(), current))
                    {
                        last = current;
                        segment.stopAt(document, token);
                        break;
                    }
                    memory.candidate();
                    visited++;
                    segment.examined = true;
                    segment.lastExamined = token;
                    any = true;
                    current = token;
                    int next = candidates.next(document, segment.isLive(document), matched);
                    if (matched[0] && (request.withTombstones() || !isTombstone(segment.values, document)))
                    {
                        Match match = segment.match(document, token);
                        segment.delivered += match.bytes();
                        matchBytes += match.bytes();
                        matches.add(match);
                    }
                    document = next;
                }
            }
            if (segment.done)
                segment.dropPlan();
            // in the order of the tokens, but not of the keys of a token
            matches.sort(ORDER);
            total += matches.size();
            dropAfterLast();
        }

        /**
         * Drops the matches after the last token, and moves back the segments that examined candidates after it.
         * Those that read ahead in this window drop what they read; the matches read ahead in an earlier window go
         * back to the segment that read them.
         */
        private void dropAfterLast() throws IOException
        {
            if (last == dropped)
                return;
            dropped = last;
            for (Segment segment : segments)
            {
                if (segment.examined && segment.lastExamined > last)
                {
                    segment.releaseMatcher();
                    if (segment.aheadInWindow)
                    {
                        segment.clearAhead();
                        segment.aheadKnown = segment.windowAheadKnown;
                        segment.aheadEnd = segment.windowAheadEnd;
                        segment.aheadInWindow = false;
                    }
                    segment.position = segment.probes.firstDocument(last + 1, segment.windowStart);
                    segment.done = false;
                    segment.nextKnown = false;
                    segment.lastExamined = last;
                }
            }
            for (Found one : found)
            {
                List<Match> matches = one.matches;
                Segment segment = one.segment;
                int kept = matches.size();
                while (kept > 0 && matches.get(kept - 1).token > last)
                    kept--;
                for (int i = matches.size() - 1; i >= kept; i--)
                {
                    Match match = matches.get(i);
                    matchBytes -= match.bytes();
                    if (segment.isAheadUpTo(match.token))
                    {
                        segment.ahead.addFirst(match);
                        segment.aheadBytes += match.bytes();
                    }
                    else
                    {
                        memory.charged(-match.bytes());
                    }
                }
                total -= matches.size() - kept;
                matches.subList(kept, matches.size()).clear();
            }
        }

        /**
         * Adds the matches found to those of the search, merged by token, then key: the matches of each segment are
         * sorted, and the sort merges these runs.
         */
        private void addMatches()
        {
            List<Match> merged = new ArrayList<>(total);
            for (Found one : found)
                merged.addAll(one.matches);
            merged.sort(ORDER);
            LuceneSearch.this.matches.addAll(merged);
            found.clear();
        }

        /**
         * Drops the matches found.
         */
        private void clear()
        {
            for (Found one : found)
            {
                for (Match match : one.matches)
                    memory.charged(-match.bytes());
            }
            found.clear();
        }
    }

    private final LuceneShardReader reader;
    private final SearchRequest request;
    private final ShardQuery query;
    private final Memory memory;
    private final List<Segment> segments = new ArrayList<>();
    /** The matches of the last window that were not returned yet. */
    private final ArrayDeque<Match> matches = new ArrayDeque<>();
    private final LuceneShardReader.Document document;
    @Nullable
    private Window window;
    private boolean started;
    private Match current;
    /** The last token of the last window, before which every match has been found. */
    private long lastToken = Long.MIN_VALUE;
    private boolean anyWindow;
    /** The width in tokens of the next window, 0 for no limit. */
    private long width;
    private long visited;
    /** The bytes charged for the segments, until they are released. */
    private long segmentBytes;
    private int windows;
    private long searches;
    /** The segment whose candidates are being read, which keeps its plan when the others are released. */
    @Nullable
    private Segment active;
    /** The bytes of matches that a segment reads ahead at most. */
    private long maxAheadBytes;
    private boolean ended;
    private boolean exhausted;
    private boolean closed;

    /**
     * @param budget the most bytes that the search keeps
     */
    LuceneSearch(LuceneShardReader reader, SearchRequest request, long budget)
    {
        this(reader, request, budget, new PatternTerms(reader.maxPatternTerms()));
    }

    @VisibleForTesting
    LuceneSearch(LuceneShardReader reader, SearchRequest request, long budget, PatternTerms patterns)
    {
        this.reader = reader;
        this.request = request;
        this.query = new ShardQuery(request.query());
        this.memory = new Memory(budget, patterns, request.stopped(), this::releaseOther);
        this.document = reader.new Document()
        {
            @Override
            int document()
            {
                checkOpen();
                if (current == null)
                    throw new IllegalStateException("There is no current document");
                return current.document;
            }

            @Override
            LuceneShardReader.LeafValues values()
            {
                return current.values;
            }
        };
    }

    private static boolean isEmpty(int[] ranges)
    {
        for (int i = 0; i < ranges.length; i += 2)
        {
            if (ranges[i] < ranges[i + 1])
                return false;
        }
        return true;
    }

    static boolean isTombstone(LuceneShardReader.LeafValues values, int document) throws IOException
    {
        return values.number(LuceneDocuments.TOMBSTONE, document) != null;
    }

    /**
     * Told of the documents of a segment that match, without the tombstones, in the order of the segment.
     */
    interface MatchVisitor
    {
        /**
         * @return false for a document that is not wanted if it matches, so that the query is not verified on it
         */
        default boolean isWanted(int document) throws IOException
        {
            return true;
        }

        void match(int document) throws IOException;

        /**
         * @return true once no other match is wanted
         */
        default boolean isDone()
        {
            return false;
        }
    }

    interface SegmentVisitor
    {
        void visit(SegmentRead segment) throws IOException;
    }

    /**
     * A segment read for a query.
     */
    static final class SegmentRead
    {
        final LeafReader reader;
        final StoppableReader stoppable;
        /** The first document of each token interval, and the one after its last. */
        final int[] ranges;
        final Memory memory;
        @Nullable
        private final Bits live;
        private final ShardQuery query;
        private final DocumentsWithoutSortKey withoutSortKey;
        @Nullable
        private SegmentMatcher.Plan plan;
        private long visited;

        private SegmentRead(LeafReader reader, int[] ranges, ShardQuery query, DocumentsWithoutSortKey withoutSortKey,
                            Memory memory)
        {
            this.withoutSortKey = withoutSortKey;
            this.reader = reader;
            this.stoppable = new StoppableReader(reader, memory.stopped);
            this.ranges = ranges;
            this.live = LuceneShardReader.documentsOf(reader);
            this.query = query;
            this.memory = memory;
        }

        SegmentMatcher.Plan plan() throws IOException
        {
            if (plan == null)
            {
                plan = query.plan(query.segment(stoppable, memory, true, -1));
                memory.plan();
            }
            return plan;
        }

        /** @see DocumentsWithoutSortKey#of */
        @Nullable
        DocIdSetIterator withoutSortKey(String field, QueryDescription sortable) throws IOException
        {
            return withoutSortKey.of(reader, stoppable, field, sortable, memory);
        }

        /**
         * Tells that a document is examined.
         *
         * @return false when it was replaced or removed
         */
        boolean visit(int document)
        {
            memory.candidate();
            visited++;
            return live == null || live.get(document);
        }

        /**
         * Examines the candidates of the query.
         */
        void scan(MatchVisitor visitor) throws IOException
        {
            LuceneShardReader.LeafValues values = new LuceneShardReader.LeafValues(reader);
            boolean[] matched = new boolean[1];
            SegmentMatcher matcher = plan().open(Long.MAX_VALUE);
            try
            {
                Candidates candidates = new Candidates(matcher, ranges);
                int document = candidates.moveTo(0);
                while (document != SegmentMatcher.END && !visitor.isDone())
                {
                    boolean wanted = visit(document) && visitor.isWanted(document);
                    int next = candidates.next(document, wanted, matched);
                    if (matched[0] && !isTombstone(values, document))
                        visitor.match(document);
                    document = next;
                }
            }
            finally
            {
                matcher.release();
            }
        }
    }

    /**
     * Gives the segments that have documents in the token intervals to a visitor, one after the other.
     *
     * @param memory the bytes that the read may keep, told what it keeps, with the stop signal of the read
     * @return the documents examined
     */
    static long visit(LuceneShardReader reader, QueryDescription query, TokenIntervals intervals, Memory memory,
                      SegmentVisitor visitor) throws IOException
    {
        ShardQuery shardQuery = new ShardQuery(query);
        long visited = 0;
        for (LeafReaderContext leaf : reader.leaves())
        {
            memory.check();
            int[] ranges = LuceneShardReader.documentRanges(leaf.reader(), intervals);
            if (isEmpty(ranges))
                continue;
            memory.reserve(SegmentMatcher.pathBytes(shardQuery.depth(), leaf.reader().maxDoc()));
            memory.charged(SEGMENT_BYTES);
            SegmentRead segment = new SegmentRead(leaf.reader(), ranges, shardQuery, reader.withoutSortKey(),
                                                  memory);
            try
            {
                visitor.visit(segment);
            }
            finally
            {
                if (segment.plan != null)
                    segment.plan.drop();
                memory.releasePatterns();
                memory.charged(-SEGMENT_BYTES);
            }
            visited += segment.visited;
        }
        return visited;
    }

    @VisibleForTesting
    static long count(LuceneShardReader reader, QueryDescription query, TokenIntervals intervals, Memory memory)
    throws IOException
    {
        return count(reader, query, intervals, Long.MAX_VALUE, documents -> {}, memory);
    }

    /**
     * Counts the matches without the tombstones, up to {@code max}.
     */
    static long count(LuceneShardReader reader, QueryDescription query, TokenIntervals intervals, long max,
                      LongConsumer visited, Memory memory) throws IOException
    {
        MatchCount count = new MatchCount(max, visited);
        visit(reader, query, intervals, memory, count);
        return count.count;
    }

    private static final class MatchCount implements MatchVisitor, SegmentVisitor
    {
        private final long max;
        private final LongConsumer visited;
        private long count;

        private MatchCount(long max, LongConsumer visited)
        {
            this.max = max;
            this.visited = visited;
        }

        @Override
        public void visit(SegmentRead segment) throws IOException
        {
            if (isDone())
                return;
            segment.scan(this);
            visited.accept(segment.visited);
        }

        @Override
        public void match(int document)
        {
            count++;
        }

        @Override
        public boolean isDone()
        {
            return count >= max;
        }
    }

    @VisibleForTesting
    Memory memory()
    {
        return memory;
    }

    @VisibleForTesting
    int windows()
    {
        return windows;
    }

    private void checkOpen()
    {
        reader.checkOpen();
        if (closed)
            throw new IllegalStateException("The cursor is closed");
    }

    @Override
    public boolean next() throws IOException
    {
        checkOpen();
        current = null;
        try
        {
            if (!started)
                start();
            while (matches.isEmpty() && !ended)
            {
                memory.check();
                if (isDone())
                {
                    ended = true;
                    exhausted = true;
                }
                else if (visited >= request.maxVisited())
                {
                    ended = true;
                }
                else
                {
                    collectWindow();
                }
            }
            if (ended)
                releaseSegments();
        }
        catch (IOException e)
        {
            releaseSegments();
            throw reader.failure(e);
        }
        catch (RuntimeException | Error e)
        {
            releaseSegments();
            throw e;
        }
        current = matches.poll();
        if (current == null)
            return false;
        memory.charged(-current.bytes());
        return true;
    }

    private void start() throws IOException
    {
        started = true;
        int documents = 0;
        for (LeafReaderContext segment : reader.leaves())
        {
            memory.check();
            int[] ranges = LuceneShardReader.documentRanges(segment.reader(), request.intervals());
            if (!isEmpty(ranges))
            {
                memory.charged(SEGMENT_BYTES);
                segmentBytes += SEGMENT_BYTES;
                segments.add(new Segment(segment.reader(),
                                         new StoppableReader(segment.reader(), request.stopped()), ranges));
                documents = Math.max(documents, segment.reader().maxDoc());
            }
        }
        memory.reserve(SegmentMatcher.pathBytes(query.depth(), documents));
        maxAheadBytes = Math.max(MIN_AHEAD_BYTES, memory.budget() / 4 / Math.max(1, segments.size()));
    }

    /**
     * Drops the plans and matchers of the segments, what they read ahead, and the window being collected.
     */
    private void releaseSegments()
    {
        try
        {
            for (Segment segment : segments)
            {
                segment.dropPlan();
                segment.clearAhead();
            }
        }
        finally
        {
            if (window != null)
            {
                window.clear();
                window = null;
            }
            memory.releasePatterns();
            memory.charged(-segmentBytes);
            segmentBytes = 0;
        }
    }

    private boolean isDone()
    {
        for (Segment segment : segments)
        {
            if (!segment.isFinished())
                return false;
        }
        return true;
    }

    private void collectWindow() throws IOException
    {
        windows++;
        long first = Long.MAX_VALUE;
        long after = anyWindow ? lastToken + 1 : Long.MIN_VALUE;
        long documents = 0;
        Segment largest = null;
        for (Segment segment : segments)
        {
            if (segment.isFinished())
                continue;
            if (!segment.ahead.isEmpty())
                first = Math.min(first, segment.ahead.peekFirst().token);
            if (segment.done)
                continue;
            first = Math.min(first, segment.nextKnown ? segment.nextToken : after);
            long remaining = segment.remaining();
            documents += remaining;
            if (largest == null || remaining > largest.remaining())
                largest = segment;
        }
        long until = lastForDocuments(request.maxVisited() - visited, documents);
        long last = width == 0 || first > Long.MAX_VALUE - (width - 1) ? Long.MAX_VALUE : first + (width - 1);
        last = Math.max(first, Math.min(last, until));
        window = new Window(last, Math.max(first, until));
        for (Segment segment : segments)
        {
            segment.windowStart = segment.position;
            segment.windowAheadKnown = segment.aheadKnown;
            segment.windowAheadEnd = segment.aheadEnd;
            segment.aheadInWindow = false;
            segment.examined = false;
        }
        long target = Math.max(1, request.maxWindowMatches() / 2);
        Segment searchedFirst = null;
        if (width == 0 && largest != null && documents > 0 && largest.isNeeded(window.last))
        {
            // the first segment searched decides where the window ends
            searchedFirst = largest;
            long share = (long) Math.ceil((double) target * largest.remaining() / documents);
            window.search(largest, Math.max(1, share));
            fit(true, null);
        }
        for (Segment segment : segments)
        {
            if (segment != searchedFirst && segment.isNeeded(window.last))
            {
                window.search(segment, request.maxWindowMatches());
                fit(true, null);
            }
        }
        Window collected = window;
        window = null;
        collected.addMatches();
        anyWindow = true;
        lastToken = collected.last;
        if (collected.last != Long.MAX_VALUE)
        {
            double span = (double) collected.last - (double) first + 1;
            double next = collected.total == 0 ? 2 * span : span * target / collected.total;
            width = next >= 0x1p62 ? 0 : Math.max(1, (long) next);
        }
    }

    /**
     * @param maxDocuments the documents that the window can hold
     * @param documents those left in the segments
     * @return the last token of a window of at most that many documents, plus one per segment, but for those of its
     * first token; {@link Long#MAX_VALUE} when they all fit
     */
    private long lastForDocuments(long maxDocuments, long documents) throws IOException
    {
        if (documents <= maxDocuments)
            return Long.MAX_VALUE;
        long last = Long.MAX_VALUE;
        for (Segment segment : segments)
        {
            long remaining = segment.done ? 0 : segment.remaining();
            if (remaining == 0)
                continue;
            long share = Math.max(1, (long) ((double) maxDocuments * remaining / documents));
            if (share >= remaining)
                continue;
            long token = segment.probes.token(segment.documentAt(share));
            last = Math.min(last, token == Long.MIN_VALUE ? token : token - 1);
        }
        return last;
    }

    /**
     * While the search holds more than half of its budget beside the bytes per segment, the segment searched least
     * recently that keeps a plan reads its matches ahead, when it may, and drops its plan and its matcher. After a
     * segment is searched, the matches of the window are left out of what the search holds, so that a window of large
     * matches does not release the segments that the next ones search; when the budget is full inside a segment,
     * they count, so that the window ends only when the plans of the other segments are released.
     *
     * @param ahead whether the segments read ahead, after a segment is searched
     * @param searched a segment being searched, which keeps its plan
     */
    private void fit(boolean ahead, @Nullable Segment searched) throws IOException
    {
        while (memory.bytes() - (ahead ? window.matchBytes : 0) - segmentBytes > memory.budget() / 2)
        {
            Segment coldest = null;
            for (Segment segment : segments)
            {
                if (segment != searched && segment.plan != null && (coldest == null || segment.used < coldest.used))
                    coldest = segment;
            }
            if (coldest == null)
                return;
            if (ahead)
                readAhead(coldest);
            coldest.dropPlan();
        }
    }

    /**
     * Drops the plan and the matcher of the segment searched least recently that keeps a plan, but for the one whose
     * candidates are being read; what it read ahead stays.
     *
     * @return false when no such segment is left
     */
    private boolean releaseOther()
    {
        Segment coldest = null;
        for (Segment segment : segments)
        {
            if (segment != active && segment.plan != null && (coldest == null || segment.used < coldest.used))
                coldest = segment;
        }
        if (coldest == null)
            return false;
        coldest.dropPlan();
        return true;
    }

    /**
     * Reads the matches of a segment that keeps its matcher from its position, up to the last token that the visits
     * allow, and up to the budget, at the end of a token: as many bytes of matches as the segment gave to the windows
     * so far, at least one match and at most {@link #maxAheadBytes}. So a search that reads a few matches reads few
     * ahead, and the matches that a segment reads ahead double each time it is opened again, up to that bound.
     */
    private void readAhead(Segment segment) throws IOException
    {
        Segment previous = active;
        active = segment;
        try
        {
            readAheadOf(segment);
        }
        finally
        {
            active = previous;
        }
    }

    private void readAheadOf(Segment segment) throws IOException
    {
        if (segment.candidates == null || segment.done)
            return;
        long until = window.until;
        long most = Math.min(maxAheadBytes, Math.max(MATCH_BYTES, segment.delivered));
        Candidates candidates = segment.candidates;
        boolean[] matched = new boolean[1];
        boolean any = false;
        long current = 0;
        int document = candidates.moveTo(segment.position);
        while (true)
        {
            if (document == SegmentMatcher.END)
            {
                segment.done = true;
                segment.aheadUpTo(Long.MAX_VALUE);
                break;
            }
            long token = segment.tokens.token(document);
            if (token > until)
            {
                segment.stopAt(document, token);
                segment.aheadUpTo(until);
                break;
            }
            if (any && token != current
                && (segment.aheadBytes >= most || memory.exceeds()))
            {
                segment.stopAt(document, token);
                segment.aheadUpTo(current);
                break;
            }
            if (!any && memory.exceeds())
                return;
            memory.candidate();
            visited++;
            any = true;
            current = token;
            int next = candidates.next(document, segment.isLive(document), matched);
            if (matched[0] && (request.withTombstones() || !isTombstone(segment.values, document)))
            {
                Match match = segment.match(document, token);
                segment.ahead.addLast(match);
                segment.aheadBytes += match.bytes();
            }
            document = next;
        }
        segment.aheadInWindow = true;
    }

    @Override
    public boolean isExhausted()
    {
        checkEnded(ended);
        return exhausted;
    }

    @Override
    public long stopToken()
    {
        checkEnded(ended && !exhausted);
        return lastToken;
    }

    private void checkEnded(boolean condition)
    {
        checkOpen();
        if (!condition)
            throw new IllegalStateException("The search is not in the state that this call needs");
    }

    @Override
    public long visited()
    {
        checkOpen();
        return visited;
    }

    @Override
    public long token() throws IOException
    {
        return document.token();
    }

    @Override
    public Bytes key() throws IOException
    {
        return document.key();
    }

    @Override
    public boolean isTombstone() throws IOException
    {
        return document.isTombstone();
    }

    @Override
    public boolean hasValue(FieldDescription field) throws IOException
    {
        return document.hasValue(field);
    }

    @Override
    public long longValue(FieldDescription field) throws IOException
    {
        return document.longValue(field);
    }

    @Override
    public Bytes bytesValue(FieldDescription field) throws IOException
    {
        return document.bytesValue(field);
    }

    @Override
    public void close()
    {
        current = null;
        boolean wasClosed = closed;
        closed = true;
        try
        {
            releaseSegments();
        }
        finally
        {
            for (Match match : matches)
                memory.charged(-match.bytes());
            matches.clear();
            if (!wasClosed)
            {
                reader.patternTermsRead(memory.patterns().read());
                if (memory.closings() > 0)
                    reader.readInReducedMode(memory, request.query());
            }
        }
    }
}
