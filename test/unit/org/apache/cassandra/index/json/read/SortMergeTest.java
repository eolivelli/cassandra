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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import javax.annotation.Nullable;

import org.junit.Test;

import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The merge of the entries of simulated replicas. A row is a number, its key; it has one sort key, a byte.
 */
public class SortMergeTest
{
    private static final SortOrder ORDER = SortOrder.of(List.of(SortOrder.Field.ascending(Fields.ID_SORT_KEY)));

    private final SortMemoryTest.Space space = new SortMemoryTest.Space(1 << 20, 1 << 20);
    private long rowBytes = 10;
    /** What each replica says. */
    private long undecided;
    private int maxUndecidedReads = 1000;
    /** The entries of the index of each replica, in order: sort key by key. */
    private final List<List<SortPosition>> indexes = new ArrayList<>();
    /** The entries that each replica gives apart, with each answer, those after its start. */
    private final Map<Integer, List<SortPosition>> apart = new HashMap<>();
    /** Where the rows are now, when it is not where the index has them; null for one that does not match. */
    private final Map<Bytes, SortPosition> moved = new HashMap<>();

    private final List<SortMerge.Request> requests = new ArrayList<>();
    /** The least key of a row by score that matches. */
    private int firstMatch;
    private final List<Integer> readSizes = new ArrayList<>();
    private final Set<Bytes> read = new HashSet<>();
    @Nullable
    private Bytes readAgain;

    private static SortPosition position(int sortKey, int key)
    {
        return new SortPosition(List.of(Bytes.wrap((byte) sortKey)), key, Bytes.wrap((byte) key));
    }

    private static List<SortPosition> entries(int... sortKeys)
    {
        List<SortPosition> entries = new ArrayList<>();
        for (int sortKey : sortKeys)
            entries.add(position(sortKey, sortKey));
        return entries;
    }

    private SortMerge.Page<Integer> page(@Nullable SortPosition pageStart, long skip, int wanted, int maxRequest)
    {
        List<Double> shares = Collections.nCopies(indexes.size(), 1.0 / indexes.size());
        SortMerge.Rows<Integer> rows = new SortMerge.Rows<Integer>()
        {
            @Override
            public Map<SortPosition, Integer> read(List<SortPosition> entries)
            {
                return SortMergeTest.this.read(entries);
            }

            @Override
            public long size(Integer row)
            {
                return rowBytes;
            }

            @Override
            public long largest()
            {
                return read.isEmpty() ? 0 : rowBytes;
            }
        };
        try (SortMemory memory = new SortMemory(space))
        {
            return new SortMerge<>(ORDER, asked -> new SortMerge.Answers(search(pageStart, asked), List.of()), rows,
                                   shares, pageStart, skip, wanted, 128, maxRequest, maxUndecidedReads,
                                   memory).run();
        }
        finally
        {
            assertThat(space.reserved).isZero();
        }
    }

    private List<SortAnswer> search(@Nullable SortPosition pageStart, List<SortMerge.Request> asked)
    {
        List<SortAnswer> answers = new ArrayList<>();
        for (SortMerge.Request request : asked)
        {
            requests.add(request);
            List<SortAnswer.Entry> entries = new ArrayList<>();
            boolean isLast = true;
            for (SortPosition entry : indexes.get(request.replica))
            {
                if (pageStart != null && ORDER.compare(entry, pageStart) <= 0
                    || request.continueAfter != null && ORDER.compare(entry, request.continueAfter) <= 0)
                    continue;
                if (entries.size() == request.maxEntries)
                {
                    isLast = false;
                    break;
                }
                entries.add(new SortAnswer.Entry(entry, false));
            }
            SortPosition bound = isLast ? null : entries.get(entries.size() - 1).position;
            for (SortPosition entry : apart.getOrDefault(request.replica, List.of()))
            {
                if (request.continueAfter == null || ORDER.compare(entry, request.continueAfter) > 0)
                    entries.add(new SortAnswer.Entry(entry, true));
            }
            Map<SortAnswer.Note, Long> notes = Map.of(SortAnswer.Note.UNDECIDED_DOCUMENTS, undecided);
            answers.add(new SortAnswer(entries, bound, List.of(), List.of(), notes, SortAnswer.Counters.NONE));
        }
        return answers;
    }

    private Map<SortPosition, Integer> read(List<SortPosition> entries)
    {
        readSizes.add(entries.size());
        Map<SortPosition, Integer> rows = new HashMap<>();
        for (SortPosition entry : entries)
        {
            assertThat(read.add(entry.key()) || entry.key().equals(readAgain)).as("read once").isTrue();
            SortPosition now = moved.getOrDefault(entry.key(), entry);
            if (now != null)
                rows.put(now, (int) now.key().array()[0]);
        }
        return rows;
    }

    private void replica(int... sortKeys)
    {
        indexes.add(entries(sortKeys));
    }

    @Test
    public void testMergeOfReplicas()
    {
        replica(1, 4, 7);
        replica(2, 3, 9);
        replica();
        SortMerge.Page<Integer> page = page(null, 0, 10, 1000);
        assertThat(page.rows).containsExactly(1, 2, 3, 4, 7, 9);
        assertThat(page.end).isEqualTo(position(9, 9));
        assertThat(page.isLast).isTrue();
        assertThat(requests).hasSize(3);
    }

    /** The rows of the page are those of one replica, and only that one is asked again. */
    @Test
    public void testAnswersThatAreCut()
    {
        replica(1, 2, 3, 4, 5, 6, 7, 8);
        replica(20, 21, 22, 23, 24);
        SortMerge.Page<Integer> page = page(null, 0, 6, 2);
        assertThat(page.rows).containsExactly(1, 2, 3, 4, 5, 6);
        assertThat(page.isLast).isFalse();
        // the bound of the second replica holds nothing back
        assertThat(requests).extracting(request -> request.replica).containsExactly(0, 1, 0, 0);
        assertThat(requests.get(2).continueAfter).isEqualTo(position(2, 2));
        assertThat(requests.get(3).continueAfter).isEqualTo(position(4, 4));
    }

    /** An entry after the bound of a replica waits for the rest of that replica. */
    @Test
    public void testBoundBeforeTheEntriesOfAnother()
    {
        replica(1, 3, 5);
        replica(4, 6);
        assertThat(page(null, 0, 4, 1).rows).containsExactly(1, 3, 4, 5);
        // no row was read before those that precede it were known
        assertThat(readSizes).startsWith(1, 1, 1);
    }

    @Test
    public void testLaterRequestsAskForMore()
    {
        int[] sortKeys = new int[120];
        for (int i = 0; i < sortKeys.length; i++)
        {
            sortKeys[i] = i + 1;
            // only the last rows match
            if (i < 40)
                moved.put(Bytes.wrap((byte) (i + 1)), null);
        }
        replica(sortKeys);
        assertThat(page(null, 0, 2, 40).rows).containsExactly(41, 42);
        assertThat(requests).extracting(request -> request.maxEntries).containsExactly(12, 40);
        // each window is twice the one before at least, as none of its rows matched, up to the entries that are there
        assertThat(readSizes).containsExactly(2, 10, 20, 20);
    }

    @Test
    public void testRowsThatMoved()
    {
        replica(1, 2, 3, 4, 5, 6);
        // later but in the page, after the page, and not matching any more
        moved.put(Bytes.wrap((byte) 1), position(5, 1));
        moved.put(Bytes.wrap((byte) 2), position(50, 2));
        moved.put(Bytes.wrap((byte) 3), null);
        // earlier than the index has it
        moved.put(Bytes.wrap((byte) 6), position(0, 6));
        SortMerge.Page<Integer> page = page(null, 0, 3, 1000);
        assertThat(page.rows).containsExactly(6, 4, 1);
        assertThat(page.end).isEqualTo(position(5, 1));
        assertThat(page.isLast).isFalse();
    }

    /** A document that changes between two requests has a second entry. */
    @Test
    public void testKeyWithTwoEntries()
    {
        indexes.add(List.of(position(1, 1), position(2, 2), position(3, 1), position(4, 4)));
        moved.put(Bytes.wrap((byte) 1), position(3, 1));
        assertThat(page(null, 0, 10, 2).rows).containsExactly(2, 1, 4);
    }

    @Test
    public void testPageStart()
    {
        replica(1, 2, 3, 4);
        // of the page before
        moved.put(Bytes.wrap((byte) 4), position(1, 4));
        assertThat(page(position(2, 2), 0, 10, 1000).rows).containsExactly(3);
    }

    /** Entries whose row is gone or moved do not count. */
    @Test
    public void testSkipCountsRows()
    {
        replica(1, 3, 5, 7);
        replica(2, 4, 6);
        moved.put(Bytes.wrap((byte) 2), null);
        moved.put(Bytes.wrap((byte) 7), position(1, 7));
        // it was passed over before 7 was found to precede it
        readAgain = Bytes.wrap((byte) 4);
        SortMerge.Page<Integer> page = page(null, 3, 2, 2);
        // 1, 7 and 3 are skipped
        assertThat(page.rows).containsExactly(4, 5);
        assertThat(page.end).isEqualTo(position(5, 5));
        assertThat(page.isLast).isFalse();
        read.clear();
        page = page(null, 6, 2, 1000);
        assertThat(page.rows).isEmpty();
        assertThat(page.end).isNull();
        assertThat(page.isLast).isTrue();
    }

    /** Entries out of place do not say how far a replica went. */
    @Test
    public void testEntriesOutOfPlace()
    {
        replica(2, 4, 6);
        replica(5);
        apart.put(0, entries(3, 9));
        apart.put(1, entries(1));
        assertThat(page(null, 0, 7, 1).rows).containsExactly(1, 2, 3, 4, 5, 6, 9);
    }

    /** They come with every answer, and take memory once. */
    @Test
    public void testRepeatedEntriesOutOfPlace()
    {
        int[] sortKeys = new int[100];
        List<SortPosition> repeated = new ArrayList<>();
        for (int i = 0; i < sortKeys.length; i++)
        {
            sortKeys[i] = i + 1;
            repeated.add(position(200, 101 + i));
        }
        replica(sortKeys);
        apart.put(0, repeated);
        assertThat(page(null, 0, 100, 1).rows).hasSize(100).startsWith(1, 2, 3).endsWith(99, 100);
        assertThat(requests).hasSize(100);
    }

    @Test
    public void testEndOfTheRows()
    {
        replica(1, 2, 3);
        assertThat(page(null, 0, 3, 1000).isLast).isTrue();
        read.clear();
        assertThat(page(null, 0, 2, 1000).isLast).isFalse();
        read.clear();
        SortMerge.Page<Integer> empty = page(position(3, 3), 0, 2, 1000);
        assertThat(empty.rows).isEmpty();
        assertThat(empty.end).isNull();
        assertThat(empty.isLast).isTrue();
    }

    @Test
    public void testRowsAreReadInWindows()
    {
        int[] sortKeys = new int[120];
        for (int i = 0; i < sortKeys.length; i++)
            sortKeys[i] = i + 1;
        replica(sortKeys);
        assertThat(page(null, 0, 5, 1000).rows).containsExactly(1, 2, 3, 4, 5);
        assertThat(readSizes).containsExactly(5);

        // a margin is read once a row does not match
        read.clear();
        readSizes.clear();
        moved.put(Bytes.wrap((byte) 3), null);
        assertThat(page(null, 0, 5, 1000).rows).containsExactly(1, 2, 4, 5, 6);
        assertThat(readSizes).containsExactly(5, 10);
    }

    /** The entries that do not match any more end the page before its time does. */
    @Test
    public void testTooManyRowsRead()
    {
        int[] sortKeys = new int[120];
        for (int i = 0; i < sortKeys.length; i++)
        {
            sortKeys[i] = i + 1;
            moved.put(Bytes.wrap((byte) (i + 1)), null);
        }
        replica(sortKeys);
        assertThatThrownBy(() -> page(null, 0, 1, 60)).isInstanceOf(SortMerge.OldRowsException.class)
                                                      .hasMessageContaining("read more than 70 rows for 1");
        assertThat(read.size()).isBetween(50, 70);

        // as many more as there are documents that only the row decides
        read.clear();
        undecided = 20;
        assertThatThrownBy(() -> page(null, 0, 1, 60)).isInstanceOf(SortMerge.OldRowsException.class)
                                                      .hasMessageContaining("read more than 90 rows for 1, and ")
                                                      .hasMessageContaining("not decide on 20 documents");
        read.clear();
        undecided = 50;
        assertThat(page(null, 0, 1, 60).rows).isEmpty();
        assertThat(read).hasSize(120);
        read.clear();
        maxUndecidedReads = 40;
        assertThatThrownBy(() -> page(null, 0, 1, 60)).isInstanceOf(SortMerge.TooManyUndecidedException.class)
                                                      .hasMessageContaining("max_rejected_candidates (40 ");
    }

    /** The rows passed over are not kept; a page that does not fit fails. */
    @Test
    public void testLargeRows()
    {
        int[] sortKeys = new int[120];
        for (int i = 0; i < sortKeys.length; i++)
            sortKeys[i] = i + 1;
        replica(sortKeys);
        rowBytes = 30_000;
        assertThat(page(null, 110, 5, 1000).rows).containsExactly(111, 112, 113, 114, 115);
        assertThat(readSizes.get(0)).isEqualTo(32);
        // as many as fit
        assertThat(readSizes.subList(1, readSizes.size())).allMatch(size -> size <= 34);
        read.clear();
        assertThat(page(null, 0, 30, 1000).rows).hasSize(30);
        read.clear();
        assertThatThrownBy(() -> page(null, 0, 40, 1000)).isInstanceOf(IndexResultTooLargeException.class)
                                                         .hasMessageContaining("use a lower LIMIT");
    }

    private static SortPosition scored(double score, int key)
    {
        return SortPosition.ofScore((float) score, key, Bytes.wrap((byte) key));
    }

    /**
     * A replica whose entries do not fit is asked again for them with all the bytes that are free. When they do not
     * fit either the page is refused: more of the entries can match, and no other request would give them.
     */
    @Test
    public void testEntriesByScoreThatDoNotFit()
    {
        SortPosition[] index = IntStream.rangeClosed(1, 60).mapToObj(k -> scored(100 - k, k))
                                        .toArray(SortPosition[]::new);
        for (int maxRequest : new int[]{ 20, 1000 })
        {
            assertThat(pageOfEntriesThatFit(20, maxRequest, index, 5, 60).rows).hasSize(20);
            assertThat(requests).extracting(request -> request.takesAllBytes).containsExactly(false, true);
            assertThatThrownBy(() -> pageOfEntriesThatFit(20, maxRequest, index, 5, 19))
            .isInstanceOf(IndexResultTooLargeException.class)
            .hasMessageContaining("a page of its sort needs more than json_index.search_merge_space");
            assertThat(requests).hasSize(2);
            // they are enough for the page
            assertThat(pageOfEntriesThatFit(5, maxRequest, index, 5, 5).rows).hasSize(5);
            assertThat(requests).hasSize(1);
        }
    }

    /** Once the entries need more bytes than expected, each later request may take them. */
    @Test
    public void testLaterRequestsForEntriesThatDidNotFit()
    {
        SortPosition[] index = IntStream.rangeClosed(1, 120).mapToObj(k -> scored(200 - k, k))
                                        .toArray(SortPosition[]::new);
        firstMatch = 119;
        assertThat(pageOfEntriesThatFit(2, 1000, index, 5, 120).rows).hasSize(2);
        assertThat(requests).extracting(request -> request.maxEntries).containsExactly(12, 48, 192);
        assertThat(requests).extracting(request -> request.takesAllBytes).containsExactly(false, true, true);
    }

    /**
     * @param first how many entries fit in what the first request may take
     * @param all how many fit in all the bytes
     */
    private SortMerge.Page<Integer> pageOfEntriesThatFit(int wanted, int maxRequest, SortPosition[] index, int first,
                                                         int all)
    {
        SortMerge.Rows<Integer> rows = new SortMerge.Rows<>()
        {
            @Override
            public Map<SortPosition, Integer> read(List<SortPosition> entries)
            {
                Map<SortPosition, Integer> found = new HashMap<>();
                for (SortPosition entry : entries)
                {
                    int key = entry.key().array()[0];
                    if (key >= firstMatch)
                        found.put(entry, key);
                }
                return found;
            }

            @Override
            public long size(Integer row)
            {
                return rowBytes;
            }

            @Override
            public long largest()
            {
                return rowBytes;
            }
        };
        SortMerge.Replicas replicas = asked -> {
            SortMerge.Request request = asked.get(0);
            requests.add(request);
            int fitting = request.takesAllBytes ? all : first;
            SortAnswer answer = scoredAnswer(Math.min(request.maxEntries, fitting), index);
            if (fitting < Math.min(request.maxEntries, index.length))
                answer = new SortAnswer(answer.entries, answer.bound, List.of(), List.of(),
                                        Map.of(SortAnswer.Note.ENTRIES_THAT_FIT, (long) fitting),
                                        SortAnswer.Counters.NONE);
            return new SortMerge.Answers(List.of(answer), List.of());
        };
        requests.clear();
        try (SortMemory memory = new SortMemory(space))
        {
            return new SortMerge<>(SortOrder.byScore(), replicas, rows, List.of(1.0), null, 0, wanted, 128, maxRequest,
                                   maxUndecidedReads, memory).run();
        }
        finally
        {
            assertThat(space.reserved).isZero();
        }
    }

    private static SortAnswer scoredAnswer(int maxEntries, SortPosition... index)
    {
        List<SortAnswer.Entry> entries = new ArrayList<>();
        for (int i = 0; i < Math.min(maxEntries, index.length); i++)
            entries.add(SortAnswer.Entry.scored(index[i], index[i].key().array()[0] % 10 == 0));
        return new SortAnswer(entries, index.length > maxEntries ? index[maxEntries - 1] : null, List.of(), List.of(),
                              Map.of(), SortAnswer.Counters.NONE);
    }

    /**
     * @param indexes for each request of one replica, what its index has by then
     * @param gone the keys whose row does not match any more
     */
    private SortMerge.Page<Integer> pageByScore(int wanted, int maxRequest, Set<Integer> gone,
                                                SortPosition[]... indexes)
    {
        SortMerge.Rows<Integer> rows = new SortMerge.Rows<>()
        {
            @Override
            public Map<SortPosition, Integer> read(List<SortPosition> entries)
            {
                Map<SortPosition, Integer> found = new HashMap<>();
                for (SortPosition entry : entries)
                {
                    assertThat(read.add(entry.key())).as("read once").isTrue();
                    int key = entry.key().array()[0];
                    if (!gone.contains(key))
                        found.put(entry, key);
                }
                return found;
            }

            @Override
            public long size(Integer row)
            {
                return rowBytes;
            }

            @Override
            public long largest()
            {
                return read.isEmpty() ? 0 : rowBytes;
            }
        };
        SortMerge.Replicas replicas = asked -> {
            assertThat(asked).hasSize(1);
            requests.add(asked.get(0));
            SortPosition[] index = indexes[Math.min(requests.size(), indexes.length) - 1];
            return new SortMerge.Answers(List.of(scoredAnswer(asked.get(0).maxEntries, index)), List.of());
        };
        read.clear();
        requests.clear();
        try (SortMemory memory = new SortMemory(space))
        {
            return new SortMerge<>(SortOrder.byScore(), replicas, rows, List.of(1.0), null, 0, wanted, 128, maxRequest,
                                   maxUndecidedReads, memory).run();
        }
        finally
        {
            assertThat(space.reserved).isZero();
        }
    }

    /**
     * The scores change between two requests: the next one starts again, and the keys of the entries used are passed
     * over, wherever they are now.
     */
    @Test
    public void testSortByScore()
    {
        SortPosition[] first = { scored(9, 1), scored(8, 20), scored(7, 3), scored(6, 4), scored(5, 30) };
        SortPosition[] second = { scored(9.5, 3), scored(9.2, 1), scored(7.7, 20), scored(5.5, 5), scored(5.2, 4),
                                  scored(5.1, 30) };
        SortMerge.Page<Integer> page = pageByScore(3, 3, Set.of(), first, second);
        assertThat(page.rows).containsExactly(1, 20, 3);
        assertThat(page.lacksEntries).isFalse();
        assertThat(page.cutTexts).isEqualTo(1);
        assertThat(requests).hasSize(1);

        page = pageByScore(3, 1000, Set.of(1, 20), first);
        assertThat(page.rows).containsExactly(3, 4, 30);
        assertThat(page.cutTexts).isEqualTo(1);

        int[] gone = IntStream.rangeClosed(1, 40).toArray();
        SortPosition[] many = IntStream.rangeClosed(1, 60).mapToObj(k -> scored(100 - k, k))
                                       .toArray(SortPosition[]::new);
        SortPosition[] changed = IntStream.rangeClosed(1, 60).mapToObj(k -> scored(300 - k, k))
                                          .toArray(SortPosition[]::new);
        Set<Integer> old = new HashSet<>();
        for (int key : gone)
            old.add(key);
        page = pageByScore(2, 1000, old, many, changed);
        assertThat(page.rows).containsExactly(41, 42);
        assertThat(page.lacksEntries).isFalse();
        assertThat(requests.size()).isGreaterThan(1);
        assertThat(requests.get(1).maxEntries).isGreaterThan(requests.get(0).maxEntries);

        // not as many as it takes: the rows found are given, and the page says it
        page = pageByScore(5, 42, old, many, changed);
        assertThat(page.rows).containsExactly(41, 42);
        assertThat(page.lacksEntries).isTrue();
        assertThat(requests.get(requests.size() - 1).maxEntries).isEqualTo(42);
    }
}
