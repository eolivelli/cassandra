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
import java.util.OptionalLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import javax.annotation.Nullable;

/**
 * A view of the documents of a shard at one point in time: updates, refreshes, merges and commits do not change it. It
 * can be used by several threads.
 * <p>
 * It belongs to who acquired it, who closes it after its cursors. It stays usable when the engine is closed or fails.
 * Until it is closed, the files it reads take disk space.
 * <p>
 * A method that finds a damaged file throws {@link EngineFailedException}, and the engine the reader comes from fails.
 * For a reader of a {@link PinnedCommit} this holds unless the damaged file is known to be used by pinned commits only:
 * then the method throws another {@link IOException}, and the engine goes on.
 */
public interface ShardReader extends AutoCloseable
{
    /**
     * Finds the document of a key, a tombstone included. The full key is compared, not only its term.
     *
     * @return null when the key has no document in this view
     */
    @Nullable
    StoredDocument lookup(DocumentKey key) throws IOException;

    /**
     * Starts a search. With {@link QueryDescription#everyDocument} and tombstones it reads the whole view, or a part of
     * the ring, in token order: the way to read one value of every document.
     */
    SearchCursor search(SearchRequest request) throws IOException;

    /**
     * Counts all the documents that match, without the tombstones.
     *
     * @see #count(QueryDescription, TokenIntervals, long, LongConsumer, BooleanSupplier)
     */
    default long count(QueryDescription query, TokenIntervals intervals, BooleanSupplier stopped) throws IOException
    {
        return count(query, intervals, Long.MAX_VALUE, documents -> {}, stopped);
    }

    /**
     * Counts the documents that match, without the tombstones, up to {@code max}: then it examines no more of them.
     * Every member of the query is checked, none is left to the caller.
     *
     * @param max at least 1
     * @param visited told how many documents were examined, several times in a long count
     * @param stopped as {@link SearchRequest#stopped}
     * @return the number of matches, {@code max} when there are more
     * @throws OperationStoppedException when {@code stopped} answers true
     */
    long count(QueryDescription query, TokenIntervals intervals, long max, LongConsumer visited,
               BooleanSupplier stopped) throws IOException;

    /**
     * Finds the entries of a sorted search: adds to {@code best} the documents that match and are among its best ones.
     * Every member of the query is checked, none is left to the caller. Tombstones are left out; expired documents are
     * returned, unless the query excludes them.
     * <p>
     * The token intervals of the shards read with one {@link BestEntries} must be disjoint. Its entries are complete
     * once this returned for each of them, and of no use after an exception.
     * <p>
     * Beside the bytes of a search it holds at most {@link BestEntries#maxBytes} more, for the entries of one segment,
     * and some tens of KiB.
     *
     * @param query must match documents of {@code sortable} only: the caller looks at the others apart. This is not
     * checked, and a document that breaks it can be left out unseen
     * @param sortable the documents that should have the sort keys of the order, whatever the filter. What is found of
     * it is kept for the next sorts, so there must be few different ones
     * @param stopped as {@link SearchRequest#stopped}
     * @return how many documents were examined
     * @throws OperationStoppedException when {@code stopped} answers true
     * @throws MissingSortKeyException when a document that matches has no value for a field of the order, wherever the
     * entries end
     */
    long findBest(QueryDescription query, QueryDescription sortable, TokenIntervals intervals, BestEntries best,
                  BooleanSupplier stopped) throws IOException;

    /**
     * Adds what the segments of the view say of the tokens of a text. The work is a look-up for each token and segment.
     * When it fails nothing is added.
     *
     * @param stopped as {@link SearchRequest#stopped}
     * @throws OperationStoppedException when {@code stopped} answers true
     */
    void addStatistics(TextStatistics statistics, BooleanSupplier stopped) throws IOException;

    /**
     * Finds the entries of a search by score: adds to {@code best} those of the documents that match, have a token of
     * the text, and are among its best ones by the BM25 score of the text. The documents that cannot be among them are
     * passed over without a score where the segment tells so. As
     * {@link #findBest(QueryDescription, QueryDescription, TokenIntervals, BestEntries, BooleanSupplier)} otherwise,
     * but it keeps no entry beside those of {@code best}, in the order {@link SortOrder#byScore}.
     *
     * @param statistics with the text, of all the shards whose scores are compared
     * @return how many documents were examined
     */
    long findBest(QueryDescription query, TextStatistics statistics, TokenIntervals intervals, BestEntries best,
                  BooleanSupplier stopped) throws IOException;

    /**
     * Estimates the cost of a query: how many documents of the whole view its lead clause gives. It runs no search and
     * does not look at the token intervals or at the other clauses. The documents of the view are those of its
     * segments, removed ones that still take space included.
     * <ul>
     * <li>a query on a field: the sum, over the values that the query accepts, of the documents that have the value, at
     * most the documents of the view. A document with two of them counts twice. Of a set of more than 256 values, 256
     * spread over the set are counted, and their sum is scaled to the size of the set. Of a range of more than 256
     * terms, the first 256 are counted, and their sum is scaled to the number of terms between the bounds when the
     * field has values per document; otherwise the range counts as all the documents that have the field. A wildcard
     * counts as the range of the terms that begin with its literal start, whether its pattern accepts them or not: that
     * is more than its matches when the pattern accepts few of them, and can be less when the terms after the first 256
     * have more documents than those. A range of points counts them all;</li>
     * <li>a conjunction: the lowest estimate of its members;</li>
     * <li>a disjunction: the sum of its members, at most the documents of the view;</li>
     * <li>{@link QueryDescription#andNot}: that of the query that is included;</li>
     * <li>{@link QueryDescription#everyDocument}: the documents of the view; {@link QueryDescription#noDocument}:
     * 0.</li>
     * </ul>
     * The work is bounded, to about 4,096 terms, and values and ranges of points: after it, a query on a field is estimated from
     * the statistics of the field, a set of terms as its number of values times the mean documents of a term of the
     * field, any other query as all the documents that have the field. A conjunction ends at a member estimated at 0,
     * and a disjunction when its sum reaches the documents of the view.
     * <p>
     * Tombstones are counted. The number can come from the largest segments, scaled to the documents of the view: it is
     * neither an upper nor a lower bound of the matches, and 0 does not prove that there is none. A scaled sum takes
     * the values that were not counted to be as frequent as those that were. The estimate is exact as defined here when
     * the view is one segment without removed documents, no set passes 256 values and no range 256 terms in it, and the
     * bound on the work is not reached.
     */
    long estimateMatches(QueryDescription query) throws IOException;

    /**
     * @return the documents of the segments of the view, tombstones and removed ones that still take space included
     */
    long documents();

    /**
     * @return the segments of the view
     */
    int segments();

    /**
     * Finds where to cut a shard in two. It is the median of the middle tokens of the segments, weighted by their
     * documents, so at least about a quarter of the documents have a token up to it, and about a quarter have it or a
     * higher one. Tombstones are counted. Removed documents that still take space may be counted too, so this holds
     * when few of those in the intervals were removed: for a part of a split give its tokens, not the whole ring.
     *
     * @param intervals the documents to consider
     * @return a token in the intervals, empty when they have no document
     */
    OptionalLong medianToken(TokenIntervals intervals) throws IOException;

    /**
     * Closing twice has no effect. Every other method, and those of its cursors and documents, throw an
     * {@link IllegalStateException} afterwards.
     */
    @Override
    void close() throws IOException;
}
