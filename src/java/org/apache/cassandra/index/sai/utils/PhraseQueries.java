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

package org.apache.cassandra.index.sai.utils;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;

/**
 * Shared machinery of the {@code col : phrase('...')} pseudo-function (opensearch-catchup W3-phrase,
 * text-queries Area 2), with Lucene {@code match_phrase} semantics:
 * <ul>
 *     <li>the queried phrase is analyzed with the index's <b>query</b> analyzer, preserving token positions
 *     (accumulated from {@link AbstractAnalyzer#getPositionIncrement()}, so filters that remove tokens, e.g.
 *     stopwords, leave gaps);</li>
 *     <li>an indexed value matches iff there is an anchor position {@code p} such that, for every query token
 *     {@code i} with normalized position offset {@code o_i}, the value's analysis (with the <b>index</b>
 *     analyzer) contains that token at position {@code p + o_i}.</li>
 * </ul>
 * The same adjacency predicate ({@link #adjacencyExists}) is evaluated by the index searchers against the
 * positions stored in the {@code POSITIONS} component and by the row post-filters against re-analyzed values,
 * keeping index results and post-filtering (e.g. replica filtering protection) in exact agreement.
 */
public final class PhraseQueries
{
    /**
     * Maximum number of analyzed tokens a phrase query may contain ({@code cassandra.sai.max_phrase_tokens}).
     * Captured at class load, NOT re-read per query, and validated independently on the coordinator and on
     * each replica — the property must therefore be uniform across the cluster: a stricter replica would fail
     * mid-read (surfacing as a read failure) for a phrase the coordinator accepted.
     */
    public static final int MAX_PHRASE_TOKENS = CassandraRelevantProperties.SAI_MAX_PHRASE_TOKENS.getInt();

    public static final String EMPTY_PHRASE_ERROR =
    "The phrase() argument on column %s must produce at least one token with the configured query analyzer";
    public static final String TOO_MANY_PHRASE_TOKENS_ERROR =
    "The phrase() argument on column %s produced %d tokens, exceeding the maximum of %d " +
    "(settable with the system property " + CassandraRelevantProperties.SAI_MAX_PHRASE_TOKENS.getKey() + ')';

    private PhraseQueries()
    {
    }

    /**
     * The ordered tokens produced by analyzing a value, together with the token position of each token
     * (Lucene semantics, i.e. accumulated position increments, so token-removing filters leave gaps).
     */
    public static final class Tokens
    {
        public final List<ByteBuffer> tokens;
        /** Token position of each token, parallel to {@link #tokens}; ascending. */
        public final int[] positions;

        public Tokens(List<ByteBuffer> tokens, int[] positions)
        {
            assert tokens.size() == positions.length;
            this.tokens = tokens;
            this.positions = positions;
        }

        public int size()
        {
            return tokens.size();
        }
    }

    /**
     * Analyzes the given value with an analyzer of the given factory, tracking token positions.
     */
    public static Tokens analyze(AbstractAnalyzer.AnalyzerFactory factory, ByteBuffer value)
    {
        AbstractAnalyzer analyzer = factory.create();
        try
        {
            analyzer.reset(value.duplicate());
            List<ByteBuffer> tokens = new ArrayList<>();
            List<Integer> positions = new ArrayList<>();
            int position = -1;
            while (analyzer.hasNext())
            {
                ByteBuffer token = analyzer.next();
                tokens.add(token.duplicate());
                // guard against a (technically invalid) leading zero increment producing a negative position,
                // mirroring ByteLimitedMaterializer#materializeTokensWithPositions on the write path
                position = Math.max(0, position + analyzer.getPositionIncrement());
                positions.add(position);
            }
            int[] positionsArray = new int[positions.size()];
            for (int i = 0; i < positionsArray.length; i++)
                positionsArray[i] = positions.get(i);
            return new Tokens(tokens, positionsArray);
        }
        finally
        {
            analyzer.end();
        }
    }

    /**
     * Validates an analyzed query phrase: it must produce at least one token and at most
     * {@link #MAX_PHRASE_TOKENS} tokens.
     *
     * @throws InvalidRequestException otherwise
     */
    public static void validateQueryPhrase(Tokens queryPhrase, String columnName)
    {
        if (queryPhrase.size() == 0)
            throw new InvalidRequestException(String.format(EMPTY_PHRASE_ERROR, columnName));
        if (queryPhrase.size() > MAX_PHRASE_TOKENS)
            throw new InvalidRequestException(String.format(TOO_MANY_PHRASE_TOKENS_ERROR,
                                                            columnName, queryPhrase.size(), MAX_PHRASE_TOKENS));
    }

    /**
     * Position-aware phrase evaluation over an already-analyzed value: whether the query tokens occur in the
     * indexed value's analysis at consecutive positions (respecting the position increments of both analyses).
     *
     * @param indexed the analysis of the stored value with the <b>index</b> analyzer
     * @param query the analysis of the queried phrase with the <b>query</b> analyzer
     */
    public static boolean matches(Tokens indexed, Tokens query)
    {
        if (query.size() == 0)
            return false;

        // Positions of each DISTINCT QUERY token only, accumulated in one pass over the indexed tokens with
        // primitive growth: this runs per candidate row of the post-filter (including rows the exact
        // positions-verified index path already accepted, since the FilterTree backstop is unconditional), so
        // building boxed maps over every token of the document — most of which the query never mentions — was
        // per-row garbage proportional to the document length. Token buffers are exact analyzer output bytes,
        // so content-based ByteBuffer equality is the same equality the terms dictionary lookup uses.
        Map<ByteBuffer, int[]> positionsByQueryToken = new HashMap<>(query.size() * 2);
        Map<ByteBuffer, Integer> countsByQueryToken = new HashMap<>(query.size() * 2);
        for (int i = 0; i < query.size(); i++)
            positionsByQueryToken.putIfAbsent(query.tokens.get(i), new int[4]);

        for (int i = 0; i < indexed.size(); i++)
        {
            ByteBuffer token = indexed.tokens.get(i);
            int[] positions = positionsByQueryToken.get(token);
            if (positions == null)
                continue; // not a query token: nothing to accumulate
            int count = countsByQueryToken.merge(token, 1, Integer::sum);
            if (count > positions.length)
            {
                positions = java.util.Arrays.copyOf(positions, positions.length * 2);
                positionsByQueryToken.put(token, positions);
            }
            positions[count - 1] = indexed.positions[i];
        }
        // analysis emits positions in ascending order, so each token's positions array is already sorted

        int[][] positionsPerQueryToken = new int[query.size()][];
        int[] offsets = new int[query.size()];
        for (int i = 0; i < query.size(); i++)
        {
            ByteBuffer token = query.tokens.get(i);
            Integer count = countsByQueryToken.get(token);
            if (count == null)
                return false; // query token absent from the value
            int[] positions = positionsByQueryToken.get(token);
            // trim the growth slack so adjacencyExists sees exact lengths
            if (positions.length != count)
            {
                positions = java.util.Arrays.copyOf(positions, count);
                positionsByQueryToken.put(token, positions);
            }
            positionsPerQueryToken[i] = positions;
            offsets[i] = query.positions[i] - query.positions[0];
        }
        return adjacencyExists(positionsPerQueryToken, offsets);
    }

    /**
     * The core phrase adjacency predicate: whether there is an anchor position {@code p} such that, for every
     * query token {@code i}, {@code positionsPerQueryToken[i]} contains {@code p + offsets[i]}.
     *
     * @param positionsPerQueryToken for each query token, the sorted positions at which the token's term occurs
     *                               in the evaluated row (repeated query tokens may share the same array)
     * @param offsets the normalized position offset of each query token within the analyzed phrase
     *                ({@code offsets[0] == 0})
     */
    public static boolean adjacencyExists(int[][] positionsPerQueryToken, int[] offsets)
    {
        assert positionsPerQueryToken.length == offsets.length && offsets.length > 0 && offsets[0] == 0;

        anchors:
        for (int anchor : positionsPerQueryToken[0])
        {
            for (int i = 1; i < positionsPerQueryToken.length; i++)
            {
                if (Arrays.binarySearch(positionsPerQueryToken[i], anchor + offsets[i]) < 0)
                    continue anchors;
            }
            return true;
        }
        return false;
    }
}
