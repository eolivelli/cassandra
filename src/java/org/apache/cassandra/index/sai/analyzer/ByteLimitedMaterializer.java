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

package org.apache.cassandra.index.sai.analyzer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * Utility class for conditionally materializing a list of tokens given an analyzer and the term to be analyzed.
 * If the cumulative size of the analyzed term exceeds the configured maximum, an empty list is returned to prevent
 * excessive memory/disk usage for a single term.
 */
public class ByteLimitedMaterializer
{
    private static final Logger logger = LoggerFactory.getLogger(ByteLimitedMaterializer.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    public static final String ANALYZED_TERM_OVERSIZE_MESSAGE = "Cannot add term's analyzed tokens of column {} to index" +
                                                                " for key: {}, analzyed term size {}, but max allowed size {}.";

    /**
     * Using the configured analyzer, materialize the tokens for the given term. If the cumulative size of the analyzed
     * term exceeds the configured maximum, an empty list is returned to prevent excessive memory/disk usage for a
     * single term. If the analyzer does not transform the value, the analyzer's byte limit is ignored because indexes
     * already have a limit on the size of a single term.
     * @param analyzer the analyzer to use
     * @param term the term to analyze
     * @param indexContext the index context used for logging
     * @param primaryKey the primary key of the row being indexed
     * @return all the terms produced by the analyzer, or an empty list if the cumulative size of the analyzed term
     * exceeds the configured maximum
     */
    public static List<ByteBuffer> materializeTokens(AbstractAnalyzer analyzer, ByteBuffer term, IndexContext indexContext, PrimaryKey primaryKey)
    {
        // Deliberately NOT delegating to materializeTokensWithPositions: this runs for every value of every row
        // during compaction and index builds of all literal indexes, and tracking positions would add per-token
        // boxing and per-row wrapper garbage that non-positions consumers immediately discard.
        try
        {
            analyzer.reset(term);
            if (!analyzer.transformValue())
                return analyzer.hasNext() ? List.of(analyzer.next()) : List.of();

            List<ByteBuffer> tokens = new ArrayList<>();
            int bytesCount = 0;
            while (analyzer.hasNext())
            {
                final ByteBuffer token = analyzer.next();
                // Per-token cap ('max_term_size' option or the global per-type default): oversized tokens are
                // skipped and the rest of the value stays indexed — the same semantics the memtable path
                // (TrieMemoryIndex#applyTransformer) applies, so results do not change after flush/compaction.
                if (token.remaining() > indexContext.getMaxTermSize())
                {
                    if (primaryKey != null)
                        indexContext.validateMaxTermSize(primaryKey.partitionKey(), token); // logs the skip
                    continue;
                }
                tokens.add(token);
                bytesCount += token.remaining();
                // Global cumulative guard against a single value exploding into a huge token stream
                if (bytesCount >= IndexContext.MAX_ANALYZED_SIZE)
                {
                    noSpamLogger.warn(indexContext.logMessage(ANALYZED_TERM_OVERSIZE_MESSAGE),
                                      indexContext.getColumnName(),
                                      indexContext.keyValidator().getString(primaryKey.partitionKey().getKey()),
                                      FBUtilities.prettyPrintMemory(bytesCount),
                                      FBUtilities.prettyPrintMemory(IndexContext.MAX_ANALYZED_SIZE));
                    return List.of();
                }
            }
            return tokens;
        }
        finally
        {
            analyzer.end();
        }
    }

    /**
     * The tokens produced by analyzing a value, together with the token position of each token within the value.
     * Positions follow Lucene semantics: they start at the first token's position increment minus one (0 for the
     * common increment of 1) and advance by each subsequent token's position increment, so filters that remove
     * tokens (e.g. stopwords) leave gaps.
     */
    public static class TokensWithPositions
    {
        static final TokensWithPositions EMPTY = new TokensWithPositions(List.of(), new int[0]);

        public final List<ByteBuffer> tokens;
        /** Token position of each token, parallel to {@link #tokens} */
        public final int[] positions;

        TokensWithPositions(List<ByteBuffer> tokens, int[] positions)
        {
            this.tokens = tokens;
            this.positions = positions;
        }
    }

    /**
     * Same contract as {@link #materializeTokens}, but each token is also paired with its token position within
     * the analyzed value (accumulated from {@link AbstractAnalyzer#getPositionIncrement()}). Used by write paths
     * that store token positions (the {@code 'index_positions'} option / {@code POSITIONS} component). If the
     * cumulative size of the analyzed term exceeds the configured maximum, an empty result is returned.
     */
    public static TokensWithPositions materializeTokensWithPositions(AbstractAnalyzer analyzer, ByteBuffer term, IndexContext indexContext, PrimaryKey primaryKey)
    {
        try
        {
            analyzer.reset(term);
            if (!analyzer.transformValue())
                return analyzer.hasNext()
                       ? new TokensWithPositions(List.of(analyzer.next()), new int[]{ 0 })
                       : TokensWithPositions.EMPTY;

            List<ByteBuffer> tokens = new ArrayList<>();
            int[] positions = new int[16];
            int position = -1;
            int bytesCount = 0;
            while (analyzer.hasNext())
            {
                final ByteBuffer token = analyzer.next();
                // Guard against a (technically invalid) leading zero increment producing a negative position
                position = Math.max(0, position + analyzer.getPositionIncrement());
                // Per-token cap, matching materializeTokens: a skipped oversized token leaves a position gap,
                // exactly like an analyzer-side stopword
                if (token.remaining() > indexContext.getMaxTermSize())
                {
                    if (primaryKey != null)
                        indexContext.validateMaxTermSize(primaryKey.partitionKey(), token); // logs the skip
                    continue;
                }
                tokens.add(token);
                if (tokens.size() > positions.length)
                    positions = Arrays.copyOf(positions, positions.length * 2);
                positions[tokens.size() - 1] = position;
                bytesCount += token.remaining();
                // Global cumulative guard against a single value exploding into a huge token stream
                if (bytesCount >= IndexContext.MAX_ANALYZED_SIZE)
                {
                    noSpamLogger.warn(indexContext.logMessage(ANALYZED_TERM_OVERSIZE_MESSAGE),
                                      indexContext.getColumnName(),
                                      indexContext.keyValidator().getString(primaryKey.partitionKey().getKey()),
                                      FBUtilities.prettyPrintMemory(bytesCount),
                                      FBUtilities.prettyPrintMemory(IndexContext.MAX_ANALYZED_SIZE));
                    return TokensWithPositions.EMPTY;
                }
            }
            return new TokensWithPositions(tokens, Arrays.copyOf(positions, tokens.size()));
        }
        finally
        {
            analyzer.end();
        }
    }
}
