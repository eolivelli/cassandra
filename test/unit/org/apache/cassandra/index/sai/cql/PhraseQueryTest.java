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

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.PositionsReader;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.utils.PhraseQueries;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Tests for the {@code col : phrase('...')} pseudo-function relation (opensearch-catchup W3-phrase, text-queries
 * Area 2): Lucene {@code match_phrase}-style exact-adjacency matching over analyzed SAI indexes with stored
 * token positions ({@code 'index_positions': 'true'}).
 * <p>
 * Every stage of the storage matrix is exercised: memtable-only (token intersection + row post-filter),
 * flushed-at-GA (segments have the POSITIONS component but no positions, exercising the per-segment fallback to
 * token intersection + post-filter), compacted-at-GA (real positions, the exact index-side verification) and
 * mixed. Results must be identical everywhere — the index path and the re-analysis post-filter implement the
 * same position-respecting adjacency predicate.
 */
public class PhraseQueryTest extends SAITester
{
    private static final String INDEX_OPTIONS =
    " WITH OPTIONS = { 'index_analyzer': 'standard', 'index_positions': 'true' }";

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    /* ---------------------------------------------------------------------------------------------------------
     * Client-side phrase checker (the independent ground truth)
     * ------------------------------------------------------------------------------------------------------- */

    /** Tokenization matching the 'standard' analyzer for these corpora: split on non-alphanumeric, lowercase. */
    private static List<String> tokenize(String text)
    {
        List<String> tokens = new ArrayList<>();
        for (String token : text.split("[^\\p{L}\\p{Nd}]+"))
            if (!token.isEmpty())
                tokens.add(token.toLowerCase(Locale.ROOT));
        return tokens;
    }

    /** Exact-adjacency phrase check over consecutive-position token lists (no stopwords involved). */
    private static boolean phraseMatches(String doc, String phrase)
    {
        List<String> docTokens = tokenize(doc);
        List<String> queryTokens = tokenize(phrase);
        if (queryTokens.isEmpty())
            return false;
        outer:
        for (int i = 0; i + queryTokens.size() <= docTokens.size(); i++)
        {
            for (int j = 0; j < queryTokens.size(); j++)
                if (!docTokens.get(i + j).equals(queryTokens.get(j)))
                    continue outer;
            return true;
        }
        return false;
    }

    private static Set<Integer> expectedPhrase(Map<Integer, String> corpus, String phrase)
    {
        Set<Integer> expected = new HashSet<>();
        for (Map.Entry<Integer, String> doc : corpus.entrySet())
            if (phraseMatches(doc.getValue(), phrase))
                expected.add(doc.getKey());
        return expected;
    }

    private Set<Integer> keysOf(UntypedResultSet result)
    {
        Set<Integer> keys = new HashSet<>();
        for (UntypedResultSet.Row row : result)
            keys.add(row.getInt("k"));
        return keys;
    }

    /* ---------------------------------------------------------------------------------------------------------
     * Exact adjacency matrix
     * ------------------------------------------------------------------------------------------------------- */

    @Test
    public void testExactAdjacencyMatrix() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + INDEX_OPTIONS);

        Map<Integer, String> corpus = new LinkedHashMap<>();
        corpus.put(1, "quick brown fox");                  // whole value is the phrase
        corpus.put(2, "quick fox");                        // adjacent but different pair
        corpus.put(3, "fox quick brown");                  // phrase at the end, rotated order
        corpus.put(4, "the quick brown fox jumps");        // phrase in the middle
        corpus.put(5, "buffalo buffalo buffalo");          // repeated tokens
        corpus.put(6, "brown fox quick");                  // no wrap-around matching
        corpus.put(7, "quick brown quick brown fox");      // repeated bigram, full phrase at the end
        corpus.put(8, "QUICK Brown FOX");                  // case-insensitive analyzer
        for (Map.Entry<Integer, String> doc : corpus.entrySet())
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", doc.getKey(), doc.getValue());

        List<String> phrases = Arrays.asList("quick brown fox",
                                             "quick fox",
                                             "fox quick brown",
                                             "quick brown",
                                             "brown fox",
                                             "fox quick",
                                             "buffalo buffalo",
                                             "buffalo buffalo buffalo",
                                             "buffalo buffalo buffalo buffalo",
                                             "brown fox jumps",
                                             "jumps",
                                             "missing tokens");

        Runnable checkCanonical = () -> {
            // canonical hardcoded sanity assertions (only valid for the original 8-document corpus)
            assertEquals(Set.of(1, 4, 7, 8), keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick brown fox')")));
            assertEquals(Set.of(2), keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick fox')")));
            assertEquals(Set.of(3), keysOf(execute("SELECT k FROM %s WHERE v : phrase('fox quick brown')")));
            assertEquals(Set.of(5), keysOf(execute("SELECT k FROM %s WHERE v : phrase('buffalo buffalo')")));
            assertEquals(Set.of(), keysOf(execute("SELECT k FROM %s WHERE v : phrase('buffalo buffalo buffalo buffalo')")));
        };

        Runnable check = () -> {
            // the full matrix against the independent client-side checker (including bind markers)
            for (String phrase : phrases)
                assertEquals("phrase('" + phrase + "')",
                             expectedPhrase(corpus, phrase),
                             keysOf(execute("SELECT k FROM %s WHERE v : phrase(?)", phrase)));

            // a single-token phrase is equivalent to the plain ':' token match
            for (String token : Arrays.asList("fox", "quick", "buffalo", "missing"))
                assertEquals("phrase('" + token + "') vs plain ':'",
                             keysOf(execute("SELECT k FROM %s WHERE v : ?", token)),
                             keysOf(execute("SELECT k FROM %s WHERE v : phrase(?)", token)));

            // slop 0 is the exact-adjacency default
            assertEquals(keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick brown fox')")),
                         keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick brown fox', 0)")));
        };

        checkCanonical.run();
        check.run();                      // memtable (token intersection + post-filter)
        flush();
        checkCanonical.run();
        check.run();                      // flushed at GA: POSITIONS present but position-less -> fallback
        compact();
        waitForCompactionsFinished();
        checkCanonical.run();
        check.run();                      // compacted at GA: real positions, exact index-side verification
        // mixed: fresh memtable rows next to the compacted sstable
        execute("INSERT INTO %s (k, v) VALUES (?, ?)", 9, "quick brown fox again");
        corpus.put(9, "quick brown fox again");
        check.run();
    }

    /* ---------------------------------------------------------------------------------------------------------
     * Randomized equivalence with the client-side checker over the storage matrix
     * ------------------------------------------------------------------------------------------------------- */

    @Test
    public void testRandomizedEquivalence() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + INDEX_OPTIONS);

        long seed = System.nanoTime();
        Random random = new Random(seed);
        // a small vocabulary maximizes phrase collisions and repeated tokens
        String[] vocabulary = { "alpha", "beta", "gamma", "delta", "epsilon", "zeta" };

        Map<Integer, String> corpus = new LinkedHashMap<>();
        Runnable insertBatch = () -> {
            int from = corpus.size();
            for (int k = from; k < from + 60; k++)
            {
                StringBuilder sb = new StringBuilder();
                int words = 3 + random.nextInt(6);
                for (int w = 0; w < words; w++)
                {
                    if (w > 0)
                        sb.append(' ');
                    sb.append(vocabulary[random.nextInt(vocabulary.length)]);
                }
                corpus.put(k, sb.toString());
                execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, corpus.get(k));
            }
        };

        Runnable check = () -> {
            for (int i = 0; i < 30; i++)
            {
                StringBuilder sb = new StringBuilder();
                int words = 1 + random.nextInt(4);
                for (int w = 0; w < words; w++)
                {
                    if (w > 0)
                        sb.append(' ');
                    sb.append(vocabulary[random.nextInt(vocabulary.length)]);
                }
                String phrase = sb.toString();
                assertEquals("seed=" + seed + " phrase('" + phrase + "')",
                             expectedPhrase(corpus, phrase),
                             keysOf(execute("SELECT k FROM %s WHERE v : phrase(?)", phrase)));
            }
        };

        insertBatch.run();
        check.run();                      // memtable only
        flush();
        check.run();                      // flushed at GA: position-less segments, fallback exercised
        compact();
        waitForCompactionsFinished();
        check.run();                      // compacted at GA: real positions

        // sanity: the compacted segments really store positions, so the previous stage did use the exact path
        IndexContext context = getIndexContext(indexName);
        assertNotNull(context);
        boolean sawPositions = false;
        for (SSTableIndex sstableIndex : context.getView().getIndexes())
            for (Segment segment : sstableIndex.getSegments())
                sawPositions |= PositionsReader.hasPositions(segment.metadata);
        assertTrue("compacted GA segments must store positions", sawPositions);

        insertBatch.run();
        check.run();                      // mixed: compacted sstable + fresh memtable

        flush();
        check.run();                      // mixed: compacted (positions) + flushed (position-less) sstables
    }

    /* ---------------------------------------------------------------------------------------------------------
     * Stopword analyzers: position increment gaps (Lucene match_phrase parity, pinned)
     * ------------------------------------------------------------------------------------------------------- */

    /**
     * With a stopword filter, removed tokens leave position gaps (Lucene {@code PositionIncrementAttribute}
     * semantics), and phrase matching respects them on both sides, exactly like Lucene {@code match_phrase}:
     * <ul>
     *     <li>indexed {@code "quick the fox"} has {@code quick@0, fox@2}, so {@code phrase('quick fox')}
     *     (analyzed to {@code quick@0, fox@1}) does NOT match it — the stopword gap is not bridged;</li>
     *     <li>{@code phrase('quick the fox')} is analyzed to {@code quick@0, fox@2} (the stopword is removed
     *     from the query too, leaving the same gap) and therefore matches {@code "quick the fox"} — and also
     *     {@code "quick any fox"}-shaped values whose middle token is any single term, since the query cannot
     *     see what used to fill the gap;</li>
     *     <li>an all-stopword phrase analyzes to zero tokens and is rejected.</li>
     * </ul>
     */
    @Test
    public void testStopwordPositionGaps() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {" +
                    "'index_analyzer': '{\"tokenizer\":{\"name\":\"standard\"}," +
                    "\"filters\":[{\"name\":\"lowercase\"},{\"name\":\"stop\", \"args\": {\"words\": \"the\"}}]}'," +
                    "'index_positions': 'true' }");

        execute("INSERT INTO %s (k, v) VALUES (1, 'quick the fox')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'quick fox')");
        execute("INSERT INTO %s (k, v) VALUES (3, 'the quick brown fox')");
        execute("INSERT INTO %s (k, v) VALUES (4, 'quick red fox')");

        Runnable check = () -> {
            // the stopword gap in doc 1 is NOT bridged by an adjacent-token phrase
            assertEquals(Set.of(2), keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick fox')")));
            // a phrase containing the stopword carries the gap and matches the gapped doc — and any doc where
            // some single token fills the gap (the query cannot know which token was removed): doc 4 has 'red'
            // in the gap and doc 3 has 'brown' (its leading stopword shifts positions without breaking the gap)
            assertEquals(Set.of(1, 3, 4), keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick the fox')")));
            // leading stopword is stripped from both value and query analyses
            assertEquals(Set.of(3), keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick brown fox')")));
            // an all-stopword phrase produces no tokens and is rejected with a clear message
            assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('the')"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining(String.format(PhraseQueries.EMPTY_PHRASE_ERROR, "v"));
        };

        // the post-filter path (memtable), the fallback path (flushed) and the positions path (compacted) must
        // pin the exact same semantics
        check.run();
        flush();
        check.run();
        compact();
        waitForCompactionsFinished();
        check.run();
    }

    /* ---------------------------------------------------------------------------------------------------------
     * Unicode and case-insensitive analyzers
     * ------------------------------------------------------------------------------------------------------- */

    @Test
    public void testUnicodeAndCaseInsensitivity() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + INDEX_OPTIONS);

        execute("INSERT INTO %s (k, v) VALUES (1, 'Καλημέρα κόσμε φίλε')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'κόσμε Καλημέρα')");
        execute("INSERT INTO %s (k, v) VALUES (3, 'crème brûlée maison')");
        execute("INSERT INTO %s (k, v) VALUES (4, 'brûlée crème')");

        Runnable check = () -> {
            assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE v : phrase('καλημέρα κόσμε')")));
            assertEquals(Set.of(2), keysOf(execute("SELECT k FROM %s WHERE v : phrase('ΚΌΣΜΕ καλημέρα')")));
            assertEquals(Set.of(3), keysOf(execute("SELECT k FROM %s WHERE v : phrase('CRÈME BRÛLÉE')")));
            assertEquals(Set.of(4), keysOf(execute("SELECT k FROM %s WHERE v : phrase('brûlée crème')")));
            assertEquals(Set.of(), keysOf(execute("SELECT k FROM %s WHERE v : phrase('maison crème')")));
        };

        check.run();
        flush();
        check.run();
        compact();
        waitForCompactionsFinished();
        check.run();
    }

    /* ---------------------------------------------------------------------------------------------------------
     * AND/OR combinations
     * ------------------------------------------------------------------------------------------------------- */

    @Test
    public void testAndOrCombinations() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, n int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + INDEX_OPTIONS);
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k, v, n) VALUES (1, 'quick brown fox', 1)");
        execute("INSERT INTO %s (k, v, n) VALUES (2, 'quick brown dog', 2)");
        execute("INSERT INTO %s (k, v, n) VALUES (3, 'lazy brown fox', 1)");
        execute("INSERT INTO %s (k, v, n) VALUES (4, 'quick red fox', 2)");

        beforeAndAfterFlush(() -> {
            // phrase AND another indexed column
            assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick brown') AND n = 1")));
            // phrase OR phrase
            assertEquals(Set.of(1, 2, 3), keysOf(execute(
                "SELECT k FROM %s WHERE v : phrase('quick brown') OR v : phrase('lazy brown')")));
            // phrase OR another column
            assertEquals(Set.of(1, 2, 4), keysOf(execute(
                "SELECT k FROM %s WHERE v : phrase('quick brown') OR n = 2")));
            // two phrases on the same column under AND: both must hold (kept as separate intersected expressions)
            assertEquals(Set.of(1, 2), keysOf(execute(
                "SELECT k FROM %s WHERE v : phrase('quick brown') AND v : phrase('brown')")));
            assertEquals(Set.of(), keysOf(execute(
                "SELECT k FROM %s WHERE v : phrase('quick brown') AND v : phrase('lazy brown')")));
        });
    }

    /* ---------------------------------------------------------------------------------------------------------
     * Validation
     * ------------------------------------------------------------------------------------------------------- */

    @Test
    public void testValidationRequiresAnalyzedIndexWithPositions()
    {
        // non-analyzed index: rejected with the message naming the requirements
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_PHRASE_MESSAGE, "v"));

        // ALLOW FILTERING does not help: phrase can only be computed through a supporting index
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('quick brown') ALLOW FILTERING"))
            .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    public void testValidationRequiresIndexPositionsOption()
    {
        // analyzed index WITHOUT 'index_positions': rejected with the message naming the option
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" +
                    " WITH OPTIONS = { 'index_analyzer': 'standard' }");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_PHRASE_MESSAGE, "v"))
            .hasMessageContaining("index_positions");
    }

    @Test
    public void testValidationRejectsCollectionsAndMissingIndex()
    {
        // collections are rejected at the relation level
        createTable("CREATE TABLE %s (k int PRIMARY KEY, l list<text>)");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE l : phrase('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Collection column 'l'");

        // no index at all
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("only supported on properly indexed columns");
    }

    @Test
    public void testValidationOfPhraseArgument()
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + INDEX_OPTIONS);
        execute("INSERT INTO %s (k, v) VALUES (1, 'quick brown fox')");

        // arity
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase()"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("expects 1 or 2 arguments");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('a', 0, 1)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("expects 1 or 2 arguments");

        // empty phrases (no analyzed tokens)
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(PhraseQueries.EMPTY_PHRASE_ERROR, "v"));
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('   ')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(PhraseQueries.EMPTY_PHRASE_ERROR, "v"));

        // too many tokens (the guardrail, default 64)
        StringBuilder longPhrase = new StringBuilder();
        for (int i = 0; i <= PhraseQueries.MAX_PHRASE_TOKENS; i++)
        {
            if (i > 0)
                longPhrase.append(' ');
            longPhrase.append("token").append(i);
        }
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase(?)", longPhrase.toString()))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("exceeding the maximum of " + PhraseQueries.MAX_PHRASE_TOKENS);

        // slop: only exact adjacency (0) is implemented; other values validate-and-reject clearly
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('quick fox', 1)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Sloppy phrase matching is not supported yet");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('quick fox', -1)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("must be a non-negative integer");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('quick fox', 'one')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("must be a non-negative integer");

        // valid queries still work after all those rejections
        assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE v : phrase('quick brown fox', 0)")));
    }

    @Test
    public void testValidationOfConjunctionsWithOtherAnalyzerOperators()
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + INDEX_OPTIONS);

        // AND-merging phrase with ':'/all()/any() on the same column is rejected with a clear message
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : 'quick' AND v : phrase('brown fox')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(SingleColumnRestriction.PhraseRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, "v"));
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('brown fox') AND v : all('quick')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(SingleColumnRestriction.PhraseRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, "v"));
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : phrase('brown fox') AND v : any('quick')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(SingleColumnRestriction.PhraseRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, "v"));
    }
}
