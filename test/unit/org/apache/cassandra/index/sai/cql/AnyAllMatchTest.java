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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.cql3.AnalyzerFunctionRelation;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests for the {@code col : any('...')} / {@code col : all('...')} pseudo-function relations
 * (opensearch-catchup W3-T5, text-queries Area 7).
 */
public class AnyAllMatchTest extends SAITester
{
    private static final String ANALYZED_INDEX_OPTIONS = " WITH OPTIONS = { 'index_analyzer': 'standard' }";

    /**
     * Client-side re-analysis matching the 'standard' analyzer for the corpora used in this test
     * (whitespace-separated alphanumeric words): split on whitespace and lowercase.
     */
    private static Set<String> tokenize(String text)
    {
        Set<String> tokens = new HashSet<>();
        for (String token : text.split("\\s+"))
            if (!token.isEmpty())
                tokens.add(token.toLowerCase(Locale.ROOT));
        return tokens;
    }

    private Set<Integer> keysOf(UntypedResultSet result)
    {
        Set<Integer> keys = new HashSet<>();
        for (UntypedResultSet.Row row : result)
            keys.add(row.getInt("k"));
        return keys;
    }

    /** Ground truth for OR-of-tokens: rows sharing at least minimumShouldMatch tokens with the query. */
    private static Set<Integer> expectedAny(Map<Integer, String> corpus, String query, int minimumShouldMatch)
    {
        Set<String> queryTokens = tokenize(query);
        Set<Integer> expected = new HashSet<>();
        for (Map.Entry<Integer, String> doc : corpus.entrySet())
        {
            Set<String> docTokens = tokenize(doc.getValue());
            long overlap = queryTokens.stream().filter(docTokens::contains).count();
            if (overlap >= minimumShouldMatch)
                expected.add(doc.getKey());
        }
        return expected;
    }

    /** Ground truth for AND-of-tokens: rows containing every query token. */
    private static Set<Integer> expectedAll(Map<Integer, String> corpus, String query)
    {
        Set<String> queryTokens = tokenize(query);
        Set<Integer> expected = new HashSet<>();
        for (Map.Entry<Integer, String> doc : corpus.entrySet())
            if (tokenize(doc.getValue()).containsAll(queryTokens))
                expected.add(doc.getKey());
        return expected;
    }

    private Map<Integer, String> createAnalyzedTableWithCorpus()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, n int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + ANALYZED_INDEX_OPTIONS);

        Map<Integer, String> corpus = new LinkedHashMap<>();
        corpus.put(1, "quick brown fox");
        corpus.put(2, "quick red squirrel");
        corpus.put(3, "lazy brown dog");
        corpus.put(4, "quick brown dog jumps");
        corpus.put(5, "completely unrelated words");
        corpus.put(6, "QUICK BROWN FOX SHOUTING"); // case-insensitivity
        corpus.put(7, "fox");

        for (Map.Entry<Integer, String> doc : corpus.entrySet())
            execute("INSERT INTO %s (k, v, n) VALUES (?, ?, ?)", doc.getKey(), doc.getValue(), doc.getKey() % 2);

        return corpus;
    }

    @Test
    public void testAnyAllAgainstGroundTruth() throws Throwable
    {
        Map<Integer, String> corpus = createAnalyzedTableWithCorpus();

        List<String> queries = Arrays.asList("quick brown",
                                             "quick brown fox",
                                             "fox",
                                             "BROWN dog",
                                             "missing tokens only",
                                             "quick missing");

        Runnable check = () -> {
            for (String query : queries)
            {
                assertEquals("any('" + query + "')",
                             expectedAny(corpus, query, 1),
                             keysOf(execute("SELECT k FROM %s WHERE v : any(?)", query)));
                assertEquals("all('" + query + "')",
                             expectedAll(corpus, query),
                             keysOf(execute("SELECT k FROM %s WHERE v : all(?)", query)));
                // all(...) must be an exact alias of the plain ':' relation
                assertEquals("all('" + query + "') vs plain ':'",
                             keysOf(execute("SELECT k FROM %s WHERE v : ?", query)),
                             keysOf(execute("SELECT k FROM %s WHERE v : all(?)", query)));
            }
        };

        // memtable
        check.run();
        // flushed
        flush();
        check.run();
        // compacted (rewrite some rows first so compaction merges data)
        for (Map.Entry<Integer, String> doc : corpus.entrySet())
            execute("INSERT INTO %s (k, v, n) VALUES (?, ?, ?)", doc.getKey(), doc.getValue(), doc.getKey() % 2);
        flush();
        compact();
        check.run();
    }

    @Test
    public void testAnySingleTokenEqualsPlainMatch() throws Throwable
    {
        createAnalyzedTableWithCorpus();

        beforeAndAfterFlush(() -> {
            for (String token : Arrays.asList("quick", "fox", "missing", "BROWN"))
            {
                assertEquals("any('" + token + "') vs plain ':'",
                             keysOf(execute("SELECT k FROM %s WHERE v : ?", token)),
                             keysOf(execute("SELECT k FROM %s WHERE v : any(?)", token)));
            }
        });
    }

    @Test
    public void testRandomizedAllEqualsPlainMatchAndAnyGroundTruth() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + ANALYZED_INDEX_OPTIONS);

        long seed = System.nanoTime();
        Random random = new Random(seed);
        String[] vocabulary = { "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta" };

        Map<Integer, String> corpus = new LinkedHashMap<>();
        for (int k = 0; k < 100; k++)
        {
            int words = 1 + random.nextInt(4);
            StringBuilder sb = new StringBuilder();
            for (int w = 0; w < words; w++)
            {
                if (w > 0)
                    sb.append(' ');
                sb.append(vocabulary[random.nextInt(vocabulary.length)]);
            }
            corpus.put(k, sb.toString());
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, corpus.get(k));

            if (k == 50) // spread the corpus over a flushed sstable and the memtable
                flush();
        }

        for (int i = 0; i < 25; i++)
        {
            int words = 1 + random.nextInt(3);
            StringBuilder sb = new StringBuilder();
            for (int w = 0; w < words; w++)
            {
                if (w > 0)
                    sb.append(' ');
                sb.append(vocabulary[random.nextInt(vocabulary.length)]);
            }
            String query = sb.toString();

            assertEquals("seed=" + seed + " all('" + query + "') vs plain ':'",
                         keysOf(execute("SELECT k FROM %s WHERE v : ?", query)),
                         keysOf(execute("SELECT k FROM %s WHERE v : all(?)", query)));
            assertEquals("seed=" + seed + " all('" + query + "') vs ground truth",
                         expectedAll(corpus, query),
                         keysOf(execute("SELECT k FROM %s WHERE v : all(?)", query)));
            assertEquals("seed=" + seed + " any('" + query + "') vs ground truth",
                         expectedAny(corpus, query, 1),
                         keysOf(execute("SELECT k FROM %s WHERE v : any(?)", query)));
        }
    }

    @Test
    public void testUnicodeAndCaseInsensitivity() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + ANALYZED_INDEX_OPTIONS);

        execute("INSERT INTO %s (k, v) VALUES (1, 'Καλημέρα κόσμε')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'ΚΑΛΗΜΈΡΑ φίλε')");
        execute("INSERT INTO %s (k, v) VALUES (3, 'すし 寿司')");
        execute("INSERT INTO %s (k, v) VALUES (4, 'crème brûlée')");

        beforeAndAfterFlush(() -> {
            // any: unicode tokens are matched case-insensitively by the standard analyzer
            assertEquals(Set.of(1, 2), keysOf(execute("SELECT k FROM %s WHERE v : any('καλημέρα')")));
            assertEquals(Set.of(1, 2), keysOf(execute("SELECT k FROM %s WHERE v : any('κόσμε φίλε')")));
            assertEquals(Set.of(4), keysOf(execute("SELECT k FROM %s WHERE v : any('BRÛLÉE nothing')")));
            // all
            assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE v : all('καλημέρα κόσμε')")));
            assertEquals(Set.of(), keysOf(execute("SELECT k FROM %s WHERE v : all('κόσμε φίλε')")));
        });
    }

    @Test
    public void testAndOrContextNesting() throws Throwable
    {
        Map<Integer, String> corpus = createAnalyzedTableWithCorpus();
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");

        beforeAndAfterFlush(() -> {
            // AND context: any(...) restricted by another column
            Set<Integer> expected = expectedAny(corpus, "quick fox", 1).stream()
                                                                       .filter(k -> k % 2 == 1)
                                                                       .collect(Collectors.toSet());
            assertEquals(expected, keysOf(execute("SELECT k FROM %s WHERE v : any('quick fox') AND n = 1")));

            // AND of two any() on the same column: intersection of the two unions
            Set<Integer> expectedBoth = new HashSet<>(expectedAny(corpus, "quick lazy", 1));
            expectedBoth.retainAll(expectedAny(corpus, "dog squirrel", 1));
            assertEquals(expectedBoth,
                         keysOf(execute("SELECT k FROM %s WHERE v : any('quick lazy') AND v : any('dog squirrel')")));

            // OR context: any(...) unioned with all(...)
            Set<Integer> expectedOr = new HashSet<>(expectedAny(corpus, "squirrel unrelated", 1));
            expectedOr.addAll(expectedAll(corpus, "brown dog"));
            assertEquals(expectedOr,
                         keysOf(execute("SELECT k FROM %s WHERE v : any('squirrel unrelated') OR v : all('brown dog')")));

            // OR of any() with a different column
            Set<Integer> expectedOrColumn = expectedAny(corpus, "unrelated", 1);
            expectedOrColumn.addAll(corpus.keySet().stream().filter(k -> k % 2 == 0).collect(Collectors.toSet()));
            assertEquals(expectedOrColumn,
                         keysOf(execute("SELECT k FROM %s WHERE v : any('unrelated') OR n = 0")));
        });
    }

    @Test
    public void testMinimumShouldMatch() throws Throwable
    {
        Map<Integer, String> corpus = createAnalyzedTableWithCorpus();

        beforeAndAfterFlush(() -> {
            // minimum_should_match = 1 is the same as plain any()
            assertEquals(expectedAny(corpus, "quick brown fox", 1),
                         keysOf(execute("SELECT k FROM %s WHERE v : any('quick brown fox', 1)")));
        });

        // N-of-M (N > 1) is not implemented yet: validate-and-reject with a clear message
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('quick brown fox', 2)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("minimum_should_match > 1 is not supported yet");

        // invalid minimum_should_match values
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('quick brown', 0)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("must be a positive integer");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('quick brown', 'two')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("must be a positive integer");
    }

    @Test
    public void testUnknownFunctionAndArityErrors()
    {
        createAnalyzedTableWithCorpus();

        // Since the pseudo-function gate only fires for registered names (review round 2, M14), an unknown
        // name after ':' keeps its pre-existing meaning of a function-call term and surfaces as the standard
        // unknown-function resolution error (not the pseudo-function one)
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : near('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown function near");

        // ... including unreserved-keyword names
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : filtering('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown function filtering");

        // arity validation
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any()"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("expects 1 or 2 arguments");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('a', 1, 2)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("expects 1 or 2 arguments");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : all('a', 'b')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("expects exactly 1 argument");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : all()"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("expects exactly 1 argument");
    }

    @Test
    public void testAnyRequiresAnalyzedIndex()
    {
        // non-analyzed index: any() must be rejected with a clear error
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_MATCH_ANY_MESSAGE, "v"));

        // ALLOW FILTERING does not help: like ':', any() can only be computed through an analyzed index
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('quick brown') ALLOW FILTERING"))
            .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    public void testAnyWithoutIndexRequiresIndex()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('quick brown')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("only supported on properly indexed columns");
    }

    @Test
    public void testMixingAnyAndAllOnSameColumnUnderAnd()
    {
        createAnalyzedTableWithCorpus();

        // AND-merging ':'/all() with any() on the same column would silently change semantics, so it is rejected
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : 'quick' AND v : any('brown fox')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(SingleColumnRestriction.MatchAnyRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, "v"));
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('brown fox') AND v : all('quick')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(SingleColumnRestriction.MatchAnyRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, "v"));
    }

    @Test
    public void testGrammarRegressions() throws Throwable
    {
        // plain ':' , function-call terms in other relation positions, token() relations, CONTAINS ELEMENT and
        // conditions must be unaffected by the pseudo-function alternative
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, b blob)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + ANALYZED_INDEX_OPTIONS);

        execute("INSERT INTO %s (k, v, b) VALUES (1, 'quick brown fox', textAsBlob('one'))");
        execute("INSERT INTO %s (k, v, b) VALUES (2, 'lazy dog', textAsBlob('two'))");

        beforeAndAfterFlush(() -> {
            // plain ':' unchanged (AND-of-tokens)
            assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE v : 'quick fox'")));
            assertEquals(Set.of(), keysOf(execute("SELECT k FROM %s WHERE v : 'quick dog'")));

            // function-call term on the RHS of '=' still parses and executes
            assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE b = textAsBlob('one') ALLOW FILTERING")));

            // token() relations still parse and execute
            assertEquals(Set.of(1, 2), keysOf(execute("SELECT k FROM %s WHERE token(k) >= ? ALLOW FILTERING", Long.MIN_VALUE)));

            // a keyspace-qualified function call on the RHS of ':' does not match the pseudo-function
            // grammar (it stays a function-call term) and fails with an assignment error, not a syntax or
            // unknown-pseudo-function error
            assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : system.now()"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageNotContaining("Unknown analyzer matching function");

            // Regression tests (review round 2, M14): the pseudo-function gate only fires for the registered
            // names, so any other unqualified 'identifier(' after ':' keeps its pre-existing meaning of a
            // function-call term — this parsed and executed before W3-T5 and must keep doing so
            assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE v : blobAsText(0x717569636b)"))); // 'quick'
            assertEquals(Set.of(1), keysOf(execute("SELECT k FROM %s WHERE v : blobAsText(?)", ByteBufferUtil.bytes("quick"))));
            // ... while unknown identifiers that are NOT function calls still get the normal resolution error
            assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : someUnknownFunction('x')"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageNotContaining("Unknown analyzer matching function");
        });
    }

    /**
     * Regression test (review round 2, m20): a pseudo-function on a UDT field path parses but is rejected
     * with a clear message instead of a misleading "unknown function" resolution error.
     */
    @Test
    public void testPseudoFunctionOnFieldPathRejectedClearly()
    {
        String type = createType("CREATE TYPE %s (city text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a frozen<" + type + ">)");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE a.city : any('x')"))
            .hasMessageContaining("not supported on UDT field paths");
    }

    /**
     * RFP / post-filter consistency (Area 7 audit): coordinator-side filtering (e.g. replica filtering
     * protection) evaluates analyzer-based operators via {@link Operator#isSatisfiedByAnalyzed} on the tokens of
     * the {@link Index.Analyzer} provided by the supporting index. Index-side, ':' intersects the analyzed
     * tokens, so the post-filter must also require ALL tokens; a row matching only SOME tokens must not pass.
     * The audit found the implementations consistent (both AND); this test pins that down with a real SAI
     * analyzer, together with the any-token-overlap semantics of MATCH_ANY.
     */
    @Test
    public void testPostFilterConsistency()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + ANALYZED_INDEX_OPTIONS);

        Index index = getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        UTF8Type type = UTF8Type.instance;

        ByteBuffer queried = type.decompose("quick brown");
        Index.Analyzer analyzer = index.getAnalyzer(queried).orElseThrow(AssertionError::new);
        List<ByteBuffer> queriedTokens = analyzer.queriedTokens();
        assertEquals(2, queriedTokens.size());

        // a row containing only SOME of the queried tokens must NOT satisfy ':' in the post-filter path...
        List<ByteBuffer> partialMatch = analyzer.indexedTokens(type.decompose("quick red squirrel"));
        assertFalse("post-filter for ':' must be AND (all tokens), not ANY",
                    Operator.ANALYZER_MATCHES.isSatisfiedByAnalyzed(type, partialMatch, queriedTokens));

        // ... while a row containing all tokens does
        List<ByteBuffer> fullMatch = analyzer.indexedTokens(type.decompose("the QUICK brown fox"));
        assertTrue(Operator.ANALYZER_MATCHES.isSatisfiedByAnalyzed(type, fullMatch, queriedTokens));

        // MATCH_ANY is the dual: any token overlap satisfies it, no overlap does not
        assertTrue(Operator.MATCH_ANY.isSatisfiedByAnalyzed(type, partialMatch, queriedTokens));
        assertTrue(Operator.MATCH_ANY.isSatisfiedByAnalyzed(type, fullMatch, queriedTokens));
        List<ByteBuffer> noMatch = analyzer.indexedTokens(type.decompose("lazy dog"));
        assertFalse(Operator.MATCH_ANY.isSatisfiedByAnalyzed(type, noMatch, queriedTokens));

        // and CQL-level: the same corpus through the full query path (index + FilterTree post-filter)
        execute("INSERT INTO %s (k, v) VALUES (1, 'quick red squirrel')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'the QUICK brown fox')");
        execute("INSERT INTO %s (k, v) VALUES (3, 'lazy dog')");
        assertEquals(Set.of(2), keysOf(execute("SELECT k FROM %s WHERE v : 'quick brown'")));
        assertEquals(Set.of(1, 2), keysOf(execute("SELECT k FROM %s WHERE v : any('quick brown')")));
    }

    @Test
    public void testSupportedFunctionsListIsCurrent()
    {
        // if this fails, a new pseudo-function has been registered: extend the pseudo-function test suites
        // accordingly (this suite covers any/all; wildcard/regexp/fuzzy are covered by AutomatonQueryTest,
        // opensearch-catchup W3-T8; phrase is covered by PhraseQueryTest, W3-phrase)
        assertEquals(new TreeSet<>(Arrays.asList("all", "any", "fuzzy", "phrase", "regexp", "wildcard")),
                     new TreeSet<>(AnalyzerFunctionRelation.SUPPORTED_FUNCTIONS));
    }

    @Test
    public void testPreparedStatementsAndBindMarkers() throws Throwable
    {
        Map<Integer, String> corpus = createAnalyzedTableWithCorpus();

        beforeAndAfterFlush(() -> {
            // bind marker for the query string (already used throughout this suite); literal form here for parity
            assertEquals(expectedAny(corpus, "quick dog", 1),
                         keysOf(execute("SELECT k FROM %s WHERE v : any('quick dog')")));

            // bind markers are not supported for minimum_should_match (it must be a literal)
            assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v : any('quick dog', ?)", 1))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("must be an integer literal");
        });
    }
}
