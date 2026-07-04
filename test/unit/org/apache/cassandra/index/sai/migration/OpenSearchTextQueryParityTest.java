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

package org.apache.cassandra.index.sai.migration;

import java.util.Set;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * OpenSearch → Cassandra migration parity: text queries. Every test method backs one subsection of
 * {@code docs/sai-parity/MIGRATION.md} — it loads the exact documented corpus into BOTH a real OpenSearch
 * (Docker) index and a Cassandra table with SAI indexes, runs the documented OpenSearch query and the documented
 * CQL query, and asserts both return exactly the documented ids (order-insensitive).
 *
 * <p>Requires a local Docker daemon with the {@value OpenSearchFixture#IMAGE} image present.
 * Run with {@code ant test -Dtest.name=OpenSearchTextQueryParityTest}.
 */
public class OpenSearchTextQueryParityTest extends OpenSearchParityTester
{
    // ------------------------------------------------------------------------------------------------
    // Corpora (mirrored verbatim in MIGRATION.md — keep in sync)
    // ------------------------------------------------------------------------------------------------

    /** keyword corpus: _id/id = position + 1 */
    private static final String[] PRODUCTS =
    { "alpha-100", "alpha-200", "beta-100", "beta-midrange-100", "gamma-end", "alpha-end", "delta-300" };

    /** analyzed-text corpus: _id/id = position + 1 */
    private static final String[] QUOTES =
    {
      "the quick brown fox jumps over the lazy dog",
      "quick brown foxes leap over lazy dogs",
      "the brown bear sleeps",
      "a quick red fox",
      "lazy dogs bark loudly",
      "brown quick fox",
      "the quiet fox naps"
    };

    /** single-term keyword corpus for term-level functions: _id/id = position + 1 */
    private static final String[] WORDS = { "quick", "quack", "quirk", "quiet", "brick", "quicken", "track" };

    private static final String KEYWORD_MAPPING =
        "{ \"settings\": { \"number_of_shards\": 1 }," +
        "  \"mappings\": { \"properties\": { \"%s\": { \"type\": \"keyword\" } } } }";

    private static final String TEXT_MAPPING =
        "{ \"settings\": { \"number_of_shards\": 1 }," +
        "  \"mappings\": { \"properties\": { \"%s\": { \"type\": \"text\", \"analyzer\": \"standard\" } } } }";

    /** OpenSearch index shared by {@link #testMatchPhrase()} and its {@link #checkPhrase()} helper. */
    private static final String PHRASE_INDEX = "parity_quotes_phrase";

    // ------------------------------------------------------------------------------------------------
    // Corpus setup: same docs into an OpenSearch index and a Cassandra table + SAI index
    // ------------------------------------------------------------------------------------------------

    private void loadCorpus(String osIndex, String osMapping, String field, String saiOptions, String[] values) throws Throwable
    {
        opensearch.deleteIndex(osIndex);
        opensearch.createIndex(osIndex, String.format(osMapping, field));
        createTable(String.format("CREATE TABLE %%s (id int PRIMARY KEY, %s text)", field));
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(%s) USING 'StorageAttachedIndex'%s", field, saiOptions));
        for (int i = 0; i < values.length; i++)
        {
            opensearch.indexDoc(osIndex, Integer.toString(i + 1),
                                String.format("{ \"%s\": \"%s\" }", field, values[i]));
            execute(String.format("INSERT INTO %%s (id, %s) VALUES (?, ?)", field), i + 1, values[i]);
        }
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Exact match and lexicographic ranges on keywords
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testKeywordExactAndRange() throws Throwable
    {
        String index = "parity_products_exact";
        loadCorpus(index, KEYWORD_MAPPING, "sku", "", PRODUCTS);

        beforeAndAfterFlush(() -> {
            // term query <-> =
            assertParity(ids("3"),
                         opensearch.searchIds(index, "{ \"query\": { \"term\": { \"sku\": \"beta-100\" } } }"),
                         execute("SELECT id FROM %s WHERE sku = 'beta-100'"), "id");
            // range query <-> lexicographic string range
            assertParity(ids("1", "2", "6"),
                         opensearch.searchIds(index, "{ \"query\": { \"range\": { \"sku\": { \"gte\": \"alpha-100\", \"lt\": \"beta\" } } } }"),
                         execute("SELECT id FROM %s WHERE sku >= 'alpha-100' AND sku < 'beta'"), "id");
        });
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Prefix queries
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testPrefix() throws Throwable
    {
        String index = "parity_products_prefix";
        loadCorpus(index, KEYWORD_MAPPING, "sku", "", PRODUCTS);

        beforeAndAfterFlush(() ->
            assertParity(ids("1", "2", "6"),
                         opensearch.searchIds(index, "{ \"query\": { \"prefix\": { \"sku\": \"alpha\" } } }"),
                         execute("SELECT id FROM %s WHERE sku LIKE 'alpha%%'"), "id"));
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Wildcard queries as LIKE
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testWildcardLike() throws Throwable
    {
        String index = "parity_products_like";
        loadCorpus(index, KEYWORD_MAPPING, "sku", "", PRODUCTS);

        beforeAndAfterFlush(() -> {
            // *mid* <-> LIKE '%mid%'
            assertParity(ids("4"),
                         opensearch.searchIds(index, "{ \"query\": { \"wildcard\": { \"sku\": { \"value\": \"*mid*\" } } } }"),
                         execute("SELECT id FROM %s WHERE sku LIKE '%%mid%%'"), "id");
            // *end <-> LIKE '%end'
            assertParity(ids("5", "6"),
                         opensearch.searchIds(index, "{ \"query\": { \"wildcard\": { \"sku\": { \"value\": \"*end\" } } } }"),
                         execute("SELECT id FROM %s WHERE sku LIKE '%%end'"), "id");
            // a*b <-> LIKE 'a%b'
            assertParity(ids("1"),
                         opensearch.searchIds(index, "{ \"query\": { \"wildcard\": { \"sku\": { \"value\": \"alpha*100\" } } } }"),
                         execute("SELECT id FROM %s WHERE sku LIKE 'alpha%%100'"), "id");
        });
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Full-text match: OR vs AND
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testMatchAnyAll() throws Throwable
    {
        String index = "parity_quotes_match";
        loadCorpus(index, TEXT_MAPPING, "body", " WITH OPTIONS = { 'index_analyzer': 'standard' }", QUOTES);

        beforeAndAfterFlush(() -> {
            // match defaults to OR of the analyzed terms <-> any(...)
            assertParity(ids("1", "2", "3", "4", "6"),
                         opensearch.searchIds(index, "{ \"query\": { \"match\": { \"body\": \"quick brown\" } } }"),
                         execute("SELECT id FROM %s WHERE body : any('quick brown')"), "id");
            // match with "operator": "and" <-> plain ':' (AND of the analyzed terms) ...
            Set<String> osAnd =
                opensearch.searchIds(index, "{ \"query\": { \"match\": { \"body\": { \"query\": \"quick brown\", \"operator\": \"and\" } } } }");
            assertParity(ids("1", "2", "6"), osAnd,
                         execute("SELECT id FROM %s WHERE body : 'quick brown'"), "id");
            // ... and all(...) is an exact alias of plain ':'
            assertParity(ids("1", "2", "6"), osAnd,
                         execute("SELECT id FROM %s WHERE body : all('quick brown')"), "id");
        });
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Phrase queries
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testMatchPhrase() throws Throwable
    {
        loadCorpus(PHRASE_INDEX, TEXT_MAPPING, "body",
                   " WITH OPTIONS = { 'index_analyzer': 'standard', 'index_positions': 'true' }", QUOTES);

        // memtable + position-less segments use the re-analysis fallback (also correct); flush+compact
        // exercises the POSITIONS-verified index path this section documents.
        beforeAndAfterFlush(this::checkPhrase);
        compact();
        checkPhrase();
    }

    private void checkPhrase() throws Throwable
    {
        // "quick brown foxes" (2) does not match: standard analyzer does not stem foxes -> fox;
        // "brown quick fox" (6) does not match: same terms, wrong order.
        assertParity(ids("1"),
                     opensearch.searchIds(PHRASE_INDEX, "{ \"query\": { \"match_phrase\": { \"body\": \"quick brown fox\" } } }"),
                     execute("SELECT id FROM %s WHERE body : phrase('quick brown fox')"), "id");
        // "lazy dogs bark" (5) does not match: dogs != dog
        assertParity(ids("1"),
                     opensearch.searchIds(PHRASE_INDEX, "{ \"query\": { \"match_phrase\": { \"body\": \"lazy dog\" } } }"),
                     execute("SELECT id FROM %s WHERE body : phrase('lazy dog')"), "id");
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Fuzzy queries
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testFuzzy() throws Throwable
    {
        String index = "parity_words_fuzzy";
        loadCorpus(index, KEYWORD_MAPPING, "word", "", WORDS);

        beforeAndAfterFlush(() -> {
            // edit distance 1: quick (insert c), quirk (insert r)
            assertParity(ids("1", "3"),
                         opensearch.searchIds(index, "{ \"query\": { \"fuzzy\": { \"word\": { \"value\": \"quik\", \"fuzziness\": 1 } } } }"),
                         execute("SELECT id FROM %s WHERE word : fuzzy('quik', 1)"), "id");
            // edit distance 2 adds quack and quiet
            assertParity(ids("1", "2", "3", "4"),
                         opensearch.searchIds(index, "{ \"query\": { \"fuzzy\": { \"word\": { \"value\": \"quik\", \"fuzziness\": 2 } } } }"),
                         execute("SELECT id FROM %s WHERE word : fuzzy('quik', 2)"), "id");
            // defaults differ: OpenSearch fuzziness AUTO is distance 1 for a 4-char term ...
            assertEquals(ids("1", "3"),
                         opensearch.searchIds(index, "{ \"query\": { \"fuzzy\": { \"word\": \"quik\" } } }"));
            // ... while Cassandra fuzzy() without a distance means distance 2
            assertEquals(ids("1", "2", "3", "4"), rowIds(execute("SELECT id FROM %s WHERE word : fuzzy('quik')"), "id"));
        });
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Regexp queries
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testRegexp() throws Throwable
    {
        String index = "parity_words_regexp";
        loadCorpus(index, KEYWORD_MAPPING, "word", "", WORDS);

        beforeAndAfterFlush(() ->
            // same Lucene regexp dialect on both sides; anchored to the whole term
            assertParity(ids("1", "2", "6"),
                         opensearch.searchIds(index, "{ \"query\": { \"regexp\": { \"word\": { \"value\": \"qu.ck.*\" } } } }"),
                         execute("SELECT id FROM %s WHERE word : regexp('qu.ck.*')"), "id"));
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Wildcard queries with single-character '?'
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testWildcardFunction() throws Throwable
    {
        String index = "parity_words_wildcard";
        loadCorpus(index, KEYWORD_MAPPING, "word", "", WORDS);

        beforeAndAfterFlush(() ->
            assertParity(ids("1", "2", "6"),
                         opensearch.searchIds(index, "{ \"query\": { \"wildcard\": { \"word\": { \"value\": \"qu?ck*\" } } } }"),
                         execute("SELECT id FROM %s WHERE word : wildcard('qu?ck*')"), "id"));
    }
}
