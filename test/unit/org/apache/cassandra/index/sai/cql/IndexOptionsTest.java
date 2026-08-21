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

package org.apache.cassandra.index.sai.cql;

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the per-index options added by the SAI-vs-OpenSearch parity work (W3-T2/T3):
 * {@code max_term_size} (the {@code ignore_above} analog) and {@code bm25_k1}/{@code bm25_b}.
 */
public class IndexOptionsTest extends SAITester
{
    private static final String ANALYZER_OPTIONS = "'index_analyzer': '{\"tokenizer\" : {\"name\" : \"standard\"}}'";

    private String createAnalyzedIndex(String extraOptions)
    {
        return createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                           "WITH OPTIONS = {" + ANALYZER_OPTIONS + (extraOptions.isEmpty() ? "" : ", " + extraOptions) + '}');
    }

    private String createPlainIndex(String options)
    {
        return createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                           (options.isEmpty() ? "" : "WITH OPTIONS = {" + options + '}'));
    }

    /* ---------------------------- max_term_size ---------------------------- */

    @Test
    public void testMaxTermSizeValidation()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        // plain integer bytes and human-readable sizes are accepted, on analyzed and non-analyzed indexes
        String index = createPlainIndex("'max_term_size': '64'");
        dropIndex("DROP INDEX %s." + index);
        index = createPlainIndex("'max_term_size': '1KiB'");
        dropIndex("DROP INDEX %s." + index);
        index = createAnalyzedIndex("'max_term_size': '2KiB'");
        dropIndex("DROP INDEX %s." + index);

        // invalid values are rejected
        assertThatThrownBy(() -> createPlainIndex("'max_term_size': 'garbage'"))
        .hasMessageContaining("is not a valid value for option 'max_term_size'");
        assertThatThrownBy(() -> createPlainIndex("'max_term_size': '0'"))
        .hasMessageContaining("must be a positive number of bytes");
        assertThatThrownBy(() -> createPlainIndex("'max_term_size': '-5'"))
        .hasMessageContaining("must be a positive number of bytes");
        assertThatThrownBy(() -> createPlainIndex("'max_term_size': '17MiB'"))
        .hasMessageContaining("cannot exceed");

        // not supported on vector indexes: the term size is fixed by the vector dimensions
        createTable("CREATE TABLE %s (k int PRIMARY KEY, val vector<float, 3>)");
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' " +
                                             "WITH OPTIONS = {'max_term_size': '1KiB'}"))
        .hasMessageContaining("not supported on vector indexes");
    }

    @Test
    public void testMaxTermSizeBoundary() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createPlainIndex("'max_term_size': '32'");

        String termAtCap = "a".repeat(32);
        String termAboveCap = "b".repeat(33);
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", termAtCap);
        execute("INSERT INTO %s (k, v) VALUES (2, ?)", termAboveCap);
        execute("INSERT INTO %s (k, v) VALUES (3, 'small')");

        beforeAndAfterFlush(() -> {
            // term exactly at the cap is indexed
            assertRows(execute("SELECT k FROM %s WHERE v = ?", termAtCap), row(1));
            // term above the cap is skipped (not indexed)...
            assertRows(execute("SELECT k FROM %s WHERE v = ?", termAboveCap));
            // ... but the row itself is still readable
            assertRows(execute("SELECT k FROM %s WHERE k = 2"), row(2));
            assertRows(execute("SELECT k, v FROM %s WHERE k = 2"), row(2, termAboveCap));
            assertRows(execute("SELECT k FROM %s WHERE v = 'small'"), row(3));
        });

        // the same skip-not-truncate semantics apply on the compaction write path
        execute("INSERT INTO %s (k, v) VALUES (4, ?)", termAboveCap);
        flush();
        compact();
        assertRows(execute("SELECT k FROM %s WHERE v = ?", termAtCap), row(1));
        assertRows(execute("SELECT k FROM %s WHERE v = ?", termAboveCap));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE k IN (2, 4)"), row(2), row(4));
    }

    @Test
    public void testMaxTermSizeOnAnalyzedIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("'max_term_size': '16'");

        // the oversized token is skipped, the small token of the same row is indexed
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", "tiny " + "x".repeat(20));

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s WHERE v : 'tiny'"), row(1));
            assertRows(execute("SELECT k FROM %s WHERE v : ?", "x".repeat(20)));
            assertRows(execute("SELECT k FROM %s WHERE k = 1"), row(1));
        });

        // ... and identically after compaction (regression test, review round 2 M11: the sstable write path
        // used to validate the raw value all-or-nothing, so the same query changed answers after compaction)
        compact();
        assertRows(execute("SELECT k FROM %s WHERE v : 'tiny'"), row(1));
        assertRows(execute("SELECT k FROM %s WHERE v : ?", "x".repeat(20)));
        assertRows(execute("SELECT k FROM %s WHERE k = 1"), row(1));
    }

    /**
     * Regression test (review round 2, m7): on a fixed-encoding type every term has the same size, so a small
     * cap would silently empty the index; the option is rejected at DDL time instead.
     */
    @Test
    public void testMaxTermSizeRejectedOnFixedEncodingTypes()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, vi varint, ip inet)");
        for (String col : new String[]{ "i", "vi", "ip" })
            assertInvalidMessage("fixed-size index encoding",
                                 "CREATE CUSTOM INDEX ON %s(" + col + ") USING 'StorageAttachedIndex'" +
                                 " WITH OPTIONS = { 'max_term_size': '2' }");
    }

    @Test
    public void testMaxTermSizeAboveGlobalDefault() throws Throwable
    {
        // The global default cap for plain string terms is 8KiB; the per-index option can also raise it
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createPlainIndex("'max_term_size': '32KiB'");

        String bigTerm = "c".repeat(10 * 1024); // over the 8KiB global default, under the per-index 32KiB cap
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", bigTerm);

        beforeAndAfterFlush(() -> assertRows(execute("SELECT k FROM %s WHERE v = ?", bigTerm), row(1)));
    }

    /* ---------------------------- bm25_k1 / bm25_b ---------------------------- */

    @Test
    public void testBm25OptionsValidation()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        // valid values accepted, including the boundaries
        String index = createAnalyzedIndex("'bm25_k1': '0', 'bm25_b': '0'");
        dropIndex("DROP INDEX %s." + index);
        index = createAnalyzedIndex("'bm25_k1': '2.5', 'bm25_b': '1'");
        dropIndex("DROP INDEX %s." + index);

        // rejected on non-analyzed indexes
        assertThatThrownBy(() -> createPlainIndex("'bm25_k1': '1.2'"))
        .hasMessageContaining("only valid on analyzed indexes");
        assertThatThrownBy(() -> createPlainIndex("'bm25_b': '0.5'"))
        .hasMessageContaining("only valid on analyzed indexes");

        // rejected when term frequencies are disabled (BM25 is unsupported there)
        assertThatThrownBy(() -> createAnalyzedIndex("'enable_term_frequencies': 'false', 'bm25_k1': '1.2'"))
        .hasMessageContaining("no effect when 'enable_term_frequencies' is 'false'");

        // out-of-domain and malformed values rejected
        assertThatThrownBy(() -> createAnalyzedIndex("'bm25_k1': '-0.1'"))
        .hasMessageContaining("'bm25_k1' must be >= 0");
        assertThatThrownBy(() -> createAnalyzedIndex("'bm25_b': '-0.1'"))
        .hasMessageContaining("'bm25_b' must be between 0 and 1");
        assertThatThrownBy(() -> createAnalyzedIndex("'bm25_b': '1.5'"))
        .hasMessageContaining("'bm25_b' must be between 0 and 1");
        assertThatThrownBy(() -> createAnalyzedIndex("'bm25_k1': 'abc'"))
        .hasMessageContaining("is not a valid float");
        assertThatThrownBy(() -> createAnalyzedIndex("'bm25_b': 'NaN'"))
        .hasMessageContaining("is not a valid float");
    }

    /**
     * k1 controls term-frequency saturation. With k1=0 the term frequency is fully saturated: every document
     * matching all query terms gets normalizedTf == 1 per term and hence the same score, so frequency differences
     * no longer influence the ranking that the default k1 produces.
     */
    @Test
    public void testBm25K1ZeroIgnoresTermFrequency() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("'bm25_k1': '0'");

        // With the default k1 row 2 (higher tf of 'apple') would strictly outrank row 1 (see the control test
        // below). With k1 = 0 both rows score identically, so we can only assert the result set, not the order.
        execute("INSERT INTO %s (k, v) VALUES (1, 'apple pear')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'apple apple')");

        beforeAndAfterFlush(() ->
            assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 2"), row(1), row(2)));
    }

    @Test
    public void testBm25DefaultK1IsFrequencySensitive() throws Throwable
    {
        // control for testBm25K1ZeroIgnoresTermFrequency: with the default k1, tf breaks the tie deterministically
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("");

        execute("INSERT INTO %s (k, v) VALUES (1, 'apple pear')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'apple apple')");

        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 2"), row(2), row(1)));
    }

    /**
     * k1 changes the ranking of a multi-term query on a crafted corpus: with two documents of equal length
     * containing the query terms with frequencies (4, 1) and (2, 2), the default k1 = 1.2 ranks the balanced
     * document first (per-term saturation), while a large k1 (much weaker saturation, score ~ sum of frequencies)
     * ranks the skewed document first.
     */
    @Test
    public void testBm25K1ChangesRanking() throws Throwable
    {
        // both docs have length 5 so bm25_b plays no role; both contain both query terms so idf is identical
        String skewed = "apple apple apple apple banana";   // (tf_apple, tf_banana) = (4, 1)
        String balanced = "apple apple banana banana pear"; // (tf_apple, tf_banana) = (2, 2)

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("");
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", skewed);
        execute("INSERT INTO %s (k, v) VALUES (2, ?)", balanced);
        // default k1 = 1.2: balanced doc wins (0.769 + 0.454 = 1.224 < 0.625 + 0.625 = 1.25)
        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple banana' LIMIT 2"), row(2), row(1)));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("'bm25_k1': '50'");
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", skewed);
        execute("INSERT INTO %s (k, v) VALUES (2, ?)", balanced);
        // k1 = 50: skewed doc wins (4/54 + 1/51 = 0.0937 > 2/52 + 2/52 = 0.0769)
        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple banana' LIMIT 2"), row(1), row(2)));
    }

    /**
     * b controls document-length normalization. Corpus: a short document with tf = 1 and a long document with
     * tf = 2. With b = 0 (no length normalization) the higher-frequency long document wins; with b = 1 (full
     * normalization) the short document wins.
     */
    @Test
    public void testBm25BChangesLengthSensitivity() throws Throwable
    {
        String shortDoc = "apple";
        String longDoc = "apple apple w1 w2 w3 w4 w5 w6 w7 w8"; // tf = 2, length 10

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("'bm25_b': '0'");
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", shortDoc);
        execute("INSERT INTO %s (k, v) VALUES (2, ?)", longDoc);
        // b = 0: scores are 1/2.2 = 0.454 (short) vs 2/3.2 = 0.625 (long): the long doc wins
        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 2"), row(2), row(1)));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("'bm25_b': '1'");
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", shortDoc);
        execute("INSERT INTO %s (k, v) VALUES (2, ?)", longDoc);
        // b = 1: avgLen = 5.5, scores are 1/(1 + 1.2/5.5) = 0.821 (short) vs 2/(2 + 1.2*10/5.5) = 0.478 (long)
        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 2"), row(1), row(2)));
    }
}
