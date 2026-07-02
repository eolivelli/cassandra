/*
 * Copyright DataStax, Inc.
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

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the {@code 'enable_term_frequencies': 'false'} index option (the OpenSearch/ES
 * {@code match_only_text} analog): term frequencies and DOC_LENGTHS are not stored, {@code :} matching still
 * works, BM25 ordering is cleanly rejected.
 */
public class MatchOnlyTextTest extends SAITester
{
    private static final String ANALYZER_OPTIONS = "'index_analyzer': '{\"tokenizer\" : {\"name\" : \"standard\"}}'";

    private String createAnalyzedIndex(String extraOptions)
    {
        return createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                           "WITH OPTIONS = {" + ANALYZER_OPTIONS + (extraOptions.isEmpty() ? "" : ", " + extraOptions) + '}');
    }

    @Test
    public void testOptionValidation()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        // accepted on analyzed indexes, both values
        String indexName = createAnalyzedIndex("'enable_term_frequencies': 'false'");
        dropIndex("DROP INDEX %s." + indexName);
        indexName = createAnalyzedIndex("'enable_term_frequencies': 'true'");
        dropIndex("DROP INDEX %s." + indexName);

        // rejected on non-analyzed indexes
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' " +
                                             "WITH OPTIONS = {'enable_term_frequencies': 'false'}"))
        .hasMessageContaining("only valid on analyzed indexes");

        // invalid values rejected
        assertThatThrownBy(() -> createAnalyzedIndex("'enable_term_frequencies': 'maybe'"))
        .hasMessageContaining("must be 'true' or 'false'");
    }

    @Test
    public void testMatchingWithFrequenciesDisabled() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("'enable_term_frequencies': 'false'");

        execute("INSERT INTO %s (k, v) VALUES (1, 'apple')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'apple apple banana')");
        execute("INSERT INTO %s (k, v) VALUES (3, 'banana cherry')");
        execute("INSERT INTO %s (k, v) VALUES (4, 'cherry')");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'apple'"), row(1), row(2));
            // multi-token matches are intersections
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'apple banana'"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'banana'"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'missing'"));
        });

        // add a second sstable and compact, exercising the compaction write path without frequencies
        execute("INSERT INTO %s (k, v) VALUES (5, 'apple cherry')");
        flush();
        compact();

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'apple'"), row(1), row(2), row(5));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'apple cherry'"), row(5));
    }

    @Test
    public void testBM25RejectedWhenFrequenciesDisabled() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("'enable_term_frequencies': 'false'");

        execute("INSERT INTO %s (k, v) VALUES (1, 'apple')");

        beforeAndAfterFlush(() ->
            assertThatThrownBy(() -> execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 3"))
            .hasMessageContaining("enable_term_frequencies"));

        // sanity check: with the default (frequencies enabled) the same query works
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createAnalyzedIndex("");
        execute("INSERT INTO %s (k, v) VALUES (1, 'apple')");
        assertRows(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 3"), row(1));
    }

    @Test
    public void testDocLengthsComponentAbsentWhenFrequenciesDisabled()
    {
        // control: frequencies enabled (default) => DOC_LENGTHS component written
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String indexName = createAnalyzedIndex("");
        execute("INSERT INTO %s (k, v) VALUES (1, 'apple banana cherry')");
        flush();
        assertThat(docLengthsExists(indexName)).isTrue();

        // frequencies disabled => no DOC_LENGTHS component, saving space
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        indexName = createAnalyzedIndex("'enable_term_frequencies': 'false'");
        execute("INSERT INTO %s (k, v) VALUES (1, 'apple banana cherry')");
        flush();
        assertThat(docLengthsExists(indexName)).isFalse();

        // ... also after compaction
        execute("INSERT INTO %s (k, v) VALUES (2, 'banana')");
        flush();
        compact();
        assertThat(docLengthsExists(indexName)).isFalse();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'banana'"), row(1), row(2));
    }

    /**
     * The 'enable_term_frequencies' option can only change via drop/recreate of the index, which triggers a full
     * rebuild of the per-index sstable components with the new option. BM25 support is therefore consistently
     * evaluated for the whole query view of the recreated index.
     */
    @Test
    public void testDropAndRecreateWithFrequenciesDisabled() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String indexName = createAnalyzedIndex("");

        execute("INSERT INTO %s (k, v) VALUES (1, 'apple')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'apple apple')");
        flush();

        // BM25 works with the frequency-enabled index
        assertThat(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 3")).hasSize(2);
        assertThat(docLengthsExists(indexName)).isTrue();

        // recreate the index with frequencies disabled; the old sstable still holds rows 1-2
        dropIndex("DROP INDEX %s." + indexName);
        indexName = createAnalyzedIndex("'enable_term_frequencies': 'false'");
        execute("INSERT INTO %s (k, v) VALUES (3, 'apple banana')");
        flush();

        // matching works across the sstable indexed before the recreate and the new one
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'apple'"), row(1), row(2), row(3));
        // BM25 is rejected for the whole index
        assertThatThrownBy(() -> execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 3"))
        .hasMessageContaining("enable_term_frequencies");
        // the rebuild honoured the new option on all sstables of the view
        assertThat(docLengthsExists(indexName)).isFalse();
    }

    @Test
    public void testDropAndRecreateWithFrequenciesEnabled() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String indexName = createAnalyzedIndex("'enable_term_frequencies': 'false'");

        execute("INSERT INTO %s (k, v) VALUES (1, 'apple')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'apple apple')");
        flush();

        assertThat(docLengthsExists(indexName)).isFalse();
        assertThatThrownBy(() -> execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 3"))
        .hasMessageContaining("enable_term_frequencies");

        // recreate with the default (frequencies enabled): the rebuild rewrites the frequency-less sstable index
        dropIndex("DROP INDEX %s." + indexName);
        indexName = createAnalyzedIndex("");
        execute("INSERT INTO %s (k, v) VALUES (3, 'apple banana')");
        flush();

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v : 'apple'"), row(1), row(2), row(3));
        assertThat(docLengthsExists(indexName)).isTrue();
        // BM25 works again over the whole view, and frequencies are exact: row 2 has the highest tf
        assertRows(execute("SELECT k FROM %s ORDER BY v BM25 OF 'apple' LIMIT 1"), row(2));
    }

    /**
     * @return whether the DOC_LENGTHS component exists for the given index on every live sstable (asserting that
     * there is at least one sstable and that all sstables agree).
     */
    private boolean docLengthsExists(String indexName)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        IndexContext indexContext = getIndexContext(indexName);
        assertThat(cfs.getLiveSSTables()).isNotEmpty();
        Boolean exists = null;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            boolean has = loadDescriptor(sstable, cfs).perIndexComponents(indexContext).has(IndexComponentType.DOC_LENGTHS);
            if (exists == null)
                exists = has;
            else
                assertThat(has).isEqualTo(exists);
        }
        return exists;
    }
}
