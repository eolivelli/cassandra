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

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.SyntaxException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * OpenSearch → Cassandra migration: the gap showcase (MIGRATION.md § What does NOT translate (yet)). Each test
 * runs the documented OpenSearch feature LIVE (proving the documented example and result are real) and, where a
 * plausible Cassandra syntax exists but is rejected, asserts the clean rejection error. Where a partial
 * workaround exists (fixed-interval date histograms), the workaround is asserted as a positive parity case.
 *
 * <p>Requires a local Docker daemon with the {@value OpenSearchFixture#IMAGE} image present.
 * Run with {@code ant test -Dtest.name=OpenSearchGapShowcaseTest}.
 */
public class OpenSearchGapShowcaseTest extends OpenSearchParityTester
{
    // ------------------------------------------------------------------------------------------------
    // Corpora: sales (same as OpenSearchAggregationParityTest's Corpus F) and quotes (Corpus B + doc 8)
    // ------------------------------------------------------------------------------------------------

    private static final String[][] SALES =
    {
      { "books", "acme",    "10.0" },
      { "books", "acme",    "15.0" },
      { "books", "globex",  "20.0" },
      { "games", "acme",    "50.0" },
      { "games", "initech", "55.0" },
      { "games", "initech", "60.0" },
      { "games", "globex",  "45.0" },
      { "music", "acme",    "5.0"  },
      { "music", "globex",  "350.0" },
      { "music", "initech", "8.0"  }
    };

    private void loadSales(String osIndex) throws Throwable
    {
        opensearch.deleteIndex(osIndex);
        opensearch.createIndex(osIndex,
            "{ \"settings\": { \"number_of_shards\": 1 }," +
            "  \"mappings\": { \"properties\": { \"category\": { \"type\": \"keyword\" }," +
            "    \"brand\": { \"type\": \"keyword\" }, \"price\": { \"type\": \"double\" } } } }");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, category text, brand text, price double)");
        createIndex("CREATE CUSTOM INDEX ON %s(brand) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        for (int i = 0; i < SALES.length; i++)
        {
            String[] s = SALES[i];
            opensearch.indexDoc(osIndex, Integer.toString(i + 1),
                                String.format("{ \"category\": \"%s\", \"brand\": \"%s\", \"price\": %s }", s[0], s[1], s[2]));
            execute("INSERT INTO %s (id, category, brand, price) VALUES (?, ?, ?, ?)",
                    i + 1, s[0], s[1], Double.parseDouble(s[2]));
        }
    }

    /** Corpus B from the text-query suite; doc/row 8 additionally carries a non-null {@code note}. */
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

    private void loadQuotes(String osIndex) throws Throwable
    {
        opensearch.deleteIndex(osIndex);
        opensearch.createIndex(osIndex,
            "{ \"settings\": { \"number_of_shards\": 1 }," +
            "  \"mappings\": { \"properties\": { \"body\": { \"type\": \"text\", \"analyzer\": \"standard\" }," +
            "    \"note\": { \"type\": \"keyword\" } } } }");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text, note text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = { 'index_analyzer': 'standard', 'index_positions': 'true' }");
        for (int i = 0; i < QUOTES.length; i++)
        {
            opensearch.indexDoc(osIndex, Integer.toString(i + 1), String.format("{ \"body\": \"%s\" }", QUOTES[i]));
            execute("INSERT INTO %s (id, body) VALUES (?, ?)", i + 1, QUOTES[i]);
        }
        opensearch.indexDoc(osIndex, "8", "{ \"body\": \"noted quote\", \"note\": \"flagged\" }");
        execute("INSERT INTO %s (id, body, note) VALUES (8, 'noted quote', 'flagged')");
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: cardinality aggregation
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testCardinalityAgg() throws Throwable
    {
        String index = "gap_sales_cardinality";
        loadSales(index);

        // OpenSearch: distinct-count (HyperLogLog++) works
        JsonNode os = opensearch.search(index,
            "{ \"size\": 0, \"aggs\": { \"n_brands\": { \"cardinality\": { \"field\": \"brand\" } } } }");
        assertEquals(3, os.path("aggregations").path("n_brands").path("value").asInt());

        // Cassandra: no cardinality facet function — clean rejection listing the supported ones
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET n_brands AS cardinality(brand) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown facet function 'cardinality'")
            .hasMessageContaining("terms")
            .hasMessageContaining("histogram")
            .hasMessageContaining("range");
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: percentiles aggregation
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testPercentilesAgg() throws Throwable
    {
        String index = "gap_sales_percentiles";
        loadSales(index);

        // OpenSearch: t-digest percentiles work
        JsonNode os = opensearch.search(index,
            "{ \"size\": 0, \"aggs\": { \"p\": { \"percentiles\": { \"field\": \"price\", \"percents\": [50, 95] } } } }");
        assertEquals(45.0, os.path("aggregations").path("p").path("values").path("50.0").asDouble(), 0.0);
        assertEquals(350.0, os.path("aggregations").path("p").path("values").path("95.0").asDouble(), 0.0);

        // Cassandra: no percentiles facet function — same clean rejection
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET p AS percentiles(price, 50) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown facet function 'percentiles'")
            .hasMessageContaining("terms")
            .hasMessageContaining("histogram")
            .hasMessageContaining("range");
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: date_histogram with calendar intervals (fixed intervals ARE supported)
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testDateHistogramCalendar() throws Throwable
    {
        String index = "gap_events_datehisto";
        opensearch.deleteIndex(index);
        opensearch.createIndex(index,
            "{ \"settings\": { \"number_of_shards\": 1 }," +
            "  \"mappings\": { \"properties\": { \"ts\": { \"type\": \"date\" } } } }");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ts timestamp)");
        createIndex("CREATE CUSTOM INDEX ON %s(ts) USING 'StorageAttachedIndex'");
        String[] events = { "2025-01-05T00:00:00Z", "2025-01-20T00:00:00Z", "2025-02-10T00:00:00Z", "2025-04-01T00:00:00Z" };
        for (int i = 0; i < events.length; i++)
        {
            opensearch.indexDoc(index, Integer.toString(i + 1), String.format("{ \"ts\": \"%s\" }", events[i]));
            execute("INSERT INTO %s (id, ts) VALUES (?, ?)", i + 1, Date.from(Instant.parse(events[i])));
        }

        // OpenSearch: calendar-unit date_histogram works (month buckets snap to the 1st of each month)
        List<String> monthly = new ArrayList<>();
        for (JsonNode bucket : opensearch.search(index,
                 "{ \"size\": 0, \"aggs\": { \"monthly\": { \"date_histogram\": " +
                 "{ \"field\": \"ts\", \"calendar_interval\": \"month\", \"min_doc_count\": 1 } } } }")
             .path("aggregations").path("monthly").path("buckets"))
            monthly.add(bucket.path("key_as_string").asText() + ':' + bucket.path("doc_count").asLong());
        assertEquals(List.of("2025-01-01T00:00:00.000Z:2", "2025-02-01T00:00:00.000Z:1", "2025-04-01T00:00:00.000Z:1"),
                     monthly);

        // Cassandra: no calendar units — but FIXED intervals translate exactly, because OpenSearch fixed_interval
        // buckets are epoch-anchored floor(ts / interval) * interval, the same rule as histogram(ts, <ms>).
        long thirtyDaysMs = 30L * 24 * 3600 * 1000; // "fixed_interval": "30d" = histogram(ts, 2592000000)
        List<String> osFixed = new ArrayList<>();
        for (JsonNode bucket : opensearch.search(index,
                 "{ \"size\": 0, \"aggs\": { \"per30d\": { \"date_histogram\": " +
                 "{ \"field\": \"ts\", \"fixed_interval\": \"30d\", \"min_doc_count\": 1 } } } }")
             .path("aggregations").path("per30d").path("buckets"))
            osFixed.add(bucket.path("key").asText() + ':' + bucket.path("doc_count").asLong());
        assertEquals(List.of("1734048000000:1", "1736640000000:2", "1741824000000:1"), osFixed);

        beforeAndAfterFlush(() ->
            // identical epoch-millis bucket keys and counts on the Cassandra side
            assertRows(execute("SELECT count(*) FROM %s FACET per30d AS histogram(ts, " + thirtyDaysMs + ") AGGREGATE (count(*))"),
                       row("", null, 4L),
                       row("per30d", "1734048000000", 1L),
                       row("per30d", "1736640000000", 2L),
                       row("per30d", "1741824000000", 1L)));
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: match_phrase_prefix and sloppy phrases
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testMatchPhrasePrefix() throws Throwable
    {
        String index = "gap_quotes_phrase";
        loadQuotes(index);

        // OpenSearch: phrase-prefix ("quick bro" matches "quick brown ..." docs) works
        assertEquals(ids("1", "2"),
                     opensearch.searchIds(index, "{ \"query\": { \"match_phrase_prefix\": { \"body\": \"quick bro\" } } }"));

        // OpenSearch: sloppy phrase works — slop 1 lets one position move ("quick <gap> fox" docs 1 and 4)
        assertEquals(ids("1", "4", "6"),
                     opensearch.searchIds(index,
                                          "{ \"query\": { \"match_phrase\": { \"body\": { \"query\": \"quick fox\", \"slop\": 1 } } } }"));

        // Cassandra: exact-adjacency phrase() works (slop 0 = only doc 6, "brown quick fox")
        assertEquals(ids("6"), opensearch.searchIds(index, "{ \"query\": { \"match_phrase\": { \"body\": \"quick fox\" } } }"));
        assertRows(execute("SELECT id FROM %s WHERE body : phrase('quick fox')"), row(6));

        // ... but a non-zero slop is cleanly rejected, and there is no phrase-prefix syntax at all
        assertThatThrownBy(() -> execute("SELECT id FROM %s WHERE body : phrase('quick fox', 1)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Sloppy phrase matching is not supported yet");
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: minimum_should_match (N-of-M matching)
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testMinimumShouldMatch() throws Throwable
    {
        String index = "gap_quotes_msm";
        loadQuotes(index);

        // OpenSearch: match with minimum_should_match works (docs matching >= 2 of quick/brown/dog)
        assertEquals(ids("1", "2", "6"),
                     opensearch.searchIds(index,
                                          "{ \"query\": { \"match\": { \"body\": " +
                                          "{ \"query\": \"quick brown dog\", \"minimum_should_match\": 2 } } } }"));

        // Cassandra: any(text, 1) is valid (it is plain OR) ...
        assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body : any('quick brown dog', 1)"),
                                row(1), row(2), row(3), row(4), row(6));
        // ... but N > 1 is cleanly rejected
        assertThatThrownBy(() -> execute("SELECT id FROM %s WHERE body : any('quick brown dog', 2)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("minimum_should_match > 1 is not supported yet");
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: sub-aggregations and top_hits
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testNestedSubAggs() throws Throwable
    {
        String index = "gap_sales_subaggs";
        loadSales(index);

        // OpenSearch: a terms aggregation with a nested terms sub-aggregation AND a top_hits sub-aggregation
        JsonNode os = opensearch.search(index,
            "{ \"size\": 0, \"aggs\": { \"by_category\": { \"terms\": { \"field\": \"category\", \"size\": 5 }," +
            "  \"aggs\": { \"by_brand\": { \"terms\": { \"field\": \"brand\", \"size\": 5 } }," +
            "              \"top\": { \"top_hits\": { \"size\": 1, \"sort\": [ { \"price\": \"desc\" } ] } } } } } }");
        List<String> buckets = new ArrayList<>();
        for (JsonNode category : os.path("aggregations").path("by_category").path("buckets"))
        {
            StringBuilder line = new StringBuilder(category.path("key").asText())
                                 .append(':').append(category.path("doc_count").asLong());
            for (JsonNode brand : category.path("by_brand").path("buckets"))
                line.append(' ').append(brand.path("key").asText()).append(':').append(brand.path("doc_count").asLong());
            line.append(" top=").append(category.path("top").path("hits").path("hits").get(0).path("_id").asText());
            buckets.add(line.toString());
        }
        assertEquals(List.of("games:4 initech:2 acme:1 globex:1 top=6",
                             "books:3 acme:2 globex:1 top=3",
                             "music:3 acme:1 globex:1 initech:1 top=9"),
                     buckets);

        // Cassandra: FACET has no sub-facets and no top_hits — the plausible nesting syntax is rejected by the
        // grammar (after `terms(category,5)` the parser expects AGGREGATE, not '/'); multiple sibling FACET
        // clauses are the closest primitive. MIGRATION.md documents the workarounds (one facet per level +
        // per-bucket follow-up queries).
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET a AS terms(category,5) / terms(brand,5) AGGREGATE (count(*))"))
            .isInstanceOf(SyntaxException.class)
            .hasMessageContaining("mismatched input '/' expecting K_AGGREGATE");
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: exists queries
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testExistsQuery() throws Throwable
    {
        String index = "gap_quotes_exists";
        loadQuotes(index);

        // OpenSearch: exists works (only doc 8 has a note field)
        assertEquals(ids("8"), opensearch.searchIds(index, "{ \"query\": { \"exists\": { \"field\": \"note\" } } }"));

        // Cassandra: CQL has no SELECT ... WHERE col IS (NOT) NULL predicate — deliberately deferred
        // (see docs/sai-parity/text-queries.md Area 5); model presence explicitly (e.g. a boolean flag column).
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Gap: parent/child joins and inner_hits
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testJoinParentChild() throws Throwable
    {
        String index = "gap_qa_join";
        opensearch.deleteIndex(index);
        opensearch.createIndex(index,
            "{ \"settings\": { \"number_of_shards\": 1 }," +
            "  \"mappings\": { \"properties\": {" +
            "    \"join_field\": { \"type\": \"join\", \"relations\": { \"question\": \"answer\" } }," +
            "    \"title\": { \"type\": \"keyword\" }, \"body\": { \"type\": \"keyword\" } } } }");
        opensearch.indexDoc(index, "1", "{ \"title\": \"How do I reset my password?\", \"join_field\": \"question\" }");
        opensearch.request("PUT", '/' + index + "/_doc/2?refresh=true&routing=1",
                           "{ \"body\": \"Use the forgot-password link.\", " +
                           "\"join_field\": { \"name\": \"answer\", \"parent\": \"1\" } }");
        opensearch.indexDoc(index, "3", "{ \"title\": \"Why is the sky blue?\", \"join_field\": \"question\" }");

        // OpenSearch: has_child + inner_hits works — parent question 1 returned with its answer 2 inlined
        JsonNode os = opensearch.search(index,
            "{ \"query\": { \"has_child\": { \"type\": \"answer\", \"query\": { \"match_all\": {} }, \"inner_hits\": {} } } }");
        assertEquals(ids("1"), OpenSearchFixture.hitIds(os));
        JsonNode innerHits = os.path("hits").path("hits").get(0).path("inner_hits").path("answer").path("hits").path("hits");
        assertEquals(1, innerHits.size());
        assertEquals("2", innerHits.get(0).path("_id").asText());

        // Cassandra: no join field, no has_child/has_parent, no inner_hits — denormalize (embed answers in the
        // question row, e.g. as a UDT collection queryable with CONTAINS ELEMENT) or join application-side.
    }
}
