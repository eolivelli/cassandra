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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.junit.Assert.assertEquals;

/**
 * OpenSearch → Cassandra migration parity: aggregations (MIGRATION.md § Aggregations). Each test loads the
 * documented corpus into BOTH a real OpenSearch (Docker) index and a Cassandra table with SAI indexes, runs the
 * documented OpenSearch aggregation and the documented CQL query ({@code GROUP BY} or {@code FACET}), and asserts
 * both return exactly the documented buckets/values.
 *
 * <p>Requires a local Docker daemon with the {@value OpenSearchFixture#IMAGE} image present.
 * Run with {@code ant test -Dtest.name=OpenSearchAggregationParityTest}.
 */
public class OpenSearchAggregationParityTest extends OpenSearchParityTester
{
    // ------------------------------------------------------------------------------------------------
    // Corpus F — sales (mirrored verbatim in MIGRATION.md): _id/id = position + 1.
    // All prices are exactly representable doubles, so sums/averages are bit-identical on both engines.
    // ------------------------------------------------------------------------------------------------

    /** {category, brand, price} per document. */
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

    private static final String SALES_MAPPING =
        "{ \"settings\": { \"number_of_shards\": 1 }," +
        "  \"mappings\": { \"properties\": {" +
        "    \"category\": { \"type\": \"keyword\" }," +
        "    \"brand\":    { \"type\": \"keyword\" }," +
        "    \"price\":    { \"type\": \"double\" } } } }";

    private void loadSales(String osIndex) throws Throwable
    {
        opensearch.deleteIndex(osIndex);
        opensearch.createIndex(osIndex, SALES_MAPPING);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, category text, brand text, price double)");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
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

    /** The buckets of the named aggregation as "key:doc_count" strings, in response order. */
    private static List<String> osBuckets(JsonNode response, String agg)
    {
        List<String> buckets = new ArrayList<>();
        for (JsonNode bucket : response.path("aggregations").path(agg).path("buckets"))
            buckets.add(bucket.path("key").asText() + ':' + bucket.path("doc_count").asLong());
        return buckets;
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § GROUP BY with metric aggregates (terms aggregation + sum/avg/min/max)
    // ------------------------------------------------------------------------------------------------

    /** category → [count, sum, avg, min, max] over {@link #SALES}, the ground truth both engines must return. */
    private static final Map<String, double[]> SALES_BY_CATEGORY = new TreeMap<>(Map.of(
        "books", new double[]{ 3, 45.0, 15.0, 10.0, 20.0 },
        "games", new double[]{ 4, 210.0, 52.5, 45.0, 60.0 },
        "music", new double[]{ 3, 363.0, 121.0, 5.0, 350.0 }));

    private static void assertCategoryMetrics(Map<String, double[]> actual, String side)
    {
        assertEquals(side + ": categories", SALES_BY_CATEGORY.keySet(), actual.keySet());
        for (Map.Entry<String, double[]> expected : SALES_BY_CATEGORY.entrySet())
            for (int i = 0; i < expected.getValue().length; i++)
                assertEquals(side + ": " + expected.getKey() + " metric " + i,
                             expected.getValue()[i], actual.get(expected.getKey())[i], 0.0);
    }

    @Test
    public void testGroupByTermsAgg() throws Throwable
    {
        String index = "parity_sales_groupby";
        // mode 'index' metric aggregates need the GA on-disk format (COLUMN_VALUES forward index)
        SAIUtil.setCurrentVersion(Version.AGGREGATION_EARLIEST);
        try
        {
            loadSales(index);

            beforeAndAfterFlush(() -> {
                // OpenSearch: terms aggregation with metric sub-aggregations
                JsonNode os = opensearch.search(index,
                    "{ \"size\": 0, \"aggs\": { \"by_category\": { \"terms\": { \"field\": \"category\", \"size\": 10 }," +
                    "  \"aggs\": { \"total\":    { \"sum\": { \"field\": \"price\" } }," +
                    "              \"average\":  { \"avg\": { \"field\": \"price\" } }," +
                    "              \"cheapest\": { \"min\": { \"field\": \"price\" } }," +
                    "              \"priciest\": { \"max\": { \"field\": \"price\" } } } } } }");
                Map<String, double[]> osMetrics = new TreeMap<>();
                for (JsonNode bucket : os.path("aggregations").path("by_category").path("buckets"))
                    osMetrics.put(bucket.path("key").asText(),
                                  new double[]{ bucket.path("doc_count").asDouble(),
                                                bucket.path("total").path("value").asDouble(),
                                                bucket.path("average").path("value").asDouble(),
                                                bucket.path("cheapest").path("value").asDouble(),
                                                bucket.path("priciest").path("value").asDouble() });
                assertCategoryMetrics(osMetrics, "OpenSearch");
                // OpenSearch terms buckets are ordered by descending doc_count, ascending key on ties
                assertEquals(List.of("games:4", "books:3", "music:3"), osBuckets(os, "by_category"));

                // Cassandra: GROUP BY on the SAI-indexed column, in both execution modes
                for (String mode : new String[]{ " WITH aggregation_options = {'mode':'rows'}",
                                                 " WITH aggregation_options = {'mode':'index', 'staleness':'exact'}" })
                {
                    UntypedResultSet rows = execute("SELECT category, count(*), sum(price), avg(price), " +
                                                    "min(price), max(price) FROM %s GROUP BY category" + mode);
                    // columns positionally through the result metadata (mode 'index' does not allow aliases)
                    String category = rows.metadata().get(0).name.toString();
                    String count = rows.metadata().get(1).name.toString();
                    String[] metrics = { rows.metadata().get(2).name.toString(), rows.metadata().get(3).name.toString(),
                                         rows.metadata().get(4).name.toString(), rows.metadata().get(5).name.toString() };
                    List<String> keyOrder = new ArrayList<>();
                    Map<String, double[]> cqlMetrics = new TreeMap<>();
                    for (UntypedResultSet.Row row : rows)
                    {
                        keyOrder.add(row.getString(category));
                        cqlMetrics.put(row.getString(category),
                                       new double[]{ row.getLong(count), row.getDouble(metrics[0]), row.getDouble(metrics[1]),
                                                     row.getDouble(metrics[2]), row.getDouble(metrics[3]) });
                    }
                    assertCategoryMetrics(cqlMetrics, "CQL" + mode);
                    // Both modes guarantee ascending grouped-key row order (vs the OS doc_count-desc bucket order
                    // pinned above): mode 'rows' streams the matching rows to the coordinator fold in grouped-column
                    // (index term) order (AggregationSpecification.AggregateByIndexedColumn), and mode 'index'
                    // renders the reduced partials in group value order (TreeMap in
                    // SelectStatement#processPushdownAggregation) — this backs the MIGRATION.md bucket-order note.
                    assertEquals("CQL" + mode + ": grouped-key row order",
                                 List.of("books", "games", "music"), keyOrder);
                }
            });
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
        }
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Terms facets (count-only terms aggregation)
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testFacetTerms() throws Throwable
    {
        String index = "parity_sales_terms";
        loadSales(index);

        beforeAndAfterFlush(() -> {
            // OpenSearch: count-only terms aggregation, explicitly ordered by descending count
            JsonNode os = opensearch.search(index,
                "{ \"size\": 0, \"aggs\": { \"brands\": { \"terms\": " +
                "{ \"field\": \"brand\", \"size\": 10, \"order\": { \"_count\": \"desc\" } } } } }");
            // count desc, key asc on the globex/initech tie — the same ordering convention as FACET terms
            assertEquals(List.of("acme:4", "globex:3", "initech:3"), osBuckets(os, "brands"));

            // Cassandra: FACET terms — root row (facet='', key=null, total count) then the count-desc buckets
            assertRows(execute("SELECT count(*) FROM %s FACET brands AS terms(brand, 10) AGGREGATE (count(*))"),
                       row("", null, 10L),
                       row("brands", "acme", 4L),
                       row("brands", "globex", 3L),
                       row("brands", "initech", 3L));
        });
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Histogram and range facets
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testFacetHistogramRange() throws Throwable
    {
        String index = "parity_sales_buckets";
        loadSales(index);

        beforeAndAfterFlush(() -> {
            // OpenSearch histogram with the default min_doc_count (0) pads the key range with EMPTY buckets ...
            assertEquals(List.of("0.0:9", "100.0:0", "200.0:0", "300.0:1"),
                         osBuckets(opensearch.search(index,
                             "{ \"size\": 0, \"aggs\": { \"price_h\": { \"histogram\": " +
                             "{ \"field\": \"price\", \"interval\": 100 } } } }"), "price_h"));
            // ... so a migrated histogram sets "min_doc_count": 1 to match Cassandra's empty-bucket omission
            assertEquals(List.of("0.0:9", "300.0:1"),
                         osBuckets(opensearch.search(index,
                             "{ \"size\": 0, \"aggs\": { \"price_h\": { \"histogram\": " +
                             "{ \"field\": \"price\", \"interval\": 100, \"min_doc_count\": 1 } } } }"), "price_h"));
            // Cassandra: histogram facet — buckets keyed by lower bound (Double.toString on a double column),
            // ascending, non-empty only; same [lower, lower+interval) bounds as OpenSearch
            assertRows(execute("SELECT count(*) FROM %s FACET price_h AS histogram(price, 100) AGGREGATE (count(*))"),
                       row("", null, 10L),
                       row("price_h", "0.0", 9L),
                       row("price_h", "300.0", 1L));

            // OpenSearch range aggregation: [from, to) buckets, the last one unbounded; ALL requested buckets are
            // returned, including the empty [500, ∞) one
            JsonNode osRange = opensearch.search(index,
                "{ \"size\": 0, \"aggs\": { \"tiers\": { \"range\": { \"field\": \"price\", \"ranges\": [" +
                "{ \"from\": 0, \"to\": 100 }, { \"from\": 100, \"to\": 500 }, { \"from\": 500 } ] } } } }");
            List<String> osTiers = new ArrayList<>();
            for (JsonNode bucket : osRange.path("aggregations").path("tiers").path("buckets"))
                osTiers.add(bucket.path("from").asText() + ':' + bucket.path("doc_count").asLong());
            assertEquals(List.of("0.0:9", "100.0:1", "500.0:0"), osTiers);

            // Cassandra: range facet — same [b, next) bounds and unbounded last bucket, but zero-count buckets
            // are OMITTED (the empty [500, ∞) bucket does not appear)
            assertRows(execute("SELECT count(*) FROM %s FACET tiers AS range(price, 0, 100, 500) AGGREGATE (count(*))"),
                       row("", null, 10L),
                       row("tiers", "0.0", 9L),
                       row("tiers", "100.0", 1L));

            // Values BELOW the first range bound land in no bucket on either engine: with bounds starting at 10,
            // rows 8 and 10 (prices 5.0 and 8.0) vanish from the buckets (7 + 1 = 8 of 10 docs) ...
            JsonNode osAbove = opensearch.search(index,
                "{ \"size\": 0, \"aggs\": { \"tiers\": { \"range\": { \"field\": \"price\", \"ranges\": [" +
                "{ \"from\": 10, \"to\": 100 }, { \"from\": 100, \"to\": 500 }, { \"from\": 500 } ] } } } }");
            List<String> osAboveTiers = new ArrayList<>();
            for (JsonNode bucket : osAbove.path("aggregations").path("tiers").path("buckets"))
                osAboveTiers.add(bucket.path("from").asText() + ':' + bucket.path("doc_count").asLong());
            assertEquals(List.of("10.0:7", "100.0:1", "500.0:0"), osAboveTiers);
            // ... while Cassandra's root row still counts the whole scan (10)
            assertRows(execute("SELECT count(*) FROM %s FACET tiers AS range(price, 10, 100, 500) AGGREGATE (count(*))"),
                       row("", null, 10L),
                       row("tiers", "10.0", 7L),
                       row("tiers", "100.0", 1L));
        });
    }
}
