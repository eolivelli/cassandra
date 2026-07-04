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

package org.apache.cassandra.perfparity.workload;

import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

import org.apache.cassandra.perfparity.datagen.DataGenerator;

/**
 * Aggregation workload. Query shapes are the MIGRATION.md aggregation-parity pairs:
 * GROUP BY on an indexed column with metric aggregates / OS terms agg + metric sub-aggs,
 * FACET terms / OS count-only terms agg, FACET histogram / OS histogram agg (min_doc_count=1),
 * FACET range / OS range agg.
 *
 * <p>The GROUP BY runs in mode 'rows' by default: mode 'index' has CL (ONE/LOCAL_ONE/NODE_LOCAL),
 * GA-index-format and column-type restrictions (see MIGRATION.md), so it is opt-in via
 * {@code --cassandra-aggregation-mode index}.
 */
final class AggregationWorkload extends Workload
{
    private static final String[] NAMES = { "group-by-metrics", "facet-terms", "facet-histogram", "facet-range" };

    private final boolean indexMode;

    AggregationWorkload(DataGenerator gen, boolean indexMode)
    {
        super(gen);
        this.indexMode = indexMode;
    }

    @Override
    public String name()
    {
        return "aggregation";
    }

    @Override
    public String table()
    {
        return "sales_docs";
    }

    @Override
    public String index()
    {
        return "pp_agg";
    }

    @Override
    public List<String> cassandraSchema()
    {
        return Arrays.asList(
            "CREATE TABLE IF NOT EXISTS " + qualifiedTable() + " (id bigint PRIMARY KEY, category text, brand text, price double)",
            "CREATE CUSTOM INDEX IF NOT EXISTS sales_docs_category_idx ON " + qualifiedTable() + " (category) USING 'StorageAttachedIndex'",
            "CREATE CUSTOM INDEX IF NOT EXISTS sales_docs_brand_idx ON " + qualifiedTable() + " (brand) USING 'StorageAttachedIndex'",
            "CREATE CUSTOM INDEX IF NOT EXISTS sales_docs_price_idx ON " + qualifiedTable() + " (price) USING 'StorageAttachedIndex'");
    }

    @Override
    public String openSearchIndexJson()
    {
        return "{ \"settings\": { \"number_of_shards\": 1 }," +
               " \"mappings\": { \"properties\": {" +
               " \"category\": { \"type\": \"keyword\" }," +
               " \"brand\": { \"type\": \"keyword\" }," +
               " \"price\": { \"type\": \"double\" } } } }";
    }

    @Override
    public String cassandraInsert(long id)
    {
        return String.format("INSERT INTO %s (id, category, brand, price) VALUES (%d, '%s', '%s', %s)",
                             qualifiedTable(), id, gen.aggCategory(id), gen.brand(id), gen.price(id));
    }

    @Override
    public String openSearchDoc(long id)
    {
        return String.format("{ \"category\": \"%s\", \"brand\": \"%s\", \"price\": %s }",
                             gen.aggCategory(id), gen.brand(id), gen.price(id));
    }

    @Override
    public int searchCount()
    {
        return NAMES.length;
    }

    @Override
    public String searchName(int i)
    {
        return NAMES[i];
    }

    @Override
    public String cassandraSearch(int i, SplittableRandom rnd)
    {
        switch (i)
        {
            case 0:
                return "SELECT category, count(*), sum(price), avg(price), min(price), max(price) FROM " +
                       qualifiedTable() + " GROUP BY category" +
                       (indexMode ? " WITH aggregation_options = {'mode':'index', 'staleness':'exact'}" : "");
            case 1:
                return "SELECT count(*) FROM " + qualifiedTable() + " FACET brands AS terms(brand, 10) AGGREGATE (count(*))";
            case 2:
                return "SELECT count(*) FROM " + qualifiedTable() + " FACET price_h AS histogram(price, 50) AGGREGATE (count(*))";
            case 3:
                return "SELECT count(*) FROM " + qualifiedTable() + " FACET tiers AS range(price, 0, 100, 250) AGGREGATE (count(*))";
            default:
                throw new IllegalArgumentException("bad search index " + i);
        }
    }

    @Override
    public String openSearchSearch(int i, SplittableRandom rnd)
    {
        switch (i)
        {
            case 0:
                return "{ \"size\": 0, \"aggs\": { \"by_category\": {" +
                       " \"terms\": { \"field\": \"category\", \"size\": " + DataGenerator.AGG_CATEGORIES + " }," +
                       " \"aggs\": { \"total\": { \"sum\": { \"field\": \"price\" } }," +
                       " \"average\": { \"avg\": { \"field\": \"price\" } }," +
                       " \"cheapest\": { \"min\": { \"field\": \"price\" } }," +
                       " \"priciest\": { \"max\": { \"field\": \"price\" } } } } } }";
            case 1:
                return "{ \"size\": 0, \"aggs\": { \"brands\": { \"terms\": { \"field\": \"brand\", \"size\": 10 } } } }";
            case 2:
                return "{ \"size\": 0, \"aggs\": { \"price_h\": { \"histogram\":" +
                       " { \"field\": \"price\", \"interval\": 50, \"min_doc_count\": 1 } } } }";
            case 3:
                return "{ \"size\": 0, \"aggs\": { \"tiers\": { \"range\": { \"field\": \"price\", \"ranges\": [" +
                       " { \"from\": 0, \"to\": 100 }, { \"from\": 100, \"to\": 250 }, { \"from\": 250 } ] } } } }";
            default:
                throw new IllegalArgumentException("bad search index " + i);
        }
    }
}
