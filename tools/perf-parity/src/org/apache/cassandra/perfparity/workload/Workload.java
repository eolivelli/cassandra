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

import java.util.List;
import java.util.SplittableRandom;

import org.apache.cassandra.perfparity.datagen.DataGenerator;

/**
 * A workload flavor: identical deterministic rows for both engines plus the paired query set —
 * the CQL shapes implemented on the {@code opensearch-catchup} branch and their OpenSearch equivalents,
 * exactly as documented (and parity-tested) in {@code docs/sai-parity/MIGRATION.md}.
 */
public abstract class Workload
{
    public static final String KEYSPACE = "perfparity";
    /** every search is bounded: CQL LIMIT / OpenSearch "size" */
    public static final int SEARCH_LIMIT = 100;

    protected final DataGenerator gen;

    protected Workload(DataGenerator gen)
    {
        this.gen = gen;
    }

    public static Workload create(String name, DataGenerator gen, boolean cassandraAggregationIndexMode)
    {
        switch (name)
        {
            case "text":
                return new TextWorkload(gen);
            case "nested":
                return new NestedWorkload(gen);
            case "aggregation":
                return new AggregationWorkload(gen, cassandraAggregationIndexMode);
            default:
                throw new IllegalArgumentException("unknown workload '" + name + "' (expected text|nested|aggregation)");
        }
    }

    public DataGenerator generator()
    {
        return gen;
    }

    public abstract String name();

    /** unqualified Cassandra table name */
    public abstract String table();

    /** OpenSearch index name */
    public abstract String index();

    /** keyspace-qualified DDL statements (idempotent: IF NOT EXISTS), excluding the keyspace itself */
    public abstract List<String> cassandraSchema();

    /** settings + mappings JSON for PUT /&lt;index&gt; */
    public abstract String openSearchIndexJson();

    /** full-literal INSERT (upsert) for the given row id */
    public abstract String cassandraInsert(long id);

    /** document JSON for PUT /&lt;index&gt;/_doc/&lt;id&gt; */
    public abstract String openSearchDoc(long id);

    public abstract int searchCount();

    public abstract String searchName(int i);

    /** CQL text for search #i; random parameters drawn from rnd */
    public abstract String cassandraSearch(int i, SplittableRandom rnd);

    /** _search body JSON for search #i; must draw the same kind of parameters as the CQL twin */
    public abstract String openSearchSearch(int i, SplittableRandom rnd);

    public String qualifiedTable()
    {
        return KEYSPACE + '.' + table();
    }
}
