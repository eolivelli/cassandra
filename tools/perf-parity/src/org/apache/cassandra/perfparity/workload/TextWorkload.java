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
 * Text-query workload. Query shapes are the MIGRATION.md text-parity pairs:
 * LIKE prefix / OS prefix, LIKE contains / OS wildcard, {@code : any()} / OS match (OR),
 * {@code : '...'} / OS match operator=and, {@code phrase()} / OS match_phrase,
 * {@code fuzzy(term, 1)} / OS fuzzy fuzziness=1, string range / OS range on keyword.
 */
final class TextWorkload extends Workload
{
    private static final String[] NAMES =
        { "like-prefix", "like-contains", "match-any", "match-and", "phrase", "fuzzy", "string-range" };

    TextWorkload(DataGenerator gen)
    {
        super(gen);
    }

    @Override
    public String name()
    {
        return "text";
    }

    @Override
    public String table()
    {
        return "text_docs";
    }

    @Override
    public String index()
    {
        return "pp_text";
    }

    @Override
    public List<String> cassandraSchema()
    {
        return Arrays.asList(
            "CREATE TABLE IF NOT EXISTS " + qualifiedTable() + " (id bigint PRIMARY KEY, sku text, word text, body text)",
            "CREATE CUSTOM INDEX IF NOT EXISTS text_docs_sku_idx ON " + qualifiedTable() + " (sku) USING 'StorageAttachedIndex'",
            // opensearch-catchup PERF-FU6b: ngram-analyzed sibling index on sku so the like-contains shape
            // (LIKE '%cNNN-%', a 5-character literal run - productive for trigrams) exercises the FU-6
            // gram-intersection rewrite instead of a linear terms-dictionary scan. Trigram-only keeps the index
            // small; max_term_size grants the headroom the rewrite requires to rule out dropped grams. The
            // eligibility bound is 4 x primaryCap x sum(minGram..maxGram): with the primary's effective
            // max_term_size at its 8KiB default (-Dcassandra.sai.max_string_term_size_kb=8) that is
            // 4 x 8KiB x 3 = 96KiB for 3..3 grams. 1MiB keeps the sibling eligible even if the rig raises the
            // property several-fold (a tighter cap like 200KiB would flip like-contains back to the silent
            // automaton fallback already at ~2x). The OpenSearch mapping is deliberately NOT changed (plain
            // keyword + wildcard query): switching OS to its wildcard field type is a fairness follow-up, see
            // README.
            "CREATE CUSTOM INDEX IF NOT EXISTS text_docs_sku_ngram_idx ON " + qualifiedTable() + " (sku) USING 'StorageAttachedIndex'" +
            " WITH OPTIONS = { 'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\",\"args\":{\"minGramSize\":\"3\",\"maxGramSize\":\"3\"}}}'," +
            " 'max_term_size': '1MiB' }",
            "CREATE CUSTOM INDEX IF NOT EXISTS text_docs_word_idx ON " + qualifiedTable() + " (word) USING 'StorageAttachedIndex'",
            "CREATE CUSTOM INDEX IF NOT EXISTS text_docs_body_idx ON " + qualifiedTable() + " (body) USING 'StorageAttachedIndex'" +
            " WITH OPTIONS = { 'index_analyzer': 'standard', 'index_positions': 'true' }");
    }

    @Override
    public String openSearchIndexJson()
    {
        return "{ \"settings\": { \"number_of_shards\": 1 }," +
               " \"mappings\": { \"properties\": {" +
               " \"sku\": { \"type\": \"keyword\" }," +
               " \"word\": { \"type\": \"keyword\" }," +
               " \"body\": { \"type\": \"text\", \"analyzer\": \"standard\" } } } }";
    }

    @Override
    public String cassandraInsert(long id)
    {
        return String.format("INSERT INTO %s (id, sku, word, body) VALUES (%d, '%s', '%s', '%s')",
                             qualifiedTable(), id, gen.sku(id), gen.word(id), gen.body(id));
    }

    @Override
    public String openSearchDoc(long id)
    {
        return String.format("{ \"sku\": \"%s\", \"word\": \"%s\", \"body\": \"%s\" }",
                             gen.sku(id), gen.word(id), gen.body(id));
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
        String select = "SELECT id FROM " + qualifiedTable() + " WHERE ";
        switch (i)
        {
            case 0: // OS prefix
                return select + String.format("sku LIKE 'sku-c%03d-%%' LIMIT %d", cat(rnd), SEARCH_LIMIT);
            case 1: // OS wildcard *cNNN-*
                return select + String.format("sku LIKE '%%c%03d-%%' LIMIT %d", cat(rnd), SEARCH_LIMIT);
            case 2: // OS match (default OR)
                return select + String.format("body : any('tok%d tok%d') LIMIT %d", k(rnd), k(rnd), SEARCH_LIMIT);
            case 3: // OS match with operator=and
            {
                int k = k(rnd);
                return select + String.format("body : 'tok%d tag%d' LIMIT %d", k, k, SEARCH_LIMIT);
            }
            case 4: // OS match_phrase
            {
                int k = k(rnd);
                return select + String.format("body : phrase('tok%d tag%d') LIMIT %d", k, k, SEARCH_LIMIT);
            }
            case 5: // OS fuzzy, distance pinned to 1 on both sides (defaults differ, see MIGRATION.md)
                return select + String.format("word : fuzzy('%s', 1) LIMIT %d", DataGenerator.token(k(rnd)), SEARCH_LIMIT);
            case 6: // OS range on keyword ('.' sorts just after '-')
            {
                int c = cat(rnd);
                return select + String.format("sku >= 'sku-c%03d-' AND sku < 'sku-c%03d.' LIMIT %d", c, c, SEARCH_LIMIT);
            }
            default:
                throw new IllegalArgumentException("bad search index " + i);
        }
    }

    @Override
    public String openSearchSearch(int i, SplittableRandom rnd)
    {
        String head = "{ \"size\": " + SEARCH_LIMIT + ", \"_source\": false, \"query\": ";
        switch (i)
        {
            case 0:
                return head + String.format("{ \"prefix\": { \"sku\": { \"value\": \"sku-c%03d-\" } } } }", cat(rnd));
            case 1:
                return head + String.format("{ \"wildcard\": { \"sku\": { \"value\": \"*c%03d-*\" } } } }", cat(rnd));
            case 2:
                return head + String.format("{ \"match\": { \"body\": \"tok%d tok%d\" } } }", k(rnd), k(rnd));
            case 3:
            {
                int k = k(rnd);
                return head + String.format("{ \"match\": { \"body\": { \"query\": \"tok%d tag%d\", \"operator\": \"and\" } } } }", k, k);
            }
            case 4:
            {
                int k = k(rnd);
                return head + String.format("{ \"match_phrase\": { \"body\": \"tok%d tag%d\" } } }", k, k);
            }
            case 5:
                return head + String.format("{ \"fuzzy\": { \"word\": { \"value\": \"%s\", \"fuzziness\": 1 } } } }",
                                            DataGenerator.token(k(rnd)));
            case 6:
            {
                int c = cat(rnd);
                return head + String.format("{ \"range\": { \"sku\": { \"gte\": \"sku-c%03d-\", \"lt\": \"sku-c%03d.\" } } } }", c, c);
            }
            default:
                throw new IllegalArgumentException("bad search index " + i);
        }
    }

    private static int k(SplittableRandom rnd)
    {
        return rnd.nextInt(DataGenerator.VOCAB);
    }

    private static int cat(SplittableRandom rnd)
    {
        return rnd.nextInt(DataGenerator.SKU_CATEGORIES);
    }
}
