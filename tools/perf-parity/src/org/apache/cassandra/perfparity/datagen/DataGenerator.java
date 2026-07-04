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

package org.apache.cassandra.perfparity.datagen;

/**
 * Deterministic, seeded value generator: the same (seed, id) always produces the same row on both engines,
 * so Cassandra and OpenSearch are loaded with byte-identical corpora.
 *
 * <p>Selectivity design: search terms are drawn from small fixed vocabularies ({@link #VOCAB} rare tokens,
 * {@link #SKU_CATEGORIES} sku categories, {@link #CITIES} cities), so a search matches roughly
 * {@code rows / vocabularySize} rows — about 0.1–1% of the corpus, never the whole table.
 */
public final class DataGenerator
{
    /** rare-token vocabulary for full-text queries: a term matches ~rows/1000 rows (~0.1%) */
    public static final int VOCAB = 1000;
    /** sku categories: a prefix/range query matches ~rows/200 rows (~0.5%) */
    public static final int SKU_CATEGORIES = 200;
    /** cities: an equality on addr.city matches ~rows/500 rows (~0.2%) */
    public static final int CITIES = 500;
    public static final int AGG_CATEGORIES = 20;
    public static final int BRANDS = 50;
    /** prices are multiples of 0.25 in [0, 500): exactly representable doubles on both engines */
    public static final double PRICE_STEP = 0.25;
    public static final int PRICE_BUCKETS = 2000;
    /** lat values are multiples of 0.01 in [0, 180): a [x, x+1.8) range query matches ~1% */
    public static final int LAT_BUCKETS = 18000;
    public static final int PEOPLE_PER_ROW = 2;

    private static final String[] FILLER = { "amber", "basalt", "cobalt", "dune", "ember", "flint", "garnet", "harbor",
                                             "indigo", "jasper", "krypton", "lumen", "marble", "nectar", "onyx", "prism" };

    private final long seed;

    public DataGenerator(long seed)
    {
        this.seed = seed;
    }

    public long seed()
    {
        return seed;
    }

    /** stateless splitmix64-style hash of (seed, id, dimension) */
    private long mix(long id, long dim)
    {
        long z = seed ^ (id * 0x9E3779B97F4A7C15L) ^ (dim * 0xC2B2AE3D27D4EB4FL);
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private int bucket(long id, long dim, int n)
    {
        return (int) Math.floorMod(mix(id, dim), n);
    }

    // ------------------------------------------------------------------ text workload

    /** the row's rare-vocabulary slot, in [0, VOCAB) */
    public int tag(long id)
    {
        return bucket(id, 1, VOCAB);
    }

    public int skuCategory(long id)
    {
        return bucket(id, 2, SKU_CATEGORIES);
    }

    /** keyword-style value, e.g. {@code sku-c042-000000000017}; category slice addressable by prefix/range/contains */
    public String sku(long id)
    {
        return String.format("sku-c%03d-%012d", skuCategory(id), id);
    }

    /** single keyword term from the rare vocabulary — the fuzzy() target */
    public String word(long id)
    {
        return token(tag(id));
    }

    /**
     * Seed-independent 6-char term for vocabulary slot k ('t' + 5 hash-spread base-26 chars), so
     * edit-distance-1 neighbours of a term are rare and {@code fuzzy(term, 1)} stays selective.
     */
    public static String token(int k)
    {
        long z = k * 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z ^= (z >>> 27);
        long v = z & 0x7FFFFFFFFFFFFFFFL;
        char[] c = new char[5];
        for (int i = 0; i < 5; i++)
        {
            c[i] = (char) ('a' + (v % 26));
            v /= 26;
        }
        return 't' + new String(c);
    }

    /**
     * Analyzed text: filler words plus the adjacent rare pair {@code tok<k> tag<k>} — the pair drives
     * selective any()/all()/phrase() queries.
     */
    public String body(long id)
    {
        int k = tag(id);
        long m = mix(id, 3);
        return FILLER[(int) (m & 15)] + " " + FILLER[(int) ((m >>> 4) & 15)] +
               " tok" + k + " tag" + k + " " +
               FILLER[(int) ((m >>> 8) & 15)] + " " + FILLER[(int) ((m >>> 12) & 15)];
    }

    // ------------------------------------------------------------------ nested workload

    public int cityIndex(long id)
    {
        return bucket(id, 4, CITIES);
    }

    public String city(long id)
    {
        return "city" + cityIndex(id);
    }

    public String zip(long id)
    {
        return String.format("%05d", bucket(id, 5, 100000));
    }

    public double lat(long id)
    {
        return bucket(id, 6, LAT_BUCKETS) / 100.0;
    }

    public String personCity(long id, int element)
    {
        return "city" + bucket(id, 7 + element * 3L, CITIES);
    }

    public String personZip(long id, int element)
    {
        return String.format("%05d", bucket(id, 8 + element * 3L, 100000));
    }

    public int personAge(long id, int element)
    {
        return 18 + bucket(id, 9 + element * 3L, 60);
    }

    // ------------------------------------------------------------------ aggregation workload

    public String aggCategory(long id)
    {
        return "cat" + bucket(id, 10, AGG_CATEGORIES);
    }

    public String brand(long id)
    {
        return "brand" + bucket(id, 11, BRANDS);
    }

    public double price(long id)
    {
        return bucket(id, 12, PRICE_BUCKETS) * PRICE_STEP;
    }
}
