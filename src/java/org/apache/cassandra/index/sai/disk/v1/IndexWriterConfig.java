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
package org.apache.cassandra.index.sai.disk.v1;

import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.disk.vector.VectorSourceModel;
import org.apache.cassandra.index.sai.utils.TypeUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_SEARCH_MAX_TOP_K;

/**
 * Per-index config for storage-attached index writers.
 */
public class IndexWriterConfig
{
    public static final String POSTING_LIST_LVL_MIN_LEAVES = "bkd_postings_min_leaves";
    public static final String POSTING_LIST_LVL_SKIP_OPTION = "bkd_postings_skip";

    private static final int DEFAULT_POSTING_LIST_MIN_LEAVES = 64;
    private static final int DEFAULT_POSTING_LIST_LVL_SKIP = 3;

    public static final String MAXIMUM_NODE_CONNECTIONS = "maximum_node_connections";
    public static final String CONSTRUCTION_BEAM_WIDTH = "construction_beam_width";
    public static final String NEIGHBORHOOD_OVERFLOW = "neighborhood_overflow";
    public static final String ALPHA = "alpha";
    public static final String ENABLE_HIERARCHY = "enable_hierarchy";
    public static final String SIMILARITY_FUNCTION = "similarity_function";
    public static final String SOURCE_MODEL = "source_model";
    public static final String OPTIMIZE_FOR = "optimize_for"; // unused, retained for compatibility w/ old schemas

    /**
     * Text index options (opensearch-catchup W3-T2/T3).
     * <p>
     * Index options are immutable: changing any of them requires dropping and recreating the index. For
     * {@link #BM25_K1}/{@link #BM25_B} this is only needed to change the value seen by queries (they are pure
     * query-time parameters with no on-disk format impact), while {@link #ENABLE_TERM_FREQUENCIES} and
     * {@link #MAX_TERM_SIZE} affect what gets written and therefore require the usual index rebuild that a
     * drop/recreate triggers.
     */
    /** {@code match_only_text} analog: when 'false', per-posting term frequencies and per-document lengths
     *  (DOC_LENGTHS) are not stored, saving space; {@code :} matching still works but BM25 ordering is rejected. */
    public static final String ENABLE_TERM_FREQUENCIES = "enable_term_frequencies";
    /** {@code ignore_above} analog: per-index cap (in bytes, plain int or human-readable like '1KiB') on the size
     *  of an indexable term. Oversized terms are skipped with a warning; the row itself remains readable. */
    public static final String MAX_TERM_SIZE = "max_term_size";
    /** BM25 term-frequency saturation parameter (k1 >= 0). Query-time only. */
    public static final String BM25_K1 = "bm25_k1";
    /** BM25 document-length normalization parameter (0 <= b <= 1). Query-time only. */
    public static final String BM25_B = "bm25_b";
    /** When 'true', per-(term, row) token positions are stored in the {@code POSITIONS} component (Version GA+),
     *  enabling future phrase matching. Only valid on analyzed, non-collection indexes; defaults to false to
     *  avoid a universal space regression. Independent of {@link #ENABLE_TERM_FREQUENCIES}: position lists carry
     *  their own (uncapped) counts, so positions may be stored even when frequencies are disabled. */
    public static final String INDEX_POSITIONS = "index_positions";

    public static final boolean DEFAULT_ENABLE_TERM_FREQUENCIES = true;
    public static final boolean DEFAULT_INDEX_POSITIONS = false;
    public static final float DEFAULT_BM25_K1 = 1.2f;
    public static final float DEFAULT_BM25_B = 0.75f;
    /** Sane upper bound for {@link #MAX_TERM_SIZE}: terms are trie dictionary keys, so allowing arbitrarily large
     *  values would be harmful. 16MiB is far above any reasonable configuration while still bounded. */
    public static final int MAXIMUM_MAX_TERM_SIZE = 16 * 1024 * 1024;

    public static final int MAXIMUM_MAXIMUM_NODE_CONNECTIONS = 512;
    public static final int MAXIMUM_CONSTRUCTION_BEAM_WIDTH = 3200;

    public static final int DEFAULT_MAXIMUM_NODE_CONNECTIONS = 16;
    public static final int DEFAULT_CONSTRUCTION_BEAM_WIDTH = 100;
    public static final boolean DEFAULT_ENABLE_HIERARCHY = false;

    public static final int MAX_TOP_K = SAI_VECTOR_SEARCH_MAX_TOP_K.getInt();

    public static final String validSimilarityFunctions = Arrays.stream(VectorSimilarityFunction.values())
                                                                .map(Enum::name)
                                                                .collect(Collectors.joining(", "));

    private static final VectorSourceModel DEFAULT_SOURCE_MODEL = VectorSourceModel.OTHER;

    private static final IndexWriterConfig EMPTY_CONFIG = new IndexWriterConfig(null, -1, -1, -1, -1, null, DEFAULT_SOURCE_MODEL);

    /**
     * Fully qualified index name, in the format {@literal "<keyspace>.<table>.<index_name>"}.
     */
    private final String indexName;

    /**
     * Skip, or the sampling interval, for selecting a bkd tree level that is eligible for an auxiliary posting list.
     * Sampling starts from 0, but bkd tree root node is at level 1. For skip = 4, eligible levels are 4, 8, 12, etc (no
     * level 0, because there is no node at level 0).
     */
    private final int bkdPostingsSkip;

    /**
     * Min. number of reachable leaves for a given node to be eligible for an auxiliary posting list.
     */
    private final int bkdPostingsMinLeaves;

    private final int maximumNodeConnections;
    private final int constructionBeamWidth;
    private final VectorSimilarityFunction similarityFunction;
    private final VectorSourceModel sourceModel;

    private final Float neighborhoodOverflow; // default varies for in memory/compaction build
    private final Float alpha; // default varies for in memory/compaction build
    private final boolean enableHierarchy; // defaults to false

    /** Whether per-posting term frequencies (and DOC_LENGTHS) should be written for analyzed text indexes. */
    private final boolean termFrequenciesEnabled;
    /** Whether per-posting token positions (the POSITIONS component) should be written for analyzed text indexes. */
    private final boolean indexPositions;
    /** Per-index max term size in bytes, or -1 if unset (global per-type defaults apply). */
    private final int maxTermSize;
    private final float bm25K1;
    private final float bm25B;

    public IndexWriterConfig(String indexName,
                             int bkdPostingsSkip,
                             int bkdPostingsMinLeaves)
    {
        this(indexName,
             bkdPostingsSkip,
             bkdPostingsMinLeaves,
             DEFAULT_MAXIMUM_NODE_CONNECTIONS,
             DEFAULT_CONSTRUCTION_BEAM_WIDTH,
             DEFAULT_SOURCE_MODEL.defaultSimilarityFunction,
             DEFAULT_SOURCE_MODEL
        );
    }

    public IndexWriterConfig(String indexName,
                             int bkdPostingsSkip,
                             int bkdPostingsMinLeaves,
                             int maximumNodeConnections,
                             int constructionBeamWidth,
                             VectorSimilarityFunction similarityFunction,
                             VectorSourceModel sourceModel)
    {
        this(indexName, bkdPostingsSkip, bkdPostingsMinLeaves, maximumNodeConnections, constructionBeamWidth,
             similarityFunction, sourceModel, null, null, false);
    }

    public IndexWriterConfig(String indexName,
                             int bkdPostingsSkip,
                             int bkdPostingsMinLeaves,
                             int maximumNodeConnections,
                             int constructionBeamWidth,
                             VectorSimilarityFunction similarityFunction,
                             VectorSourceModel sourceModel,
                             Float neighborhoodOverflow,
                             Float alpha,
                             boolean enableHierarchy)
    {
        this(indexName, bkdPostingsSkip, bkdPostingsMinLeaves, maximumNodeConnections, constructionBeamWidth,
             similarityFunction, sourceModel, neighborhoodOverflow, alpha, enableHierarchy,
             DEFAULT_ENABLE_TERM_FREQUENCIES, -1, DEFAULT_BM25_K1, DEFAULT_BM25_B, DEFAULT_INDEX_POSITIONS);
    }

    public IndexWriterConfig(String indexName,
                             int bkdPostingsSkip,
                             int bkdPostingsMinLeaves,
                             int maximumNodeConnections,
                             int constructionBeamWidth,
                             VectorSimilarityFunction similarityFunction,
                             VectorSourceModel sourceModel,
                             Float neighborhoodOverflow,
                             Float alpha,
                             boolean enableHierarchy,
                             boolean termFrequenciesEnabled,
                             int maxTermSize,
                             float bm25K1,
                             float bm25B)
    {
        this(indexName, bkdPostingsSkip, bkdPostingsMinLeaves, maximumNodeConnections, constructionBeamWidth,
             similarityFunction, sourceModel, neighborhoodOverflow, alpha, enableHierarchy,
             termFrequenciesEnabled, maxTermSize, bm25K1, bm25B, DEFAULT_INDEX_POSITIONS);
    }

    public IndexWriterConfig(String indexName,
                             int bkdPostingsSkip,
                             int bkdPostingsMinLeaves,
                             int maximumNodeConnections,
                             int constructionBeamWidth,
                             VectorSimilarityFunction similarityFunction,
                             VectorSourceModel sourceModel,
                             Float neighborhoodOverflow,
                             Float alpha,
                             boolean enableHierarchy,
                             boolean termFrequenciesEnabled,
                             int maxTermSize,
                             float bm25K1,
                             float bm25B,
                             boolean indexPositions)
    {
        this.indexName = indexName;
        this.bkdPostingsSkip = bkdPostingsSkip;
        this.bkdPostingsMinLeaves = bkdPostingsMinLeaves;
        this.maximumNodeConnections = maximumNodeConnections;
        this.constructionBeamWidth = constructionBeamWidth;
        this.similarityFunction = similarityFunction;
        this.sourceModel = sourceModel;
        this.neighborhoodOverflow = neighborhoodOverflow;
        this.alpha = alpha;
        this.enableHierarchy = enableHierarchy;
        this.termFrequenciesEnabled = termFrequenciesEnabled;
        this.indexPositions = indexPositions;
        this.maxTermSize = maxTermSize;
        this.bm25K1 = bm25K1;
        this.bm25B = bm25B;
    }

    public String getIndexName()
    {
        return indexName;
    }

    public int getBkdPostingsMinLeaves()
    {
        return bkdPostingsMinLeaves;
    }

    public int getBkdPostingsSkip()
    {
        return bkdPostingsSkip;
    }

    public int getAnnMaxDegree()
    {
        // For historical reasons (Lucene doubled the maximum node connections for its HNSW),
        // maximumNodeConnections represents half of the graph degree, so double it
        return 2 * maximumNodeConnections;
    }

    /** you should probably use getAnnMaxDegree instead */
    /** @deprecated See https://github.com/datastax/cassandra/pull/1110 */
    @Deprecated(since = "5.0")
    @VisibleForTesting
    public int getMaximumNodeConnections()
    {
        return maximumNodeConnections;
    }

    public int getConstructionBeamWidth()
    {
        return constructionBeamWidth;
    }

    public VectorSimilarityFunction getSimilarityFunction()
    {
        return similarityFunction;
    }

    public VectorSourceModel getSourceModel()
    {
        return sourceModel;
    }

    public float getNeighborhoodOverflow(float defaultValue)
    {
        return neighborhoodOverflow == null ? defaultValue : neighborhoodOverflow;
    }

    public float getAlpha(float defaultValue)
    {
        return alpha == null ? defaultValue : alpha;
    }

    public boolean isHierarchyEnabled()
    {
        return enableHierarchy;
    }

    /**
     * @return whether per-posting term frequencies (and the DOC_LENGTHS component) should be written for this
     * index. Only meaningful for analyzed text indexes; defaults to true.
     */
    public boolean isTermFrequenciesEnabled()
    {
        return termFrequenciesEnabled;
    }

    /**
     * @return whether per-(term, row) token positions should be written (the {@code POSITIONS} component) for
     * this index. Only meaningful for analyzed, non-collection text indexes on phrase-capable format versions
     * (Version GA+); defaults to false ({@code 'index_positions'} option).
     */
    public boolean isIndexPositionsEnabled()
    {
        return indexPositions;
    }

    /**
     * @return the per-index maximum indexable term size in bytes, or -1 if the option was not set (in which case
     * the global per-type defaults from {@link org.apache.cassandra.index.sai.IndexContext} apply).
     */
    public int getMaxTermSize()
    {
        return maxTermSize;
    }

    public float getBm25K1()
    {
        return bm25K1;
    }

    public float getBm25B()
    {
        return bm25B;
    }

    public static IndexWriterConfig fromOptions(String indexName, AbstractType<?> type, Map<String, String> options)
    {
        int minLeaves = DEFAULT_POSTING_LIST_MIN_LEAVES;
        int skip = DEFAULT_POSTING_LIST_LVL_SKIP;
        int maximumNodeConnections = DEFAULT_MAXIMUM_NODE_CONNECTIONS;
        int queueSize = DEFAULT_CONSTRUCTION_BEAM_WIDTH;
        boolean termFrequenciesEnabled = DEFAULT_ENABLE_TERM_FREQUENCIES;
        boolean indexPositions = DEFAULT_INDEX_POSITIONS;
        int maxTermSize = -1;
        float bm25K1 = DEFAULT_BM25_K1;
        float bm25B = DEFAULT_BM25_B;
        VectorSourceModel sourceModel = DEFAULT_SOURCE_MODEL;
        VectorSimilarityFunction similarityFunction = sourceModel.defaultSimilarityFunction; // don't leave null in case no options at all are given

        Float neighborhoodOverflow = null;
        Float alpha = null;
        boolean enableHierarchy = DEFAULT_ENABLE_HIERARCHY;

        if (options.get(POSTING_LIST_LVL_MIN_LEAVES) != null || options.get(POSTING_LIST_LVL_SKIP_OPTION) != null)
        {
            if (TypeUtil.isLiteral(type))
            {
                throw new InvalidRequestException(String.format("CQL type %s cannot have auxiliary posting lists on index %s.", type.asCQL3Type(), indexName));
            }

            for (Map.Entry<String, String> entry : options.entrySet())
            {
                switch (entry.getKey())
                {
                    case POSTING_LIST_LVL_MIN_LEAVES:
                    {
                        minLeaves = Integer.parseInt(entry.getValue());

                        if (minLeaves < 1)
                        {
                            throw new InvalidRequestException(String.format("Posting list min. leaves count can't be less than 1 on index %s.", indexName));
                        }

                        break;
                    }

                    case POSTING_LIST_LVL_SKIP_OPTION:
                    {
                        skip = Integer.parseInt(entry.getValue());

                        if (skip < 1)
                        {
                            throw new InvalidRequestException(String.format("Posting list skip can't be less than 1 on index %s.", indexName));
                        }

                        break;
                    }
                }
            }
        }
        else if (options.get(MAXIMUM_NODE_CONNECTIONS) != null ||
                 options.get(CONSTRUCTION_BEAM_WIDTH) != null ||
                 options.get(OPTIMIZE_FOR) != null ||
                 options.get(SIMILARITY_FUNCTION) != null ||
                 options.get(SOURCE_MODEL) != null ||
                 options.get(NEIGHBORHOOD_OVERFLOW) != null ||
                 options.get(ALPHA) != null ||
                 options.get(ENABLE_HIERARCHY) != null)
        {
            if (!type.isVector())
                throw new InvalidRequestException(String.format("CQL type %s cannot have vector options", type.asCQL3Type()));

            if (options.containsKey(MAXIMUM_NODE_CONNECTIONS))
            {
                try
                {
                    maximumNodeConnections = Integer.parseInt(options.get(MAXIMUM_NODE_CONNECTIONS));
                }
                catch (NumberFormatException e)
                {
                    throw new InvalidRequestException(String.format("Maximum number of connections %s is not a valid integer for index %s",
                                                                    options.get(MAXIMUM_NODE_CONNECTIONS), indexName));
                }
                if (maximumNodeConnections <= 0 || maximumNodeConnections > MAXIMUM_MAXIMUM_NODE_CONNECTIONS)
                    throw new InvalidRequestException(String.format("Maximum number of connections for index %s cannot be <= 0 or > %s, was %s", indexName, MAXIMUM_MAXIMUM_NODE_CONNECTIONS, maximumNodeConnections));
            }
            if (options.containsKey(CONSTRUCTION_BEAM_WIDTH))
            {
                try
                {
                    queueSize = Integer.parseInt(options.get(CONSTRUCTION_BEAM_WIDTH));
                }
                catch (NumberFormatException e)
                {
                    throw new InvalidRequestException(String.format("Construction beam width %s is not a valid integer for index %s",
                                                                    options.get(CONSTRUCTION_BEAM_WIDTH), indexName));
                }
                if (queueSize <= 0 || queueSize > MAXIMUM_CONSTRUCTION_BEAM_WIDTH)
                    throw new InvalidRequestException(String.format("Construction beam width for index %s cannot be <= 0 or > %s, was %s", indexName, MAXIMUM_CONSTRUCTION_BEAM_WIDTH, queueSize));
            }
            if (options.containsKey(SOURCE_MODEL))
            {
                String option = options.get(SOURCE_MODEL).toUpperCase().replace("-", "_");
                try
                {
                    sourceModel = VectorSourceModel.valueOf(option);
                }
                catch (IllegalArgumentException e)
                {
                    var validSourceModels = Arrays.stream(VectorSourceModel.values())
                                                  .map(Enum::name)
                                                  .collect(Collectors.joining(", "));
                    throw new InvalidRequestException(String.format("source_model '%s' was not recognized for index %s. Valid values are: %s",
                                                                    option, indexName, validSourceModels));
                }
            }
            if (options.containsKey(SIMILARITY_FUNCTION))
            {
                String option = options.get(SIMILARITY_FUNCTION).toUpperCase();
                try
                {
                    similarityFunction = VectorSimilarityFunction.valueOf(option);
                }
                catch (IllegalArgumentException e)
                {
                    throw new InvalidRequestException(String.format("Similarity function %s was not recognized for index %s. Valid values are: %s",
                                                                    option, indexName, validSimilarityFunctions));
                }
            }
            else
            {
                similarityFunction = sourceModel.defaultSimilarityFunction;
            }

            if (options.containsKey(NEIGHBORHOOD_OVERFLOW))
            {
                try
                {
                    neighborhoodOverflow = Float.parseFloat(options.get(NEIGHBORHOOD_OVERFLOW));
                    if (neighborhoodOverflow < 1.0f)
                        throw new InvalidRequestException(String.format("Neighborhood overflow for index %s must be >= 1.0, was %s",
                                                                      indexName, neighborhoodOverflow));
                }
                catch (NumberFormatException e)
                {
                    throw new InvalidRequestException(String.format("Neighborhood overflow %s is not a valid float for index %s",
                                                                    options.get(NEIGHBORHOOD_OVERFLOW), indexName));
                }
            }

            if (options.containsKey(ALPHA))
            {
                try
                {
                    alpha = Float.parseFloat(options.get(ALPHA));
                    if (alpha <= 0)
                        throw new InvalidRequestException(String.format("Alpha for index %s must be > 0, was %s", 
                                                                      indexName, alpha));
                }
                catch (NumberFormatException e)
                {
                    throw new InvalidRequestException(String.format("Alpha %s is not a valid float for index %s",
                                                                  options.get(ALPHA), indexName));
                }
            }

            if (options.containsKey(ENABLE_HIERARCHY))
            {
                String value = options.get(ENABLE_HIERARCHY).toLowerCase();
                if (!value.equals("true") && !value.equals("false"))
                    throw new InvalidRequestException(String.format("Enable hierarchy must be 'true' or 'false' for index %s, was '%s'",
                                                                  indexName, value));
                enableHierarchy = Boolean.parseBoolean(value);
            }
        }

        // Text/keyword index options (independent of the bkd/vector option groups above)
        if (options.containsKey(ENABLE_TERM_FREQUENCIES))
        {
            if (!AbstractAnalyzer.isAnalyzed(options))
                throw new InvalidRequestException(String.format("The option '%s' is only valid on analyzed indexes " +
                                                                "(indexes with an analyzer that transforms values); it has no meaning on index %s",
                                                                ENABLE_TERM_FREQUENCIES, indexName));

            String value = options.get(ENABLE_TERM_FREQUENCIES).toLowerCase();
            if (!value.equals("true") && !value.equals("false"))
                throw new InvalidRequestException(String.format("The option '%s' must be 'true' or 'false' for index %s, was '%s'",
                                                                ENABLE_TERM_FREQUENCIES, indexName, value));
            termFrequenciesEnabled = Boolean.parseBoolean(value);
        }

        if (options.containsKey(INDEX_POSITIONS))
        {
            if (!AbstractAnalyzer.isAnalyzed(options))
                throw new InvalidRequestException(String.format("The option '%s' is only valid on analyzed indexes " +
                                                                "(indexes with an analyzer that transforms values); it has no meaning on index %s",
                                                                INDEX_POSITIONS, indexName));

            String value = options.get(INDEX_POSITIONS).toLowerCase();
            if (!value.equals("true") && !value.equals("false"))
                throw new InvalidRequestException(String.format("The option '%s' must be 'true' or 'false' for index %s, was '%s'",
                                                                INDEX_POSITIONS, indexName, value));
            indexPositions = Boolean.parseBoolean(value);
        }

        if (options.containsKey(MAX_TERM_SIZE))
        {
            if (type.isVector())
                throw new InvalidRequestException(String.format("The option '%s' is not supported on vector indexes (index %s): " +
                                                                "the vector term size is fixed by the vector dimensions",
                                                                MAX_TERM_SIZE, indexName));

            // The option is an ignore_above analog for variable-length terms; on a type with a fixed index
            // encoding every term has the same size, so a cap below it would silently drop every row (the
            // index stays accepted, built and queryable, returning zero rows) and a cap above it is a no-op.
            // varint/decimal/inet have variable value lengths but fixed-size index encodings.
            AbstractType<?> unwrapped = type.unwrap();
            if (unwrapped.isValueLengthFixed()
                || unwrapped instanceof InetAddressType || unwrapped instanceof IntegerType || unwrapped instanceof DecimalType)
                throw new InvalidRequestException(String.format("The option '%s' is only supported on types with " +
                                                                "variable-length terms (index %s): type %s has a " +
                                                                "fixed-size index encoding",
                                                                MAX_TERM_SIZE, indexName, unwrapped.asCQL3Type()));

            String value = options.get(MAX_TERM_SIZE);
            maxTermSize = parseHumanReadableBytes(MAX_TERM_SIZE, value, indexName);
            if (maxTermSize <= 0)
                throw new InvalidRequestException(String.format("The option '%s' must be a positive number of bytes for index %s, was '%s'",
                                                                MAX_TERM_SIZE, indexName, value));
            if (maxTermSize > MAXIMUM_MAX_TERM_SIZE)
                throw new InvalidRequestException(String.format("The option '%s' for index %s cannot exceed %d bytes, was %d",
                                                                MAX_TERM_SIZE, indexName, MAXIMUM_MAX_TERM_SIZE, maxTermSize));
        }

        if (options.containsKey(BM25_K1) || options.containsKey(BM25_B))
        {
            if (!AbstractAnalyzer.isAnalyzed(options))
                throw new InvalidRequestException(String.format("The options '%s'/'%s' are only valid on analyzed indexes, " +
                                                                "as BM25 ordering requires an analyzed index (index %s)",
                                                                BM25_K1, BM25_B, indexName));
            if (!termFrequenciesEnabled)
                throw new InvalidRequestException(String.format("The options '%s'/'%s' have no effect when '%s' is 'false', " +
                                                                "as BM25 ordering requires term frequencies (index %s)",
                                                                BM25_K1, BM25_B, ENABLE_TERM_FREQUENCIES, indexName));

            if (options.containsKey(BM25_K1))
            {
                bm25K1 = parseFiniteFloat(BM25_K1, options.get(BM25_K1), indexName);
                if (bm25K1 < 0)
                    throw new InvalidRequestException(String.format("The option '%s' must be >= 0 for index %s, was %s",
                                                                    BM25_K1, indexName, options.get(BM25_K1)));
            }
            if (options.containsKey(BM25_B))
            {
                bm25B = parseFiniteFloat(BM25_B, options.get(BM25_B), indexName);
                if (bm25B < 0 || bm25B > 1)
                    throw new InvalidRequestException(String.format("The option '%s' must be between 0 and 1 for index %s, was %s",
                                                                    BM25_B, indexName, options.get(BM25_B)));
            }
        }

        return new IndexWriterConfig(indexName, skip, minLeaves, maximumNodeConnections, queueSize, similarityFunction,
                                     sourceModel, neighborhoodOverflow, alpha, enableHierarchy,
                                     termFrequenciesEnabled, maxTermSize, bm25K1, bm25B, indexPositions);
    }

    /**
     * Parses a byte-size option value that is either a plain integer number of bytes (e.g. '1024') or a
     * human-readable size with a unit as accepted by {@link DataStorageSpec} (e.g. '1KiB', '8MiB').
     */
    private static int parseHumanReadableBytes(String optionName, String value, String indexName)
    {
        try
        {
            return Integer.parseInt(value);
        }
        catch (NumberFormatException e)
        {
            // fall through and try to parse as a human-readable size
        }

        try
        {
            long bytes = new DataStorageSpec.LongBytesBound(value).toBytes();
            if (bytes > Integer.MAX_VALUE)
                throw new InvalidRequestException(String.format("The option '%s' for index %s is too large: %s",
                                                                optionName, indexName, value));
            return (int) bytes;
        }
        catch (IllegalArgumentException e)
        {
            throw new InvalidRequestException(String.format("'%s' is not a valid value for option '%s' on index %s: " +
                                                            "expected a number of bytes or a human-readable size like '1KiB'",
                                                            value, optionName, indexName));
        }
    }

    private static float parseFiniteFloat(String optionName, String value, String indexName)
    {
        try
        {
            float parsed = Float.parseFloat(value);
            if (!Float.isFinite(parsed))
                throw new NumberFormatException();
            return parsed;
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(String.format("'%s' is not a valid float for option '%s' on index %s",
                                                            value, optionName, indexName));
        }
    }

    public static IndexWriterConfig defaultConfig(String indexName)
    {
        return new IndexWriterConfig(indexName,
                                     DEFAULT_POSTING_LIST_LVL_SKIP,
                                     DEFAULT_POSTING_LIST_MIN_LEAVES,
                                     DEFAULT_MAXIMUM_NODE_CONNECTIONS,
                                     DEFAULT_CONSTRUCTION_BEAM_WIDTH,
                                     DEFAULT_SOURCE_MODEL.defaultSimilarityFunction,
                                     DEFAULT_SOURCE_MODEL
        );
    }

    public static IndexWriterConfig emptyConfig()
    {
        return EMPTY_CONFIG;
    }

    @Override
    public String toString()
    {
        return String.format("IndexWriterConfig{%s=%d, %s=%d, %s=%d, %s=%d, %s=%s, %s=%s, %s=%f, %s=%f, %s=%b, %s=%b, %s=%d, %s=%f, %s=%f, %s=%b}",
                             POSTING_LIST_LVL_SKIP_OPTION, bkdPostingsSkip,
                             POSTING_LIST_LVL_MIN_LEAVES, bkdPostingsMinLeaves,
                             MAXIMUM_NODE_CONNECTIONS, maximumNodeConnections,
                             CONSTRUCTION_BEAM_WIDTH, constructionBeamWidth,
                             SIMILARITY_FUNCTION, similarityFunction,
                             SOURCE_MODEL, sourceModel,
                             NEIGHBORHOOD_OVERFLOW, neighborhoodOverflow,
                             ALPHA, alpha,
                             ENABLE_HIERARCHY, enableHierarchy,
                             ENABLE_TERM_FREQUENCIES, termFrequenciesEnabled,
                             MAX_TERM_SIZE, maxTermSize,
                             BM25_K1, bm25K1,
                             BM25_B, bm25B,
                             INDEX_POSITIONS, indexPositions);
    }
}
