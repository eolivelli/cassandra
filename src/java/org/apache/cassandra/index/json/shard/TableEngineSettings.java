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

package org.apache.cassandra.index.json.shard;

import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntSupplier;

import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.index.json.engine.EngineSettings;

/**
 * The settings of the engines of one table, read from the {@code json_index} section of the node's configuration each
 * time an engine asks, so that a change at runtime reaches the open engines.
 */
public final class TableEngineSettings implements EngineSettings
{
    /** The least share of {@code indexing_buffer_space} that a shard gets, unless the whole space is smaller. */
    static final long MIN_BUFFERED_BYTES = 1L << 20;

    private final String table;
    private final JsonIndexOptions settings;
    private final IntSupplier openShards;
    private final LongAdder readsInReducedMode = new LongAdder();
    private final LongAdder patternTermsRead = new LongAdder();

    /**
     * @param table the keyspace and the name of the table
     * @param settings of the node, with their defaults applied
     * @param openShards the shards open on the node, which share {@code indexing_buffer_space}
     */
    public TableEngineSettings(String table, JsonIndexOptions settings, IntSupplier openShards)
    {
        this.table = table;
        this.settings = settings;
        this.openShards = openShards;
    }

    @Override
    public String tableName()
    {
        return table;
    }

    @Override
    public long maxSegmentBytes()
    {
        return settings.max_segment_size.toBytes();
    }

    @Override
    public int deletesPercentAllowed()
    {
        return settings.deletes_percent_allowed;
    }

    @Override
    public int purgeMergeThresholdPercent()
    {
        return settings.purge_merge_threshold_percent;
    }

    /**
     * @return an equal part of {@code indexing_buffer_space} for each shard open on the node, at least
     * {@link #MIN_BUFFERED_BYTES} or the whole space when it is smaller
     */
    @Override
    public long maxBufferedBytes()
    {
        long total = settings.indexing_buffer_space.toBytes();
        long share = total / Math.max(1, openShards.getAsInt());
        return Math.max(share, Math.min(MIN_BUFFERED_BYTES, total));
    }

    /**
     * @return {@code filter_read_space}
     */
    @Override
    public long maxReadBytes()
    {
        return settings.filter_read_space.toBytes();
    }

    /**
     * Counts a search or a count of a shard of the table that ran in reduced mode.
     */
    @Override
    public void readInReducedMode()
    {
        readsInReducedMode.increment();
    }

    /**
     * @return the searches and counts of the shards of the table that ran in reduced mode
     */
    public long readsInReducedMode()
    {
        return readsInReducedMode.sum();
    }

    /**
     * @return {@code max_pattern_terms}
     */
    @Override
    public long maxPatternTerms()
    {
        return settings.max_pattern_terms;
    }

    @Override
    public void patternTermsRead(long terms)
    {
        patternTermsRead.add(terms);
    }

    /**
     * @return the terms read for the patterns of the searches and counts of the shards of the table
     */
    public long patternTermsRead()
    {
        return patternTermsRead.sum();
    }
}
