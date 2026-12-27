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

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.JsonIndexOptions;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The settings of the engines of a table follow the settings of the node and the number of open shards.
 */
public class TableEngineSettingsTest
{
    @Test
    public void testSettingsAreReadLive()
    {
        JsonIndexOptions options = new JsonIndexOptions();
        options.max_segment_size = new DataStorageSpec.LongBytesBound("1GiB");
        options.indexing_buffer_space = new DataStorageSpec.LongBytesBound("64MiB");
        AtomicInteger openShards = new AtomicInteger();
        TableEngineSettings settings = new TableEngineSettings("ks.docs", options, openShards::get);

        assertThat(settings.tableName()).isEqualTo("ks.docs");
        assertThat(settings.maxSegmentBytes()).isEqualTo(1L << 30);
        assertThat(settings.deletesPercentAllowed()).isEqualTo(20);
        assertThat(settings.purgeMergeThresholdPercent()).isEqualTo(10);
        // no shard open yet: the first one takes the whole space
        assertThat(settings.maxBufferedBytes()).isEqualTo(64L << 20);

        openShards.set(4);
        options.deletes_percent_allowed = 35;
        options.purge_merge_threshold_percent = 50;
        assertThat(settings.maxBufferedBytes()).isEqualTo(16L << 20);
        assertThat(settings.deletesPercentAllowed()).isEqualTo(35);
        assertThat(settings.purgeMergeThresholdPercent()).isEqualTo(50);

        options.filter_read_space = new DataStorageSpec.LongBytesBound("32MiB");
        assertThat(settings.maxReadBytes()).isEqualTo(32L << 20);
        options.filter_read_space = new DataStorageSpec.LongBytesBound("1KiB");
        assertThat(settings.maxReadBytes()).isEqualTo(1024);
    }

    @Test
    public void testBufferShareHasAFloor()
    {
        JsonIndexOptions options = new JsonIndexOptions();
        options.indexing_buffer_space = new DataStorageSpec.LongBytesBound("64MiB");
        AtomicInteger openShards = new AtomicInteger(1 << 10);
        TableEngineSettings settings = new TableEngineSettings("ks.docs", options, openShards::get);
        // a share of 64 KiB is raised to the floor
        assertThat(settings.maxBufferedBytes()).isEqualTo(TableEngineSettings.MIN_BUFFERED_BYTES);

        // a space smaller than the floor is given whole, never 0
        options.indexing_buffer_space = new DataStorageSpec.LongBytesBound("512KiB");
        openShards.set(1 << 20);
        assertThat(settings.maxBufferedBytes()).isEqualTo(512L << 10);
    }

    @Test
    public void testTermsOfPatterns()
    {
        JsonIndexOptions options = new JsonIndexOptions();
        TableEngineSettings settings = new TableEngineSettings("ks.docs", options, () -> 1);
        assertThat(settings.maxPatternTerms()).isEqualTo(10_000_000);
        options.max_pattern_terms = 2_000_000;
        assertThat(settings.maxPatternTerms()).isEqualTo(2_000_000);
        settings.patternTermsRead(5);
        settings.patternTermsRead(7);
        assertThat(settings.patternTermsRead()).isEqualTo(12);
    }

    @Test
    public void testReadsInReducedModeAreCounted()
    {
        TableEngineSettings settings = new TableEngineSettings("ks.docs", new JsonIndexOptions(), () -> 1);
        assertThat(settings.readsInReducedMode()).isZero();
        settings.readInReducedMode();
        settings.readInReducedMode();
        assertThat(settings.readsInReducedMode()).isEqualTo(2);
    }
}
