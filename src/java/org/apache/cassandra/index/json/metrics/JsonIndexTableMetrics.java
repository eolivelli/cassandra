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

package org.apache.cassandra.index.json.metrics;

import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * The metrics of the document index of a table. The gauges read the open shards when they are asked, and are 0 while
 * none is open; the totals among them restart at 0 when the shards open again.
 */
public final class JsonIndexTableMetrics extends JsonIndexMetrics
{
    /**
     * The open shards of a table. No method computes over the entries of a queue.
     */
    public interface Shards
    {
        /** @return what the table holds of the space of the queues over what it can hold, in percent */
        int queueUsedPercent();

        /** @return the highest pressure that a shard reports, in percent: over 100 when it is beyond full */
        int pressure();

        /** @return how long the node has asked to refuse the writes for it alone, in milliseconds */
        long admissionClosedMillis();

        /** @return the time since the watermark of the shard that is the most behind, in milliseconds */
        long refreshLagMillis();

        long droppedEntries();

        /** @return the dropped entries whose shard held a live write that had waited as long as a flush waits */
        long droppedOverCeiling();

        /** @return the shards that have a gap */
        int shardsWithGaps();

        /** @return the shards that dropped writes and whose slices are refused until their rows are built */
        int slicesBeingHealed();

        /** @return the flushes asked for to build the writes that shards dropped */
        long gapFlushes();

        /** @return the flushes that did not wait for every shard */
        long expiredFlushWaits();

        long rejectedDocuments();

        long failedReads();

        int failedShards();

        long failedBuilds();

        /** @return the rows that the builds have read since the shards opened, without those of path indexes */
        long rowsReadByBuilds();

        /** @return what the opening had to build from nothing although it found files: the index, or shards of it */
        long startupRebuilds();

        /** @return the documents that wait for their row to be read again, at the last look at each shard */
        long placeholders();

        /** @return the documents whose text was cut for a path index, at the last look at each shard */
        long analysisCutDocuments();

        long readsInReducedMode();

        /** @return the terms read for patterns */
        long patternTermsRead();

        /** @return the token ranges that the reads report as not indexed */
        int unindexedRanges();

        /** @return the token ranges that the reads report as incomplete */
        int incompleteRanges();
    }

    /**
     * Registers the metrics of the table.
     *
     * @param open the open shards, null while none is open
     */
    public JsonIndexTableMetrics(String keyspace, String table, WriteMetrics writes, ReadMetrics reads,
                                 Supplier<Shards> open)
    {
        super(keyspace, table);
        register("QueueDelay", writes.queueDelay);
        register("ShardCommitTime", writes.shardCommitTime);
        register("WritesRefusedByCoordinator", writes.writesRefused);
        register("MatchFailures", reads.matchFailures);
        register("IncompleteAnswers", reads.incompleteAnswers);
        gauge("QueueUsedPercent", open, Shards::queueUsedPercent);
        gauge("Pressure", open, Shards::pressure);
        gauge("AdmissionClosedForSpace", open, Shards::admissionClosedMillis);
        gauge("RefreshLag", open, Shards::refreshLagMillis);
        gauge("EntriesDropped", open, Shards::droppedEntries);
        gauge("EntriesDroppedOverCeiling", open, Shards::droppedOverCeiling);
        gauge("Gaps", open, Shards::shardsWithGaps);
        gauge("SlicesBeingHealed", open, Shards::slicesBeingHealed);
        gauge("GapFlushes", open, Shards::gapFlushes);
        gauge("FlushWaitsExpired", open, Shards::expiredFlushWaits);
        gauge("RejectedDocuments", open, Shards::rejectedDocuments);
        gauge("RefreshReadFailures", open, Shards::failedReads);
        gauge("FailedShards", open, Shards::failedShards);
        gauge("BuildFailures", open, Shards::failedBuilds);
        gauge("RowsReadByBuilds", open, Shards::rowsReadByBuilds);
        gauge("StartupRebuilds", open, Shards::startupRebuilds);
        gauge("Placeholders", open, Shards::placeholders);
        gauge("AnalysisCutDocuments", open, Shards::analysisCutDocuments);
        gauge("ReadsInReducedMode", open, Shards::readsInReducedMode);
        gauge("PatternTermsRead", open, Shards::patternTermsRead);
        gauge("UnindexedRanges", open, Shards::unindexedRanges);
        gauge("IncompleteRanges", open, Shards::incompleteRanges);
    }

    private void gauge(String name, Supplier<Shards> open, ToLongFunction<Shards> value)
    {
        gauge(name, () -> {
            Shards shards = open.get();
            return shards == null ? 0L : value.applyAsLong(shards);
        });
    }
}
