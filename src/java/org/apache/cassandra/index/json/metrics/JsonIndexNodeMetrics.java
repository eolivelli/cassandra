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

/**
 * The metrics of the JSON indexes of the node, registered with its indexer threads and never removed.
 */
public final class JsonIndexNodeMetrics extends JsonIndexMetrics
{
    /**
     * The indexer threads of the node and what they serve.
     */
    public interface Node
    {
        /** @return the used part of the space of the queues, in percent */
        int queueUsedPercent();

        /** @return the bytes of the segments that the shards have to merge, as last measured */
        long mergeBacklogBytes();

        /** @return the effective limit of the merge backlog of a shard, in segments */
        int mergeBacklogLimit();

        /** @return the data directories that are stalled */
        int stalledDirectories();

        /** @return the indexer threads that work at this moment, in percent of all */
        int busyPercent();

        boolean skipsValidation();
    }

    public JsonIndexNodeMetrics(Node node)
    {
        super(null, null);
        gauge("QueueUsedPercent", node::queueUsedPercent);
        gauge("MergeBacklogBytes", node::mergeBacklogBytes);
        gauge("MergeBacklogLimit", node::mergeBacklogLimit);
        gauge("StalledDirectories", node::stalledDirectories);
        gauge("IndexerBusyPercent", node::busyPercent);
        gauge("ValidationSkipped", () -> node.skipsValidation() ? 1 : 0);
    }
}
