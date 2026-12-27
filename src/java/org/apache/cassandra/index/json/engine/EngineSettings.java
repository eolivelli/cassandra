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

package org.apache.cassandra.index.json.engine;

/**
 * The settings of the engines of one table. An engine asks for a value each time it uses it, from any thread, so a
 * change reaches the engines that are open. The methods do not block and do not call an engine.
 */
public interface EngineSettings
{
    /**
     * @return the keyspace and the name of the table. It does not change.
     */
    String tableName();

    /**
     * @return the size in bytes above which merges make no segment
     */
    long maxSegmentBytes();

    /**
     * @return the share of removed documents, in percent, that merges tolerate in a shard
     */
    int deletesPercentAllowed();

    /**
     * @return the share of removed tombstones in a segment, in percent, above which it is merged, also when the shard
     * is within {@link #deletesPercentAllowed}
     */
    int purgeMergeThresholdPercent();

    /**
     * @return the heap in bytes that the changes of one shard that are not written to a segment may take, see
     * {@link ShardEngine#apply}. It depends on the number of shards that are open on the node.
     * {@link ShardStatistics#bufferedBytes} does not stay above it: who refreshes a shard because of the heap that it
     * takes has to do so at a part of it.
     */
    long maxBufferedBytes();

    /**
     * @return the most heap in bytes that one search or one count of a shard keeps: its plans, its matchers, what
     * they read, and the matches it holds
     */
    long maxReadBytes();

    /**
     * Told that a search or a count of a shard ran in reduced mode: its filter did not fit in {@link #maxReadBytes},
     * so it closed members after each use and opened them again. It counts these reads for the metrics of the table.
     */
    void readInReducedMode();

    /**
     * @return the most terms that the patterns of one search or one count of a shard read, see
     * {@link TooManyTermsException}
     */
    long maxPatternTerms();

    /**
     * Told the terms that the patterns of a search or a count of a shard read, once it ended, for the metrics of the
     * table.
     */
    void patternTermsRead(long terms);
}
