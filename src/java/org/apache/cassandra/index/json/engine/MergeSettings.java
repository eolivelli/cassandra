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

import java.nio.file.Path;

/**
 * The settings of the merges of the node, for {@link NodeMergeExecutor}. A value is asked for each time it is used, by
 * any thread, so a change holds from the next write of a merge on; a merge that waits for its rate sees a change of
 * the rate within {@link NodeMergeExecutor#STOP_CHECK_MILLIS} milliseconds. The methods do not block.
 */
public interface MergeSettings
{
    /**
     * @return the data directory that holds the shard: the merges of the shards of a data directory share its rate
     */
    Path dataDirectory(Path shardDirectory);

    /**
     * @return the bytes per second that the merges of the data directory write together, more than 0
     */
    long throughput(Path dataDirectory);

    /**
     * @return the share of {@link #throughput}, in percent from 10 to 90, guaranteed to the live merges; the rest goes
     * to the other ones. A share that is not used is lent
     */
    int liveSharePercent();
}
