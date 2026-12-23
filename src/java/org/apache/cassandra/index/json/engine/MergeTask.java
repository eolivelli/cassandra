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
 * A merge that an engine has given to the {@link MergeExecutor}. Every method can be called by any thread, and none but
 * {@link #run} waits for anything. Two tasks are equal only when they are the same object.
 */
public interface MergeTask
{
    enum Kind
    {
        /** It is part of indexing the live writes: it has the guaranteed share of the rate. */
        LIVE,

        /**
         * It has the rest of the rate. These are the merges of a shard with the role {@link ShardRole#BUILDING}, those
         * of {@link ShardEngine#expungeDeletes}, and those that mostly give back the space of the other parts of a
         * split: more than half of the bytes to merge are in segments that the split gave and that have not been merged
         * since. When a part of a split has been closed and opened again, its merges may count as live.
         */
        BACKGROUND
    }

    /**
     * @return the directory of the shard, as it was given to the engine
     */
    Path shardDirectory();

    /**
     * @return {@link EngineSettings#tableName}, for reports and so that tables take turns
     */
    String tableName();

    Kind kind();

    /**
     * @return the largest size in bytes that the new segment is expected to have: the space to reserve
     */
    long estimatedBytes();

    long writtenBytes();

    /**
     * @return {@link ShardStatistics#backlogSegments} of the shard now, to compare with the effective backlog limit
     */
    long backlogSegments();

    /**
     * Merges, on the thread of the caller, until the merge has ended or was stopped. It is called at most once. When
     * the merge fails so does the engine, which records it: nothing is thrown. After {@link #stop} it does nothing. On
     * a thread that is interrupted already it gives the merge up, as {@link #stop} does.
     *
     * @param throttle asked before each write
     */
    void run(MergeThrottle throttle);

    /**
     * Gives the merge up, whether it waits or runs. A running one ends soon, unless the disk is stuck. The segments
     * stay as they are, and the engine is free to look for merges of them again. It has no effect on a merge that has
     * ended.
     * <p>
     * Anybody can call it, and the {@link MergeExecutor} is not told. An engine stops its merges when it is closed,
     * when it fails, and in {@link ShardEngine#deleteAll}.
     */
    void stop();

    boolean isStopped();
}
