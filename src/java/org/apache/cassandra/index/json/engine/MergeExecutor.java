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

import java.util.Collection;
import java.util.concurrent.TimeUnit;

/**
 * Runs the merges of all the shards of the node. There is one, given to every {@link ShardEngine.Factory}, and the
 * engines start no merge in any other way. It decides the order, the number of merges at a time and the rate of each.
 * Every method can be called by any thread.
 * <p>
 * To stop the merges of a shard, a table or a directory, the caller looks for them in {@link #merges} and calls
 * {@link MergeTask#stop}. An implementation never interrupts the thread of a running merge, also not to shut down: the
 * engine of the merge would fail. The merge ends by itself once {@link MergeTask#isStopped} answers true.
 */
public interface MergeExecutor
{
    /**
     * Takes a merge, and does not wait for it. The executor either calls {@link MergeTask#run} once, after the
     * {@link MergeGuard} has let the merge start, or {@link MergeTask#stop}: the segments of a task that is forgotten
     * could never be merged. A task that was stopped while it waited is dropped without asking the guard.
     */
    void submit(MergeTask task);

    /**
     * @return the merges that wait and those that run, as they are now. A merge that was allowed to start is among them
     * until {@link MergeGuard#ended} has returned.
     */
    Collection<MergeTask> merges();

    /**
     * The merges of a shard whose backlog is above the limit get the share of the background merges too. The limit is
     * the same for all the shards of the node, and changes with their number and with the heap and the maps that they
     * take. A new one holds from the next write of a merge on. Before the first call there is no limit.
     *
     * @param segments as in {@link ShardStatistics#backlogSegments}
     */
    void setEffectiveBacklogLimit(int segments);

    /**
     * Stops every merge, and from now on every merge that is submitted, and waits until those that ran and the threads
     * of the executor have ended. The shards stay open, and take changes and commits as before; only their segments are not merged any more. There is
     * no way back.
     *
     * @return false when a merge or a thread still runs after the timeout, as on a disk that is stuck
     */
    boolean shutdown(long timeout, TimeUnit unit) throws InterruptedException;
}
