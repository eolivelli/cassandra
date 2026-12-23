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
 * What the node has to say about each merge before it starts. This is where disk space is reserved and where the merges
 * that run are reported. There is one for the node, given to the implementation of {@link MergeExecutor}.
 * <p>
 * It is called by the thread of the merge. It must not throw, and must not wait for a thread that calls an engine.
 */
public interface MergeGuard
{
    /**
     * Asked when the turn of the merge has come. It does not wait for space.
     *
     * @return false when the merge must not start: it is given up, see {@link MergeTask#stop}
     */
    boolean tryStart(MergeTask task);

    /**
     * Called once for each merge that was allowed to start, however it ended, when it writes no more.
     */
    void ended(MergeTask task);
}
