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
 * Holds a merge to its share of the rate of its disk.
 */
public interface MergeThrottle
{
    /**
     * Waits until the merge may write, or until it is stopped: it has to look at {@link MergeTask#isStopped} again and
     * again while it waits. It is called by the thread of the merge, before each step of a write.
     */
    void beforeWrite(long bytes);
}
