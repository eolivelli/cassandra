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
 * Told when the disk of a shard makes progress, so that a slow disk is not taken for a stuck one.
 */
public interface IoListener
{
    /**
     * A write, a sync or a link of a file of the shard has ended, whoever asked for it: a change, a refresh, a commit,
     * a merge, or the creation or the split of a shard. A large file is written and synced in steps, with a call after
     * each. So it is called very often, tens of thousands of times per second on a fast disk, and has to be as cheap as
     * a write to a volatile field. It is called by the thread that did the work, possibly while the engine is locked:
     * it must not block, throw or call an engine.
     *
     * @param shardDirectory the directory that the file is in, as it was given to the engine
     */
    void onCompletedIo(Path shardDirectory);

    /**
     * This thread merges segments of the shard from now on: a write, a refresh or a commit may wait for it.
     *
     * @param shardDirectory as in {@link #onCompletedIo}
     * @return called when the merge has ended, on any thread; it must not block or throw, no more than this method
     */
    default Runnable mergeStarted(Path shardDirectory)
    {
        return () -> {};
    }
}
