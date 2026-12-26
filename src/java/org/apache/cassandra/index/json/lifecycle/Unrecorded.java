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

package org.apache.cassandra.index.json.lifecycle;

import javax.annotation.Nullable;

/**
 * Whether a change of the table went on without its record in the journal of its index. What the index lacks is then
 * more than the journal says, and no range can be answered for, until the index is built again from empty shards.
 */
final class Unrecorded
{
    private final Runnable listener;
    /** Written with this held. */
    @Nullable
    private volatile String change;
    /** How many were marked. Guarded by this. */
    private long marks;

    /**
     * @param listener told of the first change, by a thread that must not wait nor take a lock
     */
    Unrecorded(Runnable listener)
    {
        this.listener = listener;
    }

    void mark(String change)
    {
        synchronized (this)
        {
            marks++;
            this.change = change;
        }
        listener.run();
    }

    /** @return to give to {@link #clear} */
    synchronized long marks()
    {
        return marks;
    }

    /**
     * The shards were emptied, and are to be built whole: what was not recorded before does not count any more.
     *
     * @param before the marks before they were emptied
     */
    synchronized void clear(long before)
    {
        if (marks == before)
            change = null;
    }

    /** @return the last change that was not recorded, {@code null} when there is none */
    @Nullable
    String change()
    {
        return change;
    }
}
