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
package org.apache.cassandra.index.json.vector;

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

/**
 * Keeps mapped files in memory, within the limits of the node. The stores call it for the ids, the codes and the shared
 * nodes of a segment.
 */
public interface MemoryLocker
{
    /** Locks nothing. */
    MemoryLocker NONE = new MemoryLocker()
    {
        @Override
        public String lock(ByteBuffer range)
        {
            return "disabled";
        }

        @Override
        public void unlock(ByteBuffer range)
        {
        }
    };

    /**
     * Blocks until the whole range is in memory: it is called neither by a read nor under a lock that a read takes.
     *
     * @param range a whole mapping
     * @return why the range is not locked, {@code null} when it is
     */
    @Nullable
    String lock(ByteBuffer range);

    /**
     * Called once for each range that was locked, before it is unmapped.
     */
    void unlock(ByteBuffer range);
}
