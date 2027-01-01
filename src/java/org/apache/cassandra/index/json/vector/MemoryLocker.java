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
 * nodes of a segment, in pieces: a lock or an unlock of a large range stops every other mapping of the process for as
 * long as it takes.
 */
public interface MemoryLocker
{
    /** The pieces are not longer than this. */
    int PIECE_BYTES = 16 << 20;

    /** Locks nothing. */
    MemoryLocker NONE = new MemoryLocker()
    {
        @Override
        public String lock(ByteBuffer piece)
        {
            return "disabled";
        }

        @Override
        public void unlock(ByteBuffer piece)
        {
        }
    };

    /**
     * Blocks until the piece is in memory: it is called neither by a read nor under a lock that a read takes.
     *
     * @param piece a part of a mapping that begins at a page, and has no page in common with another piece
     * @return why the piece is not locked, {@code null} when it is
     */
    @Nullable
    String lock(ByteBuffer piece);

    /**
     * Called once for each piece that was locked, before it is unmapped.
     */
    void unlock(ByteBuffer piece);
}
