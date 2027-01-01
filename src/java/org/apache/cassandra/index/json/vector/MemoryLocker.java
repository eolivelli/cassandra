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

import org.apache.cassandra.utils.INativeLibrary.MlockResult;

/**
 * Keeps mapped files in memory, within the limits of the node. The stores call it for the ids, the codes and the shared
 * nodes of a segment: first the space for a whole file is reserved, then the file is locked in pieces, since a lock or an
 * unlock of a large range stops every other mapping of the process for as long as it takes. A file is locked whole or not
 * at all.
 */
public interface MemoryLocker
{
    /** The pieces are not longer than this. */
    int PIECE_BYTES = 16 << 20;

    /** Locks nothing. */
    MemoryLocker NONE = new MemoryLocker()
    {
        @Override
        public boolean reserve(long bytes)
        {
            return false;
        }

        @Override
        public void free(long bytes)
        {
        }

        @Override
        public MlockResult lock(ByteBuffer piece)
        {
            return MlockResult.UNSUPPORTED;
        }

        @Override
        public void unlock(ByteBuffer piece)
        {
        }
    };

    /**
     * @param bytes those of a file
     * @return whether the file can be locked: {@link #free} gives the space back
     */
    boolean reserve(long bytes);

    /** Called after the last piece of a file is unlocked and unmapped, or when one could not be locked. */
    void free(long bytes);

    /**
     * Blocks until the piece is in memory: it is called neither by a read nor under a lock that a read takes.
     *
     * @param piece a part of a mapping that begins at a page, and has no page in common with another piece
     * @return whether the piece is locked. When it is not, the earlier ones of the file are unlocked
     */
    MlockResult lock(ByteBuffer piece);

    /**
     * Called once for each piece that was locked, before it is unmapped.
     */
    void unlock(ByteBuffer piece);
}
