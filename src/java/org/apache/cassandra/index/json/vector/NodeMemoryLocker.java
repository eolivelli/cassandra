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
import java.util.concurrent.atomic.AtomicLong;

import com.sun.jna.Native;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.INativeLibrary;
import org.apache.cassandra.utils.INativeLibrary.MlockResult;

import static com.sun.jna.Pointer.nativeValue;

/**
 * Locks files with {@code mlock}, up to a number of bytes for all the stores of the node. Once the system says that it
 * never will, nothing is tried again until the node restarts.
 */
public final class NodeMemoryLocker implements MemoryLocker
{
    private static final Logger logger = LoggerFactory.getLogger(NodeMemoryLocker.class);

    private final INativeLibrary library;
    private final long limit;
    private final AtomicLong reserved = new AtomicLong();
    private volatile boolean isImpossible;

    /** @param limit the bytes that can be locked, 0 for none */
    public NodeMemoryLocker(INativeLibrary library, long limit)
    {
        this.library = library;
        this.limit = limit;
    }

    /** @return the bytes of the files that are locked, or about to be */
    public long reservedBytes()
    {
        return reserved.get();
    }

    @Override
    public boolean reserve(long bytes)
    {
        if (isImpossible)
            return false;
        long current = reserved.get();
        while (bytes <= limit - current)
        {
            if (reserved.compareAndSet(current, current + bytes))
                return true;
            current = reserved.get();
        }
        return false;
    }

    @Override
    public void free(long bytes)
    {
        reserved.addAndGet(-bytes);
    }

    @Override
    public MlockResult lock(ByteBuffer piece)
    {
        // without the library there is no address either
        MlockResult result = library.isAvailable() ? library.tryMlock(address(piece), piece.capacity())
                                                   : MlockResult.UNSUPPORTED;
        if ((result == MlockResult.UNSUPPORTED || result == MlockResult.NOT_PERMITTED) && !isImpossible)
        {
            isImpossible = true;
            logger.warn("The files of vectors are not locked in memory until the node restarts: {}", result);
        }
        return result;
    }

    @Override
    public void unlock(ByteBuffer piece)
    {
        if (!library.tryMunlock(address(piece), piece.capacity()))
            logger.warn("Cannot unlock {} bytes of a mapped file, which stay locked until it is unmapped", piece.capacity());
    }

    private static long address(ByteBuffer piece)
    {
        return nativeValue(Native.getDirectBufferPointer(piece));
    }
}
