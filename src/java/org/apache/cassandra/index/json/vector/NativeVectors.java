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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.cassandra.io.util.FileUtils;

/**
 * Stored vectors outside the heap, each with a number from 0 on. What is here never changes. Nobody may read during
 * {@link #close} or after it.
 */
final class NativeVectors implements AutoCloseable
{
    private static final int PER_BUFFER = 128;

    private final int vectorBytes;
    private final AtomicLong nativeBytes;
    // guarded by this
    private final List<ByteBuffer> buffers = new ArrayList<>();
    private int size;

    /** @param nativeBytes counts what is allocated */
    NativeVectors(int vectorBytes, AtomicLong nativeBytes)
    {
        this.vectorBytes = vectorBytes;
        this.nativeBytes = nativeBytes;
    }

    /** @return the number of the vector */
    synchronized int add(ByteBuffer stored)
    {
        if (stored.remaining() != vectorBytes)
            throw new IllegalArgumentException("A stored vector has " + stored.remaining() + " bytes, not " + vectorBytes);
        if (size == buffers.size() * PER_BUFFER)
        {
            ByteBuffer buffer = ByteBuffer.allocateDirect(PER_BUFFER * vectorBytes);
            buffers.add(buffer);
            nativeBytes.addAndGet(buffer.capacity());
        }
        ByteBuffer target = buffers.get(size / PER_BUFFER).duplicate();
        target.position(size % PER_BUFFER * vectorBytes);
        target.put(stored.duplicate());
        return size++;
    }

    synchronized ByteBuffer get(int number)
    {
        ByteBuffer buffer = buffers.get(number / PER_BUFFER).duplicate();
        int start = number % PER_BUFFER * vectorBytes;
        buffer.position(start).limit(start + vectorBytes);
        return buffer.slice().asReadOnlyBuffer();
    }

    @Override
    public synchronized void close()
    {
        for (ByteBuffer buffer : buffers)
        {
            nativeBytes.addAndGet(-buffer.capacity());
            FileUtils.clean(buffer);
        }
        buffers.clear();
    }
}
