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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.io.util.FileUtils;

/**
 * A file mapped for reading, in several mappings when it is longer than one can be. Each overlaps the next, so that an
 * entry of up to {@link #OVERLAP_BYTES} is never cut.
 * <p>
 * The reads may come from any thread. None may run during {@link #close} or after it: the memory is gone. The segment
 * that owns the file closes it when nobody holds a reference any more.
 */
final class MappedFile implements Closeable
{
    private static final int CHUNK_BITS = 30;
    static final int OVERLAP_BYTES = 1 << 17;

    private final int chunkBits;
    private final long length;
    private final long mappedBytes;
    private final ByteBuffer[] chunks;
    /** Which of the chunks are locked in memory. */
    private final boolean[] locked;
    private MemoryLocker locker = MemoryLocker.NONE;
    private volatile long lockedBytes;
    @Nullable
    private volatile String lockFailure;

    MappedFile(FileChannel file) throws IOException
    {
        this(file, CHUNK_BITS, OVERLAP_BYTES);
    }

    @VisibleForTesting
    MappedFile(FileChannel file, int chunkBits, int overlapBytes) throws IOException
    {
        this.chunkBits = chunkBits;
        length = file.size();
        chunks = new ByteBuffer[Math.toIntExact((length + (1L << chunkBits) - 1) >>> chunkBits)];
        locked = new boolean[chunks.length];
        long bytes = 0;
        try
        {
            for (int i = 0; i < chunks.length; i++)
            {
                long start = (long) i << chunkBits;
                chunks[i] = file.map(FileChannel.MapMode.READ_ONLY, start,
                                     Math.min(length - start, (1L << chunkBits) + overlapBytes));
                bytes += chunks[i].capacity();
            }
        }
        catch (IOException | RuntimeException | Error e)
        {
            close();
            throw e;
        }
        mappedBytes = bytes;
    }

    long length()
    {
        return length;
    }

    private ByteBuffer chunk(long position)
    {
        return chunks[(int) (position >>> chunkBits)];
    }

    private int inChunk(long position)
    {
        return (int) (position & (1L << chunkBits) - 1);
    }

    int getUnsignedShort(long position)
    {
        return chunk(position).getShort(inChunk(position)) & 0xFFFF;
    }

    int getInt(long position)
    {
        return chunk(position).getInt(inChunk(position));
    }

    long getLong(long position)
    {
        return chunk(position).getLong(inChunk(position));
    }

    void get(long position, byte[] target, int offset, int count)
    {
        ByteBuffer source = chunk(position).duplicate();
        source.position(inChunk(position));
        source.get(target, offset, count);
    }

    /**
     * Locks the chunks that are not locked yet. It can take as long as the read of the file.
     */
    synchronized void lock(MemoryLocker locker)
    {
        this.locker = locker;
        for (int i = 0; i < chunks.length; i++)
        {
            if (locked[i])
                continue;
            lockFailure = locker.lock(chunks[i]);
            if (lockFailure != null)
                return;
            locked[i] = true;
            lockedBytes += chunks[i].capacity();
        }
    }

    long lockedBytes()
    {
        return lockedBytes;
    }

    /** @return the bytes of all the mappings, a little more than the length of the file when there are several */
    long mappedBytes()
    {
        return mappedBytes;
    }

    /** @return why a part of the file is not locked, {@code null} when all of it is or nobody has tried */
    @Nullable
    String lockFailure()
    {
        return lockFailure;
    }

    @Override
    public synchronized void close()
    {
        for (int i = 0; i < chunks.length; i++)
        {
            ByteBuffer chunk = chunks[i];
            if (chunk == null)
                continue;
            if (locked[i])
                locker.unlock(chunk);
            locked[i] = false;
            chunks[i] = null;
            FileUtils.clean(chunk);
        }
        lockedBytes = 0;
    }
}
