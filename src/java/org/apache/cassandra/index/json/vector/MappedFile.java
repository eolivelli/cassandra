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
import java.util.BitSet;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
    private static final Logger logger = LoggerFactory.getLogger(MappedFile.class);

    private static final int CHUNK_BITS = 30;
    static final int OVERLAP_BYTES = 1 << 17;
    private static final int PAGE_BYTES = 4096;

    private final int chunkBits;
    private final int pieceBytes;
    private final long length;
    private final long mappedBytes;
    private final ByteBuffer[] chunks;
    /** By chunk, its pieces that are locked in memory. */
    private final BitSet[] locked;
    private MemoryLocker locker = MemoryLocker.NONE;
    private volatile long lockedBytes;
    @Nullable
    private volatile String lockFailure;
    /** Keeps the reads of {@link #readAhead}, of which nothing else is used. */
    @SuppressWarnings("unused")
    private volatile int readAhead;

    MappedFile(ReadFile file) throws IOException
    {
        this(file, CHUNK_BITS, OVERLAP_BYTES, MemoryLocker.PIECE_BYTES);
    }

    @VisibleForTesting
    MappedFile(ReadFile file, int chunkBits, int overlapBytes, int pieceBytes) throws IOException
    {
        this.chunkBits = chunkBits;
        this.pieceBytes = pieceBytes;
        length = file.size();
        chunks = new ByteBuffer[Math.toIntExact((length + (1L << chunkBits) - 1) >>> chunkBits)];
        locked = new BitSet[chunks.length];
        long bytes = 0;
        try
        {
            for (int i = 0; i < chunks.length; i++)
            {
                long start = (long) i << chunkBits;
                chunks[i] = file.map(start, Math.min(length - start, (1L << chunkBits) + overlapBytes));
                locked[i] = new BitSet();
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
     * Copies for one thread, without a new view of the mapping each time.
     */
    final class Copier
    {
        private final ByteBuffer[] views = new ByteBuffer[chunks.length];

        void get(long position, byte[] target, int offset, int count)
        {
            int chunk = (int) (position >>> chunkBits);
            ByteBuffer view = views[chunk];
            if (view == null)
            {
                view = chunks[chunk].duplicate();
                views[chunk] = view;
            }
            view.position(inChunk(position));
            view.get(target, offset, count);
        }
    }

    private int pieces(ByteBuffer chunk)
    {
        return (chunk.capacity() + pieceBytes - 1) / pieceBytes;
    }

    private ByteBuffer piece(ByteBuffer chunk, int index)
    {
        ByteBuffer piece = chunk.duplicate();
        piece.position(index * pieceBytes).limit(Math.min(chunk.capacity(), (index + 1) * pieceBytes));
        return piece.slice();
    }

    /**
     * Locks the pieces that are not locked yet, until the locker refuses one. It can take as long as the read of the
     * file.
     *
     * @return whether the whole file is locked
     */
    synchronized boolean lock(MemoryLocker locker)
    {
        this.locker = locker;
        for (int i = 0; i < chunks.length; i++)
        {
            for (int p = 0; p < pieces(chunks[i]); p++)
            {
                if (locked[i].get(p))
                    continue;
                ByteBuffer piece = piece(chunks[i], p);
                lockFailure = locker.lock(piece);
                if (lockFailure != null)
                    return false;
                locked[i].set(p);
                lockedBytes += piece.capacity();
            }
        }
        return true;
    }

    /**
     * Reads the pages of the pieces that are not locked, for the first searches not to wait for each. The system drops
     * them again when it needs the memory.
     */
    synchronized void readAhead()
    {
        int sum = 0;
        for (int i = 0; i < chunks.length; i++)
        {
            for (int p = 0; p < pieces(chunks[i]); p++)
            {
                if (locked[i].get(p))
                    continue;
                ByteBuffer piece = piece(chunks[i], p);
                for (int position = 0; position < piece.capacity(); position += PAGE_BYTES)
                    sum += piece.get(position);
            }
        }
        readAhead = sum;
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

    /** The mapping goes in any case, and the lock with it. */
    private void unlock(ByteBuffer piece)
    {
        try
        {
            locker.unlock(piece);
        }
        catch (RuntimeException e)
        {
            logger.warn("Cannot unlock a mapped file", e);
        }
    }

    @Override
    public synchronized void close()
    {
        for (int i = 0; i < chunks.length; i++)
        {
            ByteBuffer chunk = chunks[i];
            if (chunk == null)
                continue;
            if (locked[i] != null)
            {
                for (int p = locked[i].nextSetBit(0); p >= 0; p = locked[i].nextSetBit(p + 1))
                    unlock(piece(chunk, p));
            }
            chunks[i] = null;
            FileUtils.clean(chunk);
        }
        lockedBytes = 0;
    }
}
