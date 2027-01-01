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
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.INativeLibrary.MlockResult;

/**
 * A file mapped for reading, in several mappings when it is longer than one can be. Each overlaps the next, so that an
 * entry of up to {@link #OVERLAP_BYTES} is never cut.
 * <p>
 * The reads may come from any thread. None may run during {@link #close} or after it: the memory is gone. The segment
 * that owns the file closes it when nobody holds a reference any more. Two objects of a segment can {@link #share} one,
 * which is then locked once.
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
    /** That of the whole file, when it is locked in memory. */
    @Nullable
    private volatile MemoryLocker lockedBy;
    @Nullable
    private volatile String lockFailure;
    /** How many {@link #close} it. Guarded by this. */
    private int owners = 1;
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
        long bytes = 0;
        try
        {
            for (int i = 0; i < chunks.length; i++)
            {
                long start = (long) i << chunkBits;
                chunks[i] = file.map(start, Math.min(length - start, (1L << chunkBits) + overlapBytes));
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

    /** @return whether the caller owns the file too, and has to close it; {@code false} when it is closed */
    synchronized boolean share()
    {
        if (owners == 0)
            return false;
        owners++;
        return true;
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
     * Locks the whole file, piece by piece. It can take as long as the read of the file.
     *
     * @return whether the file is locked: when it is not, no piece is
     */
    synchronized boolean lock(MemoryLocker locker)
    {
        if (lockedBy != null)
            return true;
        if (!locker.reserve(mappedBytes))
        {
            lockFailure = "the node locks no more files";
            return false;
        }
        int count = 0;
        boolean isLocked = false;
        try
        {
            MlockResult result = MlockResult.LOCKED;
            for (int i = 0; i < chunks.length && result == MlockResult.LOCKED; i++)
            {
                for (int p = 0; p < pieces(chunks[i]) && result == MlockResult.LOCKED; p++)
                {
                    result = locker.lock(piece(chunks[i], p));
                    if (result == MlockResult.LOCKED)
                        count++;
                }
            }
            isLocked = result == MlockResult.LOCKED;
            lockFailure = isLocked ? null : result.name();
        }
        finally
        {
            if (isLocked)
            {
                lockedBy = locker;
            }
            else
            {
                unlock(locker, count);
                locker.free(mappedBytes);
            }
        }
        return isLocked;
    }

    /** Unlocks the first pieces. */
    private void unlock(MemoryLocker locker, int count)
    {
        for (int i = 0; i < chunks.length && count > 0; i++)
        {
            for (int p = 0; p < pieces(chunks[i]) && count > 0; p++)
            {
                count--;
                try
                {
                    locker.unlock(piece(chunks[i], p));
                }
                catch (RuntimeException e)
                {
                    // the lock goes with the mapping
                    logger.warn("Cannot unlock a mapped file", e);
                }
            }
        }
    }

    /** Gives the locked memory back. The reads go on. */
    synchronized void unlock()
    {
        MemoryLocker locker = lockedBy;
        if (locker == null)
            return;
        unlock(locker, Integer.MAX_VALUE);
        lockedBy = null;
        locker.free(mappedBytes);
    }

    /**
     * Reads the pages of a file that is not locked, for the first searches not to wait for each. The system drops them
     * again when it needs the memory.
     */
    void readAhead()
    {
        int sum = 0;
        for (ByteBuffer chunk : chunks)
        {
            for (int position = 0; position < chunk.capacity(); position += PAGE_BYTES)
                sum += chunk.get(position);
        }
        readAhead = sum;
    }

    long lockedBytes()
    {
        return lockedBy == null ? 0 : mappedBytes;
    }

    /** @return the bytes of all the mappings, a little more than the length of the file when there are several */
    long mappedBytes()
    {
        return mappedBytes;
    }

    /** @return why the file is not locked, {@code null} when it is or nobody has tried */
    @Nullable
    String lockFailure()
    {
        return lockFailure;
    }

    @Override
    public synchronized void close()
    {
        if (owners == 0 || --owners > 0)
            return;
        MemoryLocker locker = lockedBy;
        if (locker != null)
            unlock(locker, Integer.MAX_VALUE);
        for (int i = 0; i < chunks.length; i++)
        {
            ByteBuffer chunk = chunks[i];
            chunks[i] = null;
            if (chunk != null)
                FileUtils.clean(chunk);
        }
        lockedBy = null;
        if (locker != null)
            locker.free(mappedBytes);
    }
}
