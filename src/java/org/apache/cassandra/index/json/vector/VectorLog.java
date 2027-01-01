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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.List;
import java.util.zip.CRC32C;

import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.utils.SyncUtil;

/**
 * The vectors that no segment has yet, in the order in which they came. After the header come the records:
 * <pre>
 *  0  length of the key, 2 bytes
 *  2  id, 8 bytes
 * 10  token, 8 bytes
 * 18  CRC32C of the 18 bytes before
 * 22  vector, 4 bytes for each dimension
 *     key
 *     CRC32C of the vector and the key
 * </pre>
 * All numbers are big endian. Both checksums begin with the checksum of the header of the file and the position of the
 * record, so that a record of another file or place is not taken for one of this file.
 * <p>
 * A file is never written again after a failed write or sync, and nothing is appended before a manifest lists the file.
 */
public final class VectorLog extends SharedFiles
{
    public enum Kind
    {
        /** The vectors of a recent graph. */
        RECENT(0),
        /** The vectors of a build, a relocation or a rebuild. */
        BULK(1);

        final int code;

        Kind(int code)
        {
            this.code = code;
        }
    }

    /** What the manifest records of a log. */
    static final class Entry
    {
        final long number;
        final Kind kind;

        Entry(long number, Kind kind)
        {
            this.number = number;
            this.kind = kind;
        }
    }

    /** Gets the records of a file that is opened again. */
    public interface Consumer
    {
        /**
         * @param vector valid until the method returns
         * @param position where {@link #newReader} finds the vector
         */
        void accept(long id, long token, Bytes key, VectorFloat<?> vector, long position) throws IOException;
    }

    /** What a replay found. */
    public static final class Replay
    {
        public final long records;
        /** Records before the last good one whose vector or key does not match its checksum: they are left out. */
        public final long damagedRecords;
        /** The bytes after the last good record, which were cut. */
        public final long cutBytes;

        private Replay(long records, long damagedRecords, long cutBytes)
        {
            this.records = records;
            this.damagedRecords = damagedRecords;
            this.cutBytes = cutBytes;
        }
    }

    private static final int HEAD_CHECKED_BYTES = Short.BYTES + 2 * Long.BYTES;
    static final int HEAD_BYTES = HEAD_CHECKED_BYTES + Integer.BYTES;

    final Entry entry;
    private final Path path;
    private final int dimension;
    private final FileChannel file;
    private final int seed;
    /** The records are written from it, one at a time. */
    private ByteBuffer buffer;

    private final Object syncLock = new Object();
    // written under this
    private volatile long written;
    /** Whether {@link #written} is the end of the last good record. */
    private volatile boolean isReplayed;
    private volatile IOException failure;
    // written under syncLock
    private volatile long synced;

    private VectorLog(Path path, Entry entry, int dimension, FileChannel file, int seed)
    {
        this.path = path;
        this.entry = entry;
        this.dimension = dimension;
        this.file = file;
        this.seed = seed;
        this.written = VectorFileHeader.BYTES;
        this.synced = VectorFileHeader.BYTES;
    }

    /** Creates the file, which a manifest has to list next. */
    static VectorLog create(Path path, StoreId store, Entry entry, int dimension) throws IOException
    {
        ByteBuffer header = VectorFileHeader.encode(VectorFileHeader.Kind.LOG, store, entry.number);
        int seed = header.getInt(VectorFileHeader.CHECKSUM_OFFSET);
        FileChannel file = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ,
                                            StandardOpenOption.WRITE);
        try
        {
            while (header.hasRemaining())
                file.write(header);
            SyncUtil.force(file, true);
            VectorFiles.syncDirectory(path.getParent());
            VectorLog log = new VectorLog(path, entry, dimension, file, seed);
            log.isReplayed = true;
            return log;
        }
        catch (IOException | RuntimeException | Error e)
        {
            close(file);
            throw e;
        }
    }

    /** Opens a file that a manifest lists. It has to be replayed before anything else. */
    static VectorLog open(Path path, StoreId store, Entry entry, int dimension) throws IOException
    {
        FileChannel file = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try
        {
            int seed = VectorFileHeader.check(file, path, VectorFileHeader.Kind.LOG, store, entry.number);
            return new VectorLog(path, entry, dimension, file, seed);
        }
        catch (IOException | RuntimeException | Error e)
        {
            close(file);
            throw e;
        }
    }

    public long number()
    {
        return entry.number;
    }

    public Kind kind()
    {
        return entry.kind;
    }

    /** @return the bytes of the file */
    public long length()
    {
        return written;
    }

    private void checkWritable() throws IOException
    {
        if (failure != null)
            throw new IOException(path + " is not written any more after a failure", failure);
        if (!isListed() || !isReplayed)
            throw new IllegalStateException(path + " is not in the manifest, or was not replayed");
    }

    /**
     * Appends a vector, which is durable after the next {@link #sync}.
     *
     * @return the position where {@link #newReader} finds it
     */
    public synchronized long append(long id, long token, Bytes key, VectorFloat<?> vector) throws IOException
    {
        checkWritable();
        if (vector.length() != dimension || key.length() > SegmentKeys.MAX_KEY_BYTES)
            throw new IllegalArgumentException("A vector of dimension " + vector.length() + " with a key of " + key.length()
                                               + " bytes cannot be in a log of dimension " + dimension);
        int bytes = recordBytes(key.length());
        if (buffer == null || buffer.capacity() < bytes)
            buffer = ByteBuffer.allocate(bytes);
        long position = written;
        buffer.clear();
        buffer.putShort((short) key.length()).putLong(id).putLong(token)
              .putInt(checksum(position, buffer.array(), 0, HEAD_CHECKED_BYTES));
        for (int i = 0; i < dimension; i++)
            buffer.putFloat(vector.get(i));
        buffer.put(key.array())
              .putInt(checksum(position, buffer.array(), HEAD_BYTES, dimension * Float.BYTES + key.length()));
        buffer.flip();
        try
        {
            long to = position;
            while (buffer.hasRemaining())
                to += file.write(buffer, to);
        }
        catch (IOException e)
        {
            failure = e;
            throw e;
        }
        written = position + bytes;
        return position + HEAD_BYTES;
    }

    /**
     * Makes every record appended before the call durable. Callers that come at the same time share a sync.
     */
    public void sync() throws IOException
    {
        long wanted = written;
        if (synced >= wanted)
            return;
        synchronized (syncLock)
        {
            if (synced >= wanted)
                return;
            if (failure != null)
                throw new IOException("The last records of " + path + " are not durable after a failure", failure);
            long upTo = written;
            try
            {
                SyncUtil.force(file, true);
            }
            catch (IOException e)
            {
                failure = e;
                throw e;
            }
            synced = upTo;
        }
    }

    /** @return a reader of the vectors, by their positions, while the log is acquired */
    public VectorReader newReader()
    {
        return new VectorReader(file, dimension);
    }

    private int recordBytes(int keyBytes)
    {
        return HEAD_BYTES + dimension * Float.BYTES + keyBytes + Integer.BYTES;
    }

    private int checksum(long position, byte[] bytes, int offset, int length)
    {
        ByteBuffer start = ByteBuffer.allocate(Integer.BYTES + Long.BYTES);
        start.putInt(seed).putLong(position).flip();
        CRC32C crc = new CRC32C();
        crc.update(start);
        crc.update(bytes, offset, length);
        return (int) crc.getValue();
    }

    /**
     * Gives every intact record to the consumer, and cuts what comes after the last one: a write that a crash
     * interrupted. A record whose head is intact is passed over when its rest is not. Then the log can be written again.
     */
    public synchronized Replay replay(Consumer consumer) throws IOException
    {
        if (isReplayed || failure != null)
            throw new IllegalStateException(path + " is in use, or has failed");
        long length = file.size();
        ByteBuffer head = ByteBuffer.allocate(HEAD_BYTES);
        VectorReader reader = new VectorReader(file, dimension);
        long position = VectorFileHeader.BYTES;
        long end = position;
        long records = 0;
        long damaged = 0;
        long damagedBeforeEnd = 0;
        while (length - position >= HEAD_BYTES)
        {
            head.clear();
            VectorFiles.readFully(file, head, position);
            if (head.getInt(HEAD_CHECKED_BYTES) != checksum(position, head.array(), 0, HEAD_CHECKED_BYTES))
                break;
            int keyBytes = head.getShort(0) & 0xFFFF;
            int bytes = recordBytes(keyBytes);
            if (bytes > length - position)
                break;
            ByteBuffer body = ByteBuffer.allocate(bytes - HEAD_BYTES);
            VectorFiles.readFully(file, body, position + HEAD_BYTES);
            int checked = body.capacity() - Integer.BYTES;
            if (body.getInt(checked) == checksum(position, body.array(), 0, checked))
            {
                byte[] key = new byte[keyBytes];
                body.position(checked - keyBytes);
                body.get(key);
                long vector = position + HEAD_BYTES;
                consumer.accept(head.getLong(Short.BYTES), head.getLong(Short.BYTES + Long.BYTES), Bytes.wrap(key),
                                reader.decode(body), vector);
                records++;
                end = position + bytes;
                damagedBeforeEnd = damaged;
            }
            else
            {
                damaged++;
            }
            position += bytes;
        }
        try
        {
            if (end < length)
                file.truncate(end);
            // the process that wrote the records may have ended before their sync
            SyncUtil.force(file, true);
        }
        catch (IOException e)
        {
            failure = e;
            throw e;
        }
        written = end;
        synced = end;
        isReplayed = true;
        return new Replay(records, damagedBeforeEnd, length - end);
    }

    @Override
    List<Path> paths()
    {
        return Collections.singletonList(path);
    }

    @Override
    void closeFiles()
    {
        close(file);
    }
}
