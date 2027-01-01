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
import java.util.List;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.utils.SyncUtil;

/**
 * The vectors that no segment has yet, in the order in which they came. After the header come the records:
 * <pre>
 *  0  length of the key, 2 bytes
 *  2  1 for a stored vector, else 0; and 2 more when the length of the full vector is 1, but for rounding
 *  3  id, 8 bytes
 * 11  token, 8 bytes
 * 19  CRC32C of the 19 bytes before
 * 23  the full vector, 4 bytes for each dimension, or the {@link StoredVectors stored vector}
 *     key
 *     CRC32C of the vector and the key
 * </pre>
 * A vector that comes from a segment or from another log has lost its full form, and is never encoded again: its record
 * has the stored one. So has every record of a bulk log.
 * <p>
 * All numbers are big endian. Both checksums begin with the checksum of the header of the file and the position of the
 * record, so that a record of another file or place is not taken for one of this file. Bytes that are no record pass both
 * checksums with a probability of 2^-64 at each position: behind a damaged record the next one is found in them.
 * <p>
 * Records are taken only while a restart is sure to find the file: from the change that adds it to the one that removes
 * it. The latter stops them before it writes the manifest, and is refused when there are more than were taken from the
 * log: so all of them are in the log or in what replaces it, whichever a restart finds. A thread that is interrupted in {@link #append} or {@link #sync} makes them fail for good.
 */
public final class VectorLog extends SharedFiles
{
    private static final Logger logger = LoggerFactory.getLogger(VectorLog.class);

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

    /** A vector of the log, whose checksums were compared: the full one or the stored one. */
    public static final class Record
    {
        public final long id;
        public final long token;
        public final Bytes key;
        /** {@code null} when the record has the stored one. */
        @Nullable
        public final VectorFloat<?> vector;
        /** {@code null} when the record has the full one. */
        @Nullable
        public final ByteBuffer stored;
        /** Whether the length of the full vector is 1, but for rounding. */
        public final boolean isUnitLength;

        private Record(long id, long token, Bytes key, @Nullable VectorFloat<?> vector, @Nullable ByteBuffer stored,
                       boolean isUnitLength)
        {
            this.stored = stored;
            this.isUnitLength = isUnitLength;
            this.id = id;
            this.token = token;
            this.key = key;
            this.vector = vector;
        }
    }

    public interface Consumer
    {
        /**
         * @param position that of {@link #read} and of the {@link Reader}
         */
        void accept(Record record, long position) throws IOException;
    }

    /** What the log has, apart from the records that the consumer got. */
    public static final class Scan
    {
        public final long records;
        /** Records before the last good one whose vector or key does not match its checksum: they are left out. */
        public final long damagedRecords;
        /**
         * The bytes before the last good record that are in no good one: those of the damaged records, and those where
         * even the beginning of a record is damaged, so that their number is not known. A crash can do this to records that
         * were not synced.
         */
        public final long damagedBytes;
        /** The bytes after the last good record. */
        public final long tailBytes;
        /**
         * Records among these bytes that are complete and damaged. A write that a crash interrupted can leave some, and so
         * can a disk that damages what was synced: the last records are then lost.
         */
        public final long damagedTailRecords;

        private Scan(long records, long damagedRecords, long damagedBytes, long tailBytes, long damagedTailRecords)
        {
            this.damagedTailRecords = damagedTailRecords;
            this.records = records;
            this.damagedRecords = damagedRecords;
            this.damagedBytes = damagedBytes;
            this.tailBytes = tailBytes;
        }
    }

    /**
     * Reads vectors without a check, as a search does. The caller knows which form the record has. For one thread, while
     * the log is acquired.
     */
    public static final class Reader
    {
        private final ReadFile file;
        private final int dimension;
        private final int storedBytes;

        private Reader(ReadFile file, int dimension, int storedBytes)
        {
            this.file = file;
            this.dimension = dimension;
            this.storedBytes = storedBytes;
        }

        /** @return the vector of a record that has the full one */
        public VectorFloat<?> vector(long position) throws IOException
        {
            return decode(read(position, dimension * Float.BYTES), dimension);
        }

        /** @return the vector of a record that has the stored one */
        public ByteBuffer stored(long position) throws IOException
        {
            return read(position, storedBytes);
        }

        private ByteBuffer read(long position, int length) throws IOException
        {
            ByteBuffer bytes = ByteBuffer.allocate(length);
            file.readFully(bytes, position);
            bytes.flip();
            return bytes;
        }
    }

    private static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();
    private static final int IS_STORED = 1;
    private static final int IS_UNIT_LENGTH = 2;
    private static final int ID = Short.BYTES + Byte.BYTES;
    static final int HEAD_CHECKED_BYTES = ID + 2 * Long.BYTES;
    static final int HEAD_BYTES = HEAD_CHECKED_BYTES + Integer.BYTES;
    private static final int SEARCH_BUFFER_BYTES = 1 << 20;
    private static final long SEARCH_REPORT_BYTES = 1L << 30;
    private static final byte[] ZEROS = new byte[HEAD_CHECKED_BYTES];

    final Entry entry;
    private final Path path;
    private final int dimension;
    private final int storedBytes;
    private final int leastRecordBytes;
    /** Both are {@code null} when the file is not {@link FileState#READY}. */
    @Nullable
    private FileChannel writes;
    @Nullable
    private ReadFile reads;
    private int seed;
    /** The records are written from it, one at a time. */
    private ByteBuffer buffer;

    private final Object syncLock = new Object();
    // written under this
    private volatile long written = VectorFileHeader.BYTES;
    /** Whether {@link #written} is the end of the last good record. */
    private volatile boolean isReplayed;
    // guarded by this
    private boolean isBeingReplayed;
    @Nullable
    private IOException writeFailure;
    // written under syncLock
    private volatile long synced = VectorFileHeader.BYTES;
    @Nullable
    private volatile IOException syncFailure;

    private VectorLog(StoreDirectory directory, Entry entry, Listing listing)
    {
        super(directory, listing);
        this.entry = entry;
        this.path = directory.file(VectorFileHeader.Kind.LOG, entry.number);
        this.dimension = directory.dimension;
        this.storedBytes = directory.vectors.bytes();
        this.leastRecordBytes = recordBytes(storedBytes, 0);
        directory.opened(paths());
    }

    /** Creates the file, which a manifest has to list next. After a failure there is none. */
    static VectorLog create(StoreDirectory directory, Entry entry) throws IOException
    {
        // when the file exists it is not ours to delete
        FileChannel created = FileChannel.open(directory.file(VectorFileHeader.Kind.LOG, entry.number),
                                               StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        VectorLog log = new VectorLog(directory, entry, Listing.NEW);
        log.writes = created;
        try
        {
            ByteBuffer header = VectorFileHeader.encode(VectorFileHeader.Kind.LOG, directory.id, entry.number);
            log.seed = header.getInt(VectorFileHeader.CHECKSUM_OFFSET);
            while (header.hasRemaining())
                log.writes.write(header);
            SyncUtil.force(log.writes, true);
            VectorFiles.syncDirectory(directory.path);
            log.reads = new ReadFile(log.path);
            log.isReplayed = true;
            return log;
        }
        catch (IOException | RuntimeException | Error e)
        {
            log.release();
            throw e;
        }
    }

    /**
     * Opens a file that a manifest lists, in the state in which it is. It has to be replayed before it is written.
     */
    static VectorLog open(StoreDirectory directory, Entry entry, Listing listing) throws UnsupportedVectorStoreException
    {
        VectorLog log = new VectorLog(directory, entry, listing);
        try
        {
            log.reads = new ReadFile(log.path);
            log.seed = VectorFileHeader.check(log.reads, VectorFileHeader.Kind.LOG, directory.id, entry.number);
            log.writes = FileChannel.open(log.path, StandardOpenOption.WRITE);
            return log;
        }
        catch (UnsupportedVectorStoreException | RuntimeException | Error e)
        {
            log.release();
            throw e;
        }
        catch (IOException e)
        {
            log.closeFiles();
            log.fail(FileState.of(e), e);
            return log;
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

    public Path path()
    {
        return path;
    }

    /**
     * @return the bytes up to the end of the last record
     * @throws IllegalStateException when the log was not replayed, so that nobody knows
     */
    public long length()
    {
        checkReplayed();
        return written;
    }

    /**
     * @return the bytes that a crash leaves
     * @throws IllegalStateException when the log was not replayed
     */
    public long syncedLength()
    {
        checkReplayed();
        return synced;
    }

    private void checkReplayed()
    {
        if (!isReplayed)
            throw new IllegalStateException(path + " was not replayed, and is " + state());
    }

    private void checkOpen()
    {
        if (reads == null || writes == null)
            throw new IllegalStateException(path + " is " + (failure() == null ? "closed" : state()));
    }

    private void checkUsable()
    {
        checkOpen();
        ReadFile.checkNotInterrupted();
        if (listing() == Listing.NEW)
            throw new IllegalStateException(path + " is not in the manifest yet");
        checkReplayed();
    }

    /**
     * Appends a full vector to the log of a recent graph. It is durable after the next {@link #sync}.
     *
     * @return the position of the record, for {@link #read} and the {@link Reader}
     * @throws LogNotWritableException when the vector has to go into another log
     */
    public long append(long id, long token, Bytes key, VectorFloat<?> vector) throws IOException
    {
        if (entry.kind != Kind.RECENT)
            throw new IllegalStateException(path + " has stored vectors only");
        if (vector.length() != dimension)
            throw new IllegalArgumentException("A vector of dimension " + vector.length() + " cannot be in a log of dimension "
                                               + dimension);
        ByteBuffer bytes = ByteBuffer.allocate(dimension * Float.BYTES);
        for (int i = 0; i < dimension; i++)
            bytes.putFloat(vector.get(i));
        bytes.flip();
        return append(id, token, key, bytes, StoredVectors.isUnitLength(vector) ? IS_UNIT_LENGTH : 0);
    }

    /**
     * Appends a stored vector, as {@link #append(long, long, Bytes, VectorFloat)} does with a full one.
     *
     * @param stored from its position on, which does not change
     * @param isUnitLength whether the length of the full vector was 1, but for rounding
     */
    public long append(long id, long token, Bytes key, ByteBuffer stored, boolean isUnitLength) throws IOException
    {
        if (stored.remaining() != storedBytes)
            throw new IllegalArgumentException("A stored vector of " + stored.remaining() + " bytes cannot be in " + path
                                               + ", where they have " + storedBytes);
        return append(id, token, key, stored.duplicate(), isUnitLength ? IS_STORED | IS_UNIT_LENGTH : IS_STORED);
    }

    private synchronized long append(long id, long token, Bytes key, ByteBuffer vector, int flags) throws IOException
    {
        if (key.length() > SegmentKeys.MAX_KEY_BYTES)
            throw new IllegalArgumentException("A key of " + key.length() + " bytes cannot be in a log");
        checkUsable();
        if (listing() != Listing.LISTED)
            throw new LogNotWritableException(path + " takes no record any more: a restart may not find it", null);
        IOException failure = writeFailure != null ? writeFailure : syncFailure;
        if (failure != null)
            throw new LogNotWritableException(path + " is not written any more after a failure", failure);
        int vectorBytes = vector.remaining();
        int bytes = recordBytes(vectorBytes, key.length());
        if (buffer == null || buffer.capacity() < bytes)
            buffer = ByteBuffer.allocate(bytes);
        long position = written;
        buffer.clear();
        buffer.putShort((short) key.length()).put((byte) flags).putLong(id).putLong(token)
              .putInt(checksum(position, buffer.array(), 0, HEAD_CHECKED_BYTES));
        buffer.put(vector).put(key.array())
              .putInt(checksum(position, buffer.array(), HEAD_BYTES, vectorBytes + key.length()));
        buffer.flip();
        try
        {
            long to = position;
            while (buffer.hasRemaining())
                to += writes.write(buffer, to);
        }
        catch (IOException e)
        {
            writeFailure = e;
            throw e;
        }
        written = position + bytes;
        return position + HEAD_BYTES;
    }

    /**
     * Makes every record appended before the call durable, also after a failed write of a later one. Callers that come at
     * the same time share a sync. Nothing is left to do once the log is removed, and while a change is in doubt the
     * records are needed in case a restart finds the log.
     */
    public void sync() throws IOException
    {
        checkUsable();
        long wanted = written;
        if (synced >= wanted || listing() == Listing.REMOVED)
            return;
        synchronized (syncLock)
        {
            if (synced >= wanted)
                return;
            if (syncFailure != null)
                throw new IOException("The last records of " + path + " are not durable after a failure", syncFailure);
            long upTo = written;
            try
            {
                SyncUtil.force(writes, true);
            }
            catch (IOException e)
            {
                syncFailure = e;
                throw e;
            }
            synced = upTo;
        }
    }

    public Reader newReader()
    {
        checkOpen();
        return new Reader(reads, dimension, storedBytes);
    }

    /**
     * @param position that which {@link #append} returned, or a consumer got
     * @throws CorruptVectorFileException when the record does not match its checksums
     */
    public Record read(long position) throws IOException
    {
        checkOpen();
        long start = position - HEAD_BYTES;
        long end = written;
        if (start < VectorFileHeader.BYTES || end - start < leastRecordBytes)
            throw new IllegalArgumentException(path + " has no record at " + position);
        ByteBuffer head = readAt(start, HEAD_BYTES);
        Record record = isHead(head.array(), 0, start) ? readRecord(head, start, end) : null;
        if (record == null)
            throw new CorruptVectorFileException("The record at " + position + " of " + path
                                                 + " does not match its checksums");
        return record;
    }

    private static int recordBytes(int vectorBytes, int keyBytes)
    {
        return HEAD_BYTES + vectorBytes + keyBytes + Integer.BYTES;
    }

    private static int keyBytes(ByteBuffer head)
    {
        return head.getShort(0) & 0xFFFF;
    }

    private static boolean has(ByteBuffer head, int flag)
    {
        return (head.get(Short.BYTES) & flag) != 0;
    }

    /** @return the bytes of the record with the intact head */
    private int recordBytes(ByteBuffer head)
    {
        return recordBytes(has(head, IS_STORED) ? storedBytes : dimension * Float.BYTES, keyBytes(head));
    }

    private static VectorFloat<?> decode(ByteBuffer bytes, int dimension)
    {
        float[] values = new float[dimension];
        bytes.asFloatBuffer().get(values);
        return TYPES.createFloatVector(values);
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

    private ByteBuffer readAt(long position, int length) throws IOException
    {
        ByteBuffer bytes = ByteBuffer.allocate(length);
        try
        {
            reads.readFully(bytes, position);
        }
        catch (IOException e)
        {
            if (!isReplayed)
                fail(FileState.UNREADABLE, e);
            throw e;
        }
        bytes.flip();
        return bytes;
    }

    private boolean isHead(byte[] bytes, int offset, long position)
    {
        return ByteBuffer.wrap(bytes).getInt(offset + HEAD_CHECKED_BYTES)
               == checksum(position, bytes, offset, HEAD_CHECKED_BYTES);
    }

    /** @return the record with the intact head, {@code null} when its rest is not, or ends behind the end */
    @Nullable
    private Record readRecord(ByteBuffer head, long position, long end) throws IOException
    {
        int keyBytes = keyBytes(head);
        int bytes = recordBytes(head);
        if (bytes > end - position)
            return null;
        ByteBuffer body = readAt(position + HEAD_BYTES, bytes - HEAD_BYTES);
        int checked = body.capacity() - Integer.BYTES;
        if (body.getInt(checked) != checksum(position, body.array(), 0, checked))
            return null;
        byte[] key = new byte[keyBytes];
        body.position(checked - keyBytes);
        body.get(key);
        body.position(0).limit(checked - keyBytes);
        boolean isStored = has(head, IS_STORED);
        return new Record(head.getLong(ID), head.getLong(ID + Long.BYTES), Bytes.wrap(key),
                          isStored ? null : decode(body, dimension), isStored ? body.slice() : null,
                          has(head, IS_UNIT_LENGTH));
    }

    /** @return the position of the next intact record, -1 when there is none */
    private long findRecord(long position, long end) throws IOException
    {
        long nextReport = position + SEARCH_REPORT_BYTES;
        while (end - position >= leastRecordBytes)
        {
            if (position >= nextReport)
            {
                logger.info("No intact record of {} up to {} of {} bytes", path, position, end);
                nextReport += SEARCH_REPORT_BYTES;
            }
            ByteBuffer buffer = readAt(position, (int) Math.min(SEARCH_BUFFER_BYTES, end - position));
            byte[] bytes = buffer.array();
            int last = bytes.length - HEAD_BYTES;
            int window = 0;
            int start = 0;
            for (int i = 0; i <= last; i++)
            {
                // as isHead, without reading all the bytes of the head at each position
                long at = position + i;
                int low = (int) at & 0xFF;
                if (i == 0 || low == 0)
                    start = checksum(at - low, ZEROS, 0, HEAD_CHECKED_BYTES);
                window = i == 0 ? SlidingChecksum.of(bytes, 0) : SlidingChecksum.slide(window, bytes, i);
                if ((start ^ SlidingChecksum.before(low) ^ window) == buffer.getInt(i + HEAD_CHECKED_BYTES)
                    && readRecord(ByteBuffer.wrap(bytes, i, HEAD_BYTES).slice(), at, end) != null)
                    return at;
            }
            position += last + 1;
        }
        return -1;
    }

    /**
     * Gives the intact records up to a length to the consumer, and changes nothing. Others can append meanwhile.
     *
     * @param end a {@link #length} that the log had: what a {@link VectorStoreFiles.Change} that removes the log is told
     */
    public Scan scan(long end, Consumer consumer) throws IOException
    {
        checkOpen();
        if (end < VectorFileHeader.BYTES || end > length())
            throw new IllegalArgumentException(path + " has " + written + " bytes, not " + end);
        return scanTo(end, consumer);
    }

    private Scan scanTo(long end, Consumer consumer) throws IOException
    {
        long position = VectorFileHeader.BYTES;
        long records = 0;
        long goodEnd = position;
        long damaged = 0;
        long damagedBytes = 0;
        long damagedBeforeEnd = 0;
        long damagedBytesBeforeEnd = 0;
        while (end - position >= leastRecordBytes)
        {
            ByteBuffer head = readAt(position, HEAD_BYTES);
            if (!isHead(head.array(), 0, position))
            {
                long next = findRecord(position + leastRecordBytes, end);
                if (next < 0)
                    break;
                damagedBytes += next - position;
                position = next;
                continue;
            }
            int bytes = recordBytes(head);
            if (bytes > end - position)
                break;
            Record record = readRecord(head, position, end);
            if (record == null)
            {
                damaged++;
                damagedBytes += bytes;
            }
            else
            {
                consumer.accept(record, position + HEAD_BYTES);
                records++;
                goodEnd = position + bytes;
                damagedBeforeEnd = damaged;
                damagedBytesBeforeEnd = damagedBytes;
            }
            position += bytes;
        }
        return new Scan(records, damagedBeforeEnd, damagedBytesBeforeEnd, end - goodEnd, damaged - damagedBeforeEnd);
    }

    /**
     * Gives the intact records to the consumer, and cuts what comes after the last one: a write that a crash interrupted.
     * Then the log can be written again. When the file cannot be read the state is {@link FileState#UNREADABLE}, and the
     * replay starts again after {@link VectorStoreFiles#retryUnreadable}. When the file cannot be synced the consumer has
     * every record, and the log takes no more.
     *
     * @param consumer can wait for changes of the store, but for those that remove this log
     */
    public Scan replay(Consumer consumer) throws IOException
    {
        synchronized (this)
        {
            checkOpen();
            ReadFile.checkNotInterrupted();
            if (isReplayed || isBeingReplayed || state() != FileState.READY)
                throw new IllegalStateException(path + " is in use, or is " + state());
            isBeingReplayed = true;
        }
        try
        {
            long length = reads.size();
            Scan scan = scanTo(length, consumer);
            if (scan.damagedRecords > 0 || scan.damagedBytes > 0 || scan.damagedTailRecords > 0)
                logger.warn("{} has {} intact records. Before the last of them {} bytes are damaged, and {} damaged records are"
                            + " cut behind it", path, scan.records, scan.damagedBytes, scan.damagedTailRecords);
            cut(length - scan.tailBytes, scan.tailBytes > 0);
            return scan;
        }
        finally
        {
            synchronized (this)
            {
                isBeingReplayed = false;
            }
        }
    }

    private synchronized void cut(long end, boolean hasTail) throws IOException
    {
        written = end;
        try
        {
            if (hasTail)
                writes.truncate(end);
            // the process that wrote the records may have ended before their sync
            SyncUtil.force(writes, true);
            synced = end;
        }
        catch (IOException e)
        {
            syncFailure = e;
            throw e;
        }
        finally
        {
            isReplayed = true;
        }
    }

    @Override
    List<Path> paths()
    {
        return List.of(path);
    }

    @Override
    void closeFiles()
    {
        close(writes);
        writes = null;
        close(reads);
        reads = null;
    }
}
