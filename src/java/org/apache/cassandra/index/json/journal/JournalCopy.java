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

package org.apache.cassandra.index.json.journal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.SyncUtil;

/**
 * One copy of the journal of a table: its files in one directory, written by the {@link JournalDisk} of that
 * directory. The journal hands it its records under the lock of its state; the thread writes them, syncs them and
 * tells the journal what is synced.
 * <p>
 * A file is never written again after a failed write or sync: the copy writes a new file, which starts with a
 * checkpoint of the state in memory. When the new file cannot be written either, even once its spare file is deleted,
 * the directory has failed and the journal drops the copy.
 */
final class JournalCopy
{
    private static final Logger logger = LoggerFactory.getLogger(JournalCopy.class);

    static final String FILE_SUFFIX = ".log";
    static final String TEMPORARY_SUFFIX = ".tmp";
    static final String SPARE = "spare";
    private static final int SPARE_CHUNK_BYTES = 1 << 20;

    /** A record handed to the copy, with the parts it is written in. */
    static final class Queued
    {
        final JournalEntry entry;
        /** The parts of a transaction written in several, else {@code null}. */
        @Nullable
        final List<JournalRecord.TransactionRecord> parts;
        final Journal.RecordClass recordClass;
        /** Whether it does not fit in a frame: the checkpoint of the next file holds the change, in items that fit. */
        final boolean isTooLarge;
        final long handedNanos;

        Queued(JournalEntry entry, @Nullable List<JournalRecord.TransactionRecord> parts,
               Journal.RecordClass recordClass, boolean isTooLarge, long handedNanos)
        {
            this.entry = entry;
            this.parts = parts != null && parts.size() > 1 ? parts : null;
            this.recordClass = recordClass;
            this.isTooLarge = isTooLarge;
            this.handedNanos = handedNanos;
        }

        long lastSequence()
        {
            return entry.sequence();
        }
    }

    private final Journal journal;
    final JournalDisk disk;
    final Path directory;
    /** {@code a} or {@code b} for the two copies in a single data directory, else empty. */
    final String name;
    private final Pattern fileName;

    // guarded by this
    private final ArrayDeque<Queued> queue = new ArrayDeque<>();
    /** The records handed that are neither lazy nor synced, oldest first: the timeout of the copy counts from them. */
    private final ArrayDeque<Queued> unsynced = new ArrayDeque<>();
    private boolean isNewFileRequired;
    /** Whether the copy has no file to go on with, nor the checkpoint of the next one. */
    private boolean isCheckpointNeeded = true;
    private int tooLargeQueued;
    /** The sequence up to which a sync is asked for, of the lazy records too. */
    private long syncRequested = -1;
    /** The sequence of the last record handed. */
    private long lastHanded = -1;

    // the thread of the disk only
    @Nullable
    private FileChannel channel;
    @Nullable
    private JournalFormat format;
    private volatile long fileNumber = -1;
    private long position;
    private long checkpointBytes;
    /** The sequence of the last record in the file, or of its checkpoint. */
    private long written = -1;
    private boolean isSyncWanted;
    private boolean isNewFileWanted = true;
    private boolean isAfterFailure;
    private boolean isFormatChanged;
    private boolean isDirectoryCreated;
    private boolean isSpareWanted;

    private volatile long synced = -1;
    /**
     * Whether the last file of the copy is good up to {@link #synced}: also while a new one replaces it, not after a
     * failed write or sync until the new one is written.
     */
    private volatile boolean isReady;
    private volatile boolean isDropped;
    /** When the copy was last free to write its checkpoint, after a switch that waited. */
    private volatile long freeSince;

    JournalCopy(Journal journal, JournalDisk disk, Path directory, String name)
    {
        this.journal = journal;
        this.disk = disk;
        this.directory = directory;
        this.name = name;
        this.freeSince = disk.now();
        this.fileName = Pattern.compile("(\\d{1,18})" + Pattern.quote(suffix())
                                        + '(' + Pattern.quote(TEMPORARY_SUFFIX) + ")?");
    }

    private String suffix()
    {
        return (name.isEmpty() ? "" : '.' + name) + FILE_SUFFIX;
    }

    /**
     * @return the name of a file of this copy
     */
    String fileName(long number)
    {
        return number + suffix();
    }

    /** @return what names the copy among those of the journal */
    Path key()
    {
        return name.isEmpty() ? directory : directory.resolve(name);
    }

    /**
     * @return the file that the copy writes, once it is ready
     */
    @VisibleForTesting
    Path file()
    {
        return directory.resolve(fileName(fileNumber));
    }

    @VisibleForTesting
    long fileNumber()
    {
        return fileNumber;
    }

    private Path spare()
    {
        return directory.resolve(name.isEmpty() ? SPARE : SPARE + '.' + name);
    }

    long synced()
    {
        return synced;
    }

    boolean isReady()
    {
        return isReady && !isDropped;
    }

    boolean isDropped()
    {
        return isDropped;
    }

    /**
     * Called under the lock of the journal's state, in the order of the sequences.
     */
    void enqueue(Queued queued)
    {
        synchronized (this)
        {
            if (isDropped)
                return;
            queue.add(queued);
            lastHanded = queued.lastSequence();
            if (queued.isTooLarge)
                tooLargeQueued++;
            if (queued.recordClass != Journal.RecordClass.LAZY)
                unsynced.add(queued);
        }
        disk.schedule(this);
    }

    /**
     * Called under the lock of the journal's state when a checkpoint at this sequence is taken for the copy: the
     * records it holds are not written again.
     */
    synchronized void covered(long sequence)
    {
        isCheckpointNeeded = false;
        isNewFileRequired = false;
        while (!queue.isEmpty() && queue.peek().lastSequence() <= sequence)
        {
            if (queue.poll().isTooLarge)
                tooLargeQueued--;
        }
    }

    /**
     * @return whether the copy can write no record before a checkpoint, which it has not taken yet
     */
    synchronized boolean isCheckpointNeeded()
    {
        return isCheckpointNeeded;
    }

    /**
     * @return whether a checkpoint comes before a record handed now
     */
    synchronized boolean isCheckpointComing()
    {
        return isCheckpointNeeded || tooLargeQueued > 0;
    }

    /**
     * @return whether the copy has not synced a record in the time since it was handed, nor since no switch holds the
     * checkpoint of the copy
     */
    synchronized boolean isLate(long now, long timeoutNanos)
    {
        Queued oldest = unsynced.peek();
        return oldest != null && now - oldest.handedNanos > timeoutNanos && now - freeSince > timeoutNanos;
    }

    /** No switch holds the checkpoint of the copy any more. */
    void freed(long now)
    {
        freeSince = now;
        wakeUp();
    }

    private synchronized void forgetSynced(long sequence)
    {
        while (!unsynced.isEmpty() && unsynced.peek().lastSequence() <= sequence)
            unsynced.poll();
    }

    /**
     * The journal no longer uses the copy; its thread closes the file when it next runs it, or when it returns, and
     * tells the journal. The records still queued are not written.
     */
    void drop()
    {
        isDropped = true;
        synchronized (this)
        {
            queue.clear();
            unsynced.clear();
        }
        disk.schedule(this);
    }

    /** Asks the thread to run the copy: to write a file that waited for a switch, or to rotate. */
    void wakeUp()
    {
        disk.schedule(this);
    }

    /**
     * Asks for a sync of the records up to this one, the lazy ones too. Called under the lock of the journal's state.
     */
    void requestSync(long sequence)
    {
        synchronized (this)
        {
            syncRequested = Math.max(syncRequested, sequence);
        }
        disk.schedule(this);
    }

    /** The request stays until it is met: its records may still be in the queue. */
    private synchronized boolean isSyncRequested()
    {
        return syncRequested > synced;
    }

    private synchronized long lastHanded()
    {
        return lastHanded;
    }

    /**
     * The file holds a switch that is undone: it is not written again, a new file replaces it. Called under the lock
     * of the journal's state.
     */
    void requireNewFile()
    {
        synchronized (this)
        {
            isNewFileRequired = true;
            isCheckpointNeeded = true;
        }
        disk.schedule(this);
    }

    private synchronized boolean takeNewFileRequired()
    {
        boolean isRequired = isNewFileRequired;
        isNewFileRequired = false;
        return isRequired;
    }

    /**
     * @param last the last record to write now
     * @return the next record to write, or {@code null} when there is none or a new file is required first; one that is
     * too large stays in the queue until a checkpoint covers it
     */
    @Nullable
    private synchronized Queued poll(long last)
    {
        // a second line of defence: the records up to the last were handed before the undo that requires a file
        if (isNewFileRequired)
            return null;
        Queued next = queue.peek();
        if (next != null && next.lastSequence() > last)
            return null;
        return next == null || next.isTooLarge ? next : queue.poll();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the thread of the disk

    /**
     * Writes the records handed before the call; those that come meanwhile have scheduled the copy again, so that a
     * steady flow delays neither the sync nor the other copies of the disk.
     */
    void write()
    {
        long last = lastHanded();
        while (!isDropped)
        {
            if (takeNewFileRequired())
            {
                close();
                isNewFileWanted = true;
            }
            if ((isNewFileWanted || channel == null) && !newFile())
                return;
            Queued queued = poll(last);
            if (queued == null)
            {
                if (isNewFileRequired())
                    continue;
                return;
            }
            if (queued.lastSequence() <= written)
                continue;
            if (queued.isTooLarge)
            {
                // the file is synced first, so that the switches it holds can become durable
                syncAll();
                // a sync that failed has written a new file, whose checkpoint holds the record
                if (queued.lastSequence() > written)
                    replaceFile();
                continue;
            }
            try
            {
                writeFrames(queued);
            }
            catch (IOException e)
            {
                abandon(e);
            }
        }
        closed();
    }

    /**
     * Replaces a file that is too large, once the records handed are in it and synced: it may have to stand for the new
     * one, when that is damaged. Does nothing while a switch waits.
     */
    private void rotate()
    {
        if (journal.isSwitchWaiting())
            return;
        syncAll();
        // a sync that failed has written the new file
        if (isRotationWanted())
            newFile();
    }

    /** Syncs what is written, the lazy records too. */
    private void syncAll()
    {
        isSyncWanted |= written > synced;
        sync();
    }

    private synchronized boolean isNewFileRequired()
    {
        return isNewFileRequired;
    }

    private boolean isRotationWanted()
    {
        return channel != null && (isFormatChanged || journal.isRotationDue(position, checkpointBytes));
    }

    private void writeFrames(Queued queued) throws IOException
    {
        List<ByteBuffer> frames = new ArrayList<>();
        long durable = journal.durableSequence();
        if (queued.parts == null)
        {
            JournalEntry entry = queued.entry;
            frames.add(format.frame(new JournalEntry(entry.sequence(), Math.min(durable, entry.sequence() - 1),
                                                     entry.wallClock(), entry.record())));
        }
        else
        {
            // the parts take consecutive sequences up to that of the transaction, back to back in this file
            long first = queued.lastSequence() - queued.parts.size() + 1;
            for (int i = 0; i < queued.parts.size(); i++)
            {
                long sequence = first + i;
                frames.add(format.frame(new JournalEntry(sequence, Math.min(durable, sequence - 1),
                                                         queued.entry.wallClock(), queued.parts.get(i))));
            }
        }
        for (ByteBuffer frame : frames)
            position += writeFully(channel, frame);
        written = queued.lastSequence();
        if (queued.recordClass != Journal.RecordClass.LAZY)
            isSyncWanted = true;
        if (queued.entry.record() instanceof JournalRecord.SettingsChange)
        {
            // a file has one format written: the next one starts once the change is durable
            FormatVersion next = ((JournalRecord.SettingsChange) queued.entry.record()).settings().formatWritten();
            isFormatChanged |= !next.equals(format.header().format());
        }
    }

    void sync()
    {
        if (isDropped || channel == null)
            return;
        if (isSyncRequested())
            isSyncWanted |= written > synced;
        if (!isSyncWanted)
            return;
        try
        {
            SyncUtil.force(channel, true);
            isSyncWanted = false;
            synced = written;
        }
        catch (IOException e)
        {
            // the kernel may have dropped the pages: the file is not trusted again
            abandon(e);
            newFile();
            return;
        }
        forgetSynced(synced);
        journal.synced(this);
    }

    void afterBatch()
    {
        if (isDropped)
        {
            closed();
            return;
        }
        if (isRotationWanted())
            rotate();
        if (isSpareWanted)
        {
            isSpareWanted = false;
            createSpare();
        }
    }

    /**
     * The thread failed in a way that no I/O error explains.
     */
    void failed(Throwable cause)
    {
        isReady = false;
        // first: no switch waits for this copy, whatever fails below
        synchronized (this)
        {
            isCheckpointNeeded = true;
        }
        close();
        if (isDropped)
            closed();
        else
            journal.copyFailed(this, cause);
    }

    /**
     * Closes the file after a failed write or sync: it is never written again, nor counted.
     */
    private void abandon(Throwable cause)
    {
        logger.warn("The journal file {} of {} failed, a new file replaces it", fileName(fileNumber), journal, cause);
        isAfterFailure = true;
        isReady = false;
        replaceFile();
    }

    /**
     * Closes the file: a new one comes before the next record.
     */
    private void replaceFile()
    {
        close();
        isNewFileWanted = true;
        synchronized (this)
        {
            isCheckpointNeeded = true;
        }
        journal.fileLost();
    }

    /** The copy is dropped: its thread touches the directory no more. */
    private void closed()
    {
        close();
        journal.closed(this);
    }

    private void close()
    {
        if (channel == null)
            return;
        try
        {
            channel.close();
        }
        catch (IOException e)
        {
            logger.debug("Closing a journal file of {} failed", journal, e);
        }
        channel = null;
        format = null;
    }

    /**
     * Writes a new file that starts with a checkpoint of the state in memory, and goes on there. When it cannot be
     * written, even once the spare file is deleted, the directory has failed.
     *
     * @return whether the copy has a file to write to: the previous one when the rotation waits for a switch
     */
    private boolean newFile()
    {
        Journal.Snapshot snapshot = journal.snapshot(this);
        if (snapshot == null)
        {
            // a switch waits, or the journal is closed: a rotation waits, a new file is written once it is resolved
            return channel != null && !isNewFileWanted;
        }
        try
        {
            if (!writeFile(snapshot))
                return false;
        }
        catch (IOException | RuntimeException first)
        {
            if (!deleteSpare())
            {
                lost(first);
                return false;
            }
            try
            {
                if (!writeFile(snapshot))
                    return false;
            }
            catch (IOException | RuntimeException second)
            {
                second.addSuppressed(first);
                lost(second);
                return false;
            }
        }
        isNewFileWanted = false;
        isSyncWanted = false;
        isFormatChanged = false;
        synced = written;
        isReady = true;
        forgetSynced(synced);
        if (isAfterFailure)
            logger.info("The journal of {} goes on in {}", journal, file());
        isAfterFailure = false;
        isSpareWanted = true;
        journal.synced(this);
        return true;
    }

    private void lost(Throwable cause)
    {
        isReady = false;
        close();
        isNewFileWanted = true;
        journal.copyFailed(this, cause);
    }

    /**
     * @return false when the copy is dropped meanwhile: the files of the index may be deleted, and none is created
     */
    private boolean writeFile(Journal.Snapshot snapshot) throws IOException
    {
        close();
        if (isDropped)
            return false;
        if (!isDirectoryCreated)
        {
            createDirectories(directory, disk.directory());
            isDirectoryCreated = true;
        }
        long number = snapshot.fileNumber;
        Path target = directory.resolve(fileName(number));
        Path temporary = directory.resolve(fileName(number) + TEMPORARY_SUFFIX);
        JournalFormat newFormat = new JournalFormat(snapshot.header());
        long length;
        try (FileChannel file = FileChannel.open(temporary, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                                                 StandardOpenOption.TRUNCATE_EXISTING))
        {
            long[] bytes = { writeFully(file, newFormat.headerBytes()) };
            try
            {
                newFormat.checkpoint(snapshot.sequence, Math.min(snapshot.durable, snapshot.sequence - 1),
                                     snapshot.wallClock, snapshot.checkpoint, frame -> {
                    try
                    {
                        bytes[0] += writeFully(file, frame);
                    }
                    catch (IOException e)
                    {
                        throw new UncheckedIOException(e);
                    }
                });
            }
            catch (UncheckedIOException e)
            {
                throw e.getCause();
            }
            for (JournalEntry abort : snapshot.aborts)
                bytes[0] += writeFully(file, newFormat.frame(abort));
            SyncUtil.force(file, true);
            length = bytes[0];
        }
        if (isDropped)
        {
            Files.deleteIfExists(temporary);
            return false;
        }
        Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE);
        syncDirectory(directory);
        channel = FileChannel.open(target, StandardOpenOption.WRITE);
        channel.position(length);
        format = newFormat;
        fileNumber = number;
        position = length;
        checkpointBytes = length;
        written = snapshot.lastSequence();
        deleteOlderFiles();
        return true;
    }

    /**
     * A new directory is durable once its parent is synced: every parent is, up to the data directory, whoever created
     * them and whatever failed before.
     */
    private static void createDirectories(Path directory, Path dataDirectory) throws IOException
    {
        Files.createDirectories(directory);
        for (Path path = directory; !path.equals(dataDirectory); path = path.getParent())
            syncDirectory(path.getParent());
    }

    /**
     * A new name in the directory is durable only once it is synced, so a failure is that of the file, also when the
     * directory cannot be opened.
     */
    private static void syncDirectory(Path directory) throws IOException
    {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ))
        {
            SyncUtil.force(channel, true);
        }
    }

    /**
     * Deletes the files of this copy older than the previous one, which is kept, and what is left of files that were
     * never complete.
     */
    private void deleteOlderFiles()
    {
        List<Path> old = new ArrayList<>();
        Path previous = null;
        long previousNumber = -1;
        try
        {
            try (DirectoryStream<Path> files = Files.newDirectoryStream(directory))
            {
                for (Path file : files)
                {
                    Matcher matcher = fileName.matcher(file.getFileName().toString());
                    if (!matcher.matches())
                        continue;
                    long number = Long.parseLong(matcher.group(1));
                    if (matcher.group(2) != null)
                    {
                        old.add(file);
                    }
                    else if (number < fileNumber)
                    {
                        if (number > previousNumber)
                        {
                            if (previous != null)
                                old.add(previous);
                            previous = file;
                            previousNumber = number;
                        }
                        else
                        {
                            old.add(file);
                        }
                    }
                }
            }
            for (Path file : old)
                Files.deleteIfExists(file);
            if (!old.isEmpty())
                syncDirectory(directory);
        }
        catch (IOException | RuntimeException e)
        {
            logger.warn("Deleting the old journal files of {} in {} failed", journal, directory, e);
        }
    }

    /**
     * @return whether a spare file was there and is deleted, to leave room on a full disk
     */
    private boolean deleteSpare()
    {
        try
        {
            if (!Files.deleteIfExists(spare()))
                return false;
            syncDirectory(directory);
            logger.warn("The spare journal file of {} in {} is deleted to leave room for a new file", journal,
                        directory);
            return true;
        }
        catch (IOException | RuntimeException e)
        {
            logger.warn("Deleting the spare journal file of {} in {} failed", journal, directory, e);
            return false;
        }
    }

    /**
     * Keeps a spare file of the size of a journal file, deleted first when the disk is full.
     */
    private void createSpare()
    {
        Path spare = spare();
        if (Files.exists(spare))
            return;
        Path temporary = directory.resolve(spare.getFileName() + TEMPORARY_SUFFIX);
        try
        {
            try (FileChannel file = FileChannel.open(temporary, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                                                     StandardOpenOption.TRUNCATE_EXISTING))
            {
                ByteBuffer zeros = ByteBuffer.allocate((int) Math.min(SPARE_CHUNK_BYTES, journal.fileSize()));
                for (long left = journal.fileSize(); left > 0; left -= zeros.capacity())
                {
                    ByteBuffer chunk = zeros.duplicate();
                    chunk.limit((int) Math.min(left, chunk.capacity()));
                    writeFully(file, chunk);
                    disk.progressed();
                }
                SyncUtil.force(file, true);
            }
            Files.move(temporary, spare, StandardCopyOption.ATOMIC_MOVE);
            syncDirectory(directory);
        }
        catch (IOException | RuntimeException e)
        {
            logger.warn("The spare journal file of {} in {} cannot be written", journal, directory, e);
            try
            {
                Files.deleteIfExists(temporary);
            }
            catch (IOException | RuntimeException suppressed)
            {
                e.addSuppressed(suppressed);
            }
        }
    }

    private static int writeFully(FileChannel file, ByteBuffer bytes) throws IOException
    {
        int length = bytes.remaining();
        ByteBuffer left = bytes.duplicate();
        while (left.hasRemaining())
            file.write(left);
        return length;
    }

    @Override
    public String toString()
    {
        return "JournalCopy{" + directory + (name.isEmpty() ? "" : ", " + name) + '}';
    }
}
