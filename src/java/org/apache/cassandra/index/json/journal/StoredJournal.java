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
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.schema.TableId;

/**
 * What the files of a journal hold when the node starts: the state of the copy with the highest boot counter, and of
 * those with the same one, the highest last sequence. A copy that missed a start may have a higher sequence, and is
 * stale. Reading changes no file.
 * <p>
 * A copy is read from its newest file. When only the checkpoint of that file is damaged, the state comes from the file
 * before it, if its records reach the sequence of that checkpoint without a hole, and goes on with those of the newest.
 * A copy damaged otherwise is not used, nor is that of another table or index.
 */
public final class StoredJournal
{
    public enum Status
    {
        /** One copy at least can be read. */
        FOUND,
        /** There is no copy, or none that can be used. */
        LOST,
        /** A copy has a format that this release does not read: its files are left as they are. */
        UNSUPPORTED_FORMAT
    }

    /** The files of a copy: {@code <n>.log}, or {@code <n>.a.log} and {@code <n>.b.log} for two in one directory. */
    private static final Pattern FILE = Pattern.compile("(\\d{1,18})((?:\\.[ab])?" +
                                                        Pattern.quote(JournalCopy.FILE_SUFFIX) + ')');

    private final Status status;
    private final String message;
    @Nullable
    private final JournalState state;
    private final int bootCounter;
    private final int highestBootCounter;
    private final long highestFileNumber;
    private final List<Path> unusedFiles;

    private StoredJournal(Reading reading)
    {
        this.status = reading.unsupported != null ? Status.UNSUPPORTED_FORMAT
                                                  : reading.best != null ? Status.FOUND : Status.LOST;
        this.message = reading.unsupported != null ? reading.unsupported
                                                   : reading.problems.isEmpty() ? "No journal file was found"
                                                                                : String.join("; ", reading.problems);
        Copy chosen = status == Status.FOUND ? reading.best : null;
        this.state = chosen == null ? null : chosen.state;
        this.bootCounter = chosen == null ? 0 : chosen.bootCounter;
        this.highestBootCounter = reading.highestBootCounter;
        this.highestFileNumber = reading.highestFileNumber;
        List<Path> unused = new ArrayList<>();
        for (Copy copy : reading.copies)
        {
            if (chosen != null && copy != chosen)
                unused.addAll(copy.files.values());
        }
        this.unusedFiles = List.copyOf(unused);
    }

    /**
     * Reads the journal of an index.
     *
     * @param table the id of the table
     * @param nonce the creation nonce of the document index in the schema
     * @param definitionHash that of its options in the schema, see {@link JournalHeader#definitionHash}
     * @param directories the directory of the journal in every data directory of the table; one may not exist
     */
    public static StoredJournal read(TableId table, String nonce, String definitionHash, Collection<Path> directories,
                                     IPartitioner partitioner)
    {
        Reading reading = new Reading(table, nonce, definitionHash, partitioner);
        for (Path directory : directories)
            reading.list(directory);
        for (Copy copy : reading.copies)
            reading.read(copy);
        return new StoredJournal(reading);
    }

    public Status status()
    {
        return status;
    }

    /**
     * @return for the log: why the journal cannot be used, or what is wrong with the copies that were not chosen
     */
    public String message()
    {
        return message;
    }

    /**
     * @return the state of the copy chosen, whose open transactions are not resolved
     * @throws IllegalStateException when no copy was
     */
    public JournalState state()
    {
        if (state == null)
            throw new IllegalStateException("No journal was read: " + message);
        return state;
    }

    /**
     * @return whether the commit of a shard was made with a later journal than this one, which is then a stale copy:
     * the one that the commit knew is gone
     * @param bootCounter that of the node when the commit was made
     * @param sequence the last one that was durable then
     */
    public boolean isBefore(long bootCounter, long sequence)
    {
        return this.bootCounter < bootCounter
               || (this.bootCounter == bootCounter && state().lastSequence() < sequence);
    }

    /**
     * @return the highest boot counter in the headers that could be read, 0 when there is none: a new one is above it
     */
    public int highestBootCounter()
    {
        return highestBootCounter;
    }

    /**
     * @return the highest number of a file of any copy, 0 when there is none: a new file has one above it, as a stale
     * copy would otherwise pass for the newest at the next start
     */
    public long highestFileNumber()
    {
        return highestFileNumber;
    }

    /**
     * @return the files of the copies that were not chosen, none when no copy was: to delete once a new file is durable
     * on every copy
     */
    public List<Path> unusedFiles()
    {
        return unusedFiles;
    }

    /** The files of a copy by number, and what was read from them. */
    private static final class Copy
    {
        final TreeMap<Long, Path> files = new TreeMap<>();
        JournalState state;
        int bootCounter;

        boolean isAfter(@Nullable Copy other)
        {
            if (other == null || bootCounter != other.bootCounter)
                return other == null || bootCounter > other.bootCounter;
            return state.lastSequence() > other.state.lastSequence();
        }
    }

    private static final class Reading
    {
        private final TableId table;
        private final String nonce;
        private final String definitionHash;
        private final IPartitioner partitioner;
        final List<Copy> copies = new ArrayList<>();
        final List<String> problems = new ArrayList<>();
        @Nullable
        Copy best;
        /** Set by a file whose format cannot be read. */
        @Nullable
        String unsupported;
        int highestBootCounter;
        long highestFileNumber;

        Reading(TableId table, String nonce, String definitionHash, IPartitioner partitioner)
        {
            this.table = table;
            this.nonce = nonce;
            this.definitionHash = definitionHash;
            this.partitioner = partitioner;
        }

        void list(Path directory)
        {
            Map<String, Copy> found = new TreeMap<>();
            try (DirectoryStream<Path> files = Files.newDirectoryStream(directory))
            {
                for (Path file : files)
                {
                    Matcher matcher = FILE.matcher(file.getFileName().toString());
                    if (!matcher.matches())
                        continue;
                    long number = Long.parseLong(matcher.group(1));
                    found.computeIfAbsent(matcher.group(2), suffix -> new Copy()).files.put(number, file);
                    highestFileNumber = Math.max(highestFileNumber, number);
                }
            }
            catch (NoSuchFileException | NotDirectoryException e)
            {
                return;
            }
            catch (IOException | DirectoryIteratorException e)
            {
                // its copies may lack their newest file
                problems.add(directory + " cannot be listed: " + e);
                return;
            }
            copies.addAll(found.values());
        }

        void read(Copy copy)
        {
            Path file = copy.files.lastEntry().getValue();
            try
            {
                readNewest(copy);
                if (copy.state != null && copy.isAfter(best))
                    best = copy;
            }
            catch (IOException e)
            {
                copy.state = null;
                problems.add(file + " cannot be read: " + e);
            }
            catch (UnusableException e)
            {
                copy.state = null;
                problems.add(file + ": " + e.getMessage());
            }
        }

        private void readNewest(Copy copy) throws IOException, UnusableException
        {
            Map.Entry<Long, Path> newest = copy.files.lastEntry();
            Replay replay = new Replay(null, 0);
            JournalFileReader.Result result = readFile(newest, replay);
            if (result.status() == JournalFileReader.Status.UNSUPPORTED_FORMAT)
            {
                unsupported = newest.getValue() + ": " + result.message();
                return;
            }
            JournalHeader header = check(newest, result);
            if (result.isCheckpointDamaged())
            {
                problems.add(newest.getValue() + ": " + result.message());
                replay = new Replay(readPrevious(copy, newest.getKey(), header), header.checkpointSequence());
                check(newest, readFile(newest, replay));
            }
            copy.state = replay.state();
            copy.bootCounter = header.bootCounter();
            // a switch in the file is taken as durable: nothing undoes it any more
            copy.state.durable(copy.state.lastSequence());
        }

        /**
         * @return the state at the end of the file before the newest one, which must be that of the lost checkpoint
         */
        private JournalState readPrevious(Copy copy, long newest, JournalHeader lost)
        throws IOException, UnusableException
        {
            Map.Entry<Long, Path> previous = copy.files.lowerEntry(newest);
            if (previous == null)
                throw new UnusableException("Its checkpoint is damaged, and there is no file before it");
            Replay replay = new Replay(null, 0);
            JournalFileReader.Result result = readFile(previous, replay);
            JournalHeader header = check(previous, result);
            if (result.isCheckpointDamaged())
                throw new UnusableException("Its checkpoint and that of " + previous.getValue() + " are damaged");
            JournalState state = replay.state();
            // the sequences of two boots may meet by chance: those of a stale file
            if (header.bootCounter() != lost.bootCounter() || state.lastSequence() != lost.checkpointSequence())
                throw new UnusableException("Its checkpoint at " + lost.checkpointSequence() + " of boot "
                                            + lost.bootCounter() + " is damaged, and " + previous.getValue()
                                            + " ends at " + state.lastSequence() + " of boot "
                                            + header.bootCounter());
            return state;
        }

        private JournalFileReader.Result readFile(Map.Entry<Long, Path> file, Replay replay)
        throws IOException, UnusableException
        {
            JournalFileReader.Result result;
            try (FileChannel channel = FileChannel.open(file.getValue(), StandardOpenOption.READ))
            {
                result = JournalFileReader.read(channel, partitioner, replay);
            }
            if (replay.failure != null)
                throw new UnusableException("Its records do not follow each other: " + replay.failure);
            return result;
        }

        /**
         * @return the header of a file whose records hold and that belongs to the index
         */
        private JournalHeader check(Map.Entry<Long, Path> file, JournalFileReader.Result result)
        throws UnusableException
        {
            JournalHeader header = result.header();
            if (header != null)
                highestBootCounter = Math.max(highestBootCounter, header.bootCounter());
            if (result.status() != JournalFileReader.Status.COMPLETE
                && result.status() != JournalFileReader.Status.TORN_TAIL)
                throw new UnusableException(result.message());
            if (!header.tableId().equals(table) || !header.nonce().equals(nonce))
                throw new UnusableException("It belongs to another index: " + header);
            if (!header.definitionHash().equals(definitionHash))
                throw new UnusableException("The definition of the index has changed: " + header);
            if (header.fileNumber() != file.getKey())
                throw new UnusableException("It was renamed: " + header);
            return header;
        }
    }

    /**
     * Applies the records of a file to the state of its checkpoint, or those above a sequence to a given state. The
     * reader is not told of a failure, after which nothing more is applied.
     */
    private static final class Replay implements Consumer<JournalEntry>
    {
        private final Checkpoint.Assembler checkpoint = new Checkpoint.Assembler();
        private final long after;
        @Nullable
        private JournalState state;
        @Nullable
        RuntimeException failure;

        Replay(@Nullable JournalState state, long after)
        {
            this.state = state;
            this.after = after;
        }

        @Override
        public void accept(JournalEntry entry)
        {
            if (failure != null || entry.sequence() <= after)
                return;
            try
            {
                if (state != null)
                {
                    state.apply(entry);
                }
                else if (checkpoint.add(entry.record()) && checkpoint.checkpoint() != null)
                {
                    state = new JournalState(checkpoint.checkpoint(), entry.sequence());
                }
            }
            catch (RuntimeException e)
            {
                failure = e;
            }
        }

        JournalState state()
        {
            if (state == null)
                throw new IllegalStateException("The file has no checkpoint that can be read");
            return state;
        }
    }

    /** A copy cannot be used, with the reason. */
    private static final class UnusableException extends Exception
    {
        UnusableException(String message)
        {
            super(message);
        }
    }
}
