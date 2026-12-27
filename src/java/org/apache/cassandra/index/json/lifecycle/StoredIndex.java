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

package org.apache.cassandra.index.json.lifecycle;

import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.SSTableIdentity;
import org.apache.cassandra.index.json.journal.Shard;
import org.apache.cassandra.index.json.journal.StoredJournal;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.shard.UnsupportedShardFormatException;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;

/**
 * What an earlier start of the node left of an index: its journal, resolved by the sstables that the table has now, and
 * its shards at their last commit. Reading changes no file.
 * <p>
 * It says whether the shards can be opened again, and what else is to be done with the files. They can when the journal
 * tells all that they lack. A build adds rows and removes no document, so a shard that may hold documents of rows that
 * the table lacks has to start again from an empty one (see {@link #isToEmpty}).
 */
final class StoredIndex
{
    private static final Logger logger = LoggerFactory.getLogger(StoredIndex.class);

    enum Status
    {
        /** There is no file of the index. */
        NONE,
        /** The shards that can be read are to be opened. */
        USABLE,
        /** Nothing of it can be used: the index starts again from empty shards, for the reason given. */
        UNUSABLE,
        /** A file has a format that this release does not read: every file is left as it is. */
        UNSUPPORTED_FORMAT
    }

    private static final Pattern NUMBER = Pattern.compile("\\d{1,18}");

    /** The directory of a shard, with what its last commit says. */
    static final class StoredShard
    {
        final Path directory;
        final Path dataDirectory;
        /** Null when the commit cannot be read. */
        @Nullable
        final ShardCommitData commit;
        @Nullable
        final Exception failure;

        private StoredShard(Path directory, Path dataDirectory, @Nullable ShardCommitData commit,
                            @Nullable Exception failure)
        {
            this.directory = directory;
            this.dataDirectory = dataDirectory;
            this.commit = commit;
            this.failure = failure;
        }

        private boolean isOf(Shard shard, String nonce)
        {
            return commit != null && commit.nonce().equals(nonce) && commit.generation() == shard.generation()
                   && commit.shard() == shard.id() && commit.slice().equals(shard.slice());
        }

        /** @param other also with a commit that can be read */
        private boolean isAfter(StoredShard other)
        {
            return commit.bootCounter() > other.commit.bootCounter()
                   || (commit.bootCounter() == other.commit.bootCounter()
                       && commit.journalSequence() > other.commit.journalSequence());
        }
    }

    private Status status;
    @Nullable
    private String reason;
    private final String nonce;
    private final List<StoredShard> shards = new ArrayList<>();
    @Nullable
    private StoredJournal journal;
    /** Where the shards may hold documents of rows that the table lacks. */
    private List<Range<Token>> toEmpty = List.of();
    private long highestBootCounter;

    private StoredIndex(String nonce)
    {
        this.nonce = nonce;
    }

    /**
     * @param factory of the shards of the table
     */
    static StoredIndex read(ColumnFamilyStore table, IndexView view, ShardEngine.Factory factory) throws IOException
    {
        StoredIndex stored = new StoredIndex(view.nonce());
        IPartitioner partitioner = table.getPartitioner();
        List<Path> journals = new ArrayList<>();
        boolean exists = false;
        for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
        {
            Path directory = ShardPaths.indexDirectory(ShardPaths.tableDirectory(table.getDirectories(), data),
                                                       view.nonce());
            if (!Files.exists(directory))
                continue;
            exists = true;
            journals.add(directory.resolve(IndexJournal.DIRECTORY));
            for (Path generation : numbered(directory))
            {
                for (Path shard : numbered(generation))
                    stored.shards.add(stored.readShard(shard, data.location.toPath(), factory, partitioner));
            }
        }
        if (!exists)
            stored.status = Status.NONE;
        else if (stored.status == null)
            stored.readJournal(table, view, journals);
        return stored;
    }

    /** @return the directories in this one whose name is a number */
    private static List<Path> numbered(Path parent) throws IOException
    {
        List<Path> directories = new ArrayList<>();
        try (DirectoryStream<Path> children = Files.newDirectoryStream(parent))
        {
            for (Path child : children)
            {
                if (NUMBER.matcher(child.getFileName().toString()).matches())
                    directories.add(child);
            }
        }
        catch (NoSuchFileException | NotDirectoryException e)
        {
            return directories;
        }
        catch (DirectoryIteratorException e)
        {
            throw e.getCause();
        }
        return directories;
    }

    private StoredShard readShard(Path directory, Path data, ShardEngine.Factory factory, IPartitioner partitioner)
    {
        try
        {
            ShardCommitData commit = ShardCommitData.read(factory.readLastCommit(directory), partitioner);
            highestBootCounter = Math.max(highestBootCounter, commit.bootCounter());
            return new StoredShard(directory, data, commit, null);
        }
        catch (UnsupportedShardFormatException e)
        {
            unsupported(directory + ": " + e.getMessage());
            return new StoredShard(directory, data, null, e);
        }
        catch (IOException | IllegalArgumentException e)
        {
            if (e instanceof EngineFailedException
                && ((EngineFailedException) e).reason() == EngineFailedException.Reason.UNSUPPORTED_FORMAT)
                unsupported(directory + ": " + e.getMessage());
            return new StoredShard(directory, data, null, e);
        }
    }

    private void unsupported(String reason)
    {
        status = Status.UNSUPPORTED_FORMAT;
        this.reason = reason;
    }

    private void readJournal(ColumnFamilyStore table, IndexView view, List<Path> directories)
    {
        journal = StoredJournal.read(table.metadata().id, view.nonce(), view.definitionHash(), directories,
                                     table.getPartitioner());
        highestBootCounter = Math.max(highestBootCounter, journal.highestBootCounter());
        if (journal.status() == StoredJournal.Status.UNSUPPORTED_FORMAT)
        {
            unsupported(journal.message());
            return;
        }
        reason = journal.status() == StoredJournal.Status.LOST ? "its journal is lost: " + journal.message()
                                                                : whyUnusable(table, view);
        status = reason == null ? Status.USABLE : Status.UNUSABLE;
    }

    /**
     * Resolves the journal by the sstables of the table.
     *
     * @return null when the journal describes the shards
     */
    @Nullable
    private String whyUnusable(ColumnFamilyStore table, IndexView view)
    {
        for (StoredShard shard : shards)
        {
            if (shard.commit != null && journal.isBefore(shard.commit.bootCounter(), shard.commit.journalSequence()))
                return "its journal is a stale copy, older than the last commit of " + shard.directory;
        }
        JournalState state = journal.state();
        Set<SSTableId> live = new HashSet<>();
        for (SSTableReader sstable : table.getTracker().getView().select(SSTableSet.CANONICAL))
        {
            // the one that was recorded is gone, and this one is not known
            if (state.names(sstable.descriptor.id) && state.isReplaced(SSTableIdentity.of(sstable)))
                logger.warn("The sstable {} is not the one of the same id that the JSON index {} has: its rows are " +
                            "built", sstable.descriptor, view.metadata().name);
            else
                live.add(sstable.descriptor.id);
        }
        state.resolve(live);
        state.removeGone(live);
        List<Range<Token>> ranges = new ArrayList<>();
        for (PendingEntry entry : state.pendingOf(SSTableRecords.TARGET))
        {
            // a truncate may have stopped before it had emptied every shard
            if (entry.source() == null && (!entry.mode().is(PendingEntry.Mode.PLAIN)
                                           || entry.cause().is(PendingEntry.Cause.TRUNCATE)))
                ranges.addAll(entry.ranges());
        }
        toEmpty = ranges;
        return null;
    }

    /**
     * @return whether the shard may hold documents of rows that the table lacks, as after a truncate that did not end
     * or when an sstable left the table without a rewrite
     */
    boolean isToEmpty(Shard shard)
    {
        return shard.slice().intersects(toEmpty);
    }

    Status status()
    {
        return status;
    }

    /** @return why the shards are not opened, null when they are or when there is none */
    @Nullable
    String reason()
    {
        return reason;
    }

    /** @return the state of the journal, with no open transaction; only of a usable index */
    JournalState state()
    {
        return journal.state();
    }

    /** @return the files of the copies of the journal that are not used any more, see {@link StoredJournal} */
    List<Path> unusedJournalFiles()
    {
        return journal.unusedFiles();
    }

    /**
     * @return the boot counter of this start, the high part of the epochs of its memtables: above every one found, so
     * that no epoch is used twice; 1 for a new index
     */
    int nextBootCounter()
    {
        return Math.toIntExact(highestBootCounter + 1);
    }

    /** @return the number of the first file of the journal of this start */
    long nextJournalFile()
    {
        return journal == null ? 1 : journal.highestFileNumber() + 1;
    }

    /**
     * @return the directory of the shard, in whatever data directory it is now, null when none is readable; of several,
     * as copies of a data directory leave, the one with the last commit
     */
    @Nullable
    StoredShard find(Shard shard)
    {
        StoredShard last = null;
        for (StoredShard stored : shards)
        {
            if (stored.isOf(shard, nonce) && (last == null || stored.isAfter(last)))
                last = stored;
        }
        return last;
    }

    List<StoredShard> shards()
    {
        return shards;
    }
}
