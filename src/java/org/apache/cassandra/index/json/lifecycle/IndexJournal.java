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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.CheckpointEntry;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.FormatVersion;
import org.apache.cassandra.index.json.journal.Generation;
import org.apache.cassandra.index.json.journal.IndexDefinition;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.index.json.journal.NodeJournals;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.SSTableIdentity;
import org.apache.cassandra.index.json.journal.Settings;
import org.apache.cassandra.index.json.journal.Shard;
import org.apache.cassandra.index.json.journal.Target;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.write.MemtableEpochs;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.IndexMetadata;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The journal of the document index of a table: what it holds when the index is created, then what the shards and
 * their flushes ask of it. A new index has one generation, which is being built: the sstables of the table are known,
 * and the whole ring is pending for it. The next starts of the node go on with it (see {@link #resume}). Thread-safe.
 */
public final class IndexJournal
{
    private static final Logger logger = LoggerFactory.getLogger(IndexJournal.class);

    /** The generation of a new index. */
    static final long FIRST_GENERATION = 1;

    /** That of the state of a new index, below the one of its first file. */
    private static final long FIRST_SEQUENCE = 1;

    /** What the journal has to close its files, even when what came before took the whole time. */
    static final long MIN_CLOSE_NANOS = TimeUnit.SECONDS.toNanos(5);

    static final String DIRECTORY = "journal";

    private final String table;
    private final Journal journal;
    private final int bootCounter;
    /** Whether both copies were written at the opening. */
    private boolean hasEveryCopy;

    private IndexJournal(String table, Journal journal, int bootCounter)
    {
        this.table = table;
        this.journal = journal;
        this.bootCounter = bootCounter;
    }

    /**
     * Writes the journal of a new index, of which no other journal is left. Its first checkpoint names the shards, so
     * that a crash leaves an index that is complete, or files that no journal names. On a stuck disk this takes
     * {@code flush_wait_timeout}, then {@link #MIN_CLOSE_NANOS}, at most.
     *
     * @param view of the document index
     * @param shards of the first generation, which cover the ring, created and empty
     * @param bootCounter above that of every file of the index found, which are deleted
     * @param firstFile above the number of every file of its journal found
     * @param availability called when {@link #failure} changes, see {@link Journal#listenToAvailability}
     * @throws IOException when no data directory can be written, with the reason; the journal is closed
     */
    static IndexJournal create(ColumnFamilyStore table, IndexView view, List<Directories.DataDirectory> dataDirectories,
                               List<Shard> shards, int bootCounter, long firstFile, Runnable availability)
    throws IOException
    {
        JournalState state = new JournalState(firstCheckpoint(table, view, shards, bootCounter), FIRST_SEQUENCE);
        return open(table, view, dataDirectories, state, bootCounter, firstFile, availability);
    }

    /**
     * Goes on with the journal of an earlier start, in new files. The files of the copies that were not chosen are
     * deleted once every copy of the new one is written.
     *
     * @throws IOException as {@link #create}: this start cannot be told from the last one then, so nothing may be
     * written to the shards
     */
    static IndexJournal resume(ColumnFamilyStore table, IndexView view, List<Directories.DataDirectory> dataDirectories,
                               StoredIndex stored, Runnable availability) throws IOException
    {
        IndexJournal resumed = open(table, view, dataDirectories, stored.state(), stored.nextBootCounter(),
                                    stored.nextJournalFile(), availability);
        if (!resumed.hasEveryCopy)
            return resumed;
        for (Path file : stored.unusedJournalFiles())
        {
            try
            {
                Files.deleteIfExists(file);
            }
            catch (IOException e)
            {
                // its boot counter is below that of the new files
                logger.warn("The unused file {} of the journal of {} is not deleted", file, resumed.table, e);
            }
        }
        return resumed;
    }

    private static IndexJournal open(ColumnFamilyStore table, IndexView view,
                                     List<Directories.DataDirectory> dataDirectories, JournalState state,
                                     int bootCounter, long firstFile, Runnable availability) throws IOException
    {
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        List<Path> directories = directories(table, view.nonce(), dataDirectories);
        List<Journal.Location> locations = new ArrayList<>(directories.size());
        for (int i = 0; i < directories.size(); i++)
            locations.add(new Journal.Location(dataDirectories.get(i).location.toPath(), directories.get(i)));
        Journal.Identity identity = new Journal.Identity(table.metadata().id, view.nonce(), view.definitionHash(),
                                                         bootCounter);
        Journal journal = new Journal(identity, state, firstFile, locations, NodeJournals.disks(),
                                      options.journal_file_size.toBytes(),
                                      () -> TimeUnit.MILLISECONDS.toNanos(options.flush_wait_timeout.toMilliseconds()));
        journal.listenToAvailability(availability);
        IndexJournal created = new IndexJournal(table.metadata().toString(), journal, bootCounter);
        try
        {
            created.hasEveryCopy = journal.open() == Journal.COPIES;
        }
        catch (Throwable t)
        {
            // the caller deletes the files
            created.close(MIN_CLOSE_NANOS, false);
            throw t;
        }
        return created;
    }

    private static Checkpoint firstCheckpoint(ColumnFamilyStore table, IndexView view, List<Shard> shards,
                                              int bootCounter)
    {
        IndexMetadata index = view.metadata();
        Generation generation = new Generation(FIRST_GENERATION, Generation.State.BUILDING,
                                               new IndexDefinition(index.name, view.nonce(), index.options),
                                               List.of(), Map.of(), FormatVersion.V1_0);
        long now = currentTimeMillis();
        Token minimum = table.getPartitioner().getMinimumToken();
        PendingEntry wholeRing = new PendingEntry(Target.generation(FIRST_GENERATION),
                                                  List.of(new Range<>(minimum, minimum)), null,
                                                  CodedValue.of(PendingEntry.Mode.PLAIN),
                                                  CodedValue.of(PendingEntry.Cause.FIRST_BUILD),
                                                  CodedValue.of(PendingEntry.Report.NOT_INDEXED), now);
        Settings settings = new Settings(false, false, false, Map.of(), FormatVersion.V1_0);
        return new Checkpoint(now, FIRST_GENERATION + 1, shards.size(), List.of(generation), shards,
                              MemtableEpochs.lastBefore(bootCounter), List.of(),
                              known(table), List.of(new CheckpointEntry(wholeRing, List.of(FIRST_SEQUENCE))), null,
                              settings, List.of(), List.of());
    }

    /**
     * @return the directory of the journal in each of these data directories
     */
    static List<Path> directories(ColumnFamilyStore table, String nonce,
                                  List<Directories.DataDirectory> dataDirectories)
    {
        List<Path> directories = new ArrayList<>(dataDirectories.size());
        for (Directories.DataDirectory dataDirectory : dataDirectories)
        {
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), dataDirectory);
            directories.add(ShardPaths.indexDirectory(tableDirectory, nonce).resolve(DIRECTORY));
        }
        return directories;
    }

    private static List<KnownSSTable> known(ColumnFamilyStore table)
    {
        List<KnownSSTable> known = new ArrayList<>();
        try (ColumnFamilyStore.RefViewFragment live =
                 table.selectAndReference(View.selectFunction(SSTableSet.CANONICAL)))
        {
            for (SSTableReader sstable : live.sstables)
                known.add(SSTableIdentity.of(sstable));
        }
        return known;
    }

    /**
     * @return the boot counter of this start of the node, which the epochs and the commits of the shards carry
     */
    int bootCounter()
    {
        return bootCounter;
    }

    /**
     * @return the last sequence that is durable, for a commit that begins now
     */
    long durableSequence()
    {
        return journal.durableSequence();
    }

    /**
     * @return why its records cannot become durable, {@code null} when they can: the index is not queryable otherwise
     */
    @Nullable
    String failure()
    {
        return journal.failure();
    }

    public Journal journal()
    {
        return journal;
    }

    /**
     * Writes nothing more, and waits until the threads have closed the files, which can then be deleted or renamed;
     * a disk that still holds one after the time is logged.
     *
     * @param isSynced whether what is written is synced first: not for files that are deleted
     */
    void close(long timeoutNanos, boolean isSynced)
    {
        long deadline = nanoTime() + timeoutNanos;
        if (isSynced)
            journal.sync(Math.max(0, deadline - nanoTime()));
        journal.close();
        if (!journal.awaitClosed(Math.max(0, deadline - nanoTime())))
            logger.warn("After {} ms, the journal of {} is still held by a disk",
                        TimeUnit.NANOSECONDS.toMillis(timeoutNanos), table);
    }
}
