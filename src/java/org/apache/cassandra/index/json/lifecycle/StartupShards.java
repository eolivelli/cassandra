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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalRecord;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.Shard;
import org.apache.cassandra.index.json.lifecycle.LiveShards.OpenShard;
import org.apache.cassandra.index.json.lifecycle.LiveShards.ShardCreation;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.write.MemtableEpochs;
import org.apache.cassandra.index.json.write.StartupPlaceholders;
import org.apache.cassandra.io.util.PathUtils;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

/**
 * Opens the shards that the last start of the node left, at their last commit, and makes them what the replay of the
 * commit log expects: the documents of the epochs that were open are placeholders (see {@link StartupPlaceholders}).
 * A shard that cannot be opened, or that may hold documents of rows that the table lacks, is replaced by an empty one,
 * whose slice is pending. The directories of shards that the journal does not name are set aside.
 */
final class StartupShards
{
    private static final Logger logger = LoggerFactory.getLogger(StartupShards.class);

    /** The directory, in that of the index, of the shards that no journal names. */
    static final String ORPHANED = "orphaned";

    private final ColumnFamilyStore table;
    private final StoredIndex stored;
    private final IndexJournal journal;
    private final ShardCreation creation;
    private final DocumentSettings documents;
    private final Consumer<OpenShard> opened;

    /**
     * @param stored a usable index
     * @param journal of this start, whose files are written
     * @param opened given each shard when it is ready, to close when something fails afterwards
     */
    StartupShards(ColumnFamilyStore table, StoredIndex stored, IndexJournal journal, ShardCreation creation,
                  DocumentSettings documents, Consumer<OpenShard> opened)
    {
        this.table = table;
        this.stored = stored;
        this.journal = journal;
        this.creation = creation;
        this.documents = documents;
        this.opened = opened;
    }

    /**
     * @return how many shards were replaced by empty ones
     */
    int open() throws IOException
    {
        Checkpoint state = journal.journal().read(JournalState::checkpoint);
        // every epoch of an earlier boot is below those of this one
        StartupPlaceholders placeholders = new StartupPlaceholders(state.lowWaterMark(), state.endedEpochs(),
                                                                   MemtableEpochs.lastBefore(creation.bootCounter));
        List<Shard> lost = new ArrayList<>();
        Set<Path> named = new HashSet<>();
        for (Shard shard : state.shards())
        {
            OpenShard ready = open(shard, placeholders);
            if (ready == null)
            {
                lost.add(shard);
                continue;
            }
            opened.accept(ready);
            named.add(ready.directory);
        }
        if (!lost.isEmpty())
            replace(lost, state.nextShardId());
        // no document has an epoch of an earlier boot that is open: that of a lost shard is never opened again
        journal.journal().append(new JournalRecord.Retired(CodedValue.of(JournalRecord.RetiredKind.BOOTS),
                                                           creation.bootCounter - 1));
        for (Shard shard : lost)
        {
            StoredIndex.StoredShard emptied = stored.isToEmpty(shard) ? stored.find(shard) : null;
            // nothing is wrong with its files
            if (emptied != null && named.add(emptied.directory))
                delete(emptied.directory);
        }
        for (StoredIndex.StoredShard shard : stored.shards())
        {
            if (!named.contains(shard.directory))
                setAside(shard.directory);
        }
        return lost.size();
    }

    /** @return null when the shard is lost, with a warning */
    private OpenShard open(Shard shard, StartupPlaceholders placeholders) throws IOException
    {
        StoredIndex.StoredShard found = stored.find(shard);
        if (stored.isToEmpty(shard))
        {
            lost(shard, "it may hold documents of rows that the table lacks", null);
            return null;
        }
        if (found == null)
        {
            lost(shard, "its files are missing or cannot be read", failureOf(shard));
            return null;
        }
        creation.node.opened(found.directory, found.dataDirectory);
        IndexShard open = null;
        try
        {
            open = IndexShard.open(creation.factory, found.directory, creation.partitioner, creation.maxPaths);
            long max = DatabaseDescriptor.getRawConfig().json_index.max_startup_placeholders;
            DocumentBuilder builder = new DocumentBuilder(documents, open.dedicatedPaths());
            long replaced = placeholders.replace(open, builder, max, () -> false);
            if (replaced >= 0)
            {
                if (replaced > 0)
                {
                    open.commit(creation.bootCounter, journal.durableSequence());
                    open.engine().refresh();
                    logger.info("{} documents of {} are to be written again by the replay of the commit log",
                                replaced, open);
                }
                return new OpenShard(open, found.directory, found.dataDirectory);
            }
            lost(shard, "more than max_startup_placeholders, " + max + ", of its documents were not in an sstable",
                 null);
        }
        catch (IOException | RuntimeException e)
        {
            lost(shard, "it cannot be opened", e);
        }
        close(open, found.directory);
        return null;
    }

    private Exception failureOf(Shard shard)
    {
        for (StoredIndex.StoredShard found : stored.shards())
        {
            if (found.failure != null && found.directory.endsWith(Path.of(Long.toString(shard.generation()),
                                                                          Long.toString(shard.id()))))
                return found.failure;
        }
        return null;
    }

    private void lost(Shard shard, String reason, Exception failure)
    {
        logger.warn("The shard {} of the JSON index of {}, over {}, is built again from the table: {}", shard.id(),
                    table.metadata(), shard.slice(), reason, failure);
    }

    private void close(IndexShard open, Path directory)
    {
        try
        {
            if (open != null)
                open.close();
        }
        catch (IOException | RuntimeException e)
        {
            logger.warn("The shard in {} did not close cleanly", directory, e);
        }
        finally
        {
            creation.node.closed(directory);
        }
    }

    /**
     * Creates an empty shard for the slice of each lost one, and makes the slice pending in the record that names it.
     */
    private void replace(List<Shard> lost, long nextId) throws IOException
    {
        List<Long> removed = new ArrayList<>();
        List<Shard> added = new ArrayList<>();
        List<PendingEntry> entries = new ArrayList<>();
        for (Shard shard : lost)
        {
            OpenShard empty = creation.create(nextId++, shard.slice(), dataDirectoryOf(shard));
            opened.accept(empty);
            removed.add(shard.id());
            added.add(empty.record());
            entries.add(new PendingEntry(SSTableRecords.TARGET, List.of(shard.slice()), null,
                                         CodedValue.of(PendingEntry.Mode.PLAIN),
                                         CodedValue.of(PendingEntry.Cause.LOST_SHARD),
                                         CodedValue.of(PendingEntry.Report.NOT_INDEXED), currentTimeMillis()));
        }
        Journal.SwitchResult result =
            journal.journal().writeSwitch(new JournalRecord.Shards(removed, added, null, entries, null));
        if (!result.isApplied())
            throw new IOException("The journal cannot name the shards that replace " + removed + ": " + result);
    }

    private Directories.DataDirectory dataDirectoryOf(Shard shard)
    {
        List<Directories.DataDirectory> all = table.getDiskBoundaries().directories;
        for (Directories.DataDirectory data : all)
        {
            if (data.location.toPath().toString().equals(shard.dataDirectory()))
                return data;
        }
        return all.get((int) (shard.id() % all.size()));
    }

    private void delete(Path directory)
    {
        try
        {
            PathUtils.deleteRecursive(directory);
        }
        catch (RuntimeException e)
        {
            // the next start sets it aside
            logger.warn("The shard in {}, which an empty one replaces, is not deleted", directory, e);
        }
    }

    /** A failure leaves the directory where it is, for the next start. */
    private void setAside(Path directory)
    {
        Path generation = directory.getParent();
        Path orphaned = generation.resolveSibling(ORPHANED);
        try
        {
            Files.createDirectories(orphaned);
            Path target = orphaned.resolve(generation.getFileName() + "-" + directory.getFileName() + '-' +
                                           creation.bootCounter);
            Files.move(directory, target);
            logger.warn("The journal of the JSON index of {} does not name the shard in {}, which is kept in {}",
                        table.metadata(), directory, target);
        }
        catch (IOException e)
        {
            logger.warn("The shard in {}, which the journal of the JSON index of {} does not name, is not moved",
                        directory, table.metadata(), e);
        }
    }
}
