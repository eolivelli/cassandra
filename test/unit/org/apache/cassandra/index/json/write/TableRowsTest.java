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

package org.apache.cassandra.index.json.write;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The read of a row of a table for a refresh entry: the version that the table keeps, tombstones included and
 * expiration not evaluated, with the epoch of its source.
 */
public class TableRowsTest extends CQLTester
{
    @Test
    public void testReadGivesTheVersionAndItsSource() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        ColumnMetadata column = table.metadata().getColumn(ByteBufferUtil.bytes("doc"));
        MemtableEpochs epochs = new MemtableEpochs(1, () -> table.getTracker().getView().getAllMemtables());
        TableRows rows = new TableRows(table, column, epochs);
        DecoratedKey key = table.decorateKey(Int32Type.instance.decompose(1));
        assertThat(rows.read(key)).isNull();
        assertThat(rows.directoriesOf(key)).isEmpty();

        execute("INSERT INTO %s (k, doc) VALUES (1, 'a') USING TIMESTAMP 10");
        QueueEntry read = rows.read(key);
        assertThat(read.timestamp()).isEqualTo(10);
        assertThat(read.isDeletion()).isFalse();
        assertThat(read.epoch()).isEqualTo(epochs.epochOf(currentMemtable(table)));
        assertThat(rows.directoriesOf(key)).isEmpty();

        flush();
        assertThat(rows.read(key).epoch()).isZero();
        SSTableReader sstable = table.getLiveSSTables().iterator().next();
        Set<Path> directories = rows.directoriesOf(key);
        assertThat(directories).hasSize(1);
        assertThat(directories).containsExactly(table.getDirectories()
                                                     .getDataDirectoryForFile(sstable.descriptor)
                                                     .location.toPath());
        assertThat(sstable.descriptor.directory.toPath().toAbsolutePath()
                                               .startsWith(directories.iterator().next().toAbsolutePath()))
        .as("%s in %s", sstable.descriptor.directory, directories).isTrue();
        assertThat(rows.directoriesOf(table.decorateKey(Int32Type.instance.decompose(2)))).isEmpty();

        // the same cell in a memtable and in an sstable: the sstable holds the version
        execute("INSERT INTO %s (k, doc) VALUES (1, 'a') USING TIMESTAMP 10");
        assertThat(rows.read(key).epoch()).isZero();

        execute("INSERT INTO %s (k, doc) VALUES (1, 'b') USING TIMESTAMP 20");
        read = rows.read(key);
        assertThat(read.timestamp()).isEqualTo(20);
        assertThat(read.epoch()).isEqualTo(epochs.epochOf(currentMemtable(table)));

        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE k = 1");
        read = rows.read(key);
        assertThat(read.isDeletion()).isTrue();
        assertThat(read.timestamp()).isEqualTo(30);
        assertThat(read.epoch()).isEqualTo(epochs.epochOf(currentMemtable(table)));
        flush();
        read = rows.read(key);
        assertThat(read.isDeletion()).isTrue();
        assertThat(read.epoch()).isZero();

        execute("UPDATE %s USING TIMESTAMP 40 SET doc = null WHERE k = 1");
        read = rows.read(key);
        assertThat(read.isDeletion()).isTrue();
        assertThat(read.timestamp()).isEqualTo(40);

        // expired long ago, and still read as written
        long now = FBUtilities.nowInSeconds();
        BufferCell expired = BufferCell.expiring(column, 50, 1, now - 100, ByteBufferUtil.bytes("c"));
        new Mutation(PartitionUpdate.singleRowUpdate(table.metadata(), key,
                                                     BTreeRow.singleCellRow(Clustering.EMPTY, expired))).apply();
        read = rows.read(key);
        assertThat(read.isDeletion()).isFalse();
        assertThat(read.timestamp()).isEqualTo(50);
        assertThat(read.ttl()).isEqualTo(1);
        assertThat(read.localDeletionTime()).isEqualTo(now - 99);
        assertThat(read.epoch()).isEqualTo(epochs.epochOf(currentMemtable(table)));
    }

    /**
     * A tombstone that compaction could purge already is still read as a deletion, in a memtable and in an sstable.
     */
    @Test
    public void testPurgeableTombstoneIsRead() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH gc_grace_seconds = 0");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        TableRows rows = rows(table, new MemtableEpochs(1, () -> table.getTracker().getView().getAllMemtables()));
        DecoratedKey key = table.decorateKey(Int32Type.instance.decompose(1));
        long deletedAt = FBUtilities.nowInSeconds() - 100;
        new Mutation(PartitionUpdate.fullPartitionDelete(table.metadata(), key, 10, deletedAt)).apply();
        QueueEntry read = rows.read(key);
        assertThat(read.isDeletion()).isTrue();
        assertThat(read.timestamp()).isEqualTo(10);
        assertThat(read.localDeletionTime()).isEqualTo(deletedAt);
        flush();
        read = rows.read(key);
        assertThat(read.isDeletion()).isTrue();
        assertThat(read.localDeletionTime()).isEqualTo(deletedAt);
    }

    /**
     * The version that two memtables hold has the epoch of the older one; at the same timestamp the source of the
     * value that wins, an sstable or a memtable, gives the epoch; the value read is a copy that keeps no larger buffer
     * of the memtable.
     */
    @Test
    public void testSourceOfTheVersionThatWins() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        MemtableEpochs epochs = new MemtableEpochs(1, () -> table.getTracker().getView().getAllMemtables());
        TableRows rows = rows(table, epochs);
        DecoratedKey key = table.decorateKey(Int32Type.instance.decompose(1));

        execute("INSERT INTO %s (k, doc) VALUES (1, 'a') USING TIMESTAMP 10");
        Memtable older = currentMemtable(table);
        QueueEntry read = rows.read(key);
        assertThat(read.value().array().length).isLessThanOrEqualTo(2 * read.value().remaining());
        Memtable newer = switchMemtable(table);
        execute("INSERT INTO %s (k, doc) VALUES (1, 'a') USING TIMESTAMP 10");
        assertThat(epochs.epochOf(older)).isLessThan(epochs.epochOf(newer));
        assertThat(rows.read(key).epoch()).isEqualTo(epochs.epochOf(older));
        endFlush(table, older);

        // a tie: the greater value wins
        execute("INSERT INTO %s (k, doc) VALUES (1, 'z') USING TIMESTAMP 30");
        flush();
        execute("INSERT INTO %s (k, doc) VALUES (1, 'y') USING TIMESTAMP 30");
        read = rows.read(key);
        assertThat(ByteBufferUtil.string(read.value())).isEqualTo("z");
        assertThat(read.epoch()).isZero();
        execute("INSERT INTO %s (k, doc) VALUES (1, 'b') USING TIMESTAMP 40");
        flush();
        execute("INSERT INTO %s (k, doc) VALUES (1, 'c') USING TIMESTAMP 40");
        read = rows.read(key);
        assertThat(ByteBufferUtil.string(read.value())).isEqualTo("c");
        assertThat(read.epoch()).isEqualTo(epochs.epochOf(currentMemtable(table)));
    }

    /**
     * A memtable whose flush ends after the read and before its epoch is known, and which a later memtable makes the
     * epochs forget, counts as an sstable: it gets no new epoch, which would never end.
     */
    @Test
    public void testMemtableFlushedDuringTheReadHasNoNewEpoch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        MemtableEpochs epochs = new MemtableEpochs(1, () -> table.getTracker().getView().getAllMemtables());
        DecoratedKey key = table.decorateKey(Int32Type.instance.decompose(1));
        execute("INSERT INTO %s (k, doc) VALUES (1, 'a') USING TIMESTAMP 10");
        Memtable flushed = currentMemtable(table);
        TableRows rows = new TableRows(table, table.metadata().getColumn(ByteBufferUtil.bytes("doc")), epochs)
        {
            @Override
            void afterRead()
            {
                Memtable next = switchMemtable(table);
                endFlush(table, flushed);
                epochs.epochOf(next);
            }
        };
        assertThat(rows.read(key).epoch()).isZero();
    }

    private static TableRows rows(ColumnFamilyStore table, MemtableEpochs epochs)
    {
        return new TableRows(table, table.metadata().getColumn(ByteBufferUtil.bytes("doc")), epochs);
    }

    /** Switches the memtable without flushing the old one, which stays listed as flushing. */
    private static Memtable switchMemtable(ColumnFamilyStore table)
    {
        Memtable next = table.createMemtable(new AtomicReference<>(CommitLog.instance.getCurrentPosition()));
        Memtable previous = table.getTracker().switchMemtable(false, next);
        table.getTracker().markFlushing(previous);
        return next;
    }

    /** Ends the flush of a memtable switched by {@link #switchMemtable}: the table no longer lists it. */
    private static void endFlush(ColumnFamilyStore table, Memtable memtable)
    {
        table.getTracker().replaceFlushed(memtable, List.of(), Optional.empty());
    }

    private static Memtable currentMemtable(ColumnFamilyStore table)
    {
        return table.getTracker().getView().getCurrentMemtable();
    }
}
