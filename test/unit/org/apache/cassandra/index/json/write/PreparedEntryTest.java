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

import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.engine.ShardRole;

import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.TABLE;
import static org.apache.cassandra.index.json.write.QueueFixture.decorated;
import static org.apache.cassandra.index.json.write.QueueFixture.update;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * What the outcome of a write queues, with the indexer threads not started.
 */
public class PreparedEntryTest
{
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private ShardQueue queue;
    private Memtable memtable;
    private TableQueues table;
    private QueueSpace writes;
    private QueueSpace refreshes;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void open() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, Long.MAX_VALUE, 1);
        queue = fixture.addShard("data", ShardRole.SERVING, 10).queue;
        memtable = mock(Memtable.class);
        long entry = QueueEntry.of(update(1, "{}", 1), COLUMN).bytes();
        // room for two write entries and two refresh entries
        writes = new QueueSpace(2 * entry);
        refreshes = new QueueSpace(2 * QueueEntry.refresh(decorated(1), 0).bytes());
        table = new TableQueues("ks.docs", fixture.pool, writes.register("docs", 0), refreshes.register("docs", 0),
                                new QueueSpace(1).register("docs", 0),
                                new MemtableEpochs(3, () -> List.of(memtable)), COLUMN, fixture.rows,
                                fixture.metrics);
        table.open(List.of(queue), QueueFixture.PARTITIONER);
    }

    @After
    public void close() throws Exception
    {
        table.close();
        fixture.close();
    }

    private PreparedEntry prepare(int key)
    {
        return table.prepare(update(key, "{}", 1));
    }

    @Test
    public void testSuccessQueuesTheEntry()
    {
        PreparedEntry prepared = prepare(1);
        assertThat(prepared.isReserved()).isTrue();
        Index.Indexer indexer = prepared.indexer(memtable);
        indexer.begin();
        indexer.completed(true);
        // once, whatever comes after
        indexer.completed(true);
        prepared.writeContextClosed();

        List<QueueEntry> queued = queue.queuedEntries();
        assertThat(queued).hasSize(1);
        assertThat(queued.get(0).lane).isEqualTo(Lane.LIVE);
        assertThat(queued.get(0).kind()).isEqualTo(QueueEntry.Kind.WRITE);
        assertThat(queued.get(0).epoch()).isEqualTo(3L << 32 | 1);
        assertThat(writes.used()).isEqualTo(queued.get(0).bytes());
    }

    @Test
    public void testEntryWithoutRoomIsDropped()
    {
        assertThat(prepare(1).isReserved()).isTrue();
        assertThat(prepare(2).isReserved()).isTrue();
        PreparedEntry third = prepare(3);
        assertThat(third.isReserved()).isFalse();
        third.indexer(memtable).begin();
        third.completed(true);
        assertThat(queue.pending()).isZero();
        assertThat(table.droppedEntries()).isEqualTo(1);
    }

    @Test
    public void testFailureAfterThePutStartedQueuesARefresh()
    {
        PreparedEntry prepared = prepare(1);
        Index.Indexer indexer = prepared.indexer(memtable);
        indexer.begin();
        indexer.completed(false);

        List<QueueEntry> queued = queue.queuedEntries();
        assertThat(queued).hasSize(1);
        assertThat(queued.get(0).kind()).isEqualTo(QueueEntry.Kind.REFRESH);
        assertThat(queued.get(0).lane).isEqualTo(Lane.REFRESH);
        assertThat(queued.get(0).epoch()).isEqualTo(3L << 32 | 1);
        assertThat(writes.used()).isZero();
        assertThat(refreshes.used()).isEqualTo(queued.get(0).bytes());
    }

    @Test
    public void testFailureBeforeThePutReleases()
    {
        PreparedEntry prepared = prepare(1);
        prepared.indexer(memtable).completed(false);
        assertThat(queue.pending()).isZero();
        assertThat(writes.used()).isZero();

        // taken and never completed: the closing of the write context fails it
        PreparedEntry notCompleted = prepare(2);
        notCompleted.indexer(memtable);
        notCompleted.writeContextClosed();
        assertThat(queue.pending()).isZero();
        assertThat(writes.used()).isZero();
    }

    @Test
    public void testAbortReleases()
    {
        PreparedEntry prepared = prepare(1);
        assertThat(writes.used()).isPositive();
        prepared.abort();
        prepared.abort();
        assertThat(writes.used()).isZero();
        assertThat(queue.pending()).isZero();
    }

    @Test
    public void testUpdateWithNeitherCellNorDeletionQueuesNothing()
    {
        PreparedEntry prepared = table.prepare(PartitionUpdate.emptyUpdate(TABLE, decorated(1)));
        assertThat(prepared.entry()).isNull();
        Index.Indexer indexer = prepared.indexer(memtable);
        indexer.begin();
        indexer.completed(false);
        assertThat(queue.pending()).isZero();
        assertThat(table.droppedEntries()).isZero();
    }

    @Test
    public void testWriteWithoutHandleQueuesARefresh()
    {
        Index.Indexer failedBefore = PreparedEntry.withoutHandle(table, decorated(1), memtable);
        failedBefore.completed(false);
        assertThat(queue.pending()).isZero();

        Index.Indexer succeeded = PreparedEntry.withoutHandle(table, decorated(1), memtable);
        succeeded.completed(true);
        Index.Indexer failedAfter = PreparedEntry.withoutHandle(table, decorated(2), memtable);
        failedAfter.begin();
        failedAfter.completed(false);
        assertThat(queue.queuedEntries()).extracting(QueueEntry::kind)
                                         .containsExactly(QueueEntry.Kind.REFRESH, QueueEntry.Kind.REFRESH);

        // no room for a third one: the shard gets a gap for the epoch, which drops the other two
        PreparedEntry.withoutHandle(table, decorated(3), memtable).completed(true);
        assertThat(queue.hasGap(table.epochOf(memtable))).isTrue();
        assertThat(queue.pending()).isZero();
        assertThat(table.droppedEntries()).isEqualTo(3);
        assertThat(table.droppedByGaps()).isEqualTo(2);
        assertThat(refreshes.used()).isZero();
    }
}
