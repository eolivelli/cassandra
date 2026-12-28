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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.WriteOrigin;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.metrics.WriteMetrics;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The writes of an index are queued once its queues are open, and only those of the write path: the updates of an
 * index build, which have no memtable, are not followed.
 */
public class IndexWritesQueuesTest extends CQLTester
{
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private QueueFixture.OnTable opened;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
    }

    @After
    public void restore() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        if (opened != null)
            opened.close();
    }

    private JsonIndex index() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        // the index stays not queryable: nothing builds it
        createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        QueueFixture.closeLiveShards(index);
        return index;
    }

    private static IndexerPool pool()
    {
        return new IndexerPool(1, new ParseSpace(1L << 30), () -> Long.MAX_VALUE);
    }

    /**
     * An update of the index of a partition, as a build or {@code rebuild_index} makes it, queues nothing and leaves
     * the epochs of the memtables as they are.
     */
    @Test
    public void testBuildOfAPartitionIsNotQueued() throws Throwable
    {
        JsonIndex index = index();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        opened = new QueueFixture.OnTable(table, index, pool(), folder.getRoot().toPath());
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        List<QueueEntry> queued = opened.queue.queuedEntries();
        assertThat(queued).hasSize(1);
        Memtable memtable = table.getTracker().getView().getCurrentMemtable();
        long epoch = opened.queues.epochOf(memtable);
        assertThat(queued.get(0).epoch()).isEqualTo(epoch);

        table.indexManager.indexPartition(QueueFixture.decorated(1), Set.of(index),
                                          PageSize.inRows(100));
        assertThat(opened.queue.queuedEntries()).hasSize(1);
        assertThat(opened.queues.epochOf(memtable)).isEqualTo(epoch);
        assertThat(index.writes().indexerFor(QueueFixture.decorated(1), null, 0, null,
                                                IndexTransaction.Type.UPDATE, null)).isNull();
    }

    /**
     * Opening is checked and happens once; closing stops the queuing, drops what is queued, and can be done again.
     */
    @Test
    public void testOpenAndClose() throws Throwable
    {
        JsonIndex index = index();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        TableQueues unopened = TableQueues.of(table, index.lifecycle().view(), pool(), 1, new WriteMetrics());
        assertThatThrownBy(() -> index.writes().open(unopened)).isInstanceOf(IllegalArgumentException.class);
        unopened.close();
        assertThat(index.writes().close()).isNull();

        opened = new QueueFixture.OnTable(table, index, pool(), folder.getRoot().toPath());
        assertThatThrownBy(() -> index.writes().open(opened.queues)).isInstanceOf(IllegalStateException.class);
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        assertThat(opened.queue.pending()).isEqualTo(1);

        assertThat(index.writes().close()).isSameAs(opened.queues);
        assertThat(opened.queue.pending()).isZero();
        assertThat(opened.queue.barrier().isPassed()).isTrue();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"a\":2}");
        assertThat(opened.queue.pending()).isZero();
        assertThat(index.writes().close()).isNull();
        assertThatThrownBy(() -> opened.queues.open(List.of(opened.queue), table.getPartitioner()))
        .isInstanceOf(IllegalStateException.class);
    }

    /**
     * The shard is full by time when the put of a write returns: that of a client of this node, which was admitted, is
     * queued, and that of another node is dropped.
     */
    @Test
    public void testAdmittedWriteOfAShardThatIsFullSince() throws Throwable
    {
        JsonIndex index = index();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        opened = new QueueFixture.OnTable(table, index, pool(), folder.getRoot().toPath());
        PreparedEntry admitted = prepare(index, table, WriteOrigin.LOCAL);
        PreparedEntry other = prepare(index, table, WriteOrigin.UNKNOWN);
        opened.queue.setPressureFloor(100);
        Memtable memtable = table.getTracker().getView().getCurrentMemtable();
        admitted.indexer(memtable).completed(true);
        assertThat(opened.queue.pending()).isEqualTo(1);
        assertThat(opened.queues.droppedEntries()).isZero();

        // the gap drops the write that was queued too
        other.indexer(memtable).completed(true);
        assertThat(opened.queue.pending()).isZero();
        assertThat(opened.queues.droppedEntries()).isEqualTo(2);
    }

    /** The shard misses other writes of the memtable, or takes none: a write that was admitted is dropped too. */
    @Test
    public void testAdmittedWriteThatItsShardCannotTake() throws Throwable
    {
        JsonIndex index = index();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        opened = new QueueFixture.OnTable(table, index, pool(), folder.getRoot().toPath());
        Memtable memtable = table.getTracker().getView().getCurrentMemtable();
        opened.queue.gap(opened.queues.epochOf(memtable));
        assertThat(opened.queues.failure()).isNull();
        prepare(index, table, WriteOrigin.LOCAL).indexer(memtable).completed(true);
        assertThat(opened.queue.pending()).isZero();
        assertThat(opened.queues.droppedByGaps()).isEqualTo(1);
        assertThat(opened.queues.failure()).startsWith("1 writes of the table were dropped");

        opened.queue.fail(new IllegalStateException("broken"));
        prepare(index, table, WriteOrigin.LOCAL).indexer(memtable).completed(true);
        assertThat(opened.queue.pending()).isZero();
        assertThat(opened.queues.droppedEntries()).isEqualTo(2);
        assertThat(opened.queues.failure()).endsWith("broken");
    }

    private static PreparedEntry prepare(JsonIndex index, ColumnFamilyStore table, WriteOrigin origin)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(table.metadata(), 1).timestamp(1);
        builder.row().add("doc", "{\"a\":1}");
        return (PreparedEntry) index.writes().prepareWrite(builder.build(), WriteOptions.DEFAULT, origin);
    }

    /**
     * A write prepared on queues that are closed and replaced before its put: its entry is given back to the closed
     * queues, and the new ones get a refresh entry of its key.
     */
    @Test
    public void testHandleOfClosedQueuesLeavesARefreshEntry() throws Throwable
    {
        JsonIndex index = index();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        opened = new QueueFixture.OnTable(table, index, pool(), folder.newFolder("first").toPath());
        long used = QueueSpace.writes().used();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(table.metadata(), 1).timestamp(1);
        builder.row().add("doc", "{\"a\":1}");
        PartitionUpdate update = builder.build();
        PreparedEntry prepared = (PreparedEntry) index.writes().prepareWrite(update, null, null);
        assertThat(prepared.isReserved()).isTrue();
        assertThat(QueueSpace.writes().used()).isGreaterThan(used);

        opened.close();
        opened = new QueueFixture.OnTable(table, index, pool(), folder.newFolder("second").toPath());
        Map<Index, Index.PreparedWrite> handles = new HashMap<>();
        handles.put(index, prepared);
        OpOrder.Group group = new OpOrder().start();
        CassandraWriteContext context = new CassandraWriteContext(group, null, null, null, handles);
        Index.Indexer indexer = index.writes().indexerFor(update.partitionKey(), null, 0, context,
                                                          IndexTransaction.Type.UPDATE,
                                                          table.getTracker().getView().getCurrentMemtable());
        assertThat(QueueSpace.writes().used()).isEqualTo(used);
        indexer.begin();
        indexer.completed(true);
        group.close();

        List<QueueEntry> queued = opened.queue.queuedEntries();
        assertThat(queued).hasSize(1);
        assertThat(queued.get(0).kind()).isEqualTo(QueueEntry.Kind.REFRESH);
        assertThat(ByteBufferUtil.toInt(queued.get(0).key().getKey())).isEqualTo(1);
    }
}
