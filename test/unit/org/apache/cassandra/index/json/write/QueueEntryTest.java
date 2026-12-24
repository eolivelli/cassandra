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

import java.nio.ByteBuffer;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;

import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.TABLE;
import static org.apache.cassandra.index.json.write.QueueFixture.update;
import static org.assertj.core.api.Assertions.assertThat;

public class QueueEntryTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testBufferOnHeapIsKept()
    {
        ByteBuffer exact = ByteBuffer.wrap(new byte[100]);
        assertThat(QueueEntry.own(exact)).isSameAs(exact);
        // an array of twice the bytes is kept
        ByteBuffer half = ByteBuffer.wrap(new byte[200], 50, 100).slice();
        assertThat(QueueEntry.own(half)).isSameAs(half);
    }

    @Test
    public void testLargerArrayIsCopied()
    {
        byte[] array = new byte[201];
        array[50] = 7;
        ByteBuffer slice = ByteBuffer.wrap(array, 50, 100).slice();
        ByteBuffer owned = QueueEntry.own(slice);
        assertThat(owned.array()).isNotSameAs(array).hasSize(100);
        assertThat(owned).isEqualTo(slice);
        assertThat(slice.position()).isZero();
    }

    @Test
    public void testDirectAndReadOnlyBuffersAreCopied()
    {
        ByteBuffer direct = ByteBuffer.allocateDirect(10);
        direct.put(0, (byte) 3);
        ByteBuffer owned = QueueEntry.own(direct);
        assertThat(owned.hasArray()).isTrue();
        assertThat(owned).isEqualTo(direct);

        ByteBuffer readOnly = ByteBuffer.wrap(new byte[10]).asReadOnlyBuffer();
        assertThat(QueueEntry.own(readOnly)).isNotSameAs(readOnly).isEqualTo(readOnly);
    }

    @Test
    public void testChargedBytes()
    {
        QueueEntry entry = QueueEntry.of(update(1, "{\"a\":1}", 5), COLUMN);
        assertThat(entry.bytes()).isEqualTo(QueueEntry.OVERHEAD + 4 + entry.value().array().length);
        QueueEntry refresh = QueueEntry.refresh(entry.key(), 3);
        assertThat(refresh.bytes()).isEqualTo(QueueEntry.OVERHEAD + 4);
        assertThat(refresh.epoch()).isEqualTo(3);
        assertThat(refresh.kind()).isEqualTo(QueueEntry.Kind.REFRESH);
    }

    @Test
    public void testValue()
    {
        QueueEntry entry = QueueEntry.of(update(1, "{\"a\":1}", 5), COLUMN);
        assertThat(entry.kind()).isEqualTo(QueueEntry.Kind.WRITE);
        assertThat(entry.isDeletion()).isFalse();
        assertThat(entry.timestamp()).isEqualTo(5);
        assertThat(entry.ttl()).isZero();
        assertThat(entry.localDeletionTime()).isEqualTo(Cell.NO_DELETION_TIME);
        assertThat(entry.value()).isEqualTo(ByteBuffer.wrap("{\"a\":1}".getBytes()));
    }

    @Test
    public void testExpiringValue()
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(TABLE, 1).timestamp(5).ttl(60)
                                                               .nowInSec(1000);
        builder.row().add("doc", "{}");
        QueueEntry entry = QueueEntry.of(builder.build(), COLUMN);
        assertThat(entry.ttl()).isEqualTo(60);
        assertThat(entry.localDeletionTime()).isEqualTo(1060);
        assertThat(entry.isDeletion()).isFalse();
    }

    @Test
    public void testCellTombstone()
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(TABLE, 1).timestamp(5).nowInSec(1000);
        builder.row().delete("doc");
        QueueEntry entry = QueueEntry.of(builder.build(), COLUMN);
        assertThat(entry.isDeletion()).isTrue();
        assertThat(entry.timestamp()).isEqualTo(5);
        assertThat(entry.localDeletionTime()).isEqualTo(1000);
        assertThat(entry.value()).isNull();
    }

    @Test
    public void testDeletionWinsAtTheSameTimestamp()
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(TABLE, 1).timestamp(5).nowInSec(1000);
        builder.delete();
        PartitionUpdate deletion = builder.build();
        PartitionUpdate value = update(1, "{}", 5);
        QueueEntry entry = QueueEntry.of(PartitionUpdate.merge(java.util.List.of(deletion, value)), COLUMN);
        assertThat(entry.isDeletion()).isTrue();
        assertThat(entry.timestamp()).isEqualTo(5);

        QueueEntry newer = QueueEntry.of(PartitionUpdate.merge(java.util.List.of(deletion, update(1, "{}", 6))),
                                         COLUMN);
        assertThat(newer.isDeletion()).isFalse();
        assertThat(newer.timestamp()).isEqualTo(6);
    }

    @Test
    public void testUpdateWithoutCellNorDeletion()
    {
        assertThat(QueueEntry.of(PartitionUpdate.emptyUpdate(TABLE, QueueFixture.decorated(1)), COLUMN)).isNull();
    }
}
