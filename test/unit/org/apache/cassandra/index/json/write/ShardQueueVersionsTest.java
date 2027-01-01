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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.partitions.BTreePartitionUpdate;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.document.PathIndexer;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.LIMITS;
import static org.apache.cassandra.index.json.write.QueueFixture.NONCE;
import static org.apache.cassandra.index.json.write.QueueFixture.TABLE;
import static org.apache.cassandra.index.json.write.QueueFixture.decorated;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The versions of the documents that a queue applies: the rules of the base table whatever the order of arrival, the
 * lookup in the version map then in the reader, the kinds of updates, and the vectors that placeholders keep.
 */
public class ShardQueueVersionsTest
{
    private static final long NO_TARGET = Long.MAX_VALUE;
    private static final long NOW = 1_000_000;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private QueueFixture.Shard shard;
    private ShardQueue queue;
    private int nextKey;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void close() throws Exception
    {
        if (fixture != null)
            fixture.close();
    }

    private void open() throws IOException
    {
        open(QueueFixture::factory);
    }

    private void open(Function<IoListener, ShardEngine.Factory> engines) throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1, engines);
        fixture.vectorIndexes = List.of(NONCE);
        shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        queue = shard.queue;
    }

    private static Cell<?> value(long timestamp, String json)
    {
        return BufferCell.live(COLUMN, timestamp, ByteBufferUtil.bytes(json));
    }

    private static Cell<?> expiring(long timestamp, int ttl, String json)
    {
        return BufferCell.expiring(COLUMN, timestamp, ttl, NOW, ByteBufferUtil.bytes(json));
    }

    private static Cell<?> expiringAt(long timestamp, int ttl, long localDeletionTime, String json)
    {
        return new BufferCell(COLUMN, timestamp, ttl, localDeletionTime, ByteBufferUtil.bytes(json), null);
    }

    private static Cell<?> deletion(long timestamp, long localDeletionTime)
    {
        return BufferCell.tombstone(COLUMN, timestamp, localDeletionTime);
    }

    private static QueueEntry entry(int key, Cell<?> cell)
    {
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(TABLE, decorated(key),
                                                                 BTreeRow.singleCellRow(Clustering.EMPTY, cell));
        return QueueEntry.of(update, COLUMN);
    }

    private void offer(QueueEntry entry, Lane lane)
    {
        assertThat(queue.offer(entry, lane)).isTrue();
    }

    /** Applies what is queued, refresh entries that the rules queue included, in batches of at most these entries. */
    private void drain(int maxEntries) throws IOException
    {
        for (int part = queue.claim(1, NO_TARGET); part >= 0; part = queue.claim(1, NO_TARGET))
        {
            List<QueueEntry> batch = queue.take(part, maxEntries, Long.MAX_VALUE);
            queue.apply(batch);
            queue.release(part, batch);
        }
    }

    @Nullable
    private StoredDocument stored(ShardReader reader, int key) throws IOException
    {
        return reader.lookup(DocumentBuilder.key(QueueFixture.decorated(key).getKey(),
                                                 QueueFixture.token(key).getLongValue()));
    }

    /** @return the version of the stored document, null for a placeholder without one */
    @Nullable
    private DocumentVersion storedVersion(int key) throws IOException
    {
        queue.refresh();
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            StoredDocument document = stored(reader, key);
            assertThat(document).isNotNull();
            VersionMap.Entry entry = VersionMap.Entry.of(document);
            return entry.isPlaceholder() ? null : entry.version();
        }
    }

    /**
     * The entries of one key, applied in every order, one batch each, all in one batch, or with a refresh after each,
     * end with the document of what the base table keeps when it merges the same updates: when two of them tie,
     * the refresh entry that the placeholder asks for reads it, as does a refresh entry among them.
     */
    @Test
    public void testOrderOfArrivalDoesNotChangeTheDocument() throws Exception
    {
        open();
        checkAllPermutations();
    }

    /** What comes again after the tokens were deleted is older than what was deleted, and no refresh has shown that. */
    @Test
    public void testAnOlderWriteAfterTheTokensWereDeleted() throws IOException
    {
        open();
        for (boolean isShown : new boolean[]{ true, false })
        {
            offer(entry(1, value(20, "{}")), Lane.LIVE);
            drain(10);
            if (isShown)
                queue.refresh();
            queue.deleteTokens(TokenIntervals.ALL);
            shard.beforeRefresh = () -> { throw new IOException("test"); };
            assertThatThrownBy(() -> queue.refresh()).hasMessage("test");
            shard.beforeRefresh = () -> {};
            offer(entry(1, value(10, "{}")), Lane.LIVE);
            drain(10);
            assertThat(storedVersion(1).timestamp()).isEqualTo(10);
        }
    }

    /**
     * The same on Lucene, where the stored documents are read from its segments.
     */
    @Test
    public void testOrderOfArrivalOnLucene() throws Exception
    {
        open(QueueFixture::lucene);
        checkAllPermutations();
    }

    private void checkAllPermutations() throws IOException
    {
        // later timestamps, a deletion over a value, expiring over live, the higher deletion time, the lower TTL
        checkPermutations(cell(value(10, "{\"a\":1}")), cell(value(20, "{\"a\":2}")), cell(deletion(15, NOW)),
                          cell(expiring(20, 100, "{\"a\":3}")));
        checkPermutations(cell(deletion(10, NOW)), cell(deletion(10, NOW + 1)),
                          cell(expiring(10, 100, "{\"a\":1}")), cell(value(9, "{}")));
        checkPermutations(cell(expiring(10, 100, "{\"a\":1}")), cell(expiring(10, 50, "{\"a\":2}")),
                          cell(expiring(10, 50, "{\"a\":2}")), cell(value(10, "{\"a\":1}")));
        checkPermutations(cell(expiringAt(10, 100, NOW + 100, "{\"a\":1}")),
                          cell(expiringAt(10, 50, NOW + 100, "{\"a\":2}")), cell(value(10, "{}")));
        // the same write again
        checkPermutations(cell(value(10, "{\"a\":1}")), cell(value(10, "{\"a\":1}")),
                          cell(value(5, "{\"a\":0}")));
        // partition and row deletions, also with a cell in the same update, at the timestamps of the values
        checkPermutations(partitionDeletion(10, NOW), cell(value(10, "{\"a\":1}")),
                          cell(expiring(10, 100, "{\"a\":2}")), rowDeletion(5, NOW));
        checkPermutations(rowDeletion(10, NOW), cell(value(10, "{\"a\":1}")), cell(value(11, "{\"a\":2}")),
                          partitionDeletion(11, NOW + 1));
        checkPermutations(deletionWithCell(10, value(10, "{\"a\":1}")),
                          deletionWithCell(10, value(11, "{\"a\":2}")), cell(deletion(11, NOW)),
                          partitionDeletion(9, NOW));
        // two values that only the base table can compare
        checkPermutations(cell(value(10, "{\"a\":1}")), cell(value(10, "{\"a\":2}")), cell(value(5, "{}")));
        checkPermutations(cell(value(10, "{\"a\":1}")), cell(value(10, "{\"a\":2}")),
                          cell(value(20, "{\"a\":3}")));
        // a legacy expiring cell against an expiring one of the same timestamp, which the base table keeps
        checkPermutations(cell(legacy(10, 50, "{\"a\":1}")), cell(expiringAt(10, 50, NOW + 50, "{\"a\":2}")));
        checkPermutations(cell(legacy(10, 50, "{\"a\":1}")), cell(value(10, "{\"a\":2}")),
                          cell(deletion(9, NOW)));
        // a refresh entry, in its own lane
        checkPermutations(cell(value(10, "{\"a\":1}")), null, cell(value(20, "{\"a\":2}")));
    }

    /** An update of a key. */
    private interface Write
    {
        PartitionUpdate of(int key);
    }

    private static Write cell(Cell<?> cell)
    {
        return key -> PartitionUpdate.singleRowUpdate(TABLE, decorated(key),
                                                      BTreeRow.singleCellRow(Clustering.EMPTY, cell));
    }

    private static Write partitionDeletion(long timestamp, long localDeletionTime)
    {
        return key -> BTreePartitionUpdate.fullPartitionDelete(TABLE, decorated(key), timestamp, localDeletionTime);
    }

    private static Write rowDeletion(long timestamp, long localDeletionTime)
    {
        Row.Deletion deletion = Row.Deletion.regular(DeletionTime.build(timestamp, localDeletionTime));
        return key -> PartitionUpdate.singleRowUpdate(TABLE, decorated(key),
                                                      BTreeRow.emptyDeletedRow(Clustering.EMPTY, deletion));
    }

    /** A partition deletion and a cell in one update. */
    private static Write deletionWithCell(long timestamp, Cell<?> cell)
    {
        return key -> PartitionUpdate.merge(List.of(partitionDeletion(timestamp, NOW).of(key), cell(cell).of(key)));
    }

    private static Cell<?> legacy(long timestamp, int ttl, String json)
    {
        return new BufferCell(COLUMN, timestamp, ttl, CellData.INVALID_DELETION_TIME, ByteBufferUtil.bytes(json), null);
    }

    /**
     * @param writes null for a refresh entry
     */
    private void checkPermutations(Write... writes) throws IOException
    {
        List<int[]> orders = new ArrayList<>();
        permutations(new int[writes.length], new boolean[writes.length], 0, orders);
        for (int[] order : orders)
        {
            for (int mode = 0; mode < 3; mode++)
            {
                int key = nextKey++;
                List<PartitionUpdate> updates = new ArrayList<>();
                for (int i : order)
                {
                    QueueEntry entry;
                    if (writes[i] == null)
                    {
                        entry = QueueEntry.refresh(decorated(key), 0);
                    }
                    else
                    {
                        // the base table has the update before its entry is queued
                        PartitionUpdate update = writes[i].of(key);
                        updates.add(update);
                        fixture.rows.put(QueueEntry.of(PartitionUpdate.merge(updates), COLUMN), 0);
                        entry = QueueEntry.of(update, COLUMN);
                    }
                    offer(entry, writes[i] == null ? Lane.REFRESH : Lane.LIVE);
                    if (mode != 1)
                        drain(1);
                    if (mode == 2)
                        queue.refresh();
                }
                drain(100);
                DocumentVersion version = storedVersion(key);
                String context = "order " + Arrays.toString(order) + ", mode " + mode;
                assertThat(version).as(context).isNotNull();
                assertKept(version, PartitionUpdate.merge(updates), context);
            }
        }
    }

    /**
     * Checks a version against what the base table keeps of the merged updates: the cell of the column when no
     * deletion of the partition or of the row removes it, else that deletion.
     */
    private static void assertKept(DocumentVersion version, PartitionUpdate merged, String context)
    {
        DeletionTime deletion = merged.partitionLevelDeletion();
        Row row = merged.getRow(Clustering.EMPTY);
        if (row != null && row.deletion().time().supersedes(deletion))
            deletion = row.deletion().time();
        Cell<?> cell = row == null ? null : row.getCell(COLUMN);
        if (cell == null || deletion.deletes(cell))
        {
            assertThat(version.isDeletion()).as(context).isTrue();
            assertThat(version.timestamp()).as(context).isEqualTo(deletion.markedForDeleteAt());
            return;
        }
        assertThat(version.timestamp()).as(context).isEqualTo(cell.timestamp());
        assertThat(version.isDeletion()).as(context).isEqualTo(cell.isTombstone());
        if (cell.isTombstone())
        {
            assertThat(version.localDeletionTime()).as(context).isEqualTo(cell.localDeletionTime());
            return;
        }
        boolean legacy = cell.localDeletionTime() == CellData.INVALID_DELETION_TIME;
        assertThat(version.ttl()).as(context).isEqualTo(cell.ttl());
        assertThat(version.localDeletionTime()).as(context)
                                               .isEqualTo(cell.isExpiring() && !legacy ? cell.localDeletionTime()
                                                                                       : Long.MAX_VALUE);
        assertThat(version.hasSameValue(DocumentVersion.of(0, 0, 0, 0, cell.buffer()))).as(context).isTrue();
    }

    private static void permutations(int[] order, boolean[] used, int at, List<int[]> orders)
    {
        if (at == order.length)
        {
            orders.add(order.clone());
            return;
        }
        for (int i = 0; i < order.length; i++)
        {
            if (used[i])
                continue;
            used[i] = true;
            order[at] = i;
            permutations(order, used, at + 1, orders);
            used[i] = false;
        }
    }

    /**
     * A key that has no document is added; one that has a document, in the version map or in the reader, replaced; an
     * older write found in either is skipped.
     */
    @Test
    public void testLookupInTheVersionMapThenInTheReader() throws Exception
    {
        open();
        offer(entry(1, value(10, "{\"a\":1}")), Lane.LIVE);
        drain(100);
        offer(entry(1, value(20, "{\"a\":2}")), Lane.LIVE);
        offer(entry(1, value(15, "{\"a\":0}")), Lane.LIVE);
        drain(1);
        assertThat(shard.applied).extracting(DocumentUpdate::kind)
                                 .containsExactly(DocumentUpdate.Kind.ADD, DocumentUpdate.Kind.REPLACE);
        assertThat(queue.versions().get(key(1)).version().timestamp()).isEqualTo(20);

        assertThat(queue.refresh()).isTrue();
        assertThat(queue.versions().get(key(1))).isNull();
        assertThat(queue.versions().bytes()).isZero();
        offer(entry(1, value(18, "{\"a\":0}")), Lane.LIVE);
        offer(entry(1, value(30, "{\"a\":3}")), Lane.LIVE);
        drain(1);
        assertThat(shard.applied).extracting(DocumentUpdate::kind)
                                 .containsExactly(DocumentUpdate.Kind.ADD, DocumentUpdate.Kind.REPLACE,
                                                  DocumentUpdate.Kind.REPLACE);
        assertThat(storedVersion(1).timestamp()).isEqualTo(30);
        assertThat(shard.shard.engine().statistics().liveDocuments()).isEqualTo(1);
    }

    private static DocumentKey key(int key)
    {
        return DocumentBuilder.key(decorated(key).getKey(), QueueFixture.token(key).getLongValue());
    }

    /**
     * A refresh that returns between the lookup of a key in the version map and its lookup in the reader: the map has
     * forgotten the key, and the reader acquired before that refresh does not show it. The lookup acquires the reader
     * again, so the write replaces the document rather than add a second one.
     */
    @Test
    public void testRefreshBetweenTheMapAndTheReader() throws Exception
    {
        open();
        offer(entry(2, value(10, "{\"a\":1}")), Lane.LIVE);
        drain(100);
        assertThat(queue.versions().get(key(2))).isNotNull();
        AtomicBoolean refreshed = new AtomicBoolean();
        shard.beforeLookup = key -> {
            if (refreshed.compareAndSet(false, true))
            {
                try
                {
                    queue.refresh();
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }
        };
        // key 1 acquires the reader, which the refresh then leaves behind; key 2 is in neither
        offer(entry(1, value(10, "{}")), Lane.LIVE);
        offer(entry(2, value(20, "{\"a\":2}")), Lane.LIVE);
        drain(100);
        assertThat(refreshed.get()).isTrue();
        assertThat(shard.applied).extracting(DocumentUpdate::kind)
                                 .containsExactly(DocumentUpdate.Kind.ADD, DocumentUpdate.Kind.ADD,
                                                  DocumentUpdate.Kind.REPLACE);
        assertThat(storedVersion(2).timestamp()).isEqualTo(20);
        assertThat(shard.shard.engine().statistics().liveDocuments()).isEqualTo(2);
    }

    /**
     * The refresh entry of a tie belongs to no write: the placeholder is durable, so the flush of the memtable of the
     * write does not wait for it.
     */
    @Test
    public void testRefreshEntryOfATieHasNoEpoch() throws Exception
    {
        open();
        QueueEntry first = entry(1, value(10, "{\"a\":1}"));
        first.setEpoch(5);
        QueueEntry second = entry(1, value(10, "{\"a\":2}"));
        second.setEpoch(5);
        offer(first, Lane.LIVE);
        offer(second, Lane.LIVE);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 1, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 1, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        queue.flushing(5);
        List<QueueEntry> queued = queue.queuedEntries();
        assertThat(queued).extracting(QueueEntry::kind).containsExactly(QueueEntry.Kind.REFRESH);
        assertThat(queued.get(0).epoch()).isZero();
        assertThat(queued.get(0).lane).isEqualTo(Lane.REFRESH);
    }

    /**
     * Several entries of a key in one batch: only the last change reaches the engine, as an addition when the key had
     * no document, and a tie in the batch leaves a placeholder and a refresh entry.
     */
    @Test
    public void testOneChangePerKeyAndBatch() throws Exception
    {
        open();
        offer(entry(1, value(10, "{\"a\":1}")), Lane.LIVE);
        offer(entry(1, value(20, "{\"a\":2}")), Lane.LIVE);
        offer(entry(1, value(20, "{\"a\":3}")), Lane.LIVE);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        assertThat(shard.applied).hasSize(1);
        DocumentUpdate update = shard.applied.get(0);
        assertThat(update.kind()).isEqualTo(DocumentUpdate.Kind.ADD);
        assertThat(has(update.document(), Fields.REINDEX)).isTrue();
        assertThat(has(update.document(), Fields.VERSION)).isFalse();
        assertThat(longValue(update.document(), FieldDescription.vectorId(NONCE))).isEqualTo(-1);
        List<QueueEntry> queued = queue.queuedEntries();
        assertThat(queued).extracting(QueueEntry::kind).containsExactly(QueueEntry.Kind.REFRESH);
        assertThat(queued.get(0).lane).isEqualTo(Lane.REFRESH);
    }

    /**
     * A placeholder keeps the vector fields of the document it replaces: those of the version map for a key changed
     * since the last refresh, otherwise those that the engine copies from its view; -1 for a key without a document.
     */
    @Test
    public void testPlaceholderKeepsTheVectors() throws Exception
    {
        open();
        DocumentBuilder builder = new DocumentBuilder(DocumentSettings.builder().limits(LIMITS)
                                                                      .vectorIndexes(List.of(NONCE)).build(),
                                                      shard.shard.dedicatedPaths());
        DocumentVersion version = VersionRules.versionOf(entry(1, value(10, "{}")));
        PathIndexValues vector = PathIndexValues.builder().vector(NONCE, 7, 9).build();
        shard.shard.engine().apply(List.of(DocumentUpdate.replace(builder.placeholder(key(1), version, false,
                                                                                      vector))));
        assertThat(queue.refresh()).isTrue();
        shard.applied.clear();

        // the reads fail, so each refresh entry leaves a placeholder
        for (int key = 1; key <= 3; key++)
            fixture.rows.fail(decorated(key), new RuntimeException("unreadable"));
        // unchanged since the refresh, then changed only by placeholders: the vectors of the view
        offer(QueueEntry.refresh(decorated(1), 0), Lane.REFRESH);
        drain(1);
        offer(QueueEntry.refresh(decorated(1), 0), Lane.REFRESH);
        drain(1);
        assertThat(shard.applied).extracting(DocumentUpdate::kind)
                                 .containsExactly(DocumentUpdate.Kind.REPLACE_KEEPING_VECTORS,
                                                  DocumentUpdate.Kind.REPLACE_KEEPING_VECTORS);
        assertThat(storedVectorId(1)).isEqualTo(7);

        // a document written since the refresh: its vectors
        offer(entry(2, value(10, "{}")), Lane.LIVE);
        drain(100);
        shard.applied.clear();
        offer(QueueEntry.refresh(decorated(2), 0), Lane.REFRESH);
        offer(QueueEntry.refresh(decorated(3), 0), Lane.REFRESH);
        drain(1);
        assertThat(shard.applied).extracting(DocumentUpdate::kind)
                                 .containsExactly(DocumentUpdate.Kind.REPLACE, DocumentUpdate.Kind.ADD);
        assertThat(longValue(shard.applied.get(0).document(), FieldDescription.vectorId(NONCE))).isEqualTo(-1);
        assertThat(longValue(shard.applied.get(1).document(), FieldDescription.vectorId(NONCE))).isEqualTo(-1);
        assertThat(storedVectorId(1)).isEqualTo(7);
    }

    private long storedVectorId(int key) throws IOException
    {
        queue.refresh();
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            return stored(reader, key).longValue(FieldDescription.vectorId(NONCE));
        }
    }

    /**
     * A placeholder that keeps a version gives way to that version and to one that wins over it; it stays, and the
     * row is read again, for an older one.
     */
    @Test
    public void testPlaceholderWithAVersion() throws Exception
    {
        open();
        DocumentBuilder builder = new DocumentBuilder(DocumentSettings.builder().limits(LIMITS).build(),
                                                      shard.shard.dedicatedPaths());
        Cell<?> cell = value(10, "{\"a\":1}");
        DocumentVersion version = VersionRules.versionOf(entry(1, cell));
        for (int key = 1; key <= 3; key++)
            shard.shard.engine().apply(List.of(DocumentUpdate.replace(builder.placeholder(key(key), version, false,
                                                                                          PathIndexValues.NONE))));
        queue.refresh();
        shard.applied.clear();
        fixture.rows.put(entry(3, cell), 0);
        offer(entry(1, cell), Lane.LIVE);
        offer(entry(2, value(11, "{}")), Lane.LIVE);
        offer(entry(3, value(9, "{}")), Lane.LIVE);
        drain(1);
        assertThat(storedVersion(1)).isEqualTo(version);
        assertThat(storedVersion(2).timestamp()).isEqualTo(11);
        // the placeholder stayed, and the read of the row gave its document
        assertThat(fixture.rows.reads()).isEqualTo(1);
        assertThat(storedVersion(3)).isEqualTo(version);
        assertThat(shard.appliedKeys()).containsExactly(1, 2, 3);

        // a placeholder that keeps the version of a late document: the same version is written late again
        queue.versions().put(key(4), new VersionMap.Entry(version, 0, true, true, PathIndexValues.NONE));
        offer(entry(4, cell), Lane.LIVE);
        drain(1);
        assertThat(has(shard.applied.get(shard.applied.size() - 1).document(), Fields.LATE)).isTrue();
    }

    /**
     * The value of a legacy cell with an invalid deletion time is indexed as not expiring, and rechecked by every
     * query.
     */
    @Test
    public void testLegacyCellIsRechecked() throws Exception
    {
        open();
        offer(entry(1, new BufferCell(COLUMN, 10, 100, CellData.INVALID_DELETION_TIME, ByteBufferUtil.bytes("{}"),
                                      null)), Lane.LIVE);
        offer(entry(2, value(10, "{}")), Lane.LIVE);
        drain(100);
        assertThat(has(shard.applied.get(0).document(), Fields.RECHECK)).isTrue();
        assertThat(has(shard.applied.get(1).document(), Fields.RECHECK)).isFalse();
        assertThat(storedVersion(1).localDeletionTime()).isEqualTo(Long.MAX_VALUE);
    }

    /**
     * A rejected document keeps the stamp of the document it replaces, the mark of a late write included, and the
     * version map knows it, so an older write is skipped.
     */
    @Test
    public void testRejectedDocumentKeepsTheStamp() throws Exception
    {
        open();
        DocumentBuilder builder = new DocumentBuilder(DocumentSettings.builder().limits(LIMITS).build(),
                                                      shard.shard.dedicatedPaths());
        Cell<?> cell = value(10, "{\"a\":1}");
        QueueEntry first = entry(1, cell);
        DocumentVersion version = VersionRules.versionOf(first);
        DocumentDescription late = builder.document(key(1), new DocumentStamp(version, 5, true), first.value(), false,
                                                    PathIndexer.NONE);
        shard.shard.engine().apply(List.of(DocumentUpdate.replace(late)));
        queue.refresh();
        shard.reject = update -> has(update.document(), Fields.DOCUMENT);

        // the same write in a later open epoch is written again, with the mark
        QueueEntry again = entry(1, cell);
        again.setEpoch(6);
        offer(again, Lane.LIVE);
        drain(100);
        assertThat(queue.rejectedDocuments()).isEqualTo(1);
        DocumentDescription rejected = shard.applied.get(shard.applied.size() - 1).document();
        assertThat(has(rejected, Fields.RECHECK)).isTrue();
        assertThat(has(rejected, Fields.LATE)).isTrue();
        assertThat(longValue(rejected, Fields.EPOCH)).isEqualTo(6);
        VersionMap.Entry entry = queue.versions().get(key(1));
        assertThat(entry.version()).isEqualTo(version);
        assertThat(entry.isLate()).isTrue();

        int applied = shard.applied.size();
        offer(entry(1, value(9, "{}")), Lane.LIVE);
        drain(100);
        assertThat(shard.applied).hasSize(applied);
    }

    /**
     * When the version map of a shard reaches its share of the heap, the shard is refreshed and the map forgets its
     * keys. The share is never below the keys of a few batches, however small the space.
     */
    @Test
    public void testVersionMapOverItsShareRefreshes() throws Exception
    {
        open();
        fixture.versionMapSpace.set(1);
        offer(entry(1, value(10, "{}")), Lane.LIVE);
        drain(100);
        long entryBytes = queue.versions().bytes();
        int below = Math.toIntExact((IndexerPool.VERSION_MAP_FLOOR - 1) / entryBytes);
        assertThat(below).isGreaterThan(IndexerPool.MAX_BATCH);
        for (int key = 2; key <= below; key++)
        {
            offer(entry(key, value(10, "{}")), Lane.LIVE);
            drain(100);
        }
        assertThat(queue.versions().bytes()).isEqualTo(below * entryBytes);
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(stored(reader, 1)).isNull();
        }

        offer(entry(below + 1, value(10, "{}")), Lane.LIVE);
        drain(100);
        assertThat(queue.versions().bytes()).isZero();
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(stored(reader, 1)).isNotNull();
            assertThat(stored(reader, below + 1)).isNotNull();
        }
    }

    private static boolean has(DocumentDescription document, FieldDescription field)
    {
        for (FieldValue value : document.values())
        {
            if (value.field().equals(field))
                return true;
        }
        return false;
    }

    private static long longValue(DocumentDescription document, FieldDescription field)
    {
        for (FieldValue value : document.values())
        {
            if (value.field().equals(field))
                return value.longValue();
        }
        throw new AssertionError(field + " is not in " + document);
    }

    /**
     * The same write again, as a hint or a replay brings it, is written again while the epoch of the stored document
     * is open, and skipped once it has ended: the document is then as durable as the sstable.
     */
    @Test
    public void testSameWriteIsSkippedOnceItsEpochHasEnded() throws Exception
    {
        open();
        Cell<?> cell = value(10, "{\"a\":1}");
        for (long epoch = 1; epoch <= 3; epoch++)
        {
            int applied = shard.applied.size();
            QueueEntry same = entry(1, cell);
            same.setEpoch(epoch);
            offer(same, Lane.LIVE);
            drain(100);
            assertThat(shard.applied).hasSize(epoch < 3 ? applied + 1 : applied);
            // the epoch of the document is still open at the second write, and has ended at the third
            if (epoch == 2)
                fixture.table.endEpoch(epoch);
        }
    }

    /**
     * A replayed write that a placeholder does not give way to leaves it, and the row is not read: the table does not
     * have every row yet.
     */
    @Test
    public void testPlaceholderDuringTheReplay() throws Exception
    {
        open();
        DocumentBuilder builder = new DocumentBuilder(DocumentSettings.builder().limits(LIMITS).build(),
                                                      shard.shard.dedicatedPaths());
        DocumentVersion version = VersionRules.versionOf(entry(1, value(10, "{}")));
        for (int key = 1; key <= 2; key++)
            shard.shard.engine().apply(List.of(DocumentUpdate.replace(builder.placeholder(key(key), version, false,
                                                                                          PathIndexValues.NONE))));
        queue.refresh();
        fixture.pool.writePrepared(true);
        offer(entry(1, value(9, "{}")), Lane.LIVE);
        drain(1);
        assertThat(fixture.rows.reads()).isZero();
        assertThat(storedVersion(1)).isNull();
        fixture.pool.writePrepared(false);
        fixture.rows.put(entry(2, value(10, "{}")), 0);
        offer(entry(2, value(9, "{}")), Lane.LIVE);
        drain(1);
        assertThat(fixture.rows.reads()).isEqualTo(1);
        assertThat(storedVersion(2)).isEqualTo(version);
    }
}
