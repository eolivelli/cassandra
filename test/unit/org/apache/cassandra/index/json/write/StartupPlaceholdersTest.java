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
import java.util.ArrayList;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.index.json.write.QueueFixture.LIMITS;
import static org.apache.cassandra.index.json.write.QueueFixture.NONCE;
import static org.apache.cassandra.index.json.write.QueueFixture.decorated;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The documents that a start of the node replaces by placeholders: those of the epochs that were open, and no other.
 */
public class StartupPlaceholdersTest
{
    /** The epochs of the second boot. */
    private static final long BOOT = MemtableEpochs.lastBefore(2);
    private static final DocumentVersion VALUE = DocumentVersion.of(10, Long.MAX_VALUE, 0, Long.MAX_VALUE,
                                                                    ByteBufferUtil.bytes("{}"));
    private static final DocumentVersion DELETION = DocumentVersion.of(11, 1000, 0, 1000, null);

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private QueueFixture.Shard shard;
    private DocumentBuilder builder;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void open() throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, Long.MAX_VALUE, 1, QueueFixture::lucene);
        shard = fixture.addShard("data", ShardRole.SERVING, 10);
        builder = new DocumentBuilder(DocumentSettings.builder().limits(LIMITS).vectorIndexes(List.of(NONCE)).build(),
                                      shard.shard.dedicatedPaths());
    }

    @After
    public void close() throws Exception
    {
        fixture.close();
    }

    private static DocumentKey key(int key)
    {
        return DocumentBuilder.key(decorated(key).getKey(), decorated(key).getToken().getLongValue());
    }

    private DocumentUpdate live(int key, long epoch, boolean isLate)
    {
        return DocumentUpdate.replace(builder.rejected(key(key), new DocumentStamp(VALUE, epoch, isLate)));
    }

    private void apply(List<DocumentUpdate> updates) throws IOException
    {
        assertThat(shard.shard.engine().apply(updates).rejections()).isEmpty();
        shard.shard.engine().refresh();
    }

    private static long epochOf(ShardReader reader, int key) throws IOException
    {
        return reader.lookup(key(key)).longValue(Fields.EPOCH);
    }

    private static void checkPlaceholder(ShardReader reader, int key, DocumentVersion version, boolean isLate)
    throws IOException
    {
        StoredDocument document = reader.lookup(key(key));
        VersionMap.Entry entry = VersionMap.Entry.of(document);
        assertThat(entry.isPlaceholder()).isTrue();
        assertThat(entry.version()).isEqualTo(version);
        assertThat(entry.isLate()).isEqualTo(isLate);
        assertThat(entry.epoch()).isZero();
        assertThat(document.isTombstone()).isFalse();
        assertThat(document.hasValue(Fields.RECHECK)).isTrue();
        assertThat(document.longValue(Fields.LOCAL_DELETION_TIME)).isEqualTo(Long.MAX_VALUE);
        assertThat(document.longValue(Fields.PURGE_BASE)).isEqualTo(Long.MAX_VALUE);
        assertThat(document.longValue(FieldDescription.vectorId(NONCE))).isEqualTo(-1);
    }

    @Test
    public void testDocumentsOfOpenEpochs() throws Exception
    {
        apply(List.of(live(1, BOOT + 3, false),
                      live(2, BOOT + 4, false),
                      DocumentUpdate.replace(builder.tombstone(key(3), new DocumentStamp(DELETION, BOOT + 4, false))),
                      live(4, BOOT + 6, true),
                      live(5, BOOT + 5, false),
                      live(6, BOOT + 7, false),
                      live(7, 0, false),
                      live(8, BOOT + 9, false),
                      DocumentUpdate.replace(builder.placeholder(key(9), null, false, PathIndexValues.NONE))));
        // the epochs 5 and 7 ended before 4 and 6
        StartupPlaceholders placeholders = new StartupPlaceholders(BOOT + 3, List.of(BOOT + 5, BOOT + 7),
                                                                   MemtableEpochs.lastBefore(3));
        assertThat(placeholders.replace(shard.shard, builder, 4, () -> false)).isEqualTo(4);
        shard.shard.commit(3, 1);
        shard.shard.close();

        try (IndexShard opened = IndexShard.open(fixture.factory, shard.directory, QueueFixture.PARTITIONER, 10);
             ShardReader reader = opened.engine().acquireReader())
        {
            checkPlaceholder(reader, 2, VALUE, false);
            checkPlaceholder(reader, 3, DELETION, false);
            checkPlaceholder(reader, 4, VALUE, true);
            checkPlaceholder(reader, 8, VALUE, false);
            assertThat(epochOf(reader, 1)).isEqualTo(BOOT + 3);
            assertThat(epochOf(reader, 5)).isEqualTo(BOOT + 5);
            assertThat(epochOf(reader, 6)).isEqualTo(BOOT + 7);
            assertThat(reader.lookup(key(7)).hasValue(Fields.REINDEX)).isFalse();
            // a second start with the same epochs open finds nothing more
            assertThat(placeholders.replace(opened, builder, 0, () -> false)).isZero();
        }
    }

    @Test
    public void testNoOpenEpoch() throws Exception
    {
        apply(List.of(live(1, BOOT + 3, false)));
        long last = MemtableEpochs.lastBefore(3);
        assertThat(new StartupPlaceholders(last, List.of(), last).replace(shard.shard, builder, 0, () -> false))
            .isZero();
    }

    @Test
    public void testManyDocuments() throws Exception
    {
        int count = 2500;
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int key = 0; key < count; key++)
            updates.add(live(key, BOOT + 1, false));
        apply(updates);
        StartupPlaceholders placeholders = new StartupPlaceholders(BOOT, List.of(), MemtableEpochs.lastBefore(3));
        assertThatThrownBy(() -> placeholders.replace(shard.shard, builder, count, () -> true))
            .isInstanceOf(OperationStoppedException.class);
        assertThat(placeholders.replace(shard.shard, builder, count - 1, () -> false)).isEqualTo(-1);
        assertThat(placeholders.replace(shard.shard, builder, count, () -> false)).isEqualTo(count);
        shard.shard.engine().refresh();
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            for (int key = 0; key < count; key++)
                checkPlaceholder(reader, key, VALUE, false);
        }
    }
}
