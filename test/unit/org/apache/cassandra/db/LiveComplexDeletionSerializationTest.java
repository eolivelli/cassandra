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

package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;

import com.google.common.primitives.Bytes;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.net.MessagingService.VERSION_30;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_50;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_10;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_11;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_12;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_20;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A row with a complex deletion on one column writes a deletion time for all of its complex columns, so the other ones
 * write a LIVE deletion. An HCD 1.x reader only decodes it as LIVE from a local deletion time of
 * {@link Integer#MAX_VALUE}. These tests pin the bytes: HCD 1.x hides the difference from its rows, see
 * {@code LiveComplexDeletionUpgradeTest}.
 */
public class LiveComplexDeletionSerializationTest
{
    private static final String KEYSPACE = "live_complex_deletion";
    private static final String TABLE = "t";
    private static final String SIMPLE_TABLE = "simple";
    private static final long TIMESTAMP = 1_700_000_000_000_000L;
    private static final long DELETED_AT = TIMESTAMP - 1;
    private static final long LOCAL_DELETION_TIME = 1_700_000_000L;

    private static final int[] PRE_50_MESSAGING_VERSIONS = { VERSION_40, VERSION_DS_10, VERSION_DS_11, VERSION_DS_12 };
    private static final int[] MESSAGING_VERSIONS_FROM_50 = { VERSION_50, VERSION_DS_20 };

    private static TableMetadata metadata;
    private static TableMetadata simpleMetadata;
    private static ColumnMetadata l1;
    private static ColumnMetadata l2;

    @BeforeClass
    public static void setup()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    TableMetadata.builder(KEYSPACE, TABLE)
                                                 .addPartitionKeyColumn("k", Int32Type.instance)
                                                 .addRegularColumn("l1", ListType.getInstance(Int32Type.instance, true))
                                                 .addRegularColumn("l2", ListType.getInstance(Int32Type.instance, true))
                                                 .compression(CompressionParams.noCompression()),
                                    TableMetadata.builder(KEYSPACE, SIMPLE_TABLE)
                                                 .addPartitionKeyColumn("k", Int32Type.instance)
                                                 .addRegularColumn("v", Int32Type.instance));
        metadata = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE).metadata();
        simpleMetadata = Keyspace.open(KEYSPACE).getColumnFamilyStore(SIMPLE_TABLE).metadata();
        l1 = metadata.getColumn(ByteBufferUtil.bytes("l1"));
        l2 = metadata.getColumn(ByteBufferUtil.bytes("l2"));
    }

    @Test
    public void testDeletionTimeDecodedByPre50Reader() throws IOException
    {
        // includes the version of the "nb" sstables
        EncodingStats stats = new EncodingStats(TIMESTAMP, LOCAL_DELETION_TIME, 0);
        for (boolean forSSTable : new boolean[]{ true, false })
        {
            SerializationHeader header = header(forSSTable, stats);
            for (int version : new int[]{ VERSION_30, VERSION_40, VERSION_DS_10, VERSION_DS_11, VERSION_DS_12 })
            {
                assertThat(decodeAsPre50Reader(header, stats, DeletionTime.LIVE, version)).isEqualTo(Integer.MAX_VALUE);
                assertThat(readBack(header, DeletionTime.LIVE, version)).isEqualTo(DeletionTime.LIVE);
            }
            for (int version : MESSAGING_VERSIONS_FROM_50)
                assertThat(readBack(header, DeletionTime.LIVE, version)).isEqualTo(DeletionTime.LIVE);
        }
    }

    @Test
    public void testNonLiveDeletionTimeDoesNotDependOnVersion() throws IOException
    {
        EncodingStats stats = new EncodingStats(TIMESTAMP, LOCAL_DELETION_TIME, 0);
        SerializationHeader header = header(false, stats);
        DeletionTime deletion = DeletionTime.build(DELETED_AT, LOCAL_DELETION_TIME + 5);
        byte[] expected = encode(header, deletion, VERSION_DS_20);
        for (int version : PRE_50_MESSAGING_VERSIONS)
        {
            assertThat(encode(header, deletion, version)).isEqualTo(expected);
            assertThat(decodeAsPre50Reader(header, stats, deletion, version)).isEqualTo((int) deletion.localDeletionTime());
        }
    }

    @Test
    public void testLiveDeletionTimeWithMinimumAtTheLastEncodableValue() throws IOException
    {
        EncodingStats stats = new EncodingStats(TIMESTAMP, Integer.MAX_VALUE, 0);
        assertThat(decodeAsPre50Reader(header(false, stats), stats, DeletionTime.LIVE, VERSION_DS_11)).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void testMessageWithMinimumPast2038IsRefusedBelow50() throws IOException
    {
        for (long minLocalDeletionTime : new long[]{ Integer.MAX_VALUE + 1L, -1L })
        {
            SerializationHeader header = header(false, new EncodingStats(TIMESTAMP, minLocalDeletionTime, 0));

            for (int version : PRE_50_MESSAGING_VERSIONS)
            {
                assertThatThrownBy(() -> header.deletionTimeSerializedSize(DeletionTime.LIVE, version)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> encode(header, DeletionTime.LIVE, version)).isInstanceOf(IllegalStateException.class);
            }

            for (int version : MESSAGING_VERSIONS_FROM_50)
                assertThat(readBack(header, DeletionTime.LIVE, version)).isEqualTo(DeletionTime.LIVE);
        }
    }

    /**
     * BTI {@code cc} sstables can hold expiration times after 2038 outside of the storage compatibility modes: this must
     * not fail a flush or a compaction.
     */
    @Test
    public void testSSTableWithMinimumPast2038IsNotRefused() throws IOException
    {
        SerializationHeader header = header(true, new EncodingStats(TIMESTAMP, Integer.MAX_VALUE + 1L, 0));
        assertThat(readBack(header, DeletionTime.LIVE, VERSION_40)).isEqualTo(DeletionTime.LIVE);
    }

    @Test
    public void testPartitionUpdateAtEveryMessagingVersion() throws IOException
    {
        PartitionUpdate update = update();
        for (int version : PRE_50_MESSAGING_VERSIONS)
            assertPartitionUpdate(update, version, pre50Encoding(update.stats()));
        for (int version : MESSAGING_VERSIONS_FROM_50)
            assertPartitionUpdate(update, version, zeroDeltaEncoding(update.stats()));
    }

    private static void assertPartitionUpdate(PartitionUpdate update, int version, byte[] expectedLiveEncoding) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(update, out, version);
            byte[] bytes = out.toByteArray();
            assertThat(bytes).hasSize((int) PartitionUpdate.serializer.serializedSize(update, version));
            assertThat(Bytes.indexOf(bytes, expectedLiveEncoding)).isGreaterThanOrEqualTo(0);

            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                PartitionUpdate deserialized = PartitionUpdate.serializer.deserialize(in, version, DeserializationHelper.Flag.LOCAL);
                assertRow(deserialized.getRow(Clustering.EMPTY));
            }
        }
    }

    @Test
    public void testSSTableVersionsSerializeWithTheLayoutOfTheirReaders()
    {
        assertThat(BigFormat.getInstance().getVersion("nb").dataSerializationVersion()).isEqualTo(VERSION_30);
        assertThat(BtiFormat.getInstance().getVersion("cc").dataSerializationVersion()).isEqualTo(VERSION_40);
        assertThat(BigFormat.getInstance().getVersion("oa").dataSerializationVersion()).isEqualTo(VERSION_50);
        assertThat(BtiFormat.getInstance().getVersion("da").dataSerializationVersion()).isEqualTo(VERSION_50);
    }

    @Test
    public void testSSTableBytes() throws IOException
    {
        assertSSTable(BigFormat.getInstance().getVersion("nb"), true);
        assertSSTable(BtiFormat.getInstance().getVersion("cc"), true);
        assertSSTable(BigFormat.getInstance().getVersion("oa"), false);
        assertSSTable(BtiFormat.getInstance().getVersion("da"), false);
    }

    private static void assertSSTable(Version version, boolean readableByHcd1x) throws IOException
    {
        PartitionUpdate update = update();
        File dir = new File(Files.createTempDirectory("live_complex_deletion"));
        SSTableReader reader = null;
        try
        {
            Descriptor descriptor = new Descriptor(version, dir, KEYSPACE, TABLE, new SequenceBasedSSTableId(1));
            SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), update.stats());
            TableMetadataRef ref = TableMetadataRef.forOfflineTools(metadata);
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, ref);
                 SSTableWriter writer = descriptor.getFormat().getWriterFactory()
                                                  .builder(descriptor)
                                                  .setTableMetadataRef(ref)
                                                  .setKeyCount(1)
                                                  .setSerializationHeader(header)
                                                  .setMetadataCollector(new MetadataCollector(metadata.comparator))
                                                  .addDefaultComponents(Collections.emptySet())
                                                  .build(txn, null))
            {
                writer.append(update.unfilteredIterator());
                writer.finish(false, null);
                txn.finish();
            }

            byte[] data = Files.readAllBytes(descriptor.fileFor(SSTableFormat.Components.DATA).toPath());
            byte[] expected = readableByHcd1x ? pre50Encoding(update.stats()) : zeroDeltaEncoding(update.stats());
            assertThat(Bytes.indexOf(data, expected)).as("%s", version).isGreaterThanOrEqualTo(0);

            reader = SSTableReader.openNoValidation(null, descriptor, ref);
            try (ISSTableScanner scanner = reader.getScanner();
                 UnfilteredRowIterator partition = scanner.next())
            {
                assertRow((Row) partition.next());
            }
        }
        finally
        {
            if (reader != null)
                reader.selfRef().release();
            FileUtils.deleteRecursive(dir);
        }
    }

    @Test
    public void testReadResponseIsSerializedAgainForPre50Coordinator() throws IOException
    {
        PartitionUpdate update = update();
        ReadCommand command = command();
        ReadResponse response = ReadResponse.createDataResponse(iterator(update), command, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);

        assertThat(Bytes.indexOf(serialize(response, MessagingService.current_version), zeroDeltaEncoding(update.stats()))).isGreaterThanOrEqualTo(0);

        for (int version : PRE_50_MESSAGING_VERSIONS)
        {
            byte[] bytes = serialize(response, version);
            assertThat(Bytes.indexOf(bytes, pre50Encoding(update.stats()))).isGreaterThanOrEqualTo(0);

            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                assertResponse(ReadResponse.serializer.deserialize(in, version), command);
            }
        }

        // serializing for an older coordinator leaves the local response as it was
        assertThat(Bytes.indexOf(serialize(response, VERSION_DS_20), zeroDeltaEncoding(update.stats()))).isGreaterThanOrEqualTo(0);
        assertResponse(response, command);
    }

    @Test
    public void testMultiRangeReadResponseIsSerializedAgainForPre50Coordinator() throws IOException
    {
        PartitionUpdate update = update();
        PartitionRangeReadCommand rangeCommand = PartitionRangeReadCommand.allDataRead(metadata, FBUtilities.nowInSeconds());
        List<AbstractBounds<PartitionPosition>> ranges = Collections.singletonList(new Bounds<>(update.partitionKey(), update.partitionKey()));
        MultiRangeReadCommand command = MultiRangeReadCommand.create(rangeCommand, ranges, true);
        ReadResponse response = command.createResponse(iterator(update), null);

        for (int version : PRE_50_MESSAGING_VERSIONS)
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                MultiRangeReadResponse.serializer.serialize(response, out, version);
                byte[] bytes = out.toByteArray();
                assertThat(bytes).hasSize((int) MultiRangeReadResponse.serializer.serializedSize(response, version));
                assertThat(Bytes.indexOf(bytes, pre50Encoding(update.stats()))).isGreaterThanOrEqualTo(0);

                try (DataInputBuffer in = new DataInputBuffer(bytes))
                {
                    MultiRangeReadResponse deserialized = (MultiRangeReadResponse) MultiRangeReadResponse.serializer.deserialize(in, version);
                    try (UnfilteredPartitionIterator partitions = deserialized.subrangeResponse(command, ranges.get(0)).makeIterator(rangeCommand))
                    {
                        assertThat(partitions.hasNext()).isTrue();
                        try (UnfilteredRowIterator partition = partitions.next())
                        {
                            assertRow((Row) partition.next());
                        }
                    }
                }
            }
        }

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            MultiRangeReadResponse.serializer.serialize(response, out, VERSION_DS_20);
            assertThat(Bytes.indexOf(out.toByteArray(), zeroDeltaEncoding(update.stats()))).isGreaterThanOrEqualTo(0);
        }
    }

    @Test
    public void testOnlyComplexColumnsAcrossThe50BoundaryAreSerializedAgain()
    {
        ColumnFilter complex = ColumnFilter.all(metadata);
        ColumnFilter simple = ColumnFilter.all(simpleMetadata);

        assertThat(ReadResponse.needsReserialization(complex, VERSION_DS_20, VERSION_DS_11)).isTrue();
        assertThat(ReadResponse.needsReserialization(complex, VERSION_DS_20, VERSION_40)).isTrue();
        assertThat(ReadResponse.needsReserialization(complex, VERSION_DS_20, VERSION_DS_20)).isFalse();
        assertThat(ReadResponse.needsReserialization(complex, VERSION_DS_20, VERSION_50)).isFalse();
        assertThat(ReadResponse.needsReserialization(complex, VERSION_DS_11, VERSION_DS_11)).isFalse();
        assertThat(ReadResponse.needsReserialization(simple, VERSION_DS_20, VERSION_DS_11)).isFalse();
    }

    @Test
    public void testResponseOfTableWithoutComplexColumnsKeepsItsBytes() throws IOException
    {
        ColumnMetadata v = simpleMetadata.getColumn(ByteBufferUtil.bytes("v"));
        Row row = BTreeRow.singleCellRow(Clustering.EMPTY, BufferCell.live(v, TIMESTAMP, ByteBufferUtil.bytes(1)));
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(simpleMetadata, Util.dk("k"), row);
        ReadCommand command = SinglePartitionReadCommand.fullPartitionRead(simpleMetadata, FBUtilities.nowInSeconds(), update.partitionKey());
        ReadResponse response = ReadResponse.createDataResponse(iterator(update), command, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);

        assertThat(serialize(response, VERSION_DS_11)).isEqualTo(serialize(response, VERSION_DS_20));
    }

    /**
     * A response that fails to serialize at a coordinator's version must not fail for the others.
     */
    @Test
    public void testResponseWithMinimumPast2038IsRefusedForPre50Coordinator() throws IOException
    {
        long past2038 = Integer.MAX_VALUE + 1L;
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.EMPTY);
        builder.addComplexDeletion(l1, DeletionTime.build(DELETED_AT, past2038));
        builder.addCell(listCell(l2, 2));
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(metadata, Util.dk("k"), builder.build());
        assertThat(update.stats().minLocalDeletionTime).isEqualTo(past2038);

        ReadResponse response = ReadResponse.createDataResponse(iterator(update), command(), RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);

        assertThatThrownBy(() -> ReadResponse.serializer.serializedSize(response, VERSION_DS_11)).isInstanceOf(IllegalStateException.class);
        assertThat(serialize(response, VERSION_DS_20)).isNotEmpty();
    }

    private static void assertResponse(ReadResponse response, ReadCommand command)
    {
        try (UnfilteredPartitionIterator partitions = response.makeIterator(command);
             UnfilteredRowIterator partition = partitions.next())
        {
            assertRow((Row) partition.next());
        }
    }

    private static void assertRow(Row row)
    {
        assertThat(row.getComplexColumnData(l1).complexDeletion()).isEqualTo(DeletionTime.build(DELETED_AT, LOCAL_DELETION_TIME));
        assertThat(row.getComplexColumnData(l2).complexDeletion()).isEqualTo(DeletionTime.LIVE);
        assertThat(row.getComplexColumnData(l1).cellsCount()).isEqualTo(1);
        assertThat(row.getComplexColumnData(l2).cellsCount()).isEqualTo(1);
    }

    private static byte[] serialize(ReadResponse response, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadResponse.serializer.serialize(response, out, version);
            byte[] bytes = out.toByteArray();
            assertThat(bytes).hasSize((int) ReadResponse.serializer.serializedSize(response, version));
            return bytes;
        }
    }

    private static PartitionUpdate update()
    {
        // UPDATE t SET l1 = [1], l2 = l2 + [2] WHERE k = 'k'
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.EMPTY);
        builder.addComplexDeletion(l1, DeletionTime.build(DELETED_AT, LOCAL_DELETION_TIME));
        builder.addCell(listCell(l1, 1));
        builder.addCell(listCell(l2, 2));
        return PartitionUpdate.singleRowUpdate(metadata, Util.dk("k"), builder.build());
    }

    private static BufferCell listCell(ColumnMetadata column, int value)
    {
        CellPath path = CellPath.create(ByteBuffer.wrap(TimeUUID.Generator.nextTimeUUIDAsBytes()));
        return BufferCell.live(column, TIMESTAMP, ByteBufferUtil.bytes(value), path);
    }

    private static ReadCommand command()
    {
        return SinglePartitionReadCommand.fullPartitionRead(metadata, FBUtilities.nowInSeconds(), Util.dk("k"));
    }

    private static UnfilteredPartitionIterator iterator(PartitionUpdate update)
    {
        return new SingletonUnfilteredPartitionIterator(update.unfilteredIterator());
    }

    private static SerializationHeader header(boolean forSSTable, EncodingStats stats)
    {
        return new SerializationHeader(forSSTable, metadata, metadata.regularAndStaticColumns(), stats);
    }

    private static byte[] pre50Encoding(EncodingStats stats) throws IOException
    {
        return liveEncoding(stats, Integer.MAX_VALUE - (int) stats.minLocalDeletionTime);
    }

    private static byte[] zeroDeltaEncoding(EncodingStats stats) throws IOException
    {
        return liveEncoding(stats, 0);
    }

    private static byte[] liveEncoding(EncodingStats stats, int localDeletionTimeDelta) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            header(false, stats).writeTimestamp(Long.MIN_VALUE, out);
            out.writeUnsignedVInt32(localDeletionTimeDelta);
            return out.toByteArray();
        }
    }

    private static byte[] encode(SerializationHeader header, DeletionTime deletion, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            header.writeDeletionTime(deletion, out, version);
            byte[] bytes = out.toByteArray();
            assertThat(bytes).hasSize((int) header.deletionTimeSerializedSize(deletion, version));
            return bytes;
        }
    }

    private static DeletionTime readBack(SerializationHeader header, DeletionTime deletion, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(encode(header, deletion, version)))
        {
            return header.readDeletionTime(in);
        }
    }

    /**
     * What HCD 1.x reads: {@code (int) in.readUnsignedVInt() + minLocalDeletionTime}, on ints.
     */
    private static int decodeAsPre50Reader(SerializationHeader header, EncodingStats stats, DeletionTime deletion, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(encode(header, deletion, version)))
        {
            header.skipTimestamp(in);
            return (int) in.readUnsignedVInt() + (int) stats.minLocalDeletionTime;
        }
    }
}
