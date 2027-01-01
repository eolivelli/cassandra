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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32C;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

import static org.apache.cassandra.index.json.vector.StoreTester.openResources;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The header and the checksums of the files of a store, long files, and the files by ordinal.
 */
public class VectorFilesTest
{
    private static final StoreId STORE = new StoreId(StoreTester.NONCE, 3);

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path path;

    @Before
    public void findPath()
    {
        path = folder.getRoot().toPath().resolve("file");
    }

    private FileChannel open() throws IOException
    {
        return FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    private FileChannel create() throws IOException
    {
        Files.deleteIfExists(path);
        return FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    @Test
    public void testHeader() throws IOException
    {
        try (FileChannel file = create())
        {
            file.write(VectorFileHeader.encode(Kind.IDS, STORE, 12));
            int checksum = VectorFileHeader.check(file, path, Kind.IDS, STORE, 12);
            assertThat(checksum).isNotZero();
            assertNotThisFile(file, Kind.TOKENS, STORE, 12);
            assertNotThisFile(file, Kind.IDS, STORE, 13);
            assertNotThisFile(file, Kind.IDS, new StoreId(StoreTester.NONCE, 4), 12);
            assertNotThisFile(file, Kind.IDS, new StoreId("1123456789abcdeffedcba9876543210", 3), 12);
            assertNotThisFile(file, Kind.IDS, new StoreId("0123456789abcdeffedcba9876543211", 3), 12);

            for (int position = 0; position < VectorFileHeader.BYTES; position++)
            {
                ByteBuffer damaged = VectorFileHeader.encode(Kind.IDS, STORE, 12);
                damaged.put(position, (byte) ~damaged.get(position));
                file.write(damaged, 0);
                assertThatThrownBy(() -> VectorFileHeader.check(file, path, Kind.IDS, STORE, 12))
                .isInstanceOf(CorruptVectorFileException.class)
                .hasMessageContaining(position < 8 ? "is not a file of a vector store" : "does not match its checksum");
            }

            file.write(headerOfFormat(2), 0);
            assertThatThrownBy(() -> VectorFileHeader.check(file, path, Kind.IDS, STORE, 12))
            .isInstanceOf(UnsupportedVectorStoreException.class).hasMessageContaining("has the format 2");

            file.truncate(VectorFileHeader.BYTES - 1);
            assertThatThrownBy(() -> VectorFileHeader.check(file, path, Kind.IDS, STORE, 12))
            .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("after 63 bytes");
        }
    }

    private static ByteBuffer headerOfFormat(int format)
    {
        ByteBuffer header = VectorFileHeader.encode(Kind.IDS, STORE, 12);
        header.putInt(8, format);
        header.putInt(VectorFileHeader.CHECKSUM_OFFSET, VectorFileHeader.checksum(header));
        return header;
    }

    private void assertNotThisFile(FileChannel file, Kind kind, StoreId store, long number)
    {
        assertThatThrownBy(() -> VectorFileHeader.check(file, path, kind, store, number))
        .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("is another file than file " + number);
    }

    @Test
    public void testWriterComputesBothChecksums() throws IOException
    {
        // the parts are longer than the buffer of the writer, and begin and end inside of it
        int before = 1000;
        int section = 700_004;
        int after = 300_001;
        float[] floats = new float[section / Float.BYTES];
        for (int i = 0; i < floats.length; i++)
            floats[i] = i * 0.37f;
        FileSum sum;
        int sectionSum;
        try (VectorFileWriter out = new VectorFileWriter(path, Kind.GRAPH, STORE, 5))
        {
            assertThat(out.position()).isEqualTo(VectorFileHeader.BYTES);
            out.write(new byte[before]);
            out.startSection(section);
            out.writeInt(Float.floatToIntBits(floats[0]));
            assertThatThrownBy(out::sectionChecksum).isInstanceOf(IllegalStateException.class);
            out.writeFloats(floats, 1, floats.length - 1);
            assertThat(out.position()).isEqualTo(VectorFileHeader.BYTES + before + section);
            byte[] rest = new byte[after];
            rest[0] = 1;
            out.write(rest);
            sectionSum = out.sectionChecksum();
            sum = out.finish();
        }
        byte[] content = Files.readAllBytes(path);
        assertThat(sum.length).isEqualTo(content.length).isEqualTo(VectorFileHeader.BYTES + before + section + after);
        assertThat(sum.checksum).isEqualTo(checksum(content, 0, content.length));
        assertThat(sectionSum).isEqualTo(checksum(content, VectorFileHeader.BYTES + before, section));
        ByteBuffer read = ByteBuffer.wrap(content).position(VectorFileHeader.BYTES + before);
        for (float value : floats)
            assertThat(read.getFloat()).isEqualTo(value);
        try (FileChannel file = open())
        {
            VectorFiles.checkSum(file, path, sum);
            assertThatThrownBy(() -> VectorFiles.checkSum(file, path, new FileSum(sum.length, sum.checksum + 1)))
            .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("does not match its checksum");
            assertThatThrownBy(() -> VectorFiles.checkSum(file, path, new FileSum(sum.length + 1, sum.checksum)))
            .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining(" bytes, not ");
        }
        assertThatThrownBy(() -> new VectorFileWriter(path, Kind.GRAPH, STORE, 5)).isInstanceOf(IOException.class);
    }

    private static int checksum(byte[] content, int offset, int length)
    {
        CRC32C crc = new CRC32C();
        crc.update(content, offset, length);
        return (int) crc.getValue();
    }

    /** Small chunks, whose ends fall at every place of an entry. */
    @Test
    public void testMappingsOverlap() throws IOException
    {
        String before = openResources(folder.getRoot().toPath());
        byte[] content = new byte[1000];
        for (int i = 0; i < content.length; i++)
            content[i] = (byte) (i * 7);
        try (FileChannel file = create())
        {
            file.write(ByteBuffer.wrap(content));
            MappedFile mapped = new MappedFile(file, 6, 16);
            assertThat(mapped.length()).isEqualTo(1000);
            ByteBuffer expected = ByteBuffer.wrap(content);
            for (int position = 0; position + 16 <= 1000; position++)
            {
                assertThat(mapped.getLong(position)).isEqualTo(expected.getLong(position));
                assertThat(mapped.getInt(position)).isEqualTo(expected.getInt(position));
                assertThat(mapped.getUnsignedShort(position)).isEqualTo(expected.getShort(position) & 0xFFFF);
                byte[] read = new byte[18];
                mapped.get(position, read, 1, 16);
                assertThat(ByteBuffer.wrap(read, 1, 16)).isEqualTo(ByteBuffer.wrap(content, position, 16));
            }
            mapped.close();
            mapped.close();
            assertThatThrownBy(() -> mapped.getLong(0)).isInstanceOf(NullPointerException.class);
        }
        assertThat(openResources(folder.getRoot().toPath())).isEqualTo(before);
    }

    /** The file has holes, so that it takes no space. */
    @Test
    public void testFileLongerThanOneMappingCanBe() throws IOException
    {
        int numbers = 280_000_000;
        try (FileChannel file = create())
        {
            long length = LongColumn.fileBytes(numbers);
            assertThat(length).isGreaterThan(Integer.MAX_VALUE);
            long[] ordinals = { 0, (1L << 30) / 8 - 9, (1L << 30) / 8 - 8, (1L << 30) / 8, (1L << 31) / 8 - 8, numbers - 1 };
            for (long ordinal : ordinals)
                file.write(ByteBuffer.allocate(8).putLong(0, ordinal + 100), VectorFileHeader.BYTES + 8 * ordinal);
            assertThat(file.size()).isEqualTo(length);
            LongColumn column = LongColumn.open(file, path, numbers);
            for (long ordinal : ordinals)
                assertThat(column.get((int) ordinal)).isEqualTo(ordinal + 100);
            assertThat(column.find(numbers + 99L)).isEqualTo(numbers - 1);
            column.file().close();
        }
    }

    @Test
    public void testIdsAreUnsigned() throws IOException
    {
        long[] ids = { 0, 1, Long.MAX_VALUE, Long.MIN_VALUE, -2 };
        try (FileChannel file = create())
        {
            ByteBuffer content = ByteBuffer.allocate((int) LongColumn.fileBytes(ids.length)).position(VectorFileHeader.BYTES);
            for (long id : ids)
                content.putLong(id);
            file.write(content.flip());
            LongColumn column = LongColumn.open(file, path, ids.length);
            for (int i = 0; i < ids.length; i++)
                assertThat(column.find(ids[i])).isEqualTo(i);
            assertThat(column.find(2)).isEqualTo(-3);
            assertThat(column.find(-1)).isEqualTo(-6);
            column.file().close();
            assertThatThrownBy(() -> LongColumn.open(file, path, 4)).isInstanceOf(CorruptVectorFileException.class);
        }
    }

    /** Whatever bytes are in the file, a read of a key ends with a key or an error that says what is wrong. */
    @Test
    public void testDamagedKeys() throws IOException
    {
        for (int count : new int[]{ 1, 15, 16, 17, 33 })
        {
            Source source = StoreTester.source(count, 2, 1);
            Files.deleteIfExists(path);
            try (VectorFileWriter out = new VectorFileWriter(path, Kind.KEYS, STORE, 5))
            {
                SegmentKeys.write(out, source);
                out.finish();
            }
            byte[] content = Files.readAllBytes(path);
            try (FileChannel file = open())
            {
                SegmentKeys keys = SegmentKeys.open(file, path, count);
                for (int i = 0; i < count; i++)
                    assertThat(keys.get(i)).isEqualTo(source.keys[i]);
                assertThatThrownBy(() -> keys.get(count)).isInstanceOf(IndexOutOfBoundsException.class);
                assertThatThrownBy(() -> keys.get(-1)).isInstanceOf(IndexOutOfBoundsException.class);
                keys.file().close();

                int refused = 0;
                for (int position = VectorFileHeader.BYTES; position < content.length; position++)
                {
                    file.write(ByteBuffer.wrap(new byte[]{ (byte) ~content[position] }), position);
                    SegmentKeys damaged = SegmentKeys.open(file, path, count);
                    for (int i = 0; i < count; i++)
                    {
                        try
                        {
                            Bytes key = damaged.get(i);
                            assertThat(key.length()).isLessThan(content.length);
                        }
                        catch (CorruptVectorFileException e)
                        {
                            refused++;
                        }
                    }
                    damaged.file().close();
                    file.write(ByteBuffer.wrap(content, position, 1), position);
                }
                assertThat(refused).isPositive();
                assertThatThrownBy(() -> SegmentKeys.open(file, path, 100_000)).isInstanceOf(CorruptVectorFileException.class);
            }
        }
    }

    @Test
    public void testSharedNodes() throws IOException
    {
        SharedNodeLists lists = new SharedNodeLists();
        int[][] entries = { { 7, 2, 5 }, { 20, 9 }, { 30, 31, 32, 33 } };
        int[] nodes = { 5, 9, 33 };
        for (int list = 0; list < entries.length; list++)
        {
            lists.startList(nodes[list]);
            for (int i = 0; i < entries[list].length; i++)
                lists.add(entries[list][i], i == 2);
        }
        lists.finish();
        assertThat(lists.highest()).isEqualTo(33);
        try (VectorFileWriter out = new VectorFileWriter(path, Kind.SHARED_NODES, STORE, 5))
        {
            SharedNodes.write(out, lists);
            out.finish();
        }
        // 12 bytes for each list and for each vector without a node, and the two counts
        assertThat(Files.size(path)).isEqualTo(VectorFileHeader.BYTES + 8 + 12 * (3 + 6));
        try (FileChannel file = open())
        {
            SharedNodes shared = SharedNodes.open(file, path);
            assertThat(shared.lists()).isEqualTo(3);
            assertThat(shared.vectorsWithoutNode()).isEqualTo(6);
            for (int list = 0; list < entries.length; list++)
            {
                assertThat(shared.node(list)).isEqualTo(nodes[list]);
                assertThat(shared.listOfNode(nodes[list])).isEqualTo(list);
                List<Integer> read = new ArrayList<>();
                for (int entry = shared.start(list); entry < shared.end(list); entry++)
                {
                    int i = read.size();
                    assertThat(shared.startsRun(entry)).isEqualTo(i == 0 || i == 2);
                    assertThat(shared.nodeOf(shared.ordinal(entry))).isEqualTo(nodes[list]);
                    read.add(shared.ordinal(entry));
                }
                assertThat(read).containsExactly(Arrays.stream(entries[list]).boxed().toArray(Integer[]::new));
            }
            assertThat(shared.nodeOf(8)).isEqualTo(8);
            assertThat(shared.listOfNode(8)).isEqualTo(-1);
            assertThat(shared.listOfNode(7)).isEqualTo(-1);
            shared.file().close();

            for (int[] counts : new int[][]{ { 0, 0 }, { -1, 9 }, { 3, 8 }, { 5, 9 }, { 3, -9 }, { 3, Integer.MAX_VALUE } })
            {
                file.write(ByteBuffer.allocate(8).putInt(0, counts[0]).putInt(4, counts[1]), VectorFileHeader.BYTES);
                assertThatThrownBy(() -> SharedNodes.open(file, path)).isInstanceOf(CorruptVectorFileException.class);
            }
            file.truncate(VectorFileHeader.BYTES + 7);
            assertThatThrownBy(() -> SharedNodes.open(file, path)).isInstanceOf(CorruptVectorFileException.class);
        }
    }

    @Test
    public void testWrongListsAreRefused()
    {
        SharedNodeLists lists = new SharedNodeLists();
        assertThatThrownBy(() -> lists.add(1, true)).isInstanceOf(IllegalStateException.class);
        lists.startList(4);
        lists.add(4, true);
        assertThatThrownBy(() -> lists.add(4, true)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> lists.add(-1, true)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(lists::finish).isInstanceOf(IllegalStateException.class);
        lists.add(3, true);
        assertThatThrownBy(() -> lists.startList(4)).isInstanceOf(IllegalArgumentException.class);
        lists.startList(8);
        lists.add(9, true);
        lists.add(10, true);
        assertThatThrownBy(lists::finish).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testChannelReader() throws IOException
    {
        byte[] content = new byte[20_005];
        for (int i = 0; i < content.length; i++)
            content[i] = (byte) (i * 31 >> 3);
        ByteBuffer expected = ByteBuffer.wrap(content);
        try (FileChannel file = create())
        {
            file.write(ByteBuffer.wrap(content));
            ChannelReader reader = new ChannelReader(file);
            assertThat(reader.length()).isEqualTo(content.length);
            reader.seek(3);
            // numbers of every size over the ends of the buffer
            for (int position = 3; position + 40 < 18_000; position += 37)
            {
                assertThat(reader.getPosition()).isEqualTo(position);
                assertThat(reader.readByte()).isEqualTo(expected.get(position));
                assertThat(reader.readInt()).isEqualTo(expected.getInt(position + 1));
                assertThat(reader.readLong()).isEqualTo(expected.getLong(position + 5));
                long[] longs = new long[1];
                reader.readFully(longs);
                assertThat(longs[0]).isEqualTo(expected.getLong(position + 13));
                int[] ints = new int[3];
                reader.read(ints, 1, 2);
                assertThat(ints).containsExactly(0, expected.getInt(position + 21), expected.getInt(position + 25));
                float[] floats = new float[1];
                reader.read(floats, 0, 1);
                assertThat(Float.floatToRawIntBits(floats[0])).isEqualTo(Float.floatToRawIntBits(expected.getFloat(position + 29)));
                assertThat(Float.floatToRawIntBits(reader.readFloat())).isEqualTo(Float.floatToRawIntBits(expected.getFloat(position + 33)));
            }
            reader.seek(0);
            reader.readInt();
            byte[] rest = new byte[content.length - 5];
            reader.readFully(rest);
            assertThat(ByteBuffer.wrap(rest)).isEqualTo(ByteBuffer.wrap(content, 4, rest.length));
            assertThat(reader.getPosition()).isEqualTo(content.length - 1);
            assertThatThrownBy(reader::readInt).isInstanceOf(CorruptVectorFileException.class);
            reader.seek(content.length + 10);
            assertThatThrownBy(reader::readByte).isInstanceOf(CorruptVectorFileException.class);
            assertThatThrownBy(() -> reader.readFully(new byte[1])).isInstanceOf(CorruptVectorFileException.class);
        }
    }

    @Test
    public void testDirectoriesAreCreated() throws IOException
    {
        Path deep = folder.getRoot().toPath().resolve("a/b/c");
        VectorFiles.createDirectories(deep);
        VectorFiles.createDirectories(deep);
        assertThat(deep).isDirectory();
    }
}
