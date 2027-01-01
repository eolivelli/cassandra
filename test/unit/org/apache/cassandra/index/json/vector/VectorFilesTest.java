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
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.zip.CRC32C;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.INativeLibrary.MlockResult;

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

    private ReadFile read() throws IOException
    {
        return new ReadFile(path);
    }

    private FileChannel create() throws IOException
    {
        Files.deleteIfExists(path);
        return FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    @Test
    public void testHeader() throws IOException
    {
        try (FileChannel file = create(); ReadFile input = read())
        {
            file.write(VectorFileHeader.encode(Kind.IDS, STORE, 12));
            int checksum = VectorFileHeader.check(input, Kind.IDS, STORE, 12);
            assertThat(checksum).isNotZero();
            assertNotThisFile(input, Kind.TOKENS, STORE, 12);
            assertNotThisFile(input, Kind.IDS, STORE, 13);
            assertNotThisFile(input, Kind.IDS, new StoreId(StoreTester.NONCE, 4), 12);
            assertNotThisFile(input, Kind.IDS, new StoreId("1123456789abcdeffedcba9876543210", 3), 12);
            assertNotThisFile(input, Kind.IDS, new StoreId("0123456789abcdeffedcba9876543211", 3), 12);

            for (int position = 0; position < VectorFileHeader.BYTES; position++)
            {
                ByteBuffer damaged = VectorFileHeader.encode(Kind.IDS, STORE, 12);
                damaged.put(position, (byte) ~damaged.get(position));
                file.write(damaged, 0);
                assertThatThrownBy(() -> VectorFileHeader.check(input, Kind.IDS, STORE, 12))
                .isInstanceOf(CorruptVectorFileException.class)
                .hasMessageContaining(position < 8 ? "is not a file of a vector store" : "does not match its checksum");
            }

            file.write(headerOfFormat(VectorFileHeader.FORMAT + 1), 0);
            assertThatThrownBy(() -> VectorFileHeader.check(input, Kind.IDS, STORE, 12))
            .isInstanceOf(UnsupportedVectorStoreException.class).hasMessageContaining("has the format " + (VectorFileHeader.FORMAT + 1));

            file.truncate(VectorFileHeader.BYTES - 1);
            assertThatThrownBy(() -> VectorFileHeader.check(input, Kind.IDS, STORE, 12))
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

    private void assertNotThisFile(ReadFile input, Kind kind, StoreId store, long number)
    {
        assertThatThrownBy(() -> VectorFileHeader.check(input, kind, store, number))
        .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("is another file than file " + number);
    }

    @Test
    public void testBytesApartAreNotInTheChecksum() throws IOException
    {
        // the parts are longer than the buffer of the writer, and begin and end inside of it
        int before = 1000;
        int section = 700_004;
        int after = 300_001;
        float[] floats = new float[section / Float.BYTES];
        for (int i = 0; i < floats.length; i++)
            floats[i] = i * 0.37f;
        ByteBuffer apart = ByteBuffer.allocate(section);
        apart.asFloatBuffer().put(floats);
        FileSum sum;
        try (VectorFileWriter out = new VectorFileWriter(path, Kind.GRAPH, STORE, 5))
        {
            assertThat(out.position()).isEqualTo(VectorFileHeader.BYTES);
            out.write(new byte[before]);
            out.writeApart(apart);
            assertThat(apart.position()).isEqualTo(0);
            assertThat(out.position()).isEqualTo(VectorFileHeader.BYTES + before + section);
            byte[] rest = new byte[after];
            rest[0] = 1;
            out.write(rest);
            // a short one, within the buffer
            out.writeApart(ByteBuffer.wrap(new byte[]{ 1, 2, 3 }));
            sum = out.finish();
        }
        byte[] content = Files.readAllBytes(path);
        assertThat(sum.length).isEqualTo(content.length).isEqualTo(VectorFileHeader.BYTES + before + section + after + 3);
        CRC32C whole = new CRC32C();
        whole.update(content, 0, VectorFileHeader.BYTES + before);
        whole.update(content, VectorFileHeader.BYTES + before + section, after);
        assertThat(sum.checksum).isEqualTo((int) whole.getValue());
        ByteBuffer read = ByteBuffer.wrap(content).position(VectorFileHeader.BYTES + before);
        for (float value : floats)
            assertThat(read.getFloat()).isEqualTo(value);
        try (FileChannel file = open(); ReadFile input = read())
        {
            FileSum all = new FileSum(content.length, checksum(content, 0, content.length));
            VectorFiles.checkSum(input, all);
            assertThatThrownBy(() -> VectorFiles.checkSum(input, new FileSum(all.length, all.checksum + 1)))
            .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("does not match its checksum");
            assertThatThrownBy(() -> VectorFiles.checkSum(input, new FileSum(all.length + 1, all.checksum)))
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
        try (FileChannel file = create(); ReadFile input = read())
        {
            file.write(ByteBuffer.wrap(content));
            MappedFile mapped = new MappedFile(input, 6, 16, 64);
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

    /** A file is locked whole, in pieces, or not at all. */
    @Test
    public void testPiecesAreLocked() throws IOException
    {
        List<Integer> locked = new ArrayList<>();
        long[] reserved = new long[1];
        long[] limit = { 1015 };
        int[] allowed = { 3 };
        MemoryLocker locker = new MemoryLocker()
        {
            @Override
            public boolean reserve(long bytes)
            {
                if (bytes > limit[0])
                    return false;
                reserved[0] += bytes;
                return true;
            }

            @Override
            public void free(long bytes)
            {
                assertThat(locked).isEmpty();
                reserved[0] -= bytes;
            }

            @Override
            public MlockResult lock(ByteBuffer piece)
            {
                if (locked.size() == allowed[0])
                    return MlockResult.LIMIT_OR_UNMAPPED;
                if (allowed[0] < 0)
                    throw new IllegalStateException("broken");
                locked.add(piece.capacity());
                return MlockResult.LOCKED;
            }

            @Override
            public void unlock(ByteBuffer piece)
            {
                piece.get(0);
                assertThat(locked.remove((Integer) piece.capacity())).isTrue();
                throw new IllegalStateException("The mapping goes all the same");
            }
        };
        String before = openResources(folder.getRoot().toPath());
        try (FileChannel file = create(); ReadFile input = read())
        {
            file.write(ByteBuffer.allocate(1000));
            // mappings of 512 + 16 and 488 bytes
            MappedFile mapped = new MappedFile(input, 9, 16, 200);
            assertThat(mapped.mappedBytes()).isEqualTo(1016);
            assertThat(mapped.lock(locker)).isFalse();
            assertThat(mapped.lockFailure()).isEqualTo("the node locks no more files");
            limit[0]++;
            assertThat(mapped.lock(locker)).isFalse();
            assertThat(mapped.lockFailure()).isEqualTo("LIMIT_OR_UNMAPPED");
            allowed[0] = -1;
            assertThatThrownBy(() -> mapped.lock(locker)).isInstanceOf(IllegalStateException.class).hasMessage("broken");
            // nothing stays locked, for a smaller file to have the space
            assertThat(locked).isEmpty();
            assertThat(reserved[0]).isZero();
            assertThat(mapped.lockedBytes()).isZero();
            mapped.readAhead();

            allowed[0] = 100;
            assertThat(mapped.lock(locker)).isTrue();
            assertThat(mapped.lock(locker)).isTrue();
            assertThat(locked).containsExactly(200, 200, 128, 200, 200, 88);
            assertThat(reserved[0]).isEqualTo(1016);
            assertThat(mapped.lockedBytes()).isEqualTo(1016);
            assertThat(mapped.lockFailure()).isNull();
            mapped.close();
            assertThat(locked).isEmpty();
            assertThat(reserved[0]).isZero();
        }
        assertThat(openResources(folder.getRoot().toPath())).isEqualTo(before);
    }

    /** Threads that are interrupted while they read stop, and the others never notice. */
    @Test
    public void testInterruptedReaderStopsAlone() throws Exception
    {
        Files.write(path, new byte[1 << 20]);
        ExecutorService threads = Executors.newFixedThreadPool(3);
        try (ReadFile input = read())
        {
            List<Future<Integer>> readers = new ArrayList<>();
            AtomicBoolean isStopped = new AtomicBoolean();
            for (int t = 0; t < 2; t++)
            {
                readers.add(threads.submit(() -> {
                    int count = 0;
                    while (!isStopped.get())
                    {
                        ByteBuffer buffer = ByteBuffer.allocate(1 << 16);
                        input.readFully(buffer, count++ % 16 << 16);
                        assertThat(buffer.hasRemaining()).isFalse();
                    }
                    return count;
                }));
            }
            for (int i = 0; i < 300; i++)
            {
                CountDownLatch started = new CountDownLatch(1);
                AtomicReference<Thread> thread = new AtomicReference<>();
                Future<Boolean> interrupted = threads.submit(() -> {
                    thread.set(Thread.currentThread());
                    started.countDown();
                    try
                    {
                        while (true)
                            input.readFully(ByteBuffer.allocate(1 << 20), 0);
                    }
                    catch (OperationStoppedException e)
                    {
                        // it stays interrupted, and the next task of the thread is not
                        return Thread.interrupted();
                    }
                });
                started.await();
                thread.get().interrupt();
                assertThat(interrupted.get()).isTrue();
            }
            isStopped.set(true);
            for (Future<Integer> reader : readers)
                assertThat(reader.get()).isPositive();

            Thread.currentThread().interrupt();
            assertThatThrownBy(input::size).isInstanceOf(OperationStoppedException.class);
            assertThat(Thread.interrupted()).isTrue();
            assertThat(input.size()).isEqualTo(1 << 20);
        }
        finally
        {
            threads.shutdownNow();
        }
        ReadFile closed = read();
        closed.close();
        assertThatThrownBy(closed::size).isInstanceOf(IOException.class).hasMessageContaining("is closed");
    }

    /** The file has holes, so that it takes no space. */
    @Test
    public void testFileLongerThanOneMappingCanBe() throws IOException
    {
        int size = 280_000_000;
        try (FileChannel file = create(); ReadFile input = read())
        {
            long length = SegmentIds.fileBytes(size);
            assertThat(length).isGreaterThan(Integer.MAX_VALUE);
            long[] ordinals = { 0, (1L << 30) / 8 - 9, (1L << 30) / 8 - 8, (1L << 30) / 8, (1L << 31) / 8 - 8, size - 1 };
            for (long ordinal : ordinals)
            {
                file.write(ByteBuffer.allocate(8).putLong(0, ordinal + 100), VectorFileHeader.BYTES + 8 * ordinal);
                file.write(ByteBuffer.allocate(4).putInt(0, (int) ordinal - 7), VectorFileHeader.BYTES + 8L * size + 4 * ordinal);
            }
            assertThat(file.size()).isEqualTo(length);
            SegmentIds ids = SegmentIds.open(input, size);
            for (long ordinal : ordinals)
            {
                assertThat(ids.get((int) ordinal)).isEqualTo(ordinal + 100);
                assertThat(ids.checksum((int) ordinal)).isEqualTo((int) ordinal - 7);
            }
            assertThat(ids.find(size + 99L)).isEqualTo(size - 1);
            ids.file().close();
        }
    }

    @Test
    public void testIdsAreUnsigned() throws IOException
    {
        long[] ids = { 0, 1, Long.MAX_VALUE, Long.MIN_VALUE, -2 };
        try (FileChannel file = create(); ReadFile input = read())
        {
            ByteBuffer content = ByteBuffer.allocate((int) SegmentIds.fileBytes(ids.length)).position(VectorFileHeader.BYTES);
            for (long id : ids)
                content.putLong(id);
            for (int i = 0; i < ids.length; i++)
                content.putInt(-i);
            file.write(content.flip());
            SegmentIds read = SegmentIds.open(input, ids.length);
            for (int i = 0; i < ids.length; i++)
            {
                assertThat(read.find(ids[i])).isEqualTo(i);
                assertThat(read.checksum(i)).isEqualTo(-i);
            }
            assertThat(read.find(2)).isEqualTo(-3);
            assertThat(read.find(-1)).isEqualTo(-6);
            for (int outside : new int[]{ -1, ids.length })
            {
                assertThatThrownBy(() -> read.get(outside)).isInstanceOf(IndexOutOfBoundsException.class);
                assertThatThrownBy(() -> read.checksum(outside)).isInstanceOf(IndexOutOfBoundsException.class);
            }
            read.file().close();
            assertThatThrownBy(() -> SegmentIds.open(input, 4)).isInstanceOf(CorruptVectorFileException.class);
        }
    }

    @Test
    public void testSmallCollections() throws IOException
    {
        // the numbers of several pieces, and those of an empty list
        IntPieces grown = new IntPieces();
        assertThat(grown.isEmpty()).isTrue();
        assertThatThrownBy(() -> grown.get(0)).isInstanceOf(IndexOutOfBoundsException.class);
        int count = (1 << 18) * 2 + 5;
        IntPieces fixed = new IntPieces(count);
        for (int i = 0; i < count; i++)
        {
            grown.add(i * 3);
            fixed.set(count - 1 - i, i);
        }
        assertThat(grown.size()).isEqualTo(fixed.size()).isEqualTo(count);
        for (int i = 0; i < count; i++)
        {
            if (grown.get(i) != i * 3 || fixed.get(i) != count - 1 - i)
                throw new AssertionError("Wrong number at " + i);
        }
        assertThatThrownBy(() -> fixed.set(count, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(new IntPieces(0).size()).isZero();

        OrdinalSet set = OrdinalSet.of(9, 3, 0, 9, 200);
        assertThat(set.size()).isEqualTo(4);
        assertThat(set.contains(3)).isTrue();
        assertThat(set.contains(4)).isFalse();
        assertThat(set.with(OrdinalSet.of(4, 3))).isEqualTo(OrdinalSet.of(0, 3, 4, 9, 200));
        assertThat(set.with(OrdinalSet.EMPTY)).isEqualTo(set);
        assertThat(set.containsAll(OrdinalSet.of(200, 0))).isTrue();
        assertThat(set.containsAll(OrdinalSet.of(200, 1))).isFalse();
        Random random = new Random(1);
        for (int round = 0; round < 500; round++)
        {
            int[] first = random.ints(random.nextInt(6), 0, 8).toArray();
            int[] second = random.ints(random.nextInt(6), 0, 8).toArray();
            OrdinalSet all = OrdinalSet.of(IntStream.concat(Arrays.stream(first), Arrays.stream(second)).toArray());
            assertThat(OrdinalSet.of(first).with(OrdinalSet.of(second))).isEqualTo(all);
            assertThat(OrdinalSet.of(first).containsAll(OrdinalSet.of(second))).isEqualTo(all.equals(OrdinalSet.of(first)));
        }
        for (OrdinalSet written : List.of(set, OrdinalSet.EMPTY, OrdinalSet.of(0)))
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                written.write(out);
                assertThat(OrdinalSet.read(new DataInputBuffer(out.toByteArray()), 201)).isEqualTo(written);
            }
        }
        // one that the segment does not have, and one twice
        for (int[] numbers : new int[][]{ { 1, 201 }, { 2, 5, 0 }, { 2, 5, Integer.MAX_VALUE } })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                for (int number : numbers)
                    out.writeUnsignedVInt32(number);
                assertThatThrownBy(() -> OrdinalSet.read(new DataInputBuffer(out.toByteArray()), 201)).isInstanceOf(CorruptVectorFileException.class);
            }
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
                SegmentKeys.write(out, count, source::key);
                out.finish();
            }
            byte[] content = Files.readAllBytes(path);
            try (FileChannel file = open(); ReadFile input = read())
            {
                SegmentKeys keys = SegmentKeys.open(input, count);
                for (int i = 0; i < count; i++)
                    assertThat(keys.get(i)).isEqualTo(source.keys[i]);
                assertThatThrownBy(() -> keys.get(count)).isInstanceOf(IndexOutOfBoundsException.class);
                assertThatThrownBy(() -> keys.get(-1)).isInstanceOf(IndexOutOfBoundsException.class);
                keys.file().close();

                int refused = 0;
                for (int position = VectorFileHeader.BYTES; position < content.length; position++)
                {
                    file.write(ByteBuffer.wrap(new byte[]{ (byte) ~content[position] }), position);
                    SegmentKeys damaged = SegmentKeys.open(input, count);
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
                assertThatThrownBy(() -> SegmentKeys.open(input, 100_000)).isInstanceOf(CorruptVectorFileException.class);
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
        try (FileChannel file = open(); ReadFile input = read())
        {
            SharedNodes shared = SharedNodes.open(input);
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
            for (int outside : new int[]{ -1, 3 })
            {
                assertThatThrownBy(() -> shared.node(outside)).isInstanceOf(IndexOutOfBoundsException.class);
                assertThatThrownBy(() -> shared.start(outside)).isInstanceOf(IndexOutOfBoundsException.class);
                assertThatThrownBy(() -> shared.end(outside)).isInstanceOf(IndexOutOfBoundsException.class);
            }
            for (int outside : new int[]{ -1, 9 })
            {
                assertThatThrownBy(() -> shared.ordinal(outside)).isInstanceOf(IndexOutOfBoundsException.class);
                assertThatThrownBy(() -> shared.startsRun(outside)).isInstanceOf(IndexOutOfBoundsException.class);
            }
            assertThat(shared.nodeOf(8)).isEqualTo(8);
            assertThat(shared.listOfNode(8)).isEqualTo(-1);
            assertThat(shared.listOfNode(7)).isEqualTo(-1);
            shared.file().close();

            for (int[] counts : new int[][]{ { 0, 0 }, { -1, 9 }, { 3, 8 }, { 5, 9 }, { 3, -9 }, { 3, Integer.MAX_VALUE } })
            {
                file.write(ByteBuffer.allocate(8).putInt(0, counts[0]).putInt(4, counts[1]), VectorFileHeader.BYTES);
                assertThatThrownBy(() -> SharedNodes.open(input)).isInstanceOf(CorruptVectorFileException.class);
            }
            file.truncate(VectorFileHeader.BYTES + 7);
            assertThatThrownBy(() -> SharedNodes.open(input)).isInstanceOf(CorruptVectorFileException.class);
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
    public void testHeaderReader() throws IOException
    {
        byte[] content = new byte[20_005];
        for (int i = 0; i < content.length; i++)
            content[i] = (byte) (i * 31 >> 3);
        ByteBuffer expected = ByteBuffer.wrap(content);
        try (FileChannel file = create(); ReadFile input = read())
        {
            file.write(ByteBuffer.wrap(content));
            HeaderReader reader = new HeaderReader(input);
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
