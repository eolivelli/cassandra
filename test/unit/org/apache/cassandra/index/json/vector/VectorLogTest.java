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
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import java.util.zip.CRC32C;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.vector.SharedFiles.Listing;
import org.apache.cassandra.index.json.vector.StoreTester.Source;

import static org.apache.cassandra.index.json.vector.StoreTester.append;
import static org.apache.cassandra.index.json.vector.StoreTester.assertIs;
import static org.apache.cassandra.index.json.vector.StoreTester.replay;
import static org.apache.cassandra.index.json.vector.StoreTester.source;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The log of the vectors that no segment has: appended, synced, replayed, cut and damaged.
 */
public class VectorLogTest
{
    private static final int DIMENSION = 3;
    private static final StoreId STORE = new StoreId(StoreTester.NONCE, 1);
    private static final VectorLog.Entry ENTRY = new VectorLog.Entry(4, VectorLog.Kind.RECENT);

    private static WithProperties properties;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private FaultyFileSystem disk;
    private Path root;
    private Path path;

    @BeforeClass
    public static void setProperties()
    {
        properties = FaultyFileSystem.properties();
        FaultyFileSystem.checkProperties();
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    @Before
    public void prepareDisk() throws IOException
    {
        disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        root = disk.getPath(folder.getRoot().toPath().toRealPath().toString());
        path = root.resolve("log-4");
    }

    private VectorLog create() throws IOException
    {
        VectorLog log = VectorLog.create(directory(STORE), ENTRY);
        log.setListing(Listing.LISTED);
        return log;
    }

    private VectorLog open() throws IOException
    {
        return VectorLog.open(directory(STORE), ENTRY, Listing.LISTED);
    }

    private StoreDirectory directory(StoreId store)
    {
        return new StoreDirectory(root, store, DIMENSION, VectorData.COSINE, MemoryLocker.NONE, Runnable::run, Runnable::run);
    }

    /** Opens the file again and replays it. */
    private VectorLog.Scan replayed(Source source, int count) throws IOException
    {
        VectorLog log = open();
        try
        {
            return replay(log, source, count);
        }
        finally
        {
            log.release();
        }
    }

    @Test
    public void testAppendAndReplay() throws IOException
    {
        Source source = source(50, DIMENSION, 1);
        source.keys[7] = Bytes.wrap(new byte[SegmentKeys.MAX_KEY_BYTES]);
        VectorLog log = create();
        assertThat(log.length()).isEqualTo(VectorFileHeader.BYTES);
        VectorLog.Reader reader = log.newReader();
        for (int i = 0; i < 30; i++)
        {
            long position = log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
            // before the sync
            assertThat(reader.vector(position)).isEqualTo(source.vectors[i]);
        }
        log.sync();
        assertThat(log.length()).isEqualTo(Files.size(path));
        log.release();

        // and it goes on after a restart
        log = open();
        VectorLog.Scan replay = replay(log, source, 30);
        assertThat(replay.tailBytes).isZero();
        assertThat(replay.damagedRecords).isZero();
        for (int i = 30; i < 50; i++)
            log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
        log.release();
        replayed(source, 50);
        assertThat(log.tryAcquire()).isFalse();
        assertThat(path).exists();
    }

    @Test
    public void testLogWithoutRecords() throws IOException
    {
        create().release();
        VectorLog.Scan replay = replayed(source(1, DIMENSION, 1), 0);
        assertThat(replay.tailBytes).isZero();
    }

    @Test
    public void testNothingIsAppendedBeforeTheManifestOrTheReplay() throws IOException
    {
        Source source = source(1, DIMENSION, 1);
        VectorLog log = VectorLog.create(directory(STORE), ENTRY);
        assertThatThrownBy(() -> append(log, source)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(log::sync).isInstanceOf(IllegalStateException.class);
        log.setListing(Listing.LISTED);
        append(log, source);
        assertThatThrownBy(() -> log.replay(null)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> append(log, source(1, DIMENSION + 1, 1))).isInstanceOf(IllegalArgumentException.class);
        log.release();
        VectorLog reopened = open();
        assertThatThrownBy(() -> append(reopened, source)).isInstanceOf(IllegalStateException.class);
        for (ThrowingCallable call : List.<ThrowingCallable>of(reopened::length, reopened::syncedLength, reopened::sync, () -> reopened.scan(VectorFileHeader.BYTES, null)))
            assertThatThrownBy(call).isInstanceOf(IllegalStateException.class).hasMessageContaining("was not replayed");
        reopened.release();
    }

    /** While a change that removes the log is made, when it is in doubt, and after it. */
    @Test
    public void testNothingIsAppendedToALogThatIsRemoved() throws IOException
    {
        Source source = source(2, DIMENSION, 1);
        VectorLog log = create();
        append(log, source);
        long length = log.length();
        for (Listing listing : new Listing[]{ Listing.DOUBTFUL, Listing.REMOVED })
        {
            log.setListing(listing);
            assertThatThrownBy(() -> append(log, source)).isInstanceOf(LogNotWritableException.class);
            // who froze it still reads it
            assertThat(log.scan(log.length(), (record, position) -> {}).records).isEqualTo(2);
        }
        assertThat(log.length()).isEqualTo(length);
        log.setListing(Listing.LISTED);
        append(log, source);
        log.sync();
        log.release();
    }

    /** Whether a restart finds the log or what replaces it, what was acknowledged is there. */
    @Test
    public void testSyncWhileTheLogIsRemoved() throws IOException
    {
        Source source = source(2, DIMENSION, 1);
        VectorLog log = create();
        append(log, source);
        // in doubt: the log may be what a restart finds
        log.setListing(Listing.DOUBTFUL);
        log.sync();
        assertThat(log.syncedLength()).isEqualTo(log.length());
        log.setListing(Listing.LISTED);
        append(log, source);
        // removed: what replaces it has the records, and no file is touched
        log.setListing(Listing.REMOVED);
        try (Fault unused = faults.failSyncs(file -> true).mayBeMissed())
        {
            log.sync();
            assertThat(unused.hits()).isZero();
        }
        log.release();
    }

    /** The file ends at each byte of the last two records in turn. */
    @Test
    public void testTornTail() throws IOException
    {
        Source source = source(5, DIMENSION, 1);
        VectorLog log = create();
        long[] ends = new long[6];
        ends[0] = log.length();
        for (int i = 0; i < 5; i++)
        {
            log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
            ends[i + 1] = log.length();
        }
        log.release();
        byte[] content = Files.readAllBytes(path);
        for (int length = (int) ends[3]; length < content.length; length++)
        {
            int records = length >= ends[4] ? 4 : 3;
            for (boolean isFilled : new boolean[]{ false, true })
            {
                // what was not written is missing, or reads as zeros
                byte[] torn = Arrays.copyOf(content, length);
                Files.write(path, isFilled ? Arrays.copyOf(torn, content.length) : torn);
                VectorLog.Scan replay = replayed(source, records);
                assertThat(Files.size(path)).isEqualTo(ends[records]);
                assertThat(replay.tailBytes).isEqualTo((isFilled ? content.length : length) - ends[records]);
                assertThat(replay.damagedRecords).isZero();
            }
        }
        // appended behind the cut
        log = open();
        replay(log, source, 4);
        log.append(source.ids[4], source.tokens[4], source.keys[4], source.vectors[4]);
        log.release();
        assertThat(replayed(source, 5).tailBytes).isZero();
    }

    /** Each byte of a record in the middle is changed in turn. */
    @Test
    public void testDamagedRecord() throws IOException
    {
        Source source = source(5, DIMENSION, 1);
        VectorLog log = create();
        for (int i = 0; i < 2; i++)
            log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
        long start = log.length();
        log.append(source.ids[2], source.tokens[2], source.keys[2], source.vectors[2]);
        long end = log.length();
        for (int i = 3; i < 5; i++)
            log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
        log.release();
        byte[] content = Files.readAllBytes(path);
        for (long position = start; position < end; position++)
        {
            Files.write(path, content);
            FileDamage.flip(path, position, 1);
            VectorLog damaged = open();
            List<Long> ids = new ArrayList<>();
            VectorLog.Scan replay = damaged.replay((record, at) -> ids.add(record.id));
            assertThatThrownBy(() -> damaged.read(start + VectorLog.HEAD_BYTES)).isInstanceOf(CorruptVectorFileException.class);
            damaged.release();
            // also when the head is damaged, which has the length of the record
            assertThat(ids).containsExactly(source.ids[0], source.ids[1], source.ids[3], source.ids[4]);
            assertThat(replay.tailBytes).isZero();
            assertThat(replay.damagedBytes).isEqualTo(end - start);
            assertThat(replay.damagedRecords).isEqualTo(position < start + VectorLog.HEAD_BYTES ? 0 : 1);
            assertThat(Files.size(path)).isEqualTo(content.length);
        }

        // a damaged record with nothing good behind it is a part of the torn tail
        Files.write(path, Arrays.copyOf(content, (int) end));
        FileDamage.flip(path, end - 1, 1);
        VectorLog.Scan replay = replayed(source, 2);
        assertThat(replay.damagedRecords).isZero();
        assertThat(replay.damagedBytes).isZero();
        assertThat(replay.tailBytes).isEqualTo(end - start);
        // and it is reported, as it may have been synced
        assertThat(replay.damagedTailRecords).isOne();
        assertThat(replayed(source, 2).damagedTailRecords).isZero();
    }

    /** A log with full and stored vectors, whose records have different lengths: each byte is changed, and the end cut. */
    @Test
    public void testDamageAmongBothKindsOfRecords() throws IOException
    {
        int dimension = 24;
        Source source = source(6, dimension, 1);
        source.vectors[2].set(0, 3);
        StoreDirectory directory = StoreTester.directory(root, dimension, VectorData.COSINE);
        VectorLog log = VectorLog.create(directory, ENTRY);
        log.setListing(Listing.LISTED);
        long[] starts = new long[7];
        for (int i = 0; i < 6; i++)
        {
            starts[i] = log.length();
            if (i % 2 == 0)
                log.append(source.ids[i], source.tokens[i], source.keys[i], source.stored(i), i != 2);
            else
                log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
        }
        starts[6] = log.length();
        log.release();
        byte[] content = Files.readAllBytes(path);
        for (int position = VectorFileHeader.BYTES; position < content.length; position++)
        {
            byte[] damaged = content.clone();
            damaged[position] ^= 1;
            int record = 0;
            while (position >= starts[record + 1])
                record++;
            assertRecords(directory, source, damaged, record);
            int whole = record;
            assertThat(assertRecords(directory, source, Arrays.copyOf(content, position), IntStream.range(whole, 6).toArray())
                       .tailBytes).isEqualTo(position - starts[whole]);
        }
        assertRecords(directory, source, content);
    }

    /** Replays the content, which has every vector of the source but the missing ones. */
    private VectorLog.Scan assertRecords(StoreDirectory directory, Source source, byte[] content, int... missing) throws IOException
    {
        Files.write(path, content);
        List<Integer> expected = new ArrayList<>();
        for (int i = 0; i < source.size(); i++)
        {
            int ordinal = i;
            if (Arrays.stream(missing).noneMatch(other -> other == ordinal))
                expected.add(i);
        }
        List<Integer> found = new ArrayList<>();
        List<Long> positions = new ArrayList<>();
        VectorLog log = VectorLog.open(directory, ENTRY, Listing.LISTED);
        VectorLog.Scan scan = log.replay((record, position) -> {
            int ordinal = source.ordinal(record.id);
            assertThat(record.stored != null).isEqualTo(ordinal % 2 == 0);
            StoreTester.assertIs(record, source, ordinal);
            found.add(ordinal);
            positions.add(position);
        });
        for (int i = 0; i < found.size(); i++)
            StoreTester.assertIs(log.read(positions.get(i)), source, found.get(i));
        log.release();
        assertThat(found).isEqualTo(expected);
        return scan;
    }

    /** The next intact record is far behind: after the longest key, damaged records and the end of a buffer. */
    @Test
    public void testNextRecordIsFoundAnywhere() throws IOException
    {
        Source source = source(40, DIMENSION, 1);
        for (int i = 10; i < 39; i++)
            source.keys[i] = Bytes.wrap(new byte[SegmentKeys.MAX_KEY_BYTES]);
        VectorLog log = create();
        List<Long> positions = new ArrayList<>();
        for (int i = 0; i < 40; i++)
            positions.add(log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]));
        log.release();
        // from the head of one to the head of the last but one
        for (int i = 10; i < 38; i++)
            FileDamage.flip(path, positions.get(i) - 1, 1);
        // and a head that is intact before a body that is not
        FileDamage.flip(path, positions.get(38), 1);

        VectorLog damaged = open();
        List<Long> ids = new ArrayList<>();
        VectorLog.Scan replay = damaged.replay((record, position) -> ids.add(record.id));
        assertThat(ids).hasSize(11).endsWith(source.ids[9], source.ids[39]);
        assertThat(replay.damagedBytes).isEqualTo(positions.get(39) - positions.get(10));
        assertThat(replay.tailBytes).isZero();
        damaged.release();
    }

    /** The checksum that is computed while the bytes pass is that of a record at each position. */
    @Test
    public void testSlidingChecksum()
    {
        byte[] bytes = new byte[2000];
        new Random(1).nextBytes(bytes);
        for (long position : new long[]{ 0, 70, (1L << 32) - 1000, Long.MAX_VALUE - 5000 })
        {
            int window = 0;
            for (int i = 0; i + SlidingChecksum.BYTES <= bytes.length; i++)
            {
                window = i == 0 ? SlidingChecksum.of(bytes, 0) : SlidingChecksum.slide(window, bytes, i);
                long at = position + i;
                int low = (int) at & 0xFF;
                assertThat(checksum(at - low, new byte[SlidingChecksum.BYTES], 0) ^ SlidingChecksum.before(low) ^ window)
                .isEqualTo(checksum(at, bytes, i));
            }
        }
    }

    private static int checksum(long position, byte[] bytes, int offset)
    {
        CRC32C crc = new CRC32C();
        crc.update(ByteBuffer.allocate(Integer.BYTES + Long.BYTES).putInt(77).putLong(position).array());
        crc.update(bytes, offset, SlidingChecksum.BYTES);
        return (int) crc.getValue();
    }

    /** A freeze reads the records that the log had at one moment, while others are appended. */
    @Test
    public void testLogInUseIsRead() throws IOException
    {
        Source source = source(9, DIMENSION, 1);
        VectorLog log = create();
        List<Long> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++)
            positions.add(log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]));
        long end = log.length();
        int[] read = new int[1];
        VectorLog.Scan scan = log.scan(end, (record, position) -> {
            assertIs(record, source, read[0]);
            assertThat(position).isEqualTo(positions.get(read[0]));
            int next = 5 + read[0]++;
            if (next < 9)
                log.append(source.ids[next], source.tokens[next], source.keys[next], source.vectors[next]);
        });
        assertThat(scan.records).isEqualTo(5);
        assertThat(scan.tailBytes).isZero();
        assertThat(log.length()).isGreaterThan(end);
        assertIs(log.read(positions.get(3)), source, 3);
        assertThatThrownBy(() -> log.scan(log.length() + 1, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> log.read(log.length() + 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> log.read(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> log.read(positions.get(3) + 1)).isInstanceOf(CorruptVectorFileException.class);
        log.release();
        replayed(source, 9);
    }

    /** What is appended while the sync runs is not durable because of it. */
    @Test
    public void testSyncCountsOnlyWhatWasAppendedBeforeIt() throws IOException
    {
        Source source = source(2, DIMENSION, 1);
        VectorLog log = create();
        log.append(source.ids[0], source.tokens[0], source.keys[0], source.vectors[0]);
        long before = log.length();
        boolean[] isAppended = new boolean[1];
        try (Fault ignored = faults.beforeEachOperation(file -> file.endsWith("log-4"), () -> {
            if (isAppended[0])
                return;
            isAppended[0] = true;
            log.append(source.ids[1], source.tokens[1], source.keys[1], source.vectors[1]);
        }))
        {
            log.sync();
        }
        assertThat(log.length()).isGreaterThan(before);
        assertThat(log.syncedLength()).isEqualTo(before);
        log.sync();
        assertThat(log.syncedLength()).isEqualTo(log.length());
        log.release();
    }

    /** The system does not read the file: nothing is cut, and the next try finds everything. */
    @Test
    public void testLogThatCannotBeRead() throws IOException
    {
        Source source = source(3, DIMENSION, 1);
        VectorLog log = create();
        append(log, source);
        log.release();
        long length = Files.size(path);
        VectorLog opened;
        try (Fault ignored = faults.beforeEachOperation(file -> file.endsWith("log-4"), () -> { throw new IOException("Input/output error"); }))
        {
            opened = open();
        }
        assertThat(opened.state()).isEqualTo(FileState.UNREADABLE);
        assertThat(opened.failure()).hasMessage("Input/output error");
        assertThatThrownBy(() -> opened.replay(null)).isInstanceOf(IllegalStateException.class).hasMessageContaining("is UNREADABLE");
        opened.release();

        VectorLog interrupted = open();
        int[] reads = new int[1];
        try (Fault ignored = faults.beforeEachOperation(file -> file.endsWith("log-4"), () -> {
            if (reads[0]++ == 3)
                throw new IOException("Input/output error");
        }))
        {
            assertThatThrownBy(() -> interrupted.replay((record, position) -> {})).isInstanceOf(IOException.class);
        }
        assertThat(interrupted.state()).isEqualTo(FileState.UNREADABLE);
        interrupted.release();
        assertThat(Files.size(path)).isEqualTo(length);
        replayed(source, 3);
    }

    @Test
    public void testReplayThatCannotBeSynced() throws IOException
    {
        Source source = source(3, DIMENSION, 1);
        VectorLog log = create();
        append(log, source);
        log.release();
        VectorLog reopened = open();
        List<Long> ids = new ArrayList<>();
        try (Fault ignored = faults.failSyncs(file -> file.endsWith("log-4")))
        {
            assertThatThrownBy(() -> reopened.replay((record, position) -> ids.add(record.id))).isInstanceOf(IOException.class);
        }
        assertThat(ids).hasSize(3);
        assertThat(reopened.syncedLength()).isLessThan(reopened.length());
        assertThatThrownBy(() -> append(reopened, source)).isInstanceOf(LogNotWritableException.class);
        assertThatThrownBy(reopened::sync).isInstanceOf(IOException.class).hasMessageContaining("not durable");
        assertThat(reopened.scan(reopened.length(), (record, position) -> {}).records).isEqualTo(3);
        reopened.release();
    }

    @Test
    public void testInterruptedThreadIsTurnedAway() throws IOException
    {
        Source source = source(2, DIMENSION, 1);
        VectorLog log = create();
        append(log, source);
        Thread.currentThread().interrupt();
        try
        {
            assertThatThrownBy(() -> append(log, source)).isInstanceOf(OperationStoppedException.class);
            assertThatThrownBy(log::sync).isInstanceOf(OperationStoppedException.class);
            assertThatThrownBy(() -> log.scan(log.length(), null)).isInstanceOf(OperationStoppedException.class);
        }
        finally
        {
            assertThat(Thread.interrupted()).isTrue();
        }
        append(log, source);
        log.sync();
        log.release();
    }

    @Test
    public void testFailedCreationLeavesNoFile()
    {
        for (boolean isSync : new boolean[]{ false, true })
        {
            try (Fault ignored = isSync ? faults.failSyncs(file -> file.endsWith("log-4")) : faults.failWrites(file -> file.endsWith("log-4")))
            {
                assertThatThrownBy(this::create).isInstanceOf(IOException.class);
            }
            assertThat(path).doesNotExist();
        }
    }

    /** A record has a good checksum only at its place in its file. */
    @Test
    public void testRecordsOfAnotherPlaceOrFileAreNotTaken() throws IOException
    {
        Source source = source(2, DIMENSION, 1);
        source.keys[1] = source.keys[0];
        VectorLog log = create();
        append(log, source);
        log.release();
        byte[] content = Files.readAllBytes(path);
        int record = (content.length - VectorFileHeader.BYTES) / 2;
        byte[] repeated = Arrays.copyOf(content, VectorFileHeader.BYTES + 2 * record);
        System.arraycopy(content, VectorFileHeader.BYTES, repeated, VectorFileHeader.BYTES + record, record);
        Files.write(path, repeated);
        replayed(source, 1);

        byte[] ofAnother = Arrays.copyOf(content, content.length);
        System.arraycopy(VectorFileHeader.encode(VectorFileHeader.Kind.LOG, new StoreId(StoreTester.NONCE, 2), 4).array(), 0,
                         ofAnother, 0, VectorFileHeader.BYTES);
        Files.write(path, ofAnother);
        assertLost();
        VectorLog other = VectorLog.open(directory(new StoreId(StoreTester.NONCE, 2)), ENTRY, Listing.LISTED);
        assertThat(replay(other, source, 0).tailBytes).isEqualTo(2L * record);
        other.release();
    }

    @Test
    public void testSyncMakesTheRecordsDurable() throws IOException
    {
        Source source = source(6, DIMENSION, 1);
        VectorLog log = create();
        for (int i = 0; i < 4; i++)
            log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
        log.sync();
        for (int i = 4; i < 6; i++)
            log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
        disk.crash(CrashKind.MACHINE, root).restore();
        log.release();
        replayed(source, 4);
    }

    /** The process ends before the sync, the next one replays the records, and then the machine crashes. */
    @Test
    public void testReplayMakesTheRecordsDurable() throws IOException
    {
        Source source = source(6, DIMENSION, 1);
        VectorLog log = create();
        append(log, source);
        log.release();
        replayed(source, 6);
        disk.crash(CrashKind.MACHINE, root).restore();
        replayed(source, 6);
    }

    @Test
    public void testTornCrashes() throws IOException
    {
        long seed = FaultRule.seed();
        for (int round = 0; round < 20; round++)
        {
            Files.deleteIfExists(path);
            Source source = source(8, DIMENSION, 1);
            VectorLog log = create();
            for (int i = 0; i < 3; i++)
                log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
            log.sync();
            for (int i = 3; i < 8; i++)
                log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
            disk.tornCrash(root, seed + round).restore();
            log.release();

            List<Long> ids = new ArrayList<>();
            VectorLog reopened = open();
            reopened.replay((record, position) -> {
                assertIs(record, source, (int) (record.id - source.ids[0]) / 3);
                ids.add(record.id);
            });
            reopened.release();
            assertThat(ids).startsWith(source.ids[0], source.ids[1], source.ids[2]).doesNotHaveDuplicates().isSorted();
        }
    }

    @Test
    public void testRecordsBeforeAFailedWriteCanBeSynced() throws IOException
    {
        Source source = source(3, DIMENSION, 1);
        VectorLog log = create();
        log.append(source.ids[0], source.tokens[0], source.keys[0], source.vectors[0]);
        try (Fault ignored = faults.fillDisk(file -> file.endsWith("log-4"), 10))
        {
            assertThatThrownBy(() -> append(log, source)).isInstanceOf(IOException.class).hasMessageContaining("No space");
        }
        assertThatThrownBy(() -> append(log, source)).isInstanceOf(LogNotWritableException.class).hasMessageContaining("is not written any more");
        log.sync();
        assertThat(log.syncedLength()).isEqualTo(log.length());
        disk.crash(CrashKind.MACHINE, root).restore();
        log.release();
        assertThat(replayed(source, 1).tailBytes).isEqualTo(10);
    }

    @Test
    public void testNothingIsWrittenAfterAFailedSync() throws IOException
    {
        Source source = source(3, DIMENSION, 1);
        VectorLog log = create();
        append(log, source);
        try (Fault ignored = faults.failSyncs(file -> file.endsWith("log-4")))
        {
            assertThatThrownBy(log::sync).isInstanceOf(IOException.class).hasMessageContaining("Input/output");
        }
        // the records may be lost although another sync would succeed
        assertThatThrownBy(log::sync).isInstanceOf(IOException.class).hasMessageContaining("not durable");
        assertThatThrownBy(() -> append(log, source)).isInstanceOf(LogNotWritableException.class);
        log.release();
    }

    @Test
    public void testSyncsAreShared() throws Exception
    {
        VectorLog log = create();
        Source source = source(200, DIMENSION, 1);
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try
        {
            List<Future<?>> tasks = new ArrayList<>();
            for (int t = 0; t < 4; t++)
            {
                int first = t;
                tasks.add(threads.submit(() -> {
                    for (int i = first; i < source.size(); i += 4)
                    {
                        log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
                        log.sync();
                    }
                    return null;
                }));
            }
            for (Future<?> task : tasks)
                task.get();
        }
        finally
        {
            threads.shutdown();
        }
        // nothing is left to sync: the call touches no file
        try (Fault unused = faults.failSyncs(file -> true).mayBeMissed())
        {
            log.sync();
            assertThat(unused.hits()).isZero();
        }
        disk.crash(CrashKind.MACHINE, root).restore();
        log.release();
        VectorLog reopened = open();
        List<Long> ids = new ArrayList<>();
        reopened.replay((record, position) -> ids.add(record.id));
        reopened.release();
        assertThat(ids).hasSize(200).doesNotHaveDuplicates();
    }

    @Test
    public void testFileOfAnotherKindIsRefused() throws IOException
    {
        try (FileChannel file = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE))
        {
            file.write(VectorFileHeader.encode(VectorFileHeader.Kind.IDS, STORE, 4));
        }
        assertLost();
        Files.delete(path);
        assertLost();
    }

    private void assertLost() throws IOException
    {
        VectorLog log = open();
        assertThat(log.state()).isEqualTo(FileState.LOST);
        assertThatThrownBy(log::newReader).isInstanceOf(IllegalStateException.class).hasMessageContaining("is LOST");
        log.release();
    }
}
