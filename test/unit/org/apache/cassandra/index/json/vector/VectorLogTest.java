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
import java.nio.channels.FileChannel;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.vector.StoreTester.Source;

import static org.apache.cassandra.index.json.vector.StoreTester.append;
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
        VectorLog log = VectorLog.create(path, STORE, ENTRY, DIMENSION);
        log.listed();
        return log;
    }

    private VectorLog open() throws IOException
    {
        VectorLog log = VectorLog.open(path, STORE, ENTRY, DIMENSION);
        log.listed();
        return log;
    }

    /** Opens the file again and replays it. */
    private VectorLog.Replay replayed(Source source, int count) throws IOException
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
        VectorReader reader = log.newReader();
        for (int i = 0; i < 30; i++)
        {
            long position = log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
            // before the sync
            assertThat(reader.readAt(position)).isEqualTo(source.vectors[i]);
        }
        log.sync();
        assertThat(log.length()).isEqualTo(Files.size(path));
        log.release();

        // and it goes on after a restart
        log = open();
        VectorLog.Replay replay = replay(log, source, 30);
        assertThat(replay.cutBytes).isZero();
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
        VectorLog.Replay replay = replayed(source(1, DIMENSION, 1), 0);
        assertThat(replay.cutBytes).isZero();
    }

    @Test
    public void testNothingIsAppendedBeforeTheManifestOrTheReplay() throws IOException
    {
        Source source = source(1, DIMENSION, 1);
        VectorLog log = VectorLog.create(path, STORE, ENTRY, DIMENSION);
        assertThatThrownBy(() -> append(log, source)).isInstanceOf(IllegalStateException.class);
        log.sync();
        log.listed();
        append(log, source);
        assertThatThrownBy(() -> log.replay(null)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(log::discard).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> append(log, source(1, DIMENSION + 1, 1))).isInstanceOf(IllegalArgumentException.class);
        log.release();
        VectorLog reopened = open();
        assertThatThrownBy(() -> append(reopened, source)).isInstanceOf(IllegalStateException.class);
        reopened.release();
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
                VectorLog.Replay replay = replayed(source, records);
                assertThat(Files.size(path)).isEqualTo(ends[records]);
                assertThat(replay.cutBytes).isEqualTo((isFilled ? content.length : length) - ends[records]);
                assertThat(replay.damagedRecords).isZero();
            }
        }
        // appended behind the cut
        log = open();
        replay(log, source, 4);
        log.append(source.ids[4], source.tokens[4], source.keys[4], source.vectors[4]);
        log.release();
        assertThat(replayed(source, 5).cutBytes).isZero();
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
            VectorLog.Replay replay = damaged.replay((id, token, key, vector, at) -> ids.add(id));
            damaged.release();
            if (position < start + VectorLog.HEAD_BYTES)
            {
                // nothing tells where the next record begins
                assertThat(ids).containsExactly(source.ids[0], source.ids[1]);
                assertThat(replay.cutBytes).isEqualTo(content.length - start);
                assertThat(replay.damagedRecords).isZero();
            }
            else
            {
                assertThat(ids).containsExactly(source.ids[0], source.ids[1], source.ids[3], source.ids[4]);
                assertThat(replay.cutBytes).isZero();
                assertThat(replay.damagedRecords).isEqualTo(1);
            }
        }

        // a damaged record with nothing good behind it is a part of the torn tail
        Files.write(path, Arrays.copyOf(content, (int) end));
        FileDamage.flip(path, end - 1, 1);
        VectorLog.Replay replay = replayed(source, 2);
        assertThat(replay.damagedRecords).isZero();
        assertThat(replay.cutBytes).isEqualTo(end - start);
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
        assertThatThrownBy(this::open).isInstanceOf(CorruptVectorFileException.class);
        VectorLog other = VectorLog.open(path, new StoreId(StoreTester.NONCE, 2), ENTRY, DIMENSION);
        assertThat(replay(other, source, 0).cutBytes).isEqualTo(2L * record);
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
            reopened.replay((id, token, key, vector, position) -> {
                int i = (int) (id - source.ids[0]) / 3;
                assertThat(key).isEqualTo(source.keys[i]);
                assertThat(vector).isEqualTo(source.vectors[i]);
                ids.add(id);
            });
            reopened.release();
            assertThat(ids).startsWith(source.ids[0], source.ids[1], source.ids[2]).doesNotHaveDuplicates().isSorted();
        }
    }

    @Test
    public void testNothingIsWrittenAfterAFailedWrite() throws IOException
    {
        Source source = source(3, DIMENSION, 1);
        VectorLog log = create();
        log.append(source.ids[0], source.tokens[0], source.keys[0], source.vectors[0]);
        try (Fault ignored = faults.fillDisk(file -> file.endsWith("log-4"), 10))
        {
            assertThatThrownBy(() -> append(log, source)).isInstanceOf(IOException.class).hasMessageContaining("No space");
        }
        assertThatThrownBy(() -> append(log, source)).isInstanceOf(IOException.class).hasMessageContaining("is not written any more");
        assertThatThrownBy(log::sync).isInstanceOf(IOException.class).hasMessageContaining("not durable");
        log.release();
        assertThat(replayed(source, 1).cutBytes).isEqualTo(10);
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
        assertThatThrownBy(() -> append(log, source)).isInstanceOf(IOException.class);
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
        reopened.replay((id, token, key, vector, position) -> ids.add(id));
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
        assertThatThrownBy(this::open).isInstanceOf(CorruptVectorFileException.class);
    }
}
