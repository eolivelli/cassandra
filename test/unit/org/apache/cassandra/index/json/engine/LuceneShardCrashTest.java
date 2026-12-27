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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.file.FileSystemException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.DiskImage;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.io.filesystem.ListenableFileSystem;
import org.apache.lucene.store.Directory;

import static org.apache.cassandra.index.json.engine.QueryDescription.longRange;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.EXPIRATION;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.VERSION;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.apply;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.bytes;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.data;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.key;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.replace;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.tombstone;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.version;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the disk does to a shard of Lucene: crashes, failed syncs and a full disk. The torn crashes differ from run to
 * run: {@link FaultRule} reports their seed when a test fails.
 */
public class LuceneShardCrashTest
{
    private static final int SYNC_STEP_BYTES = 32 << 10;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private FaultyFileSystem disk;
    private Path root;
    private Path shard;
    private LuceneShards shards;
    private ExecutorService executor;

    @Before
    public void prepareDisk() throws IOException
    {
        disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        root = disk.getPath(folder.getRoot().toPath().toRealPath().toString());
        shard = root.resolve("shard");
        MergeGuard guard = new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return true;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        };
        shards = new Shards(new InMemoryMergeExecutor(guard));
        executor = Executors.newSingleThreadExecutor();
    }

    @After
    public void stopExecutor()
    {
        executor.shutdown();
    }

    private static class Shards extends LuceneShards
    {
        private Shards(MergeExecutor merges)
        {
            super(new Settings(), path -> {}, merges, SYNC_STEP_BYTES);
        }

        @Override
        Directory openLuceneDirectory(Path path) throws IOException
        {
            return new FaultDirectory(path);
        }
    }

    private static class ShardsWithoutLinks extends Shards
    {
        private final String reason;

        private ShardsWithoutLinks(String reason)
        {
            super(new InMemoryMergeExecutor(new ShardEngineTester.Guard()));
            this.reason = reason;
        }

        @Override
        ShardDirectory openDirectory(Path path) throws IOException
        {
            return new ShardDirectory(openLuceneDirectory(path), path, listener, SYNC_STEP_BYTES)
            {
                @Override
                void createLink(Path link, Path existing) throws IOException
                {
                    throw new FileSystemException(link.toString(), existing.toString(), reason);
                }
            };
        }
    }

    private static class Settings implements EngineSettings
    {
        @Override
        public String tableName()
        {
            return "keyspace.table";
        }

        @Override
        public long maxSegmentBytes()
        {
            return 1 << 30;
        }

        @Override
        public int deletesPercentAllowed()
        {
            return 20;
        }

        @Override
        public int purgeMergeThresholdPercent()
        {
            return 10;
        }

        @Override
        public long maxBufferedBytes()
        {
            return 1 << 20;
        }

        @Override
        public long maxReadBytes()
        {
            return 64L << 20;
        }

        @Override
        public void readInReducedMode()
        {
        }

        @Override
        public long maxPatternTerms()
        {
            return 10_000_000;
        }

        @Override
        public void patternTermsRead(long terms)
        {
        }
    }

    private ShardEngine create() throws IOException
    {
        return shards.create(shard, data("created"), ShardRole.SERVING);
    }

    private ShardEngine open() throws IOException
    {
        return shards.open(shard, ShardRole.SERVING);
    }

    /** The versions of the documents by token, tombstones included. */
    private static Map<Long, String> versions(ShardEngine engine) throws IOException
    {
        Map<Long, String> versions = new TreeMap<>();
        try (ShardReader reader = engine.acquireReader();
             SearchCursor cursor = reader.search(SearchRequest.builder(QueryDescription.everyDocument(),
                                                                       TokenIntervals.ALL, 10)
                                                              .withTombstones().build()))
        {
            while (cursor.next())
            {
                String version = (cursor.isTombstone() ? "tombstone " : "") + cursor.bytesValue(VERSION);
                assertThat(versions.put(cursor.token(), version)).isNull();
            }
        }
        return versions;
    }

    /** A shard and what it has to hold. */
    private class Model
    {
        final Random random;
        ShardEngine engine;
        final Map<Long, String> documents = new TreeMap<>();
        /** The documents of each commit by the name in its data. */
        final Map<String, Map<Long, String>> commits = new HashMap<>();
        String lastCommit = "created";
        int changes;

        Model(long seed, ShardEngine engine)
        {
            this.random = new Random(seed);
            this.engine = engine;
            commits.put(lastCommit, new TreeMap<>());
        }

        void change() throws IOException
        {
            for (int i = random.nextInt(10); i >= 0; i--)
            {
                long token = random.nextInt(40);
                String version = "v" + changes++;
                switch (random.nextInt(6))
                {
                    case 0:
                        apply(engine, DocumentUpdate.remove(key(token)));
                        documents.remove(token);
                        break;
                    case 1:
                        apply(engine, tombstone(token, version(version)));
                        documents.put(token, "tombstone " + bytes(version));
                        break;
                    default:
                        apply(engine, replace(token, version(version)));
                        documents.put(token, bytes(version).toString());
                }
            }
        }

        void changeSegments() throws IOException
        {
            if (random.nextBoolean())
                engine.refresh();
            if (random.nextInt(4) == 0)
                engine.expungeDeletes(() -> false);
        }

        void commit() throws IOException
        {
            String name = prepareCommit();
            engine.commit(() -> data(name));
            lastCommit = name;
        }

        /** @return the name of a commit of the documents as they are now */
        String prepareCommit()
        {
            String name = "commit" + changes++;
            commits.put(name, new TreeMap<>(documents));
            return name;
        }

        void assertOpensAt(String... names) throws IOException
        {
            engine = open();
            String opened = engine.openedCommit().userData().get("name");
            assertThat(names).contains(opened);
            assertThat(versions(engine)).isEqualTo(commits.get(opened));
            documents.clear();
            documents.putAll(commits.get(opened));
            lastCommit = opened;
        }
    }

    private DiskImage crash(int kind) throws IOException
    {
        switch (kind)
        {
            case 0:
                return disk.crash(CrashKind.PROCESS, root);
            case 1:
                return disk.crash(CrashKind.MACHINE, root);
            default:
                return disk.tornCrash(root, FaultRule.seed());
        }
    }

    @Test
    public void testCrashLeavesTheLastCommit() throws Exception
    {
        Model model = new Model(1, create());
        for (int round = 0; round < 60; round++)
        {
            for (int i = model.random.nextInt(4); i >= 0; i--)
            {
                model.change();
                model.changeSegments();
                if (model.random.nextInt(3) == 0)
                    model.commit();
            }
            DiskImage image = crash(round % 3);
            model.engine.close();
            image.restore();
            model.assertOpensAt(model.lastCommit);
        }
        model.engine.close();
    }

    /**
     * Crashes in an action, before one of its operations on the disk, and lets it end afterwards.
     *
     * @return what the crash leaves, null when the action has no operation with this number
     */
    @Nullable
    private DiskImage crashDuring(int operation, int kind, Callable<?> action) throws Exception
    {
        return crashDuring(operation, kind, () -> true, action);
    }

    /**
     * @param counted whether an operation on the disk counts, and can be crashed
     */
    private DiskImage crashDuring(int operation, int kind, BooleanSupplier counted, Callable<?> action)
    throws Exception
    {
        AtomicInteger operations = new AtomicInteger();
        try (Fault stuck = faults.blockDisk(file -> counted.getAsBoolean() && operations.getAndIncrement() >= operation)
                                 .mayBeMissed())
        {
            Future<?> running = executor.submit(action);
            while (stuck.hits() == 0 && !running.isDone())
                Thread.yield();
            DiskImage image = stuck.hits() > 0 ? crash(kind) : null;
            stuck.close();
            running.get(1, TimeUnit.MINUTES);
            return image;
        }
    }

    @Test
    public void testCrashDuringAMerge() throws Exception
    {
        Model model = new Model(6, create());
        for (int kind = 0; kind < 3; kind++)
        {
            boolean reached = true;
            boolean merged = false;
            for (int operation = 0; reached || !merged; operation += 1 + model.random.nextInt(4))
            {
                for (long token = 0; token < 3; token++)
                {
                    apply(model.engine, replace(100 + token, version("kept")));
                    model.documents.put(100 + token, bytes("kept").toString());
                }
                model.engine.refresh();
                model.commit();
                apply(model.engine, DocumentUpdate.remove(key(100)));
                model.documents.remove(100L);
                String next = model.prepareCommit();
                ShardEngine engine = model.engine;
                DiskImage image = crashDuring(operation, kind, () -> {
                    engine.expungeDeletes(() -> false);
                    return engine.commit(() -> data(next));
                });
                reached = image != null;
                if (!reached)
                    image = crash(kind);
                engine.close();
                image.restore();
                if (reached)
                    model.assertOpensAt(model.lastCommit, next);
                else
                    model.assertOpensAt(next);
                merged |= model.lastCommit.equals(next);
                assertThat(operation).isLessThan(1000);
            }
        }
        model.engine.close();
    }

    /**
     * The merge that the removal of tombstones asks for, crashed before each of its operations on the disk.
     */
    @Test
    public void testCrashDuringAMergeOfRemovedTombstones() throws Exception
    {
        AtomicInteger ended = new AtomicInteger();
        AtomicBoolean merging = new AtomicBoolean();
        shards = new Shards(new InMemoryMergeExecutor(new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                merging.set(true);
                return true;
            }

            @Override
            public void ended(MergeTask task)
            {
                merging.set(false);
                ended.incrementAndGet();
            }
        }));
        Model model = new Model(8, create());
        for (int kind = 0; kind < 3; kind++)
        {
            boolean reached = true;
            for (int operation = 0; reached; operation++)
            {
                // a segment of tombstones where those removed are more than the threshold of the purge, and fewer
                // than the deletes allowed
                for (long token = 0; token < 100; token++)
                {
                    String version = "v" + model.changes++;
                    apply(model.engine, tombstone(200 + token, version(version),
                                                  FieldValue.ofLong(EXPIRATION, token < 19 ? 0 : 1)));
                    model.documents.put(200 + token, "tombstone " + bytes(version));
                }
                model.engine.refresh();
                model.commit();
                model.engine.deleteMatching(longRange(EXPIRATION, 0, 0));
                for (long token = 0; token < 19; token++)
                    model.documents.remove(200 + token);
                String next = model.prepareCommit();
                ShardEngine engine = model.engine;
                int endedBefore = ended.get();
                DiskImage image = crashDuring(operation, kind, merging::get, () -> {
                    engine.refresh();
                    engine.maybeMerge();
                    return engine.commit(() -> data(next));
                });
                reached = image != null;
                if (!reached)
                {
                    assertThat(ended.get()).isGreaterThan(endedBefore);
                    image = crash(kind);
                }
                engine.close();
                image.restore();
                if (reached)
                    model.assertOpensAt(model.lastCommit, next);
                else
                    model.assertOpensAt(next);
                assertThat(operation).isLessThan(1000);
            }
        }
        model.engine.close();
    }

    /**
     * The shard that is split stays, and a part is there with its own commit, or cannot be opened.
     */
    @Test
    public void testCrashDuringASplit() throws Exception
    {
        Model model = new Model(7, create());
        for (long token = 0; token < 10; token++)
            model.change();
        model.commit();
        Set<String> seen = new HashSet<>();
        for (int kind = 0; kind < 3; kind++)
        {
            boolean reached = true;
            for (int operation = 0; reached; operation++)
            {
                TokenIntervals tokens = TokenIntervals.of(5, 25);
                Path directory = root.resolve("part-" + kind + "-" + operation);
                ShardEngine engine = model.engine;
                DiskImage image = crashDuring(operation, kind, () -> {
                    engine.split(List.of(new ShardEngine.Part(directory, tokens, data("part")))).get(0).close();
                    return null;
                });
                reached = image != null;
                if (!reached)
                    image = crash(kind);
                engine.close();
                image.restore();
                model.assertOpensAt(model.lastCommit);
                seen.add(assertPart(directory, tokens, model, reached));
                assertThat(operation).isLessThan(1000);
            }
        }
        assertThat(seen).containsExactlyInAnyOrder("part", "unfinished", "none");
        model.engine.close();
    }

    private String assertPart(Path directory, TokenIntervals tokens, Model model, boolean mayBeMissing)
    throws IOException
    {
        try (ShardEngine part = shards.open(directory, ShardRole.SERVING))
        {
            assertThat(part.openedCommit()).isEqualTo(data("part"));
            assertThat(shards.readLastCommit(directory)).isEqualTo(data("part"));
            Map<Long, String> expected = new TreeMap<>(model.documents);
            expected.keySet().removeIf(token -> !tokens.contains(token));
            assertThat(versions(part)).isEqualTo(expected);
            return "part";
        }
        catch (EngineFailedException e)
        {
            assertThat(e.reason()).isEqualTo(EngineFailedException.Reason.CORRUPT);
            assertThat(mayBeMissing).isTrue();
            assertThatThrownBy(() -> shards.readLastCommit(directory))
            .isInstanceOfSatisfying(EngineFailedException.class,
                                    again -> assertThat(again.reason()).isEqualTo(e.reason()));
            assertThatThrownBy(() -> model.engine.addShards(List.of(directory))).isInstanceOf(IOException.class);
            assertThat(model.engine.failure()).isNull();
            return String.valueOf(e.getCause()).contains("has not ended") ? "unfinished" : "none";
        }
    }

    @Test
    public void testCrashDuringTheOpeningBesideAnOldCommit() throws Exception
    {
        Model model = new Model(8, create());
        for (int kind = 0; kind < 3; kind++)
        {
            boolean reached = true;
            for (int operation = 0; reached; operation++)
            {
                model.change();
                model.commit();
                model.engine.pinLastCommit();
                model.change();
                model.commit();
                model.engine.close();
                DiskImage image = crashDuring(operation, kind, () -> {
                    open().close();
                    return null;
                });
                reached = image != null;
                if (reached)
                    image.restore();
                model.assertOpensAt(model.lastCommit);
                assertThat(operation).isLessThan(1000);
            }
        }
        model.engine.close();
    }

    /**
     * Stops the commit at each of its operations on the disk.
     */
    @Test
    public void testCrashDuringACommit() throws Exception
    {
        Model model = new Model(2, create());
        for (int kind = 0; kind < 3; kind++)
        {
            boolean reached = true;
            boolean committed = false;
            // the number of operations differs from commit to commit
            for (int operation = 0; reached || !committed; operation++)
            {
                model.change();
                model.engine.refresh();
                model.change();
                String next = model.prepareCommit();
                ShardEngine engine = model.engine;
                DiskImage image = crashDuring(operation, kind, () -> engine.commit(() -> data(next)));
                reached = image != null;
                if (!reached)
                    image = crash(kind);
                engine.close();
                image.restore();
                if (reached)
                    model.assertOpensAt(model.lastCommit, next);
                else
                    model.assertOpensAt(next);
                committed |= model.lastCommit.equals(next) && reached;
                assertThat(operation).isLessThan(1000);
            }
        }
        model.engine.close();
    }

    private void assertFailed(ShardEngine engine, EngineFailedException.Reason reason)
    {
        EngineFailedException failure = engine.failure();
        assertThat(failure.reason()).isEqualTo(reason);
        assertThatThrownBy(() -> engine.commit(() -> data("again"))).isSameAs(failure);
        assertThatThrownBy(engine::refresh).isSameAs(failure);
        assertThatThrownBy(() -> engine.apply(List.of(replace(1)))).isSameAs(failure);
        assertThat(engine.hasPendingMerges()).isFalse();
    }

    @Test
    public void testFailedSyncFailsTheCommit() throws Exception
    {
        Model model = new Model(3, create());
        for (String file : Arrays.asList(".fdt", ".doc", ".si", "/pending_segments_", "/shard"))
        {
            model.change();
            model.commit();
            model.engine.refresh();
            apply(model.engine, replace(100, version("x")));
            boolean ofDirectory = file.equals("/shard");
            try (Fault ignored = faults.failSyncs(name -> ofDirectory ? name.endsWith(file) : name.contains(file)))
            {
                assertThatThrownBy(() -> model.engine.commit(() -> data("failed")))
                .isInstanceOf(EngineFailedException.class);
            }
            assertFailed(model.engine, EngineFailedException.Reason.FAILED);
            DiskImage image = disk.crash(CrashKind.MACHINE, root);
            model.engine.close();
            image.restore();
            model.assertOpensAt(model.lastCommit);
        }
        model.engine.close();
    }

    @Test
    public void testFullDisk() throws Exception
    {
        Model model = new Model(4, create());
        for (int free : new int[]{ 0, 10, 500, 2000 })
        {
            model.change();
            model.commit();
            apply(model.engine, replace(100, FieldValue.ofBytes(VERSION, Bytes.wrap(new byte[5000]))));
            try (Fault ignored = faults.fillDisk(name -> true, free))
            {
                boolean refresh = free > 0;
                assertThatThrownBy(() -> {
                    if (refresh)
                        model.engine.refresh();
                    model.engine.commit(() -> data("failed"));
                }).isInstanceOf(EngineFailedException.class);
                assertFailed(model.engine, EngineFailedException.Reason.FAILED);
                model.engine.close();
            }
            model.assertOpensAt(model.lastCommit);
        }
        model.engine.close();
    }

    @Test
    public void testTypesAfterShardsThatCannotBeLinked() throws Exception
    {
        FieldDescription added = FieldDescription.of("added", FieldType.LONG);
        Path source = root.resolve("source");
        try (ShardEngine other = shards.create(source, data("source"), ShardRole.SERVING))
        {
            apply(other, replace(9, FieldValue.ofLong(added, 1)));
            other.commit(() -> data("source"));
        }
        shards = new ShardsWithoutLinks("No space left on device");
        ShardEngine engine = create();
        assertThatThrownBy(() -> engine.addShards(List.of(source))).isInstanceOf(IOException.class);
        FieldValue otherType = FieldValue.ofBytes(FieldDescription.of("added", FieldType.VERSION), bytes("x"));
        assertThat(engine.apply(List.of(replace(1, otherType))).rejections()).hasSize(1);
        assertThat(engine.refresh()).isFalse();
        assertThat(engine.failure()).isNull();
        engine.close();
    }

    @Test(timeout = 60_000)
    public void testFailureOfAFlushDoesNotWaitForAThrottledMerge() throws Exception
    {
        List<MergeTask> submitted = new ArrayList<>();
        shards = new Shards(new InMemoryMergeExecutor(new ShardEngineTester.Guard())
        {
            @Override
            public void submit(MergeTask task)
            {
                submitted.add(task);
            }
        });
        ShardEngine engine = create();
        for (long token = 0; submitted.isEmpty(); token++)
        {
            apply(engine, replace(token));
            engine.refresh();
        }
        MergeTask merge = submitted.get(0);
        CountDownLatch throttled = new CountDownLatch(1);
        Future<?> run = executor.submit(() -> merge.run(bytes -> {
            throttled.countDown();
            while (!merge.isStopped())
                Thread.yield();
        }));
        throttled.await();
        apply(engine, replace(1000));
        try (Fault ignored = faults.fillDisk(name -> true, 0))
        {
            assertThatThrownBy(engine::refresh).isInstanceOf(EngineFailedException.class);
            run.get();
        }
        assertFailed(engine, EngineFailedException.Reason.FAILED);
        engine.close();
    }

    @Test
    public void testVerifyTellsDamageFromAFileThatCannotBeRead() throws Exception
    {
        ShardEngine engine = create();
        apply(engine, replace(1), replace(2));
        engine.commit(() -> data("first"));
        PinnedCommit commit = engine.pinLastCommit();
        Path file = commit.files().stream().filter(path -> path.toString().endsWith(".dvd")).findFirst().get();
        try (ListenableFileSystem.Unsubscribable ignored = disk.onPreRead((path, channel, position, target) -> {
            if (path.toString().equals(file.toString()))
                throw new IOException("Input/output error");
        }))
        {
            assertThatThrownBy(() -> commit.verify(() -> false))
            .isInstanceOf(IOException.class)
            .isNotInstanceOf(EngineFailedException.class)
            .hasMessageContaining(file.toString());
        }
        assertThat(engine.failure()).isNull();
        // another attempt can read it
        commit.verify(() -> false);
        apply(engine, replace(3));
        engine.commit(() -> data("second"));

        FileDamage.truncate(file, Files.size(file) - 1);
        assertThatThrownBy(() -> commit.verify(() -> false)).isInstanceOf(EngineFailedException.class);
        assertFailed(engine, EngineFailedException.Reason.CORRUPT);
        engine.close();
    }

    @Test
    public void testMergeThatFailsIsToldByTheEngine() throws Exception
    {
        ShardEngine engine = create();
        apply(engine, replace(1, version("a")), replace(2, version("b")), replace(3, version("c")));
        engine.commit(() -> data("first"));
        apply(engine, DocumentUpdate.remove(key(1)));
        // the removal alone writes no such file
        try (Fault ignored = faults.fillDisk(name -> name.endsWith(".dvd"), 0))
        {
            assertThatThrownBy(() -> engine.expungeDeletes(() -> false)).isInstanceOf(EngineFailedException.class);
        }
        assertFailed(engine, EngineFailedException.Reason.FAILED);
        engine.close();
        try (ShardEngine again = open())
        {
            assertThat(versions(again).keySet()).containsExactly(1L, 2L, 3L);
        }
    }

    private List<String> unsyncedWrites()
    {
        List<String> writes = new ArrayList<>();
        for (String change : disk.unsynced(shard))
        {
            if (change.startsWith("write "))
                writes.add(change);
        }
        return writes;
    }

    @Test
    public void testMergeSyncsItsFiles() throws Exception
    {
        ShardEngine engine = create();
        apply(engine, replace(1, version("a")), replace(2, version("b")));
        engine.refresh();
        assertThat(unsyncedWrites()).isNotEmpty();
        engine.commit(() -> data("first"));
        assertThat(unsyncedWrites()).isEmpty();

        apply(engine, DocumentUpdate.remove(key(1)));
        engine.expungeDeletes(() -> false);
        assertThat(engine.statistics().heldDocuments()).isEqualTo(1);
        assertThat(unsyncedWrites()).isEmpty();
        // so the commit has only its own file to sync
        try (Fault synced = faults.failSyncs(name -> name.contains("/_")).mayBeMissed())
        {
            engine.commit(() -> data("second"));
            engine.close();
            // what a commit holds is known to be synced when the shard is opened again
            engine = open();
            engine.commit(() -> data("third"));
            assertThat(synced.hits()).isZero();
        }
        engine.close();
    }

    @Test
    public void testRefreshOfSmallFilesSyncsNothing() throws Exception
    {
        ShardEngine engine = create();
        Bytes value = Bytes.wrap(new byte[SYNC_STEP_BYTES / 4]);
        new Random(5).nextBytes(value.array());
        for (long token = 0; token < 3; token++)
            apply(engine, replace(token, FieldValue.ofBytes(VERSION, value)));
        // a refresh syncs nothing below the step
        try (Fault synced = faults.failSyncs(name -> true).mayBeMissed())
        {
            engine.refresh();
            assertThat(synced.hits()).isZero();
        }
        engine.commit(() -> data("first"));
        assertThat(unsyncedWrites()).isEmpty();
        engine.close();
    }

    @Test
    public void testFailedSyncOfAStepFailsTheRefresh() throws Exception
    {
        ShardEngine engine = create();
        for (long token = 0; token < 10; token++)
            apply(engine, replace(token, FieldValue.ofBytes(VERSION, Bytes.wrap(new byte[SYNC_STEP_BYTES / 4]))));
        try (Fault ignored = faults.failSyncs(name -> name.endsWith(".dvd")))
        {
            assertThatThrownBy(engine::refresh).isInstanceOf(EngineFailedException.class);
        }
        assertFailed(engine, EngineFailedException.Reason.FAILED);
        engine.close();
    }

    @Test
    public void testAddedShardsAreDurableWithTheCommit() throws Exception
    {
        Path source = root.resolve("source");
        try (ShardEngine other = shards.create(source, data("source"), ShardRole.SERVING))
        {
            apply(other, replace(1, version("a")), tombstone(2, version("b")));
            other.commit(() -> data("source"));
        }
        ShardEngine engine = create();
        engine.addShards(List.of(source));
        DiskImage before = disk.crash(CrashKind.MACHINE, root);
        engine.commit(() -> data("added"));
        for (String file : Arrays.asList(source.toFile().list()))
            Files.delete(source.resolve(file));
        DiskImage after = disk.crash(CrashKind.MACHINE, root);
        engine.close();
        after.restore();
        try (ShardEngine again = open())
        {
            assertThat(again.openedCommit()).isEqualTo(data("added"));
            assertThat(versions(again).keySet()).containsExactly(1L, 2L);
        }
        before.restore();
        try (ShardEngine again = open())
        {
            assertThat(again.openedCommit()).isEqualTo(data("created"));
            assertThat(versions(again)).isEmpty();
        }
    }

    @Test
    public void testPartsOfASplitAreDurable() throws Exception
    {
        assertPartsAreDurable();
    }

    @Test
    public void testPartsThatAreCopiedAreDurable() throws Exception
    {
        shards = new ShardsWithoutLinks("Too many links");
        assertPartsAreDurable();
    }

    private void assertPartsAreDurable() throws Exception
    {
        ShardEngine engine = create();
        apply(engine, replace(1, version("a")), replace(2, version("b")), tombstone(3, version("c")));
        engine.commit(() -> data("first"));
        Path low = root.resolve("parts").resolve("low");
        Path high = root.resolve("parts").resolve("high");
        List<ShardEngine> parts = engine.split(List.of(new ShardEngine.Part(low, TokenIntervals.of(0, 1), data("low")),
                                                       new ShardEngine.Part(high, TokenIntervals.of(2, 9),
                                                                            data("high"))));
        DiskImage image = disk.crash(CrashKind.MACHINE, root);
        for (ShardEngine part : parts)
            part.close();
        engine.close();
        image.restore();
        try (ShardEngine part = shards.open(low, ShardRole.SERVING))
        {
            assertThat(part.openedCommit()).isEqualTo(data("low"));
            assertThat(versions(part).keySet()).containsExactly(1L);
        }
        try (ShardEngine part = shards.open(high, ShardRole.SERVING))
        {
            assertThat(part.openedCommit()).isEqualTo(data("high"));
            assertThat(versions(part).keySet()).containsExactly(2L, 3L);
        }
    }
}
