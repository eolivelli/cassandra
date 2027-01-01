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
import java.nio.file.DirectoryStream;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.quantization.PQVectors;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.index.json.vector.VectorSegment.State;

import static org.apache.cassandra.index.json.vector.StoreTester.NONCE;
import static org.apache.cassandra.index.json.vector.StoreTester.NVQ_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.append;
import static org.apache.cassandra.index.json.vector.StoreTester.assertHolds;
import static org.apache.cassandra.index.json.vector.StoreTester.encode;
import static org.apache.cassandra.index.json.vector.StoreTester.graph;
import static org.apache.cassandra.index.json.vector.StoreTester.openResources;
import static org.apache.cassandra.index.json.vector.StoreTester.options;
import static org.apache.cassandra.index.json.vector.StoreTester.quantization;
import static org.apache.cassandra.index.json.vector.StoreTester.replay;
import static org.apache.cassandra.index.json.vector.StoreTester.source;
import static org.apache.cassandra.index.json.vector.StoreTester.write;
import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The set of files of a store: its changes, its restarts, damaged manifests and files, and who still reads files that
 * were replaced.
 */
public class VectorStoreFilesTest
{
    private static final long BOOT = 7;

    private static WithProperties properties;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private Path stores;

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
    public void findStores() throws IOException
    {
        stores = folder.getRoot().toPath().toRealPath().resolve("index/vectors");
    }

    /** It can fail, but its mappings are not those of the system. */
    private void useFaultyDisk()
    {
        stores = FaultyFileSystem.create(FileSystems.getDefault(), faults).getPath(stores.toString());
    }

    private VectorStoreFiles create() throws IOException
    {
        return VectorStoreFiles.create(stores, options(NVQ_DIMENSION), BOOT);
    }

    private VectorStoreFiles open() throws IOException
    {
        return VectorStoreFiles.open(stores, options(NVQ_DIMENSION), BOOT + 1);
    }

    private Path directory(long incarnation)
    {
        return stores.resolve(NONCE).resolve(Long.toString(incarnation));
    }

    private static TreeSet<String> names(Path directory) throws IOException
    {
        TreeSet<String> names = new TreeSet<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory))
        {
            for (Path file : stream)
                names.add(file.getFileName().toString());
        }
        return names;
    }

    private static VectorSegment only(VectorStoreFiles store)
    {
        assertThat(store.segments()).hasSize(1);
        return store.segments().iterator().next();
    }

    private static VectorLog onlyLog(VectorStoreFiles store)
    {
        assertThat(store.logs()).hasSize(1);
        return store.logs().iterator().next();
    }

    @Test
    public void testEmptyStore() throws IOException
    {
        assertThat(open()).isNull();
        VectorStoreFiles store = create();
        assertThat(store.incarnation()).isEqualTo(1);
        assertThat(store.directory()).isEqualTo(directory(1));
        store.close();
        store.close();
        assertThatThrownBy(() -> store.newLog(VectorLog.Kind.RECENT)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.change().commit()).isInstanceOf(IllegalStateException.class);

        VectorStoreFiles reopened = open();
        assertThat(reopened.segments()).isEmpty();
        assertThat(reopened.logs()).isEmpty();
        assertThat(reopened.codebooks()).isEmpty();
        assertThat(reopened.version()).isEqualTo(1);
        assertThat(reopened.bootCounter()).isEqualTo(BOOT);
        reopened.change().commit();
        assertThat(reopened.bootCounter()).isEqualTo(BOOT + 1);
        reopened.close();
        assertThat(names(directory(1))).containsExactly("manifest-1", "manifest-2");
    }

    /** What a freeze, the first codebook and a compaction do to the files. */
    @Test
    public void testLifeOfAStore() throws IOException
    {
        String before = openResources(folder.getRoot().toPath().toRealPath());
        Source first = source(300, NVQ_DIMENSION, 1);
        Source second = source(40, NVQ_DIMENSION, 10_000);
        VectorStoreFiles store = create();
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        VectorLog bulk = store.newLog(VectorLog.Kind.BULK);
        store.change().add(log).add(bulk).commit();
        append(log, first);
        append(bulk, second);

        // a freeze
        VectorLog next = store.newLog(VectorLog.Kind.RECENT);
        log.sync();
        store.change().add(write(store, first)).add(next).remove(log.number()).commit();
        assertThat(log.tryAcquire()).isFalse();
        assertHolds(only(store), first);
        store.close();

        store = open();
        assertThat(store.damagedFiles()).isEmpty();
        assertHolds(only(store), first);
        assertThat(store.logs()).extracting(VectorLog::kind).containsExactly(VectorLog.Kind.BULK, VectorLog.Kind.RECENT);
        for (VectorLog opened : store.logs())
            replay(opened, second, opened.kind() == VectorLog.Kind.BULK ? 40 : 0);

        // a compaction to codes, from the segment itself
        VectorSegment input = only(store);
        Codebook codebook = store.newCodebook(quantization(first, false));
        PQVectors encoded = encode(codebook.quantization(), first);
        VectorSegment output = store.newSegment(input.newSource(), input.graph()).codes(codebook, encoded::get).write();
        store.change().add(codebook).add(output).remove(input.number()).commit();
        assertThat(store.codebooks()).containsExactly(codebook);
        assertHolds(only(store), first);
        store.close();

        store = open();
        assertHolds(only(store), first);
        assertThat(only(store).codes()).isNotNull();
        assertThat(only(store).codebook()).isSameAs(store.codebooks().iterator().next());
        assertThat(only(store).codebook().kind()).isEqualTo("pq");
        long segment = only(store).number();
        long codes = only(store).codebook().number();
        assertThat(names(directory(1))).containsExactlyInAnyOrder("codebook-" + codes, "codes-" + segment, "graph-" + segment,
                                                                  "ids-" + segment, "keys-" + segment, "tokens-" + segment,
                                                                  "log-2", "log-3", "manifest-3", "manifest-4");
        VectorStoreFiles all = store;
        assertThatThrownBy(() -> all.change().remove(codes).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("needs the codebook " + codes);
        assertThatThrownBy(() -> all.change().remove(77).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("[77]");

        store.change().removeAll().commit();
        assertThat(store.segments()).isEmpty();
        assertThat(store.logs()).isEmpty();
        assertThat(store.codebooks()).isEmpty();
        assertThat(names(directory(1))).hasSize(2).allMatch(name -> name.startsWith("manifest-"));
        // no number is used again
        for (int round = 0; round < 2; round++)
        {
            VectorLog unused = store.newLog(VectorLog.Kind.RECENT);
            assertThat(unused.number()).isGreaterThan(segment);
            unused.discard();
            store.close();
            store = open();
        }
        store.close();
        assertThat(openResources(folder.getRoot().toPath().toRealPath())).isEqualTo(before);
    }

    @Test
    public void testReplacedFilesStayForTheirReaders() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, 1);
        VectorStoreFiles store = create();
        store.change().add(write(store, source)).commit();
        VectorSegment old = only(store);
        assertThat(old.tryAcquire()).isTrue();
        assertThatThrownBy(old::discard).isInstanceOf(IllegalStateException.class);
        store.change().add(write(store, source)).remove(old.number()).commit();
        assertHolds(old, source);
        assertThat(names(directory(1))).contains("graph-" + old.number());
        store.close();
        assertHolds(old, source);
        old.release();
        assertThat(names(directory(1))).doesNotContain("graph-" + old.number(), "ids-" + old.number());
        assertThat(old.tryAcquire()).isFalse();
        assertThatThrownBy(old::release).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testSegmentThatIsNotWanted() throws IOException
    {
        VectorStoreFiles store = create();
        VectorSegment segment = write(store, source(20, NVQ_DIMENSION, 1));
        VectorLog log = store.newLog(VectorLog.Kind.BULK);
        assertThat(names(directory(1))).hasSize(6);
        segment.discard();
        log.discard();
        assertThat(names(directory(1))).containsExactly("manifest-1");
        store.close();
    }

    @Test
    public void testWhatNoManifestListsIsDeleted() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(20, NVQ_DIMENSION, 1);
        store.change().add(write(store, source)).commit();
        TreeSet<String> listed = names(directory(1));
        VectorSegment unlisted = write(store, source);
        unlisted.release();
        store.newCodebook(quantization(source(300, NVQ_DIMENSION, 1), false));
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.close();
        log.release();
        Files.write(directory(1).resolve("manifest-3.tmp"), new byte[10]);
        // not a name that the store gives
        Files.write(directory(1).resolve("notes"), new byte[10]);
        Files.createDirectory(directory(2));

        store = open();
        assertHolds(only(store), source);
        listed.add("notes");
        assertThat(names(directory(1))).isEqualTo(listed);
        assertThat(names(stores.resolve(NONCE))).containsExactly("1");
        store.change().commit();
        assertThat(store.version()).isEqualTo(4);
        store.close();
    }

    @Test
    public void testIncarnations() throws IOException
    {
        create().close();
        VectorStoreFiles second = create();
        assertThat(second.incarnation()).isEqualTo(2);
        VectorLog log = second.newLog(VectorLog.Kind.RECENT);
        second.change().add(log).commit();
        second.close();
        assertThat(names(stores.resolve(NONCE))).containsExactly("1", "2");

        // one whose creation was interrupted has no manifest
        Files.createDirectory(directory(5));
        VectorStoreFiles store = open();
        assertThat(store.incarnation()).isEqualTo(2);
        assertThat(store.logs()).hasSize(1);
        store.close();
        assertThat(names(stores.resolve(NONCE))).containsExactly("2");

        // the files of an incarnation are not those of another
        Files.move(directory(2), directory(3));
        assertThatThrownBy(this::open).isInstanceOf(CorruptVectorFileException.class);
        VectorStoreFiles fourth = create();
        assertThat(fourth.incarnation()).isEqualTo(4);
        fourth.deleteOtherIncarnations();
        fourth.close();
        assertThat(names(stores.resolve(NONCE))).containsExactly("4");
    }

    @Test
    public void testDimensionIsThatOfTheIndex() throws IOException
    {
        create().close();
        assertThatThrownBy(() -> VectorStoreFiles.open(stores, options(NVQ_DIMENSION + 1), BOOT))
        .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("dimension 32, and the index 33");
        assertThatThrownBy(() -> options(0)).isInstanceOf(IllegalArgumentException.class);
    }

    /** Every byte of the newest manifest is changed in turn, and it is cut at every length. */
    @Test
    public void testDamagedManifest() throws IOException
    {
        VectorStoreFiles store = create();
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        store.change().add(write(store, source(20, NVQ_DIMENSION, 1))).commit();
        store.close();
        Path newest = directory(1).resolve("manifest-3");
        byte[] content = Files.readAllBytes(newest);
        StoreId id = new StoreId(NONCE, 1);
        assertThat(Manifest.read(newest, id, 3).segments).hasSize(1);
        for (int position = 0; position < content.length; position++)
        {
            FileDamage.flip(newest, position, 1);
            assertThatThrownBy(() -> Manifest.read(newest, id, 3)).isInstanceOf(CorruptVectorFileException.class);
            FileDamage.flip(newest, position, 1);
        }
        for (int length = 0; length < content.length; length++)
        {
            Files.write(newest, Arrays.copyOf(content, length));
            assertThatThrownBy(() -> Manifest.read(newest, id, 3)).isInstanceOf(CorruptVectorFileException.class);
        }
        Files.write(newest, Arrays.copyOf(content, content.length + 1));
        assertThatThrownBy(() -> Manifest.read(newest, id, 3)).isInstanceOf(CorruptVectorFileException.class);

        // the one before takes its place
        store = open();
        assertThat(store.version()).isEqualTo(2);
        assertThat(store.segments()).isEmpty();
        replay(onlyLog(store), source(1, NVQ_DIMENSION, 1), 0);
        store.change().commit();
        assertThat(store.version()).isEqualTo(4);
        store.close();

        for (String manifest : names(directory(1)))
        {
            if (manifest.startsWith("manifest"))
                FileDamage.flip(directory(1).resolve(manifest), 70, 1);
        }
        TreeSet<String> left = names(directory(1));
        assertThatThrownBy(this::open).isInstanceOf(CorruptVectorFileException.class);
        assertThat(names(directory(1))).isEqualTo(left);
    }

    /** A manifest with good checksums whose content cannot be that of a store. */
    @Test
    public void testManifestThatContradictsItself() throws IOException
    {
        VectorStoreFiles store = create();
        store.change().add(write(store, source(20, NVQ_DIMENSION, 1))).commit();
        store.close();
        StoreId id = new StoreId(NONCE, 1);
        SegmentEntry segment = Manifest.read(directory(1).resolve("manifest-2"), id, 2).segments.get(0);
        VectorLog.Entry log = new VectorLog.Entry(1, VectorLog.Kind.BULK);
        assertInvalid(new Manifest(9, 1, 0, 5, List.of(), List.of(), List.of()), "the dimension 0");
        assertInvalid(new Manifest(9, 1, 32, 5, List.of(), List.of(segment), List.of(log)), "the same number");
        assertInvalid(new Manifest(9, 1, 32, 1, List.of(), List.of(), List.of(log)), "not below the next number");
        // the vectors would end behind the file
        assertInvalid(new Manifest(9, 1, 1000, 5, List.of(), List.of(segment), List.of()), "contradicts itself");
        RecordLayout layout = segment.layout;
        FileSum sum = segment.ids;
        for (SegmentEntry wrong : List.of(entry(segment, 20, 21, -1, layout, null, null),
                                          entry(segment, 20, 0, -1, layout, null, null),
                                          entry(segment, 20, 19, -1, layout, null, null),
                                          entry(segment, 20, 20, -1, layout, null, sum),
                                          entry(segment, 20, 20, -1, layout, sum, null),
                                          entry(segment, 20, 20, 1, layout, null, null),
                                          entry(segment, 20, 20, -1, new RecordLayout(0, 10, 1, 10, 20), null, null),
                                          entry(segment, 20, 20, -1, new RecordLayout(4096, 0, 1, 10, 20), null, null),
                                          entry(segment, 20, 20, -1, new RecordLayout(4096, 10, 0, 10, 20), null, null),
                                          entry(segment, 20, 20, -1, new RecordLayout(4096, 10, 2, 19, 20), null, null)))
            assertInvalid(new Manifest(9, 1, 32, 5, List.of(), List.of(wrong), List.of()), "contradicts itself");
    }

    private static SegmentEntry entry(SegmentEntry from, int vectors, int nodes, long codebook, RecordLayout layout,
                                      FileSum codes, FileSum shared)
    {
        return new SegmentEntry(from.number, vectors, nodes, true, from.codePlacement, codebook, from.graph,
                                from.graphHeaderChecksum, from.fullVectorsOffset, from.fullVectorsChecksum, layout, from.ids,
                                from.tokens, from.keys, codes, shared);
    }

    private void assertInvalid(Manifest manifest, String message) throws IOException
    {
        Path path = directory(1).resolve("manifest-9");
        StoreId id = new StoreId(NONCE, 1);
        manifest.write(path, id);
        assertThatThrownBy(() -> Manifest.read(path, id, 9)).isInstanceOf(CorruptVectorFileException.class)
                                                            .hasMessageContaining(message);
        Files.delete(path);
    }

    @Test
    public void testUnknownCodebookIsRefused() throws IOException
    {
        VectorStoreFiles store = create();
        store.change().add(store.newCodebook(quantization(source(300, NVQ_DIMENSION, 1), false))).commit();
        store.close();
        StoreId id = new StoreId(NONCE, 1);
        Codebook.Entry known = Manifest.read(directory(1).resolve("manifest-2"), id, 2).codebooks.get(0);
        assertRefused(new Codebook.Entry(known.number, "ash", 1, known.codeBytes, known.file), "kind 'ash' with version 1");
        assertRefused(new Codebook.Entry(known.number, "pq", 2, known.codeBytes, known.file), "kind 'pq' with version 2");
        store = open();
        assertThat(store.codebooks()).hasSize(1);
        store.close();
    }

    private void assertRefused(Codebook.Entry codebook, String message) throws IOException
    {
        Path path = directory(1).resolve("manifest-3");
        new Manifest(3, BOOT, NVQ_DIMENSION, 5, List.of(codebook), List.of(), List.of()).write(path, new StoreId(NONCE, 1));
        assertUnsupported(message);
        Files.delete(path);
    }

    /** The older manifest is not taken instead, and nothing is deleted. */
    private void assertUnsupported(String message) throws IOException
    {
        TreeSet<String> before = names(directory(1));
        assertThatThrownBy(this::open).isInstanceOf(UnsupportedVectorStoreException.class)
                                      .hasMessageContaining(NONCE + "/1").hasMessageContaining(message);
        assertThat(names(directory(1))).isEqualTo(before);
    }

    @Test
    public void testAnotherFormatIsRefused() throws IOException
    {
        VectorStoreFiles store = create();
        store.change().commit();
        store.close();
        Path newest = directory(1).resolve("manifest-2");
        byte[] content = Files.readAllBytes(newest);
        ByteBuffer header = ByteBuffer.wrap(content);
        header.putInt(8, 2);
        header.putInt(VectorFileHeader.CHECKSUM_OFFSET, VectorFileHeader.checksum(header));
        Files.write(newest, content);
        assertUnsupported("format 2");
    }

    /** The store opens without them, and tells which they are until a change removes them. */
    @Test
    public void testDamagedFiles() throws IOException
    {
        Source source = source(300, NVQ_DIMENSION, 1);
        VectorStoreFiles store = create();
        Codebook codebook = store.newCodebook(quantization(source, false));
        PQVectors encoded = encode(codebook.quantization(), source);
        VectorSegment withCodes = store.newSegment(source, graph(source)).codes(codebook, encoded::get).write();
        VectorSegment lost = write(store, source(20, NVQ_DIMENSION, 1000));
        VectorSegment intact = write(store, source(30, NVQ_DIMENSION, 2000));
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        VectorLog missing = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(codebook).add(withCodes).add(lost).add(intact).add(log).add(missing).commit();
        store.close();
        FileDamage.flip(directory(1).resolve("codebook-" + codebook.number()), 500, 1);
        Files.delete(directory(1).resolve("keys-" + lost.number()));
        FileDamage.flip(directory(1).resolve("log-" + log.number()), 20, 1);
        Files.delete(directory(1).resolve("log-" + missing.number()));

        for (int round = 0; round < 2; round++)
        {
            store = open();
            assertThat(store.damagedFiles()).containsOnlyKeys(codebook.number(), withCodes.number(), lost.number(), log.number(),
                                                              missing.number());
            assertThat(store.segments()).extracting(VectorSegment::state).containsExactly(State.REBUILDABLE, State.LOST, State.READY);
            assertThat(store.logs()).isEmpty();
            assertThat(store.codebooks()).isEmpty();
            assertThat(store.segments().iterator().next().verify()).isEqualTo(State.REBUILDABLE);
            if (round == 0)
                store.close();
        }

        // rebuilt from its own vectors
        VectorSegment damaged = store.segments().iterator().next();
        VectorSegment rebuilt = store.newSegment(damaged.newSource(), graph(source)).write();
        store.change().remove(damaged.number()).remove(lost.number()).remove(log.number()).remove(missing.number())
             .remove(codebook.number()).add(rebuilt).commit();
        assertThat(store.damagedFiles()).isEmpty();
        store.close();
        store = open();
        assertThat(store.damagedFiles()).isEmpty();
        assertThat(store.segments()).extracting(VectorSegment::state).containsExactly(State.READY, State.READY);
        assertThat(names(directory(1))).hasSize(2 + 2 * 4);
        store.close();
    }

    /** What fails to be written changes nothing, and the same change succeeds later. */
    @Test
    public void testManifestThatCannotBeWritten() throws IOException
    {
        useFaultyDisk();
        VectorStoreFiles store = create();
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        for (boolean isFull : new boolean[]{ false, true })
        {
            try (Fault ignored = isFull ? faults.fillDisk(file -> file.endsWith(".tmp"), 20)
                                        : faults.failSyncs(file -> file.endsWith(".tmp")))
            {
                assertThatThrownBy(() -> store.change().add(log).commit()).isInstanceOf(IOException.class);
            }
            assertThat(store.failure()).isNull();
            assertThat(store.logs()).isEmpty();
            assertThat(names(directory(1))).containsExactly("log-1", "manifest-1");
        }
        store.change().add(log).commit();
        assertThat(store.logs()).containsExactly(log);
        store.close();
    }

    /** After the rename nobody knows which manifest a restart finds: the files of both stay. */
    @Test
    public void testDirectoryThatCannotBeSynced() throws IOException
    {
        useFaultyDisk();
        VectorStoreFiles store = create();
        Source source = source(20, NVQ_DIMENSION, 1);
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        append(log, source);
        VectorSegment segment = write(store, source);
        try (Fault ignored = faults.failSyncs(file -> file.endsWith(NONCE + "/1")))
        {
            assertThatThrownBy(() -> store.change().add(segment).remove(log.number()).commit()).isInstanceOf(IOException.class);
        }
        assertThat(store.failure()).isNotNull();
        assertThat(store.segments()).isEmpty();
        assertThat(store.logs()).containsExactly(log);
        assertThatThrownBy(segment::discard).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.change().commit()).isInstanceOf(IOException.class).hasMessageContaining("takes no change");
        segment.release();
        store.close();
        assertThat(names(directory(1))).contains("log-1", "graph-2", "manifest-2", "manifest-3");
        VectorStoreFiles reopened = open();
        assertHolds(only(reopened), source);
        reopened.close();
    }

    @Test
    public void testReadersWhileSegmentsAreReplaced() throws Exception
    {
        VectorStoreFiles store = create();
        Source source = source(60, NVQ_DIMENSION, 1);
        store.change().add(write(store, source)).commit();
        String before = openResources(folder.getRoot().toPath().toRealPath()).replaceAll(",.*", "");
        AtomicBoolean isStopped = new AtomicBoolean();
        ExecutorService threads = Executors.newFixedThreadPool(3);
        try
        {
            List<Future<Integer>> readers = new ArrayList<>();
            for (int t = 0; t < 3; t++)
            {
                readers.add(threads.submit(() -> {
                    int read = 0;
                    while (!isStopped.get())
                    {
                        for (VectorSegment segment : store.segments())
                        {
                            if (!segment.tryAcquire())
                                continue;
                            try
                            {
                                assertHolds(segment, source);
                                read++;
                            }
                            finally
                            {
                                segment.release();
                            }
                        }
                    }
                    return read;
                }));
            }
            for (int i = 0; i < 40; i++)
            {
                VectorSegment old = only(store);
                store.change().add(write(store, source)).remove(old.number()).commit();
            }
            isStopped.set(true);
            for (Future<Integer> reader : readers)
                assertThat(reader.get()).isPositive();
        }
        finally
        {
            isStopped.set(true);
            threads.shutdown();
        }
        assertThat(names(directory(1))).hasSize(2 + 4);
        assertThat(openResources(folder.getRoot().toPath().toRealPath()).replaceAll(",.*", "")).isEqualTo(before);
        store.close();
    }

    /** The ids, the codes and the shared nodes are locked, and unlocked before they are unmapped. */
    @Test
    public void testLockingInMemory() throws IOException
    {
        List<ByteBuffer> locked = new ArrayList<>();
        AtomicBoolean isFull = new AtomicBoolean();
        MemoryLocker locker = new MemoryLocker()
        {
            @Override
            public String lock(ByteBuffer range)
            {
                if (isFull.get())
                    return "limit";
                locked.add(range);
                return null;
            }

            @Override
            public void unlock(ByteBuffer range)
            {
                // still mapped
                range.get(0);
                assertThat(locked.removeIf(other -> other == range)).isTrue();
            }
        };
        Source source = source(300, NVQ_DIMENSION, 1);
        source.vectors[0] = source.vectors[1];
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(1);
        lists.add(0, true);
        lists.add(1, false);
        int[] nodes = new int[299];
        Arrays.setAll(nodes, i -> i + 1);

        VectorStoreFiles store = VectorStoreFiles.create(stores, new VectorStoreFiles.Options(NONCE, NVQ_DIMENSION, COSINE, locker), BOOT);
        Codebook codebook = store.newCodebook(quantization(source, false));
        PQVectors encoded = encode(codebook.quantization(), source);
        VectorSegment segment = store.newSegment(source, graph(source, COSINE, nodes)).sharedNodes(lists).codes(codebook, encoded::get).write();
        store.change().add(codebook).add(segment).commit();
        long bytes = 0;
        for (Kind kind : List.of(Kind.IDS, Kind.CODES, Kind.SHARED_NODES))
            bytes += Files.size(directory(1).resolve(kind.name().toLowerCase(Locale.ROOT) + '-' + segment.number()));
        assertThat(locked).hasSize(3);
        assertThat(segment.lockedBytes()).isEqualTo(bytes);
        assertThat(segment.unlockedBytes()).isZero();
        assertThat(segment.lockFailure()).isNull();
        store.close();
        assertThat(locked).isEmpty();

        isFull.set(true);
        store = VectorStoreFiles.open(stores, new VectorStoreFiles.Options(NONCE, NVQ_DIMENSION, COSINE, locker), BOOT);
        segment = only(store);
        assertHolds(segment, source);
        assertThat(segment.lockedBytes()).isZero();
        assertThat(segment.unlockedBytes()).isEqualTo(bytes);
        assertThat(segment.lockFailure()).isEqualTo("limit");
        isFull.set(false);
        segment.lockInMemory();
        segment.lockInMemory();
        assertThat(segment.lockedBytes()).isEqualTo(bytes);
        assertThat(segment.lockFailure()).isNull();
        assertThat(locked).hasSize(3);
        store.close();
        assertThat(locked).isEmpty();
    }
}
