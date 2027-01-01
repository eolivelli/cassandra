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
import java.nio.file.FileAlreadyExistsException;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.sun.jna.Native;
import com.sun.jna.Pointer;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.index.json.vector.VectorSegment.Part;
import org.apache.cassandra.utils.INativeLibrary.MlockResult;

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
        List<VectorSegment> segments = files(store).segments();
        assertThat(segments).hasSize(1);
        return segments.get(0);
    }

    private static VectorLog onlyLog(VectorStoreFiles store)
    {
        List<VectorLog> logs = files(store).logs();
        assertThat(logs).hasSize(1);
        return logs.get(0);
    }

    /** @return the files that the store keeps open until the next change */
    private static FileSet files(VectorStoreFiles store)
    {
        FileSet files = store.acquire();
        files.release();
        return files;
    }

    private Manifest manifest(long version) throws IOException
    {
        return Manifest.read(storeDirectory(), version).value;
    }

    private StoreDirectory storeDirectory()
    {
        return StoreTester.directory(directory(1), NVQ_DIMENSION, COSINE);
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
        assertThat(files(reopened).all()).isEmpty();
        assertThat(files(reopened).version()).isEqualTo(1);
        assertThat(files(reopened).bootCounter()).isEqualTo(BOOT);
        reopened.change().commit();
        assertThat(files(reopened).bootCounter()).isEqualTo(BOOT + 1);
        reopened.close();
        assertThat(names(directory(1))).containsExactly("manifest-2", "manifest-2.copy");
        assertThatThrownBy(reopened::acquire).isInstanceOf(IllegalStateException.class);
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
        store.change().add(write(store, first)).add(next).remove(log, log.length()).commit();
        assertThat(log.tryAcquire()).isFalse();
        assertHolds(only(store), first);
        store.close();

        store = open();
        assertThat(files(store).all()).allMatch(files -> files.state() == FileState.READY);
        assertHolds(only(store), first);
        assertThat(files(store).logs()).extracting(VectorLog::kind).containsExactly(VectorLog.Kind.BULK, VectorLog.Kind.RECENT);
        for (VectorLog opened : files(store).logs())
            replay(opened, second, opened.kind() == VectorLog.Kind.BULK ? 40 : 0);

        // a compaction to codes, from the segment itself
        VectorSegment input = only(store);
        Codebook codebook = store.newCodebook(quantization(first, false), 1, 300);
        PQVectors encoded = encode(codebook.quantization(), first);
        VectorSegment output = store.newSegment(input.newSource(), input.graph()).codes(codebook, encoded::get).write();
        store.change().add(codebook).add(output).remove(input.number()).commit();
        assertThat(files(store).codebooks()).containsExactly(codebook);
        assertHolds(only(store), first);
        store.close();

        store = open();
        assertHolds(only(store), first);
        assertThat(only(store).codes()).isNotNull();
        assertThat(only(store).codebook()).isSameAs(files(store).codebooks().get(0));
        assertThat(only(store).codebook().kind()).isEqualTo("pq");
        long segment = only(store).number();
        long codes = only(store).codebook().number();
        assertThat(names(directory(1))).containsExactlyInAnyOrder("codebook-" + codes, "codebook-" + codes + ".copy", "codes-" + segment, "graph-" + segment,
                                                                  "ids-" + segment, "ids-" + segment + ".copy", "keys-" + segment, "tokens-" + segment,
                                                                  "log-2", "log-3", "manifest-4", "manifest-4.copy");
        VectorStoreFiles all = store;
        assertThatThrownBy(() -> all.change().remove(codes).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("needs the codebook " + codes);
        assertThatThrownBy(() -> all.change().remove(77).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("[77]");

        store.change().removeAll().commit();
        assertThat(files(store).all()).isEmpty();
        assertThat(names(directory(1))).hasSize(2).allMatch(name -> name.startsWith("manifest-"));
        // no number is used again
        for (int round = 0; round < 2; round++)
        {
            VectorLog unused = store.newLog(VectorLog.Kind.RECENT);
            assertThat(unused.number()).isGreaterThan(segment);
            unused.release();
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
        assertThat(names(directory(1))).hasSize(8);
        Codebook codebook = store.newCodebook(quantization(source(300, NVQ_DIMENSION, 1), false), 1, 300);
        codebook.release();
        segment.release();
        log.release();
        assertThat(names(directory(1))).containsExactly("manifest-1", "manifest-1.copy");
        store.close();
    }

    @Test
    public void testWhatNoManifestListsIsDeleted() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(20, NVQ_DIMENSION, 1);
        store.change().add(write(store, source)).commit();
        TreeSet<String> listed = names(directory(1));
        // the process ends before they are added or released
        write(store, source);
        store.newCodebook(quantization(source(300, NVQ_DIMENSION, 1), false), 1, 300);
        store.newLog(VectorLog.Kind.RECENT);
        store.close();
        Files.write(directory(1).resolve("manifest-3.tmp"), new byte[10]);
        Files.write(directory(1).resolve("manifest-3.copy.tmp"), new byte[10]);
        Files.write(directory(1).resolve("manifest-1"), new byte[10]);
        // not a name that the store gives
        Files.write(directory(1).resolve("notes"), new byte[10]);
        Files.createDirectory(directory(2));

        store = open();
        assertHolds(only(store), source);
        listed.add("notes");
        assertThat(names(directory(1))).isEqualTo(listed);
        assertThat(names(stores.resolve(NONCE))).containsExactly("1");
        store.change().commit();
        assertThat(files(store).version()).isEqualTo(4);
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
        onlyLog(store);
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

    /** Every byte of a manifest is changed in turn, and it is cut at every length. */
    @Test
    public void testDamagedManifest() throws IOException
    {
        VectorStoreFiles store = create();
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        store.change().add(write(store, source(20, NVQ_DIMENSION, 1))).commit();
        store.close();
        Path copy = directory(1).resolve("manifest-3.copy");
        Path newest = directory(1).resolve("manifest-3");
        byte[] content = Files.readAllBytes(newest);
        assertThat(Files.readAllBytes(copy)).isEqualTo(content);
        Files.delete(copy);
        assertThat(manifest(3).segments).hasSize(1);
        for (int position = 0; position < content.length; position++)
        {
            FileDamage.flip(newest, position, 1);
            assertThatThrownBy(() -> manifest(3)).isInstanceOf(CorruptVectorFileException.class);
            FileDamage.flip(newest, position, 1);
        }
        for (int length = 0; length < content.length; length++)
        {
            Files.write(newest, Arrays.copyOf(content, length));
            assertThatThrownBy(() -> manifest(3)).isInstanceOf(CorruptVectorFileException.class);
        }
        Files.write(newest, Arrays.copyOf(content, content.length + 1));
        assertThatThrownBy(() -> manifest(3)).isInstanceOf(CorruptVectorFileException.class);

        // either copy is enough, and replaces the other
        for (Path damaged : List.of(newest, copy))
        {
            for (boolean isMissing : new boolean[]{ false, true })
            {
                Files.write(newest, content);
                Files.write(copy, content);
                if (isMissing)
                    Files.delete(damaged);
                else
                    FileDamage.flip(damaged, 70, 1);
                store = open();
                assertThat(files(store).version()).isEqualTo(3);
                assertHolds(only(store), source(20, NVQ_DIMENSION, 1));
                store.close();
                assertThat(Files.readAllBytes(damaged)).isEqualTo(content);
            }
        }
    }

    /** No older version takes the place of one whose copies are both damaged, and nothing is deleted. */
    @Test
    public void testManifestWhoseCopiesAreDamaged() throws IOException
    {
        VectorStoreFiles store = create();
        store.change().add(write(store, source(20, NVQ_DIMENSION, 1))).commit();
        Path directory = directory(1);
        byte[] older = Files.readAllBytes(directory.resolve("manifest-2"));
        store.change().add(write(store, source(30, NVQ_DIMENSION, 1))).remove(1).commit();
        store.close();
        Files.write(directory.resolve("manifest-2"), older);
        FileDamage.flip(directory.resolve("manifest-3"), 70, 1);
        FileDamage.flip(directory.resolve("manifest-3.copy"), 71, 1);
        TreeSet<String> left = names(directory);
        assertThat(left).contains("graph-2");
        assertThatThrownBy(this::open).isInstanceOf(CorruptVectorFileException.class);
        assertThat(names(directory)).isEqualTo(left);
        create().close();
        assertThat(names(directory)).isEqualTo(left);
    }

    /** A manifest with good checksums whose content cannot be that of a store. */
    @Test
    public void testManifestThatContradictsItself() throws IOException
    {
        VectorStoreFiles store = create();
        store.change().add(write(store, source(20, NVQ_DIMENSION, 1))).commit();
        store.close();
        SegmentEntry segment = manifest(2).segments.get(0);
        VectorLog.Entry log = new VectorLog.Entry(1, VectorLog.Kind.BULK);
        assertInvalid(new Manifest(9, 1, 0, 5, List.of(), List.of(), List.of()), "the dimension 0");
        assertInvalid(new Manifest(9, 1, 32, 5, List.of(), List.of(segment), List.of(log)), "the same number");
        assertInvalid(new Manifest(9, 1, 32, 1, List.of(), List.of(), List.of(log)), "not below the next number");
        // other codes with the number of the log
        SegmentEntry encoded = new SegmentEntry(7, 20, 20, true, SegmentEntry.CodePlacement.FILE, 8, segment.graph, 0,
                                                segment.layout, segment.ids, 7, segment.tokens, segment.keys, 1, segment.ids, null,
                                                OrdinalSet.EMPTY, OrdinalSet.EMPTY);
        Codebook.Entry codebook = new Codebook.Entry(8, "pq", 1, 16, 1, 1, segment.ids);
        assertInvalid(new Manifest(9, 1, 32, 9, List.of(codebook), List.of(encoded), List.of(log)), "the same number");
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
                                from.graphHeaderChecksum, layout, from.ids, from.number, from.tokens, from.keys, from.number,
                                codes, shared, OrdinalSet.EMPTY, OrdinalSet.EMPTY);
    }

    private void assertInvalid(Manifest manifest, String message) throws IOException
    {
        Path path = directory(1).resolve("manifest-9");
        manifest.write(path, new StoreId(NONCE, 1));
        assertThatThrownBy(() -> manifest(9)).isInstanceOf(CorruptVectorFileException.class).hasMessageContaining(message);
        Files.delete(path);
    }

    @Test
    public void testUnknownCodebookIsRefused() throws IOException
    {
        VectorStoreFiles store = create();
        store.change().add(store.newCodebook(quantization(source(300, NVQ_DIMENSION, 1), false), 4, 300)).commit();
        store.close();
        Codebook.Entry known = manifest(2).codebooks.get(0);
        assertRefused(new Codebook.Entry(known.number, "ash", 1, known.codeBytes, 4, 300, known.file), "kind 'ash' with version 1");
        assertRefused(new Codebook.Entry(known.number, "pq", 2, known.codeBytes, 4, 300, known.file), "kind 'pq' with version 2");
        store = open();
        assertThat(files(store).codebooks()).hasSize(1);
        assertThat(files(store).codebooks().get(0).training()).isEqualTo(4);
        assertThat(files(store).codebooks().get(0).trainedVectors()).isEqualTo(300);
        store.close();
    }

    private void assertRefused(Codebook.Entry codebook, String message) throws IOException
    {
        Path path = directory(1).resolve("manifest-3");
        new Manifest(3, BOOT, NVQ_DIMENSION, 5, List.of(codebook), List.of(), List.of()).write(path, new StoreId(NONCE, 1));
        assertUnsupported(message);
        Files.delete(path);
    }

    /** Nothing is deleted. */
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
        for (Path copy : storeDirectory().copies(Kind.MANIFEST, 2))
        {
            byte[] content = Files.readAllBytes(copy);
            ByteBuffer header = ByteBuffer.wrap(content);
            header.putInt(8, 1);
            header.putInt(VectorFileHeader.CHECKSUM_OFFSET, VectorFileHeader.checksum(header));
            Files.write(copy, content);
        }
        assertUnsupported("format 1 ");
    }

    /** The store opens without them, and tells which they are until a change removes them. */
    @Test
    public void testDamagedFiles() throws IOException
    {
        Source source = source(300, NVQ_DIMENSION, 1);
        VectorStoreFiles store = create();
        Codebook codebook = store.newCodebook(quantization(source, false), 1, 300);
        PQVectors encoded = encode(codebook.quantization(), source);
        VectorSegment withCodes = store.newSegment(source, graph(source)).codes(codebook, encoded::get).write();
        VectorSegment lost = write(store, source(20, NVQ_DIMENSION, 1000));
        VectorSegment intact = write(store, source(30, NVQ_DIMENSION, 2000));
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        VectorLog missing = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(codebook).add(withCodes).add(lost).add(intact).add(log).add(missing).commit();
        store.close();
        for (Path copy : storeDirectory().copies(Kind.CODEBOOK, codebook.number()))
            FileDamage.flip(copy, 500, 1);
        Files.delete(directory(1).resolve("graph-" + lost.number()));
        FileDamage.flip(directory(1).resolve("log-" + log.number()), 20, 1);
        Files.delete(directory(1).resolve("log-" + missing.number()));

        for (int round = 0; round < 2; round++)
        {
            store = open();
            assertThat(files(store).segments()).extracting(VectorSegment::state)
                                               .containsExactly(FileState.REBUILDABLE, FileState.LOST, FileState.READY);
            assertThat(files(store).logs()).extracting(VectorLog::state).containsExactly(FileState.LOST, FileState.LOST);
            assertThat(files(store).codebooks()).extracting(Codebook::state).containsExactly(FileState.LOST);
            assertThat(files(store).segments().get(0).damagedParts()).containsExactly(Part.CODES);
            assertThat(files(store).segments().get(0).verify()).isEqualTo(FileState.REBUILDABLE);
            assertThat(store.retryUnreadable()).isTrue();
            if (round == 0)
                store.close();
        }

        // new codes from its own vectors, with the graph that it has
        VectorSegment damaged = files(store).segments().get(0);
        Codebook trained = store.newCodebook(quantization(source, false), 2, 300);
        VectorSegment repaired = store.newCodes(damaged, trained);
        assertThat(repaired.number()).isEqualTo(damaged.number());
        VectorStoreFiles all = store;
        assertThatThrownBy(() -> all.change().add(trained).add(repaired).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("the same number");
        store.change().remove(damaged.number()).remove(lost.number()).removeLost(files(store).logs().get(0)).removeLost(files(store).logs().get(1))
             .remove(codebook.number()).add(trained).add(repaired).commit();
        assertThat(names(directory(1))).hasSize(2 + 2 + 6 + 5);
        store.close();
        store = open();
        assertThat(files(store).all()).hasSize(3).allMatch(files -> files.state() == FileState.READY);
        VectorSegment reopened = files(store).segments().get(0);
        assertHolds(reopened, source);
        PQVectors expected = trained.encodeAll(source);
        byte[] code = new byte[trained.codeBytes()];
        for (int i = 0; i < 300; i++)
        {
            reopened.codes().get(i, code, 0);
            for (int b = 0; b < code.length; b++)
                assertThat(code[b]).isEqualTo(expected.get(i).get(b));
        }
        assertThatThrownBy(() -> reopened.codes().get(-1, code, 0)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> reopened.codes().get(300, code, 0)).isInstanceOf(IndexOutOfBoundsException.class);
        store.close();
    }

    /** Codes are made twice; a search has the first segment, and the files that both have stay until it ends. */
    @Test
    public void testNewCodes() throws IOException
    {
        Source source = source(300, NVQ_DIMENSION, 1);
        VectorStoreFiles store = create();
        Codebook first = store.newCodebook(quantization(source, false), 1, 300);
        store.change().add(first).add(write(store, source)).commit();
        VectorSegment without = only(store);
        FileSet searched = store.acquire();

        VectorSegment unwanted = store.newCodes(without, first);
        TreeSet<String> names = names(directory(1));
        unwanted.release();
        names.remove("codes-3");
        assertThat(names(directory(1))).isEqualTo(names);

        store.change().remove(without.number()).add(store.newCodes(without, first)).commit();
        assertThat(only(store).codes()).isNotNull();
        assertThat(without.codes()).isNull();
        Codebook second = store.newCodebook(quantization(source, true), 2, 600);
        VectorSegment old = only(store);
        store.change().remove(old.number()).remove(first.number()).add(second).add(store.newCodes(old, second)).commit();
        assertThat(only(store).codebook()).isSameAs(second);
        assertThat(names(directory(1))).contains("codes-6", "codebook-1").doesNotContain("codes-4");
        store.change().removeAll().commit();
        assertHolds(without, source);
        assertThat(names(directory(1))).contains("graph-2", "ids-2", "codebook-1").doesNotContain("codes-6", "codebook-5");
        searched.release();
        assertThat(names(directory(1))).hasSize(2);
        store.close();
    }

    /** Numbers of segments and versions of manifests are two series. */
    @Test
    public void testFailedSegmentLeavesTheManifest() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(20, NVQ_DIMENSION, 1);
        Source wrong = source(20, NVQ_DIMENSION, 1);
        wrong.keys[3] = Bytes.wrap(new byte[70_000]);
        SegmentWriter writer = store.newSegment(wrong, graph(wrong));
        assertThatThrownBy(writer::write).isInstanceOf(IllegalArgumentException.class);
        assertThat(names(directory(1))).containsExactly("manifest-1", "manifest-1.copy");
        store.change().add(write(store, source)).commit();
        store.close();
        store = open();
        assertHolds(only(store), source);
        store.close();
    }

    /** One segment, one log and the codebook of another segment cannot be read: the rest can be used, and they heal. */
    @Test
    public void testUnreadableFiles() throws IOException
    {
        useFaultyDisk();
        Source source = source(300, NVQ_DIMENSION, 1);
        VectorStoreFiles store = create();
        Codebook codebook = store.newCodebook(quantization(source, false), 1, 300);
        PQVectors encoded = encode(codebook.quantization(), source);
        VectorSegment withCodes = store.newSegment(source, graph(source)).codes(codebook, encoded::get).write();
        VectorSegment intact = write(store, source(30, NVQ_DIMENSION, 2000));
        VectorSegment unreadable = write(store, source(20, NVQ_DIMENSION, 1000));
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(codebook).add(withCodes).add(intact).add(unreadable).add(log).commit();
        append(log, source);
        store.close();
        TreeSet<String> names = names(directory(1));
        try (Fault ignored = faults.beforeEachOperation(file -> file.contains("/codebook-") || file.endsWith("/tokens-4") || file.endsWith("/log-5"),
                                                        () -> { throw new IOException("Input/output error"); }))
        {
            store = open();
            assertThat(files(store).segments()).extracting(VectorSegment::state)
                                               .containsExactly(FileState.UNREADABLE, FileState.READY, FileState.UNREADABLE);
            assertThat(files(store).logs()).extracting(VectorLog::state).containsExactly(FileState.UNREADABLE);
            assertThat(files(store).codebooks()).extracting(Codebook::state).containsExactly(FileState.UNREADABLE);
            assertHolds(files(store).segments().get(1), source(30, NVQ_DIMENSION, 2000));
            VectorStoreFiles opened = store;
            assertThatThrownBy(() -> files(opened).segments().get(2).ids()).isInstanceOf(IllegalStateException.class)
                                                                            .hasMessageContaining("is UNREADABLE");
            assertThat(store.retryUnreadable()).isFalse();
            // they stay in the manifest of other changes
            store.change().commit();
        }
        assertThat(store.retryUnreadable()).isTrue();
        assertThat(files(store).all()).hasSize(5).allMatch(files -> files.state() == FileState.READY);
        assertHolds(files(store).segments().get(0), source);
        assertHolds(files(store).segments().get(2), source(20, NVQ_DIMENSION, 1000));
        replay(onlyLog(store), source, 300);
        store.close();
        assertThat(names(directory(1))).hasSameSizeAs(names);
    }

    /** What the store cannot do without fails the start, and the next one finds everything. */
    @Test
    public void testManifestOrDirectoryThatCannotBeRead() throws IOException
    {
        useFaultyDisk();
        VectorStoreFiles store = create();
        store.change().add(write(store, source(20, NVQ_DIMENSION, 1))).commit();
        store.close();
        TreeSet<String> names = names(directory(1));
        for (String unreadable : List.of("/manifest-", NONCE + "/1", NONCE))
        {
            try (Fault ignored = faults.beforeEachOperation(file -> unreadable.startsWith("/") ? file.contains(unreadable) : file.endsWith(unreadable),
                                                            () -> { throw new IOException("Input/output error"); }))
            {
                assertThatThrownBy(this::open).isInstanceOf(IOException.class).isNotInstanceOf(CorruptVectorFileException.class)
                                              .hasMessageContaining("Input/output");
            }
            assertThat(names(directory(1))).isEqualTo(names);
        }
        store = open();
        assertHolds(only(store), source(20, NVQ_DIMENSION, 1));
        store.close();
    }

    @Test
    public void testFilesThatCannotBeAdded() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(20, NVQ_DIMENSION, 1);
        VectorSegment closed = write(store, source);
        closed.release();
        assertThatThrownBy(() -> store.change().add(closed).commit()).isInstanceOf(IllegalStateException.class).hasMessageContaining("are closed");
        VectorSegment added = write(store, source);
        store.change().add(added).commit();
        assertThatThrownBy(() -> store.change().remove(added.number()).add(added).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("were added already");
        VectorStoreFiles other = create();
        VectorLog ofOther = other.newLog(VectorLog.Kind.RECENT);
        assertThatThrownBy(() -> store.change().add(ofOther).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("are not files of");
        other.change().add(ofOther).commit();
        other.close();
        assertHolds(only(store), source);
        assertThatThrownBy(() -> files(store).segments().clear()).isInstanceOf(UnsupportedOperationException.class);
        store.close();
        assertThatThrownBy(added::release).isInstanceOf(IllegalStateException.class);
    }

    /** A file that cannot be deleted stays alone, and its number is not used again. */
    @Test
    public void testFileThatCannotBeDeleted() throws IOException
    {
        create().close();
        Path stuck = directory(1).resolve("graph-5");
        Files.createDirectories(stuck.resolve("inside"));
        for (String leftover : List.of("graph-2", "ids-5", "log-6"))
            Files.write(directory(1).resolve(leftover), new byte[10]);
        Files.createDirectories(directory(7).resolve("inside"));
        VectorStoreFiles store = open();
        assertThat(names(directory(1))).containsExactly("graph-5", "manifest-1", "manifest-1.copy");
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        assertThat(log.number()).isEqualTo(7);
        log.release();
        store.close();
        store = open();
        log = store.newLog(VectorLog.Kind.RECENT);
        assertThat(log.number()).isEqualTo(6);
        log.release();
        store.close();
    }

    @Test
    public void testFailedCodebookLeavesNoFile() throws IOException
    {
        useFaultyDisk();
        VectorStoreFiles store = create();
        try (Fault ignored = faults.failSyncs(file -> file.endsWith(".copy")))
        {
            assertThatThrownBy(() -> store.newCodebook(quantization(source(300, NVQ_DIMENSION, 1), false), 1, 300)).isInstanceOf(IOException.class);
        }
        assertThat(names(directory(1))).containsExactly("manifest-1", "manifest-1.copy");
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
            assertThat(files(store).logs()).isEmpty();
            assertThat(names(directory(1))).containsExactly("log-1", "manifest-1", "manifest-1.copy");
        }
        store.change().add(log).commit();
        assertThat(files(store).logs()).containsExactly(log);
        // a log that would have been removed takes records again
        try (Fault ignored = faults.failSyncs(file -> file.endsWith(".copy.tmp")))
        {
            assertThatThrownBy(() -> store.change().remove(log, log.length()).commit()).isInstanceOf(IOException.class);
        }
        append(log, source(5, NVQ_DIMENSION, 1));
        log.sync();
        store.change().remove(log, log.length()).commit();
        store.close();
    }

    /** A build ends after its store was closed and opened again, and the number of its segment was given again. */
    @Test
    public void testWriterThatOutlivesItsStore() throws IOException
    {
        Source source = source(300, NVQ_DIMENSION, 1);
        VectorStoreFiles closed = create();
        VectorSegment released = write(closed, source);
        VectorLog log = closed.newLog(VectorLog.Kind.RECENT);
        VectorStoreFiles[] reopened = new VectorStoreFiles[1];
        // it is closed when everything is written but not yet checked
        SegmentWriter interrupted = closed.newSegment(new Forwarding(source)
        {
            @Override
            public void finish() throws IOException
            {
                closed.close();
                reopened[0] = open();
                VectorSegment segment = write(reopened[0], source);
                assertThat(segment.number()).isEqualTo(4);
                reopened[0].change().add(segment).commit();
            }
        }, graph(source));
        // its number is not on the disk when the store is opened
        SegmentWriter late = closed.newSegment(source, graph(source));
        assertThatThrownBy(interrupted::write).isInstanceOf(IllegalStateException.class).hasMessageContaining("is closed");
        TreeSet<String> names = names(directory(1));
        assertThat(names).hasSize(2 + 5).contains("graph-4");
        assertThatThrownBy(late::write).isInstanceOf(IllegalStateException.class).hasMessageContaining("is closed");
        released.release();
        log.release();
        assertThat(names(directory(1))).isEqualTo(names);
        reopened[0].close();
        reopened[0] = open();
        assertHolds(only(reopened[0]), source);
        reopened[0].close();
    }

    private static class Forwarding implements VectorSource
    {
        private final Source source;

        private Forwarding(Source source)
        {
            this.source = source;
        }

        @Override
        public int size()
        {
            return source.size();
        }

        @Override
        public long id(int ordinal)
        {
            return source.id(ordinal);
        }

        @Override
        public long token(int ordinal)
        {
            return source.token(ordinal);
        }

        @Override
        public Bytes key(int ordinal)
        {
            return source.key(ordinal);
        }

        @Override
        public ByteBuffer stored(int ordinal)
        {
            return source.stored(ordinal);
        }

        @Override
        public boolean areUnitLength()
        {
            return source.areUnitLength();
        }
    }

    /** A name that is taken is an error, and the file of that name is not ours. */
    @Test
    public void testFilesThatExistStay() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(300, NVQ_DIMENSION, 1);
        ProductQuantization quantization = quantization(source, false);
        VectorSegment segment = write(store, source);
        Codebook codebook = store.newCodebook(quantization, 1, 300);
        store.change().add(segment).add(codebook).commit();
        for (String name : List.of("log-3", "codebook-4.copy", "tokens-5", "codes-6"))
            Files.write(directory(1).resolve(name), new byte[1]);
        TreeSet<String> names = names(directory(1));
        for (ThrowingCallable call : List.<ThrowingCallable>of(() -> store.newLog(VectorLog.Kind.RECENT), () -> store.newCodebook(quantization, 2, 300),
                                                               () -> write(store, source), () -> store.newCodes(segment, codebook)))
        {
            assertThatThrownBy(call).isInstanceOf(FileAlreadyExistsException.class);
            assertThat(names(directory(1))).isEqualTo(names);
        }
        store.close();
    }

    /** The replay fills the recent graph, which needs changes of the store when it is full. */
    @Test
    public void testChangesDuringAReplay() throws Exception
    {
        VectorStoreFiles store = create();
        Source source = source(3, NVQ_DIMENSION, 1);
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        append(log, source);
        store.close();

        VectorStoreFiles reopened = open();
        VectorLog found = onlyLog(reopened);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            found.replay((record, position) -> {
                assertThatThrownBy(() -> found.replay(null)).isInstanceOf(IllegalStateException.class);
                Future<?> change = thread.submit(() -> {
                    reopened.change().add(reopened.newLog(VectorLog.Kind.RECENT)).commit();
                    assertThatThrownBy(() -> reopened.change().remove(found, 0).commit())
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("was not replayed");
                    return null;
                });
                try
                {
                    change.get(30, TimeUnit.SECONDS);
                }
                catch (Exception e)
                {
                    throw new AssertionError("The change waits for the replay", e);
                }
            });
        }
        finally
        {
            thread.shutdown();
        }
        assertThat(files(reopened).logs()).hasSize(4);
        append(found, source(1, NVQ_DIMENSION, 1000));
        assertThat(found.scan(found.length(), (record, position) -> {}).records).isEqualTo(4);
        reopened.close();
    }

    /** The log of a recent graph is written while segments come and go. */
    @Test
    public void testChangeDoesNotWaitForALogThatStays() throws Exception
    {
        VectorStoreFiles store = create();
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            // as an append and a sync have it
            synchronized (log)
            {
                thread.submit(() -> {
                    store.change().add(write(store, source(3, NVQ_DIMENSION, 1))).commit();
                    return null;
                }).get(30, TimeUnit.SECONDS);
            }
        }
        finally
        {
            thread.shutdown();
        }
        assertThat(files(store).segments()).hasSize(1);
        store.close();
    }

    /** A compaction replaces the segment while its vectors are encoded. */
    @Test
    public void testNewCodesForASegmentThatIsGone() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(300, NVQ_DIMENSION, 1);
        Codebook codebook = store.newCodebook(quantization(source, false), 1, 300);
        store.change().add(codebook).add(write(store, source)).commit();
        FileSet searched = store.acquire();
        VectorSegment old = searched.segments().get(0);
        VectorSegment encoded = store.newCodes(old, codebook);
        store.change().add(write(store, source)).remove(old.number()).commit();
        FileSet compacted = files(store);
        assertThatThrownBy(() -> store.change().add(encoded).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Segment 2 was made from one that");
        assertThatThrownBy(() -> store.change().add(encoded).remove(old.number()).commit())
        .isInstanceOf(IllegalArgumentException.class);
        assertThat(files(store)).isSameAs(compacted);
        encoded.release();
        searched.release();
        assertHolds(only(store), source);

        // whatever the reason, a file that is going to be deleted is not added
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        log.directory.delete(log.paths());
        assertThatThrownBy(() -> store.change().add(log).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("are being deleted");
        log.release();
        store.close();
    }

    @Test
    public void testWhatIsLostStaysLost() throws IOException
    {
        VectorStoreFiles store = create();
        VectorSegment segment = write(store, source(20, NVQ_DIMENSION, 1));
        IOException lost = new IOException("lost");
        segment.fail(FileState.LOST, lost);
        segment.fail(FileState.REBUILDABLE, new IOException("damaged"));
        assertThat(segment.state()).isEqualTo(FileState.LOST);
        assertThat(segment.failure()).isSameAs(lost);
        segment.release();
        store.close();
    }

    /** What is appended while a freeze writes its segment is not lost with the log. */
    @Test
    public void testLogWithRecordsThatWereNotTaken() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(10, NVQ_DIMENSION, 1);
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        long empty = log.length();
        append(log, source);
        VectorSegment segment = write(store, source);
        for (long taken : new long[]{ empty, log.length() - 1, log.length() + 1 })
        {
            assertThatThrownBy(() -> store.change().add(segment).remove(log, taken).commit())
            .isInstanceOf(RecordsNotTakenException.class).hasMessageContaining("log-1 has " + log.length() + " bytes");
            assertThat(store.failure()).isNull();
            assertThat(files(store).all()).containsExactly(log);
        }
        assertThatThrownBy(() -> store.change().remove(log.number()).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("without the length");
        assertThatThrownBy(() -> store.change().removeLost(log).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("is not lost");

        // it takes records as before, and then all of them are taken
        Source later = source(5, NVQ_DIMENSION, 1000);
        append(log, later);
        store.change().add(segment).add(write(store, later)).remove(log, log.length()).commit();
        assertThat(files(store).logs()).isEmpty();
        assertThatThrownBy(() -> store.change().remove(log, log.length()).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("has no files [1]");
        store.close();
    }

    /** Nobody knows what it holds. */
    @Test
    public void testLogThatWasNotReplayedStays() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(3, NVQ_DIMENSION, 1);
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        long empty = log.length();
        append(log, source);
        log.sync();
        store.close();

        VectorStoreFiles reopened = open();
        VectorLog found = onlyLog(reopened);
        assertThatThrownBy(() -> reopened.change().remove(found, empty).commit())
        .isInstanceOf(IllegalStateException.class).hasMessageContaining("was not replayed");
        replay(found, source, 3);
        append(found, source(1, NVQ_DIMENSION, 1000));
        reopened.change().remove(found, found.length()).commit();
        reopened.close();
    }

    /** After the rename nobody knows which manifest a restart finds: the files of both stay, and logs take nothing. */
    @Test
    public void testDirectoryThatCannotBeSynced() throws IOException
    {
        useFaultyDisk();
        Source source = source(20, NVQ_DIMENSION, 1);
        for (int ending = 0; ending < 4; ending++)
        {
            VectorStoreFiles store = create();
            Path directory = store.directory();
            VectorLog log = store.newLog(VectorLog.Kind.RECENT);
            VectorLog kept = store.newLog(VectorLog.Kind.BULK);
            store.change().add(log).add(kept).commit();
            append(log, source);
            VectorSegment segment = write(store, source);
            VectorLog next = store.newLog(VectorLog.Kind.RECENT);
            String synced = directory.toString();
            try (Fault ignored = faults.failSyncs(file -> file.equals(synced)))
            {
                assertThatThrownBy(() -> store.change().add(segment).add(next).remove(log, log.length()).commit()).isInstanceOf(IOException.class);
            }
            assertThat(store.failure()).isNotNull();
            assertThat(files(store).segments()).isEmpty();
            assertThat(files(store).logs()).containsExactly(log, kept);
            assertThatThrownBy(() -> append(log, source)).isInstanceOf(LogNotWritableException.class);
            log.sync();
            assertThatThrownBy(() -> append(next, source)).isInstanceOf(LogNotWritableException.class);
            assertThatThrownBy(() -> store.whileUnchanged(files -> {})).isInstanceOf(IOException.class).hasMessageContaining("half-way");
            append(kept, source);
            assertThat(names(directory)).contains("log-1", "log-4", "graph-3", "manifest-2", "manifest-3");
            switch (ending)
            {
                case 0:
                    // the same change again
                    store.change().add(segment).add(next).remove(log, log.length()).commit();
                    append(next, source);
                    assertHolds(only(store), source);
                    assertThat(names(directory)).doesNotContain("log-1", "manifest-2", "manifest-3").contains("manifest-4");
                    break;
                case 1:
                    // another one: what is not wanted any more goes, at once or when it is released
                    segment.release();
                    assertThat(names(directory)).contains("graph-3");
                    store.change().commit();
                    append(log, source);
                    assertThat(names(directory)).doesNotContain("graph-3", "manifest-3").contains("log-1", "log-4");
                    next.release();
                    assertThat(names(directory)).doesNotContain("log-4");
                    break;
                case 2:
                    // added by a later one
                    store.change().commit();
                    assertThatThrownBy(() -> append(next, source)).isInstanceOf(IllegalStateException.class);
                    store.change().add(segment).add(next).remove(log, log.length()).commit();
                    append(next, source);
                    break;
                default:
                    // the process ends, and the next one finds the newer version
                    segment.release();
                    next.release();
            }
            boolean isFound = ending != 1;
            assertThat(store.failure() == null).isEqualTo(ending < 3);
            store.close();
            VectorStoreFiles reopened = open();
            assertThat(files(reopened).segments()).hasSize(isFound ? 1 : 0);
            assertThat(files(reopened).logs()).extracting(VectorLog::number).containsExactlyInAnyOrder(2L, isFound ? 4L : 1L);
            reopened.close();
        }
    }

    /** One copy has its name and the other has not: that is a version too. */
    @Test
    public void testSecondCopyThatCannotBeRenamed() throws IOException
    {
        useFaultyDisk();
        VectorStoreFiles store = create();
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        try (Fault ignored = faults.beforeEachOperation(file -> file.endsWith("/manifest-2.copy"), () -> { throw new IOException("Input/output error"); }))
        {
            assertThatThrownBy(() -> store.change().add(log).commit()).isInstanceOf(IOException.class);
        }
        assertThat(store.failure()).isNotNull();
        assertThat(names(directory(1))).containsExactly("log-1", "manifest-1", "manifest-1.copy", "manifest-2");
        store.close();
        VectorStoreFiles reopened = open();
        assertThat(files(reopened).version()).isEqualTo(2);
        replay(onlyLog(reopened), source(1, NVQ_DIMENSION, 1), 0);
        reopened.close();
        assertThat(names(directory(1))).containsExactly("log-1", "manifest-2", "manifest-2.copy");
    }

    /** The next process finds the newer version, makes it durable, and only then deletes. */
    @Test
    public void testNothingIsDeletedBeforeTheDirectoryIsSynced() throws IOException
    {
        useFaultyDisk();
        VectorStoreFiles store = create();
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).commit();
        TreeSet<String> names;
        try (Fault ignored = faults.failSyncs(file -> file.endsWith(NONCE + "/1")))
        {
            assertThatThrownBy(() -> store.change().remove(log, log.length()).commit()).isInstanceOf(IOException.class);
            store.close();
            names = names(directory(1));
            assertThatThrownBy(this::open).isInstanceOf(IOException.class);
        }
        assertThat(names(directory(1))).isEqualTo(names).contains("log-1", "manifest-2", "manifest-3");
        open().close();
        assertThat(names(directory(1))).containsExactly("manifest-3", "manifest-3.copy");
    }

    /** With one copy of the manifest the store works, and what it does not list stays until there are two. */
    @Test
    public void testNothingIsDeletedWithOneCopyOfTheManifest() throws IOException
    {
        useFaultyDisk();
        VectorStoreFiles store = create();
        store.newLog(VectorLog.Kind.RECENT);
        store.close();
        Files.delete(directory(1).resolve("manifest-1"));
        try (Fault ignored = faults.fillDisk(file -> file.endsWith(".tmp"), 20))
        {
            open().close();
        }
        assertThat(names(directory(1))).contains("log-1", "manifest-1.copy").doesNotContain("manifest-1");
        open().close();
        assertThat(names(directory(1))).containsExactly("manifest-1", "manifest-1.copy");
    }

    /** A vector is in the log or in the segment that replaces it, for whoever takes the files at any moment. */
    @Test
    public void testSetOfFilesIsThatOfOneMoment() throws Exception
    {
        VectorStoreFiles store = create();
        Source source = source(10, NVQ_DIMENSION, 1);
        VectorLog first = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(first).commit();
        append(first, source);
        AtomicBoolean isStopped = new AtomicBoolean();
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try
        {
            List<Future<Integer>> readers = new ArrayList<>();
            for (int t = 0; t < 2; t++)
            {
                readers.add(threads.submit(() -> {
                    int read = 0;
                    while (!isStopped.get())
                    {
                        FileSet files = store.acquire();
                        try
                        {
                            long vectors = 0;
                            for (VectorSegment segment : files.segments())
                                vectors += segment.newVectorReader().read(9).remaining() / (NVQ_DIMENSION + 32) * segment.size();
                            for (VectorLog log : files.logs())
                                vectors += log.scan(log.length(), (record, position) -> {}).records;
                            assertThat(vectors).isEqualTo(10);
                            read++;
                        }
                        finally
                        {
                            files.release();
                        }
                    }
                    return read;
                }));
            }
            for (int i = 0; i < 40; i++)
            {
                FileSet files = files(store);
                if (files.segments().isEmpty())
                {
                    store.change().add(write(store, source)).remove(files.logs().get(0), files.logs().get(0).length()).commit();
                    continue;
                }
                // as a bulk log that a change adds with its records
                VectorLog log = store.newLog(VectorLog.Kind.BULK);
                log.setListing(SharedFiles.Listing.LISTED);
                append(log, source);
                log.setListing(SharedFiles.Listing.NEW);
                store.change().add(log).remove(files.segments().get(0).number()).commit();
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
        assertThat(names(directory(1))).hasSize(2 + 1);
        store.close();
    }

    /** A copy of the files that the action gets is the store. */
    @Test
    public void testCopyWhileUnchanged() throws Exception
    {
        VectorStoreFiles store = create();
        Source source = source(20, NVQ_DIMENSION, 1);
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        store.change().add(log).add(write(store, source)).commit();
        append(log, source);
        log.sync();
        Path copy = folder.getRoot().toPath().resolve("copy");
        Path target = Files.createDirectories(copy.resolve(NONCE).resolve("1"));
        ExecutorService thread = Executors.newSingleThreadExecutor();
        ExecutorService writer = Executors.newSingleThreadExecutor();
        try
        {
            List<Future<?>> change = new ArrayList<>();
            store.whileUnchanged(files -> {
                change.add(thread.submit(() -> {
                    store.change().removeAll().commit();
                    return null;
                }));
                log.append(source.ids[0], source.tokens[0], source.keys[0], source.vectors[0]);
                for (Path file : files.immutableFiles())
                    Files.copy(file, target.resolve(file.getFileName()));
                for (VectorLog copied : files.logs())
                    Files.write(target.resolve(copied.path().getFileName()), Arrays.copyOf(Files.readAllBytes(copied.path()), (int) copied.syncedLength()));
                assertThat(files(store)).isSameAs(files);
                for (ThrowingCallable call : List.<ThrowingCallable>of(() -> store.change().commit(), store::close, () -> store.whileUnchanged(null)))
                    assertThatThrownBy(call).isInstanceOf(IllegalStateException.class).hasMessageContaining("needs it unchanged");
                // who does not change the files does not wait
                Future<?> others = writer.submit(() -> {
                    assertThat(store.failure()).isNull();
                    store.newLog(VectorLog.Kind.RECENT).release();
                    return null;
                });
                try
                {
                    others.get(30, TimeUnit.SECONDS);
                }
                catch (Exception e)
                {
                    throw new AssertionError("A new log waits for the copy", e);
                }
                assertThat(change.get(0).isDone()).isFalse();
            });
            change.get(0).get();
        }
        finally
        {
            thread.shutdown();
            writer.shutdown();
        }
        assertThat(names(directory(1))).hasSize(2);
        store.close();
        VectorStoreFiles copied = VectorStoreFiles.open(copy, options(NVQ_DIMENSION), BOOT);
        assertHolds(only(copied), source);
        replay(onlyLog(copied), source, 20);
        copied.close();
    }

    /** Whoever releases last waits neither for the unlock nor for the deletion. */
    @Test
    public void testLastReleaseDoesNoWorkOnItsThread() throws IOException
    {
        List<Runnable> tasks = new ArrayList<>();
        List<ByteBuffer> locked = new ArrayList<>();
        VectorStoreFiles.Options options = new VectorStoreFiles.Options(NONCE, NVQ_DIMENSION, COSINE, locker(locked, new AtomicBoolean()), tasks::add, Runnable::run);
        VectorStoreFiles store = VectorStoreFiles.create(stores, options, BOOT);
        store.change().add(write(store, source(20, NVQ_DIMENSION, 1))).commit();
        FileSet searched = store.acquire();
        store.change().removeAll().commit();
        assertThat(store.bytesToDelete()).isPositive();
        assertThat(store.oldestReplacedNanos()).isPositive();
        searched.release();
        assertThat(store.oldestReplacedNanos()).isZero();
        assertThat(locked).hasSize(1);
        assertThat(names(directory(1))).contains("graph-1");
        assertThat(tasks).hasSize(1);
        tasks.remove(0).run();
        assertThat(locked).isEmpty();
        assertThat(names(directory(1))).containsExactly("manifest-3", "manifest-3.copy");
        assertThat(store.bytesToDelete()).isZero();
        store.close();
        assertThat(tasks).isEmpty();
    }

    /** What is replaced while the files of a start are still read does not wait for them. */
    @Test
    public void testDeletionsDoNotWaitForTheLoadOfAStart() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, 1);
        VectorStoreFiles created = create();
        created.change().add(write(created, source)).add(write(created, source)).commit();
        created.close();

        List<Runnable> loads = new ArrayList<>();
        List<ByteBuffer> locked = new ArrayList<>();
        VectorStoreFiles store = VectorStoreFiles.open(stores, new VectorStoreFiles.Options(NONCE, NVQ_DIMENSION, COSINE, locker(locked, new AtomicBoolean()),
                                                                                            Runnable::run, loads::add), BOOT);
        assertThat(loads).hasSize(2);
        store.change().remove(1).commit();
        assertThat(names(directory(1))).doesNotContain("graph-1").contains("graph-2");
        for (Runnable load : loads)
            load.run();
        assertThat(locked).hasSize(1);
        store.close();
        assertThat(locked).isEmpty();
    }

    /** The machine crashes after a repair, and then the copy that was intact is damaged. */
    @Test
    public void testRepairedCopyIsDurable() throws IOException
    {
        FaultyFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        stores = disk.getPath(stores.toString());
        VectorStoreFiles store = create();
        store.change().add(store.newCodebook(quantization(source(300, NVQ_DIMENSION, 1), false), 1, 300)).commit();
        store.close();
        for (String name : List.of("manifest-2", "codebook-1"))
        {
            FileDamage.flip(directory(1).resolve(name), 70, 1);
            open().close();
            disk.crash(CrashKind.MACHINE, stores).restore();
            FileDamage.flip(directory(1).resolve(name + ".copy"), 70, 1);
            store = open();
            assertThat(files(store).codebooks()).hasSize(1).allMatch(codebook -> codebook.state() == FileState.READY);
            store.close();
        }
    }

    @Test
    public void testInterruptedThreadIsTurnedAway() throws IOException
    {
        VectorStoreFiles store = create();
        Source source = source(20, NVQ_DIMENSION, 1);
        SegmentWriter writer = store.newSegment(source, graph(source));
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        TreeSet<String> names = names(directory(1));
        for (ThrowingCallable call : List.<ThrowingCallable>of(() -> store.change().add(log).commit(), writer::write, this::open, this::create,
                                                               () -> store.newLog(VectorLog.Kind.RECENT), store::retryUnreadable))
        {
            Thread.currentThread().interrupt();
            assertThatThrownBy(call).isInstanceOf(OperationStoppedException.class);
            assertThat(Thread.interrupted()).isTrue();
        }
        assertThat(names(directory(1))).isEqualTo(names);
        store.change().add(log).commit();
        store.close();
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
                        FileSet files = store.acquire();
                        try
                        {
                            assertHolds(files.segments().get(0), source);
                            read++;
                        }
                        finally
                        {
                            files.release();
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
        assertThat(names(directory(1))).hasSize(2 + 5);
        assertThat(openResources(folder.getRoot().toPath().toRealPath()).replaceAll(",.*", "")).isEqualTo(before);
        store.close();
    }

    /** @param isFull whether no more can be locked */
    private static MemoryLocker locker(List<ByteBuffer> locked, AtomicBoolean isFull)
    {
        return new MemoryLocker()
        {
            @Override
            public boolean reserve(long bytes)
            {
                return true;
            }

            @Override
            public void free(long bytes)
            {
            }

            @Override
            public MlockResult lock(ByteBuffer piece)
            {
                if (isFull.get())
                    return MlockResult.TRY_AGAIN;
                locked.add(piece);
                return MlockResult.LOCKED;
            }

            @Override
            public void unlock(ByteBuffer piece)
            {
                // still mapped
                piece.get(0);
                assertThat(locked.removeIf(other -> address(other) == address(piece))).isTrue();
            }
        };
    }

    private static long address(ByteBuffer mapped)
    {
        return Pointer.nativeValue(Native.getDirectBufferPointer(mapped));
    }

    /** The ids, the codes and the shared nodes are locked, and unlocked before they are unmapped. */
    @Test
    public void testLockingInMemory() throws IOException
    {
        List<ByteBuffer> locked = new ArrayList<>();
        AtomicBoolean isFull = new AtomicBoolean();
        MemoryLocker locker = locker(locked, isFull);
        Source source = source(300, NVQ_DIMENSION, 1);
        StoreTester.makeCopies(source, 2);
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(1);
        lists.add(0, true);
        lists.add(1, false);
        int[] nodes = new int[299];
        Arrays.setAll(nodes, i -> i + 1);

        VectorStoreFiles store = VectorStoreFiles.create(stores, options(NVQ_DIMENSION, locker), BOOT);
        Codebook codebook = store.newCodebook(quantization(source, false), 1, 300);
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
        store = VectorStoreFiles.open(stores, options(NVQ_DIMENSION, locker), BOOT);
        segment = only(store);
        assertHolds(segment, source);
        assertThat(segment.lockedBytes()).isZero();
        assertThat(segment.unlockedBytes()).isEqualTo(bytes);
        assertThat(segment.lockFailure()).isEqualTo("TRY_AGAIN");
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
