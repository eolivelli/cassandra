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
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.hash.Hashing;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.quantization.PQVectors;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.vector.StoreTester.Source;

import static org.apache.cassandra.index.json.vector.StoreTester.NONCE;
import static org.apache.cassandra.index.json.vector.StoreTester.SMALL_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.append;
import static org.apache.cassandra.index.json.vector.StoreTester.assertHolds;
import static org.apache.cassandra.index.json.vector.StoreTester.encode;
import static org.apache.cassandra.index.json.vector.StoreTester.graph;
import static org.apache.cassandra.index.json.vector.StoreTester.options;
import static org.apache.cassandra.index.json.vector.StoreTester.quantization;
import static org.apache.cassandra.index.json.vector.StoreTester.source;
import static org.apache.cassandra.index.json.vector.StoreTester.write;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Crashes the process and the machine before each operation on the files of a store, and opens what is left. The store
 * goes through what happens to one: freezes, compactions, codebooks, changes that fail half-way, and starts that find the
 * leftovers of an earlier process.
 */
public class VectorStoreCrashTest
{
    private static final int SHARED = 40;

    private static WithProperties properties;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private final long seed = FaultRule.seed();
    private FaultyFileSystem disk;
    private Path root;
    private Path stores;

    /** What a restart can find. */
    private final List<String> possible = new ArrayList<>();
    /** By segment or log, what it holds. */
    private final Map<Long, Source> sources = new HashMap<>();
    /** By log, how many records a crash must leave. */
    private final Map<Long, Integer> synced = new HashMap<>();
    private boolean isChecking;
    private int images;
    /** The images that were opened, with what they could be. */
    private final Set<String> checked = new HashSet<>();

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

    private Fault crashBeforeEveryOperation() throws IOException
    {
        disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        root = disk.getPath(folder.getRoot().toPath().toRealPath().toString()).resolve("disk");
        Files.createDirectory(root);
        stores = root.resolve("vectors");
        possible.add("no store");
        return faults.beforeEachOperation(file -> true, this::checkCrashes);
    }

    private void checkCrashes() throws IOException
    {
        // the images are read through the same file system
        if (isChecking)
            return;
        isChecking = true;
        for (CrashKind kind : CrashKind.values())
            check(disk.crash(kind, root).files(), "a crash of the " + kind);
        check(disk.tornCrash(root, seed + images).files(), "a torn crash");
        isChecking = false;
    }

    private VectorStoreFiles open(long bootCounter) throws IOException
    {
        return VectorStoreFiles.open(stores, options(SMALL_DIMENSION), bootCounter);
    }

    private VectorLog newLog(VectorStoreFiles store, Source source) throws IOException
    {
        VectorLog log = store.newLog(VectorLog.Kind.RECENT);
        sources.put(log.number(), source);
        return log;
    }

    private VectorSegment segment(VectorStoreFiles store, Source source) throws IOException
    {
        VectorSegment segment = write(store, source);
        sources.put(segment.number(), source);
        return segment;
    }

    private void appendAndSync(VectorLog log, Source source) throws IOException
    {
        append(log, source);
        log.sync();
        synced.merge(log.number(), source.size(), Integer::sum);
    }

    @Test
    public void testFreezesAndCompactions() throws IOException
    {
        Source first = source(12, SMALL_DIMENSION, 1);
        Source second = source(8, SMALL_DIMENSION, 1000);
        try (Fault ignored = crashBeforeEveryOperation())
        {
            change("1:", () -> VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 1).close());
            VectorStoreFiles store = open(2);
            VectorLog log = newLog(store, first);
            change("1: log 1", () -> store.change().add(log).commit());
            appendAndSync(log, first);

            // a freeze, whose log is replaced, and the new log takes records
            VectorLog next = newLog(store, second);
            VectorSegment frozen = segment(store, first);
            change("1: segment 3, log 2", () -> store.change().add(frozen).add(next).remove(log, log.length()).commit());
            appendAndSync(next, second);

            // a second segment, then a compaction
            VectorSegment bulk = segment(store, second);
            change("1: segment 3, segment 4, log 2", () -> store.change().add(bulk).commit());
            VectorSegment compacted = segment(store, first);
            change("1: segment 5, log 2", () -> store.change().add(compacted).remove(3).remove(4).commit());

            // the process ends with files that no manifest has; the next start deletes them
            segment(store, second);
            newLog(store, first);
            store.close();
            open(3).close();

            // the store starts again from empty
            VectorStoreFiles[] empty = new VectorStoreFiles[1];
            change("2:", () -> empty[0] = VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 4));
            empty[0].deleteOtherIncarnations();
            empty[0].close();
        }
        assertThat(images).isGreaterThan(500);
        assertThat(checked).hasSizeGreaterThan(150);
    }

    @Test
    public void testCodebooksAndSharedNodes() throws IOException
    {
        Source source = source(260, SMALL_DIMENSION, 1);
        StoreTester.makeCopies(source, SHARED);
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(0);
        for (int i = 0; i < SHARED; i++)
            lists.add(i, false);
        int[] nodes = new int[source.size() - SHARED + 1];
        Arrays.setAll(nodes, i -> i == 0 ? 0 : i + SHARED - 1);
        try (Fault ignored = crashBeforeEveryOperation())
        {
            VectorStoreFiles[] stored = new VectorStoreFiles[1];
            change("1:", () -> stored[0] = VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 1));
            VectorStoreFiles store = stored[0];
            Codebook codebook = store.newCodebook(quantization(source, false), 1, source.size());
            PQVectors encoded = encode(codebook.quantization(), source);
            VectorSegment segment = store.newSegment(source, graph(source, VectorData.COSINE, nodes)).sharedNodes(lists)
                                         .codes(codebook, encoded::get).write();
            sources.put(segment.number(), source);
            change("1: codebook 1, segment 2 with codes 2", () -> store.change().add(codebook).add(segment).commit());

            Codebook second = store.newCodebook(quantization(source, true), 2, source.size());
            VectorSegment encodedAgain = store.newCodes(segment, second);
            change("1: codebook 3, segment 2 with codes 4",
                   () -> store.change().add(second).add(encodedAgain).remove(1).remove(2).commit());

            // leftovers of every kind
            store.newCodes(encodedAgain, second);
            store.newCodebook(quantization(source, false), 3, 1);
            store.close();
            open(2).close();
        }
        assertThat(images).isGreaterThan(200);
        assertThat(checked).hasSizeGreaterThan(50);
    }

    /** New names, the listing of damaged vectors, and a copy of the ids that is written again. */
    @Test
    public void testRepairs() throws IOException
    {
        Source source = source(40, SMALL_DIMENSION, 1);
        try (Fault ignored = crashBeforeEveryOperation())
        {
            VectorStoreFiles[] stored = new VectorStoreFiles[1];
            change("1:", () -> stored[0] = VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 1));
            VectorStoreFiles store = stored[0];
            VectorSegment segment = segment(store, source);
            change("1: segment 1", () -> store.change().add(segment).commit());

            VectorSegment named = store.newNames(segment, id -> {
                int ordinal = source.ordinal(id);
                return ordinal == 7 ? null : new VectorNames.Name(source.tokens[ordinal], source.keys[ordinal]);
            });
            change("1: segment 1 with names 2 without [7]",
                   () -> store.change().remove(segment.number()).add(named).commit());

            // as damage that one read has found
            named.noteDamaged(12);
            VectorSegment without = store.withoutDamaged(named);
            change("1: segment 1 with names 2 without [7, 12]",
                   () -> store.change().remove(named.number()).add(without).commit());

            for (String copy : List.of("ids-1", "ids-1.copy"))
            {
                FileDamage.flip(store.directory().resolve(copy), 50, 1);
                assertThat(without.verify()).isEqualTo(FileState.READY);
            }
            store.close();
            open(2).close();
        }
        assertThat(images).isGreaterThan(150);
        assertThat(checked).hasSizeGreaterThan(40);
    }

    /** The name of the new version is not known to be durable: a later change, or the next process, ends the doubt. */
    @Test
    public void testChangesThatFailHalfWay() throws IOException
    {
        Source first = source(12, SMALL_DIMENSION, 1);
        Source second = source(8, SMALL_DIMENSION, 1000);
        try (Fault ignored = crashBeforeEveryOperation())
        {
            VectorStoreFiles[] stored = new VectorStoreFiles[1];
            change("1:", () -> stored[0] = VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 1));
            VectorStoreFiles store = stored[0];
            VectorLog log = newLog(store, first);
            change("1: log 1", () -> store.change().add(log).commit());
            appendAndSync(log, first);

            VectorSegment frozen = segment(store, first);
            VectorLog next = newLog(store, second);
            failHalfWay("1: segment 2, log 3", store.change().add(frozen).add(next).remove(log, log.length()));
            // no record is acknowledged that only one of them has
            assertThatThrownBy(() -> append(log, first)).isInstanceOf(LogNotWritableException.class);
            assertThatThrownBy(() -> append(next, second)).isInstanceOf(LogNotWritableException.class);
            // another failure, then a change that gives the first one up
            VectorSegment other = segment(store, second);
            failHalfWay("1: segment 4, log 1", store.change().add(other));
            change("1: log 1", () -> store.change().commit());
            assertThatThrownBy(() -> append(next, second)).isInstanceOf(IllegalStateException.class);
            change("1: segment 2, log 3", () -> store.change().add(frozen).add(next).remove(log, log.length()).commit());
            appendAndSync(next, second);

            // the process ends with a doubt, the next one starts, and then the machine crashes
            other.release();
            VectorSegment last = segment(store, second);
            failHalfWay("1: segment 5, log 3", store.change().add(last).remove(frozen.number()));
            store.close();
            VectorStoreFiles[] reopened = new VectorStoreFiles[1];
            change("1: segment 5, log 3", () -> reopened[0] = open(2));
            VectorLog replayed = reopened[0].acquire().logs().get(0);
            StoreTester.replay(replayed, second, second.size());
            change("1:", () -> reopened[0].change().removeAll().commit());
            reopened[0].close();
        }
        assertThat(images).isGreaterThan(500);
        assertThat(checked).hasSizeGreaterThan(150);
    }

    private void failHalfWay(String after, VectorStoreFiles.Change change)
    {
        possible.add(after);
        try (Fault ignored = faults.failSyncs(file -> file.endsWith(NONCE + "/1")))
        {
            assertThatThrownBy(change::commit).isInstanceOf(IOException.class);
        }
    }

    private interface Step
    {
        void run() throws IOException;
    }

    /** During the step a crash leaves what it could leave before or the state after it, and then only that. */
    private void change(String after, Step step) throws IOException
    {
        possible.add(after);
        step.run();
        possible.clear();
        possible.add(after);
    }

    private void check(Map<Path, byte[]> files, String crash) throws IOException
    {
        images++;
        // a read leaves the image of the operation before it
        StringBuilder image = new StringBuilder(possible + " " + synced);
        for (Map.Entry<Path, byte[]> file : new TreeMap<>(files).entrySet())
            image.append(file.getKey()).append(Hashing.sha256().hashBytes(file.getValue()));
        if (!checked.add(image.toString()))
            return;
        // on the real file system, where nothing is traced
        Path copy = Paths.get(folder.getRoot().toPath().toRealPath().toString(), "image-" + images);
        for (Map.Entry<Path, byte[]> file : files.entrySet())
        {
            Path target = copy.resolve(Paths.get(root.toString()).relativize(Paths.get(file.getKey().toString())));
            Files.createDirectories(target.getParent());
            Files.write(target, file.getValue());
        }
        Path copied = copy.resolve("vectors");
        for (int start = 0; start < 2; start++)
        {
            VectorStoreFiles store = VectorStoreFiles.open(copied, options(SMALL_DIMENSION), 9);
            assertThat(possible).as("After %s, image %s", crash, images).contains(describe(store));
            if (store == null)
                continue;
            // nothing else is left
            assertThat(names(copied.resolve(NONCE))).containsExactly(Long.toString(store.incarnation()));
            FileSet found = store.acquire();
            Stream<Path> listed = Stream.concat(found.immutableFiles().stream(), found.logs().stream().map(VectorLog::path));
            assertThat(names(store.directory())).isEqualTo(listed.map(path -> path.getFileName().toString())
                                                                 .collect(Collectors.toCollection(TreeSet::new)));
            found.release();
            // and it can go on
            store.change().commit();
            store.close();
        }
    }

    private static TreeSet<String> names(Path directory) throws IOException
    {
        try (Stream<Path> files = Files.list(directory))
        {
            return files.map(path -> path.getFileName().toString()).collect(Collectors.toCollection(TreeSet::new));
        }
    }

    private static void assertHoldsOthers(VectorSegment segment, Source source) throws IOException
    {
        VectorSource read = segment.newSource();
        for (int i = 0; i < source.size(); i++)
        {
            assertThat(read.id(i)).isEqualTo(source.ids[i]);
            if (segment.isAbsent(i))
                continue;
            assertThat(read.key(i)).isEqualTo(source.keys[i]);
            assertThat(read.stored(i)).isEqualTo(source.stored(i));
        }
    }

    private String describe(VectorStoreFiles store) throws IOException
    {
        if (store == null)
            return "no store";
        FileSet found = store.acquire();
        List<String> files = new ArrayList<>();
        for (Codebook codebook : found.codebooks())
        {
            assertThat(codebook.verify()).isEqualTo(FileState.READY);
            files.add(" codebook " + codebook.number());
        }
        for (VectorSegment segment : found.segments())
        {
            assertThat(segment.verify()).isEqualTo(FileState.READY);
            OrdinalSet absent = segment.entry.damaged.with(segment.entry.unnamed);
            if (absent.isEmpty())
                assertHolds(segment, sources.get(segment.number()));
            else
                assertHoldsOthers(segment, sources.get(segment.number()));
            files.add(" segment " + segment.number() + (segment.codes() == null ? "" : " with codes " + segment.entry.codesNumber)
                      + (segment.entry.namesNumber == segment.number() ? "" : " with names " + segment.entry.namesNumber)
                      + (absent.isEmpty() ? "" : " without " + absent));
        }
        for (VectorLog log : found.logs())
        {
            Source source = sources.get(log.number());
            List<Integer> records = new ArrayList<>();
            log.replay((record, position) -> {
                int ordinal = source.ordinal(record.id);
                StoreTester.assertIs(record, source, ordinal);
                records.add(ordinal);
            });
            // of what was not synced, a torn crash can lose a record and leave a later one
            assertThat(records).isSorted().doesNotHaveDuplicates();
            for (int i = 0; i < synced.getOrDefault(log.number(), 0); i++)
                assertThat(records.get(i)).isEqualTo(i);
            files.add(" log " + log.number());
        }
        found.release();
        return store.incarnation() + ":" + String.join(",", files);
    }
}
