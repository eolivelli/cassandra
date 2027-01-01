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
import java.util.List;
import java.util.Map;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorSegment.State;

import static org.apache.cassandra.index.json.vector.StoreTester.NONCE;
import static org.apache.cassandra.index.json.vector.StoreTester.SMALL_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.append;
import static org.apache.cassandra.index.json.vector.StoreTester.assertHolds;
import static org.apache.cassandra.index.json.vector.StoreTester.options;
import static org.apache.cassandra.index.json.vector.StoreTester.source;
import static org.apache.cassandra.index.json.vector.StoreTester.write;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Crashes the process and the machine before each operation on the files of a store, and opens what is left.
 */
public class VectorStoreCrashTest
{
    private static WithProperties properties;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Rule
    public FaultRule faultRule = new FaultRule();

    /** What is durable, as far as the writer knows: only a change that runs can be found or not. */
    private final List<String> possible = new ArrayList<>();
    private final Source first = source(12, SMALL_DIMENSION, 1);
    private final Source second = source(8, SMALL_DIMENSION, 1000);
    private int synced;
    private int images;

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

    @Test
    public void testCrashBeforeEveryOperation() throws IOException
    {
        FileFaults faults = new FileFaults();
        FaultyFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        Path root = disk.getPath(folder.getRoot().toPath().toRealPath().toString()).resolve("disk");
        Files.createDirectory(root);
        boolean[] isChecking = new boolean[1];
        possible.add("no store");
        Fault crashes = faults.beforeEachOperation(file -> true, () -> {
            // the images are read through the same file system
            if (isChecking[0])
                return;
            isChecking[0] = true;
            for (CrashKind kind : CrashKind.values())
                check(disk.crash(kind, root).files(), root, kind);
            isChecking[0] = false;
        });

        Path stores = root.resolve("vectors");
        change("1:", () -> VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 1).close());
        VectorStoreFiles[] store = new VectorStoreFiles[1];
        store[0] = VectorStoreFiles.open(stores, options(SMALL_DIMENSION), 2);
        VectorLog log = store[0].newLog(VectorLog.Kind.RECENT);
        change("1: log 1", () -> store[0].change().add(log).commit());
        append(log, first);
        log.sync();
        synced = first.size();

        // a freeze, whose log is replaced
        VectorLog next = store[0].newLog(VectorLog.Kind.RECENT);
        VectorSegment frozen = write(store[0], first);
        change("1: segment 3, log 2", () -> store[0].change().add(frozen).add(next).remove(log.number()).commit());
        synced = 0;

        // a second segment, then a compaction
        VectorSegment bulk = write(store[0], second);
        change("1: segment 3, segment 4, log 2", () -> store[0].change().add(bulk).commit());
        VectorSegment compacted = write(store[0], first);
        change("1: segment 5, log 2", () -> store[0].change().add(compacted).remove(3).remove(4).commit());
        store[0].close();
        store[0] = VectorStoreFiles.open(stores, options(SMALL_DIMENSION), 3);

        // the store starts again from empty
        store[0].close();
        change("2:", () -> store[0] = VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 4));
        store[0].deleteOtherIncarnations();
        store[0].close();
        crashes.close();
        assertThat(images).isGreaterThan(200);
    }

    private interface Step
    {
        void run() throws IOException;
    }

    /** During the step a crash leaves the state before it or the one after it, and then only that. */
    private void change(String after, Step step) throws IOException
    {
        possible.add(after);
        step.run();
        possible.subList(0, possible.size() - 1).clear();
    }

    private void check(Map<Path, byte[]> files, Path root, CrashKind kind) throws IOException
    {
        images++;
        // on the real file system, where nothing is traced
        Path copy = Paths.get(folder.getRoot().toPath().toRealPath().toString(), "image-" + images);
        for (Map.Entry<Path, byte[]> file : files.entrySet())
        {
            Path target = copy.resolve(Paths.get(root.toString()).relativize(Paths.get(file.getKey().toString())));
            Files.createDirectories(target.getParent());
            Files.write(target, file.getValue());
        }
        for (int start = 0; start < 2; start++)
        {
            VectorStoreFiles store = VectorStoreFiles.open(copy.resolve("vectors"), options(SMALL_DIMENSION), 9);
            assertThat(possible).as("After a crash of the %s, image %s", kind, images).contains(describe(store));
            if (store == null)
                continue;
            assertThat(copy.resolve("vectors").resolve(NONCE)).isDirectoryContaining(path -> path.endsWith(Long.toString(store.incarnation())));
            // and it can go on
            store.change().commit();
            store.close();
        }
    }

    private String describe(VectorStoreFiles store) throws IOException
    {
        if (store == null)
            return "no store";
        assertThat(store.damagedFiles()).isEmpty();
        List<String> files = new ArrayList<>();
        for (VectorSegment segment : store.segments())
        {
            assertThat(segment.verify()).isEqualTo(State.READY);
            assertHolds(segment, segment.number() == 4 ? second : first);
            files.add(" segment " + segment.number());
        }
        for (VectorLog log : store.logs())
        {
            List<Long> ids = new ArrayList<>();
            log.replay((id, token, key, vector, position) -> {
                assertThat(key).isEqualTo(first.keys[ids.size()]);
                assertThat(vector).isEqualTo(first.vectors[ids.size()]);
                ids.add(id);
            });
            if (log.number() == 1)
                assertThat(ids.size()).isGreaterThanOrEqualTo(synced);
            files.add(" log " + log.number());
        }
        return store.incarnation() + ":" + String.join(",", files);
    }
}
