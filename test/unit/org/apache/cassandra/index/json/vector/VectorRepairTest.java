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
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.vector.types.ByteSequence;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.index.json.vector.VectorSegment.Part;

import static org.apache.cassandra.index.json.vector.StoreTester.NVQ_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.SMALL_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.graph;
import static org.apache.cassandra.index.json.vector.StoreTester.options;
import static org.apache.cassandra.index.json.vector.StoreTester.quantization;
import static org.apache.cassandra.index.json.vector.StoreTester.source;
import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What is damaged in a segment is made again, or left out, and the rest goes on.
 */
public class VectorRepairTest
{
    private static final int VECTORS = 300;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private Path stores;
    private VectorStoreFiles store;
    private Source source;
    private String openBefore;

    @Before
    public void startEmpty() throws IOException
    {
        stores = folder.getRoot().toPath().toRealPath();
        openBefore = StoreTester.openResources(stores);
        source = source(VECTORS, NVQ_DIMENSION, 1);
        store = VectorStoreFiles.create(stores, options(NVQ_DIMENSION), 1);
    }

    @After
    public void close() throws IOException
    {
        store.close();
        assertThat(store.nativeBytes()).isZero();
        assertThat(StoreTester.openResources(stores)).isEqualTo(openBefore);
    }

    private void reopen() throws IOException
    {
        store.close();
        store = VectorStoreFiles.open(stores, options(source.vectors[0].length()), 1);
    }

    private VectorSegment only()
    {
        FileSet files = store.acquire();
        files.release();
        assertThat(files.segments()).hasSize(1);
        return files.segments().get(0);
    }

    private Path file(Kind kind, long number)
    {
        return store.directory().resolve(kind.name().toLowerCase() + '-' + number);
    }

    private void damage(VectorSegment segment, int... ordinals) throws IOException
    {
        for (int ordinal : ordinals)
            FileDamage.flip(file(Kind.GRAPH, segment.number()), segment.entry.layout.storedVector(ordinal) + 5, 1);
    }

    private static int firstNode(VectorSegment segment) throws IOException
    {
        try (OnDiskGraphIndex.View view = segment.graph().getView())
        {
            return view.entryNode().node;
        }
    }

    private VectorSegment commit(VectorSegment segment) throws IOException
    {
        VectorStoreFiles.Change change = store.change().add(segment);
        FileSet files = store.acquire();
        if (!files.segments().isEmpty())
            change.remove(segment.number());
        files.release();
        change.commit();
        return only();
    }

    /** @return the segment that the store lists, with codes in a file */
    private VectorSegment withCodes() throws IOException
    {
        Codebook codebook = store.newCodebook(quantization(source, false), 1, VECTORS);
        PQVectors codes = codebook.encodeAll(source);
        store.change().add(codebook).add(store.newSegment(source, graph(source)).codes(codebook, codes::get).write()).commit();
        return only();
    }

    @Test
    public void testDamagedVectorsAreLeftOut() throws IOException
    {
        VectorSegment segment = withCodes();
        int first = firstNode(segment);
        int[] bad = { first == 0 ? 1 : 0, first == 120 ? 121 : 120, first == VECTORS - 1 ? VECTORS - 2 : VECTORS - 1 };
        damage(segment, bad);
        // nobody has looked
        assertThat(segment.hasNewDamage()).isFalse();
        assertThat(segment.find(source.ids[bad[1]])).isEqualTo(bad[1]);
        assertThat(segment.verify()).isEqualTo(FileState.READY);
        assertThat(segment.newlyDamaged()).isEqualTo(OrdinalSet.of(bad));

        VectorSegment without = store.withoutDamaged(segment);
        assertThat(without.ownPaths()).isEmpty();
        TreeSet<String> names = names();
        segment = commit(without);
        for (boolean isReopened : new boolean[]{ false, true })
        {
            if (isReopened)
            {
                reopen();
                segment = only();
            }
            assertThat(segment.state()).isEqualTo(FileState.READY);
            assertThat(segment.hasNewDamage()).isFalse();
            assertThat(segment.verify()).isEqualTo(FileState.READY);
            assertThat(segment.hasNewDamage()).isFalse();
            assertOnlyAbsent(segment, bad);
            StoredVectorReader vectors = segment.newVectorReader();
            for (int ordinal : bad)
                assertThatThrownBy(() -> vectors.read(ordinal)).isInstanceOf(CorruptVectorFileException.class);
            assertThat(segment.hasNewDamage()).isFalse();
            try (RecordReader reader = segment.newRecordReader(3))
            {
                OnDiskGraphIndex.View view = segment.graph().new View(reader);
                for (int ordinal : bad)
                    assertThat(view.getNeighborsIterator(0, ordinal).size()).isZero();
                assertThat(view.getNeighborsIterator(0, first).size()).isPositive();
            }
        }
        // only the manifest is new
        names.removeIf(name -> name.startsWith("manifest"));
        assertThat(names()).containsAll(names).hasSize(names.size() + 2);

        // one more, and new codes for the others, with the same graph
        int more = first == 50 ? 51 : 50;
        damage(segment, more);
        VectorSegment old = segment;
        assertThatThrownBy(() -> store.newCodes(old, old.codebook())).isInstanceOf(CorruptVectorFileException.class);
        assertThat(segment.newlyDamaged()).isEqualTo(OrdinalSet.of(more));
        byte[] graph = Files.readAllBytes(file(Kind.GRAPH, segment.number()));
        segment = commit(store.withoutDamaged(segment));
        segment = commit(store.newCodes(segment, segment.codebook()));
        assertOnlyAbsent(segment, bad[0], bad[1], bad[2], more);
        assertThat(Files.readAllBytes(file(Kind.GRAPH, segment.number()))).isEqualTo(graph);
        byte[] code = new byte[segment.codebook().codeBytes()];
        for (int i = 0; i < VECTORS; i++)
        {
            segment.codes().get(i, code, 0);
            ByteSequence<?> expected = segment.codebook().encode(source.stored(i));
            for (int b = 0; b < code.length; b++)
                assertThat(code[b]).isEqualTo(segment.isAbsent(i) ? 0 : expected.get(b));
        }
    }

    private void assertOnlyAbsent(VectorSegment segment, int... absent)
    {
        OrdinalSet expected = OrdinalSet.of(absent);
        for (int i = 0; i < segment.size(); i++)
        {
            assertThat(segment.isAbsent(i)).isEqualTo(expected.contains(i));
            assertThat(segment.find(source.ids[i])).isEqualTo(expected.contains(i) ? -1 : i);
        }
    }

    private TreeSet<String> names() throws IOException
    {
        TreeSet<String> names = new TreeSet<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(store.directory()))
        {
            for (Path file : files)
                names.add(file.getFileName().toString());
        }
        return names;
    }

    /** A segment made before the damage was listed, or before other files were replaced, does not bring them back. */
    @Test
    public void testNoChangeIsUndone() throws IOException
    {
        VectorSegment segment = withCodes();
        int first = firstNode(segment);
        FileSet held = store.acquire();
        VectorSegment codes = store.newCodes(segment, segment.codebook());
        int bad = first == 9 ? 10 : 9;
        damage(segment, bad);
        segment.verify();
        VectorSegment without = commit(store.withoutDamaged(segment));
        assertThatThrownBy(() -> store.change().remove(codes.number()).add(codes).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("was made from one that");
        codes.release();
        VectorSegment names = store.newNames(without, names(OrdinalSet.EMPTY));
        commit(store.newCodes(without, without.codebook()));
        assertThatThrownBy(() -> store.change().remove(names.number()).add(names).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("was made from one that");
        names.release();
        held.release();
        assertOnlyAbsent(only(), bad);
        assertThat(only().verify()).isEqualTo(FileState.READY);
    }

    /** No walk can begin: the others are taken to another segment. */
    @Test
    public void testFirstNodeIsDamaged() throws IOException
    {
        VectorSegment segment = commit(StoreTester.write(store, source));
        int first = firstNode(segment);
        damage(segment, first);
        assertThatThrownBy(() -> only().newVectorReader().read(first)).isInstanceOf(CorruptVectorFileException.class);
        assertThat(segment.state()).isEqualTo(FileState.REBUILDABLE);
        assertThat(segment.damagedParts()).containsExactly(Part.GRAPH);
        // a manifest that lists it changes nothing in this, also after a restart
        segment = commit(store.withoutDamaged(segment));
        assertThat(segment.damagedParts()).containsExactly(Part.GRAPH);
        reopen();
        segment = only();
        assertThat(segment.damagedParts()).containsExactly(Part.GRAPH);
        assertOnlyAbsent(segment, first);

        VectorSource all = segment.newSource();
        for (int i = 0; i < VECTORS; i++)
        {
            if (i != first)
                assertThat(all.stored(i)).isEqualTo(source.stored(i));
        }
        all.finish();
    }

    @Test
    public void testTooManyDamagedVectors() throws IOException
    {
        store.close();
        int count = VectorSegment.MAX_DAMAGED_VECTORS + 100;
        source = source(count, SMALL_DIMENSION, 1);
        stores = folder.newFolder().toPath().toRealPath();
        store = VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 1);
        VectorSegment segment = commit(StoreTester.write(store, source));
        int first = firstNode(segment);
        List<Integer> bad = new ArrayList<>();
        for (int i = 0; bad.size() < VectorSegment.MAX_DAMAGED_VECTORS; i++)
        {
            if (i != first)
                bad.add(i);
        }
        int[] ordinals = bad.stream().mapToInt(i -> i).toArray();
        damage(segment, ordinals);
        assertThat(segment.verify()).isEqualTo(FileState.READY);
        assertThat(segment.newlyDamaged()).isEqualTo(OrdinalSet.of(ordinals));
        int next = ordinals[ordinals.length - 1] + 1;
        damage(segment, next == first ? next + 1 : next);
        assertThat(segment.verify()).isEqualTo(FileState.REBUILDABLE);
        assertThat(segment.damagedParts()).containsExactly(Part.GRAPH);
        // what is left can still be read
        assertThat(segment.newVectorReader().read(first)).isEqualTo(source.stored(first));
    }

    private VectorNames names(OrdinalSet unnamed)
    {
        Map<Long, VectorNames.Name> names = new HashMap<>();
        for (int i = 0; i < source.size(); i++)
        {
            if (!unnamed.contains(i))
                names.put(source.ids[i], new VectorNames.Name(source.tokens[i], source.keys[i]));
        }
        return names::get;
    }

    @Test
    public void testTokensAndKeysAreWrittenAgain() throws IOException
    {
        for (Kind kind : List.of(Kind.TOKENS, Kind.KEYS))
        {
            VectorSegment segment = withCodes();
            FileDamage.flip(file(kind, segment.number()), 70, 1);
            assertThat(segment.verify()).isEqualTo(FileState.REBUILDABLE);
            assertThat(segment.damagedParts()).containsExactly(Part.NAMES);
            // the codes are not damaged, and stay
            OrdinalSet unnamed = OrdinalSet.of(0, 5, VECTORS - 1);
            segment = commit(store.newNames(segment, names(unnamed)));
            for (boolean isReopened : new boolean[]{ false, true })
            {
                if (isReopened)
                {
                    reopen();
                    segment = only();
                }
                assertThat(segment.verify()).isEqualTo(FileState.READY);
                assertThat(segment.hasNewDamage()).isFalse();
                assertOnlyAbsent(segment, 0, 5, VECTORS - 1);
                for (int i = 0; i < VECTORS; i++)
                {
                    assertThat(segment.tokens().get(i)).isEqualTo(unnamed.contains(i) ? 0 : source.tokens[i]);
                    assertThat(segment.keys().get(i)).isEqualTo(unnamed.contains(i) ? Bytes.wrap() : source.keys[i]);
                }
            }
            // files of their own, and those before are gone
            assertThat(names()).contains("tokens-" + segment.entry.namesNumber, "keys-" + segment.entry.namesNumber)
                               .doesNotContain("tokens-" + segment.number(), "keys-" + segment.number());
            // all of them are found later
            segment = commit(store.newNames(segment, names(OrdinalSet.EMPTY)));
            assertOnlyAbsent(segment);
            StoreTester.assertHolds(segment, source);
            store.change().remove(segment.number()).remove(segment.codebook().number()).commit();
        }
    }

    /** A run stays in the order of token then key, whoever of it has no name. */
    @Test
    public void testNamesInRuns() throws IOException
    {
        int copies = 12;
        StoreTester.makeCopies(source, copies);
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(copies - 1);
        for (int i = 0; i < copies; i++)
            lists.add(i, i == 0);
        int[] nodes = new int[VECTORS - copies + 1];
        Arrays.setAll(nodes, i -> i + copies - 1);
        VectorSegment segment = commit(store.newSegment(source, graph(source, COSINE, nodes)).sharedNodes(lists).write());
        for (OrdinalSet unnamed : List.of(OrdinalSet.of(0, 1, 4, 5, copies - 1), OrdinalSet.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11), OrdinalSet.of(0),
                                          OrdinalSet.of(3, 200)))
        {
            segment = commit(store.newNames(segment, names(unnamed)));
            for (int i = 0; i < VECTORS; i++)
            {
                assertThat(segment.isAbsent(i)).isEqualTo(unnamed.contains(i));
                if (!unnamed.contains(i))
                    assertThat(segment.keys().get(i)).isEqualTo(source.keys[i]);
            }
            assertThat(segment.verify()).isEqualTo(FileState.READY);
        }
        // a run that nobody looks at keeps its damage
        FileDamage.flip(file(Kind.SHARED_NODES, segment.number()), 70, 1);
        reopen();
        segment = only();
        assertThat(segment.damagedParts()).containsExactly(Part.SHARED_NODES);
        segment = commit(store.newNames(segment, names(OrdinalSet.EMPTY)));
        assertThat(segment.damagedParts()).containsExactly(Part.SHARED_NODES);
    }

    /** The copy that is in use is damaged, then the other one: both are repaired, and who reads the old one goes on. */
    @Test
    public void testOneCopyOfTheIds() throws IOException
    {
        VectorSegment segment = commit(StoreTester.write(store, source));
        List<Path> copies = List.of(file(Kind.IDS, segment.number()), store.directory().resolve("ids-" + segment.number() + ".copy"));
        byte[] intact = Files.readAllBytes(copies.get(0));
        for (Path copy : List.of(copies.get(0), copies.get(1), copies.get(0)))
        {
            SegmentIds held = segment.ids();
            FileDamage.flip(copy, VectorFileHeader.BYTES + 3, 1);
            assertThat(segment.verify()).isEqualTo(FileState.READY);
            StoreTester.assertHolds(segment, source);
            assertThat(held.get(100)).isEqualTo(source.ids[100]);
            for (Path each : copies)
                assertThat(Files.readAllBytes(each)).isEqualTo(intact);
        }
        Files.delete(copies.get(0));
        reopen();
        StoreTester.assertHolds(only(), source);
        assertThat(Files.readAllBytes(copies.get(0))).isEqualTo(intact);
        for (Path copy : copies)
            Files.delete(copy);
        assertThat(only().verify()).isEqualTo(FileState.LOST);
        reopen();
        assertThat(only().state()).isEqualTo(FileState.LOST);
    }

    /** What a vector would be with its bytes damaged is never compared. */
    @Test
    public void testNoVectorIsIntact() throws IOException
    {
        VectorSegment segment = commit(StoreTester.write(store, source));
        int[] all = new int[VECTORS];
        Arrays.setAll(all, i -> i);
        damage(segment, all);
        assertThat(segment.verify()).isEqualTo(FileState.LOST);
    }
}
