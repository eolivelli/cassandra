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

import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.index.json.vector.VectorSegment.Part;
import org.apache.cassandra.utils.INativeLibrary.MlockResult;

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

        // two more: new codes for the others find both, with the same graph
        int more = first == 50 ? 51 : 50;
        int last = first == 250 ? 251 : 250;
        damage(segment, more, last);
        byte[] graph = Files.readAllBytes(file(Kind.GRAPH, segment.number()));
        segment = commit(store.newCodes(segment, segment.codebook()));
        assertThat(segment.hasNewDamage()).isFalse();
        assertOnlyAbsent(segment, bad[0], bad[1], bad[2], more, last);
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
            // their ids can be somewhere else by now: they do not come back when documents name them
            segment = commit(store.newNames(segment, names(OrdinalSet.of(7))));
            assertOnlyAbsent(segment, 0, 5, 7, VECTORS - 1);
            assertThat(segment.keys().get(5)).isEqualTo(source.keys[5]);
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
        OrdinalSet absent = OrdinalSet.EMPTY;
        for (OrdinalSet unnamed : List.of(OrdinalSet.of(0, 1, 4, 5, copies - 1), OrdinalSet.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11), OrdinalSet.of(0),
                                          OrdinalSet.of(3, 200)))
        {
            segment = commit(store.newNames(segment, names(unnamed)));
            absent = absent.with(unnamed);
            for (int i = 0; i < VECTORS; i++)
            {
                assertThat(segment.isAbsent(i)).isEqualTo(absent.contains(i));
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

    /** Their vectors are intact: they get codes, and one of them can be the first node. */
    @Test
    public void testNewCodesAfterNewNames() throws IOException
    {
        VectorSegment segment = withCodes();
        int[] unnamed = { firstNode(segment), 17, 40 };
        for (Kind kind : List.of(Kind.TOKENS, Kind.CODES))
            FileDamage.flip(file(kind, segment.number()), 70, 1);
        assertThat(segment.verify()).isEqualTo(FileState.REBUILDABLE);
        segment = commit(store.newNames(segment, names(OrdinalSet.of(unnamed))));
        assertThat(segment.damagedParts()).containsExactly(Part.CODES);
        StoredVectorReader vectors = segment.newVectorReader();
        assertThatThrownBy(() -> vectors.read(17)).isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("is absent");
        assertThat(segment.hasNewDamage()).isFalse();
        segment = commit(store.newCodes(segment, segment.codebook()));
        assertThat(segment.verify()).isEqualTo(FileState.READY);
        assertThat(segment.hasNewDamage()).isFalse();
        assertOnlyAbsent(segment, unnamed);
        for (int i = 0; i < VECTORS; i++)
            assertCode(segment, i, source.stored(i));
    }

    private static void assertCode(VectorSegment segment, int ordinal, ByteBuffer stored) throws IOException
    {
        byte[] code = new byte[segment.codebook().codeBytes()];
        segment.codes().get(ordinal, code, 0);
        ByteSequence<?> expected = segment.codebook().encode(stored);
        for (int i = 0; i < code.length; i++)
            assertThat(code[i]).isEqualTo(expected.get(i));
    }

    /** One with other names is committed first. */
    @Test
    public void testNamesMadeFromAnOlderSegment() throws IOException
    {
        VectorSegment segment = withCodes();
        VectorSegment all = store.newNames(segment, names(OrdinalSet.EMPTY));
        commit(store.newNames(segment, names(OrdinalSet.of(3))));
        assertThatThrownBy(() -> store.change().remove(all.number()).add(all).commit())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("was made from one that");
        all.release();
        assertOnlyAbsent(only(), 3);
    }

    @Test
    public void testTooManyVectorsWithoutAName() throws IOException
    {
        VectorSegment segment = withCodes();
        TreeSet<String> files = names();
        VectorNames names = names(OrdinalSet.of(3, 50, 100));
        assertThatThrownBy(() -> SegmentWriter.withNames(segment.directory, segment, names, 100, 2))
        .isInstanceOf(TooManyUnnamedVectorsException.class).hasMessageContaining("more than 2 vectors");
        assertThat(names()).isEqualTo(files);
        SegmentWriter.withNames(segment.directory, segment, names, 100, 3).release();
        assertThat(segment.state()).isEqualTo(FileState.READY);
    }

    /** @return the ordinals of the most similar vectors, as a walk over the stored vectors finds them */
    private static List<Integer> walk(VectorSegment segment, VectorFloat<?> query, int limit) throws IOException
    {
        try (RecordReader reader = segment.newRecordReader(20);
             OnDiskGraphIndex.View view = segment.graph().new View(reader);
             GraphSearcher searcher = new GraphFile.ViewSearcher(view))
        {
            List<Integer> found = new ArrayList<>();
            for (SearchResult.NodeScore node : searcher.search(new DefaultSearchScoreProvider(view.rerankerFor(query, COSINE)),
                                                               limit, limit, 0, 0, Bits.ALL).getNodes())
            {
                assertThat(node.score).isBetween(0f, 1.001f);
                ByteBuffer stored = reader.storedVector(node.node);
                if (stored != null)
                {
                    assertThat(StoredVectors.checksum(stored)).isEqualTo(segment.ids().checksum(node.node));
                    found.add(node.node);
                }
            }
            return found;
        }
    }

    /** In any field of it, before somebody lists it and after. */
    @Test
    public void testWalksGoOnOverADamagedVector() throws IOException
    {
        for (int field : new int[]{ 0, 4, 8, 12, 16, 20, 24, 28, 40 })
        {
            VectorSegment segment = commit(StoreTester.write(store, source));
            int bad = firstNode(segment) == 30 ? 31 : 30;
            assertThat(walk(segment, source.vectors[bad], VECTORS)).hasSize(VECTORS).startsWith(bad);
            FileDamage.flip(file(Kind.GRAPH, segment.number()), segment.entry.layout.storedVector(bad) + field, 1);
            for (boolean isListed : new boolean[]{ false, true })
            {
                if (isListed)
                    segment = commit(store.withoutDamaged(segment));
                for (int i = 0; i < 2; i++)
                    assertThat(walk(segment, source.vectors[bad], VECTORS)).hasSize(VECTORS - 1).doesNotContain(bad);
                assertThat(segment.newlyDamaged()).isEqualTo(isListed ? OrdinalSet.EMPTY : OrdinalSet.of(bad));
                assertThat(segment.state()).isEqualTo(FileState.READY);
            }
            store.change().remove(segment.number()).commit();
        }
    }

    /**
     * @param equal how many vectors from the first one on are the same
     * @param others how many more share the node, each with other bytes; the last one has it
     */
    private VectorSegment shared(int equal, int others) throws IOException
    {
        StoreTester.makeCopies(source, equal);
        for (int i = 0; i < equal; i++)
            source.tokens[i] = i;
        int all = equal + others;
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(all - 1);
        for (int i = 0; i < all; i++)
            lists.add(i, i == 0 || i >= equal);
        int[] nodes = new int[source.size() - all + 1];
        // the shared one comes last, for the walks to begin somewhere else
        Arrays.setAll(nodes, i -> i == nodes.length - 1 ? all - 1 : i + all);
        return commit(store.newSegment(source, graph(source, COSINE, nodes)).sharedNodes(lists).write());
    }

    /** An equal vector takes the place of a damaged one that is the node of others. */
    @Test
    public void testDamagedNodeWithAnEqualVector() throws IOException
    {
        VectorSegment segment = shared(12, 0);
        int node = 11;
        assertThat(firstNode(segment)).isNotEqualTo(node);
        // the first one that would do is damaged too
        damage(segment, node, 0);
        for (boolean isListed : new boolean[]{ false, true })
        {
            if (isListed)
                segment = commit(store.withoutDamaged(segment));
            assertThat(walk(segment, source.vectors[3], VECTORS - 11)).hasSize(VECTORS - 11).startsWith(node);
            assertThat(isListed ? segment.entry.damaged : segment.newlyDamaged()).isEqualTo(OrdinalSet.of(0, node));
            assertThat(segment.state()).isEqualTo(FileState.READY);
        }
        assertOnlyAbsent(segment, 0, node);
        // the code of the node is that of the others
        Codebook codebook = store.newCodebook(quantization(source, false), 1, VECTORS);
        VectorSegment withCodes = store.newCodes(segment, codebook);
        store.change().add(codebook).remove(segment.number()).add(withCodes).commit();
        assertCode(only(), node, source.stored(3));
    }

    /** Then no walk finds the others, intact as they are: they are absent too, to be added again. */
    @Test
    public void testDamagedNodeWithoutAnEqualVector() throws IOException
    {
        VectorSegment segment = shared(11, 1);
        assertThat(firstNode(segment)).isGreaterThan(11);
        damage(segment, 11);
        assertThat(walk(segment, source.vectors[3], VECTORS)).hasSize(VECTORS - 12).doesNotContain(11);
        segment = commit(store.withoutDamaged(segment));
        for (boolean isReopened : new boolean[]{ false, true })
        {
            if (isReopened)
            {
                reopen();
                segment = only();
            }
            assertThat(segment.verify()).isEqualTo(FileState.READY);
            assertThat(segment.hasNewDamage()).isFalse();
            assertOnlyAbsent(segment, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);
        }
    }

    /** As the last equal vector of a damaged node is damaged later. */
    @Test
    public void testEqualVectorsAreDamagedOneAfterTheOther() throws IOException
    {
        VectorSegment segment = shared(2, 1);
        store.change().remove(segment.number()).commit();
        // the node is one of the two equal ones
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(0);
        lists.add(0, true);
        lists.add(1, false);
        lists.add(2, true);
        int[] nodes = new int[VECTORS - 2];
        Arrays.setAll(nodes, i -> i == 0 ? 0 : i + 2);
        segment = commit(store.newSegment(source, graph(source, COSINE, nodes)).sharedNodes(lists).write());
        assertThat(firstNode(segment)).isNotZero();
        damage(segment, 0);
        segment.verify();
        segment = commit(store.withoutDamaged(segment));
        assertOnlyAbsent(segment, 0);
        damage(segment, 1);
        segment.verify();
        segment = commit(store.withoutDamaged(segment));
        assertOnlyAbsent(segment, 0, 1, 2);
        assertThat(segment.state()).isEqualTo(FileState.READY);
    }

    @Test
    public void testDamagedNodeOfTooManyVectors() throws IOException
    {
        store.close();
        int others = VectorSegment.MAX_DAMAGED_VECTORS;
        source = source(others + 300, SMALL_DIMENSION, 1);
        stores = folder.newFolder().toPath().toRealPath();
        store = VectorStoreFiles.create(stores, options(SMALL_DIMENSION), 1);
        VectorSegment segment = shared(others, 1);
        assertThat(firstNode(segment)).isNotEqualTo(others);
        damage(segment, others);
        segment.verify();
        segment = commit(store.withoutDamaged(segment));
        for (boolean isReopened : new boolean[]{ false, true })
        {
            if (isReopened)
            {
                reopen();
                segment = only();
            }
            // another segment gets the intact ones
            assertThat(segment.damagedParts()).containsExactly(Part.GRAPH);
            assertOnlyAbsent(segment, others);
        }
    }

    @Test
    public void testTheOnlyVectorIsDamaged() throws IOException
    {
        source = source(1, NVQ_DIMENSION, 1);
        VectorSegment segment = commit(StoreTester.write(store, source));
        damage(segment, 0);
        assertThatThrownBy(() -> segment.newVectorReader().read(0)).isInstanceOf(CorruptVectorFileException.class);
        assertThatThrownBy(() -> store.withoutDamaged(segment)).isInstanceOf(CorruptVectorFileException.class)
                                                               .hasMessageContaining("no stored vector that is intact");
    }

    /** What is found meanwhile is known to the segment that takes the place of the other. */
    @Test
    public void testDamageIsTakenOver() throws IOException
    {
        VectorSegment segment = withCodes();
        int bad = firstNode(segment) == 30 ? 31 : 30;
        damage(segment, bad);
        segment.verify();
        segment = commit(store.newNames(segment, names(OrdinalSet.EMPTY)));
        assertThat(segment.newlyDamaged()).isEqualTo(OrdinalSet.of(bad));
        assertOnlyAbsent(segment);
    }

    /** There is room to lock the files of the segment once. */
    @Test
    public void testLockedMemoryStays() throws IOException
    {
        store.close();
        long[] reserved = new long[1];
        long[] limit = { Long.MAX_VALUE };
        MemoryLocker locker = new MemoryLocker()
        {
            @Override
            public boolean reserve(long bytes)
            {
                if (reserved[0] + bytes > limit[0])
                    return false;
                reserved[0] += bytes;
                return true;
            }

            @Override
            public void free(long bytes)
            {
                reserved[0] -= bytes;
            }

            @Override
            public MlockResult lock(ByteBuffer piece)
            {
                return MlockResult.LOCKED;
            }

            @Override
            public void unlock(ByteBuffer piece)
            {
            }
        };
        store = VectorStoreFiles.open(stores, options(NVQ_DIMENSION, locker), 2);
        VectorSegment segment = withCodes();
        long locked = segment.lockedBytes();
        assertThat(locked).isPositive().isEqualTo(reserved[0]);
        limit[0] = locked;

        // one that no change gets takes nothing away
        store.newNames(segment, names(OrdinalSet.EMPTY)).release();
        assertThat(segment.lockedBytes()).isEqualTo(locked);
        int bad = firstNode(segment) == 30 ? 31 : 30;
        damage(segment, bad);
        segment.verify();
        segment = commit(store.withoutDamaged(segment));
        assertThat(segment.lockedBytes()).isEqualTo(locked);
        segment = commit(store.newNames(segment, names(OrdinalSet.EMPTY)));
        assertThat(segment.lockedBytes()).isEqualTo(locked);
        // the copy of the ids that is not read any more gives its memory to the other one
        FileDamage.flip(file(Kind.IDS, segment.number()), 50, 1);
        segment.verify();
        assertThat(segment.lockedBytes()).isEqualTo(locked);
        assertThat(reserved[0]).isEqualTo(locked);
        store.close();
        assertThat(reserved[0]).isZero();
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
