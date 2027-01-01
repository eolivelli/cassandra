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
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.OrdinalMapper;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.index.json.vector.VectorSegment.State;

import static org.apache.cassandra.index.json.vector.StoreTester.NVQ_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.SMALL_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.assertHolds;
import static org.apache.cassandra.index.json.vector.StoreTester.graph;
import static org.apache.cassandra.index.json.vector.StoreTester.openResources;
import static org.apache.cassandra.index.json.vector.StoreTester.source;
import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;

/**
 * The files of one segment: written, read back, and damaged.
 */
public class VectorSegmentTest
{
    private static final int VECTORS = 300;
    private static final long FIRST_ID = (7L << 40) + 1;
    private static final long CODEBOOK = 99;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path path;
    private long nextNumber = 1;

    @Before
    public void findPath()
    {
        path = folder.getRoot().toPath();
    }

    private StoreDirectory directory(int dimension)
    {
        return StoreTester.directory(path, dimension, COSINE);
    }

    private SegmentWriter writer(Source source, ImmutableGraphIndex graph)
    {
        return new SegmentWriter(directory(source.vectors[0].length()), nextNumber++, source, graph);
    }

    private Codebook codebook(Source source) throws IOException
    {
        return Codebook.write(path.resolve("codebook-" + CODEBOOK), new StoreId(StoreTester.NONCE, 1), CODEBOOK,
                              StoreTester.quantization(source, false));
    }

    /** The first ordinals share the node of the last one of them. */
    private static SharedNodeLists sharedBy(int copies, Source source)
    {
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(copies - 1);
        for (int i = 0; i < copies; i++)
        {
            if (i > 0)
                source.vectors[i] = source.vectors[0];
            lists.add(i, false);
        }
        return lists;
    }

    private static int[] ordinals(int from, int to)
    {
        return IntStream.range(from, to).toArray();
    }

    @Test
    public void testOneVector() throws IOException
    {
        for (int dimension : new int[]{ 1, SMALL_DIMENSION, NVQ_DIMENSION })
        {
            Source source = source(1, dimension, FIRST_ID);
            VectorSegment segment = writer(source, graph(source)).write();
            assertHolds(segment, source);
            assertThat(segment.nodes()).isEqualTo(1);
            assertThat(segment.areUnitLength()).isTrue();
            assertFindsItself(segment, source, 0, null);
            segment.release();
        }
    }

    @Test
    public void testRecordsHaveTheSmallerVector() throws IOException
    {
        for (int dimension : new int[]{ SMALL_DIMENSION, NVQ_DIMENSION })
        {
            Source source = source(VECTORS, dimension, FIRST_ID);
            VectorSegment segment = writer(source, graph(source)).write();
            assertHolds(segment, source);
            assertThat(segment.graph().getFeatures().containsKey(FeatureId.NVQ_VECTORS)).isEqualTo(dimension == NVQ_DIMENSION);
            assertThat(segment.graph().getFeatures().containsKey(FeatureId.INLINE_VECTORS)).isEqualTo(dimension != NVQ_DIMENSION);
            assertThat(segment.codes()).isNull();
            assertThat(segment.codebook()).isNull();
            assertThat(segment.sharedNodes()).isNull();
            assertThat(segment.verify()).isEqualTo(State.READY);
            for (int i = 0; i < VECTORS; i += 50)
                assertFindsItself(segment, source, i, null);
            segment.release();
        }
    }

    /** Walks the graph as a search does, with the records read by the segment. */
    private static void assertFindsItself(VectorSegment segment, Source source, int ordinal, ScoreFunction.ApproximateScoreFunction codes)
    throws IOException
    {
        VectorFloat<?> query = source.vectors[ordinal];
        RecordReader reader = segment.newRecordReader(40);
        OnDiskGraphIndex.View view = segment.graph().new View(reader);
        try (GraphSearcher searcher = new GraphFile.ViewSearcher(view))
        {
            ScoreFunction.ExactScoreFunction exact = view.rerankerFor(query, COSINE);
            ScoreFunction approximate = codes;
            if (approximate == null)
            {
                FusedPQ fused = (FusedPQ) segment.graph().getFeatures().get(FeatureId.FUSED_PQ);
                approximate = fused == null ? exact : fused.approximateScoreFunctionFor(query, COSINE, view, exact);
            }
            SearchResult result = searcher.search(new DefaultSearchScoreProvider(approximate, exact), 32, Bits.ALL);
            int found = result.getNodes()[0].node;
            assertThat(segment.fullVectors().read(found)).isEqualTo(query);
            assertThat(reader.reads()).isPositive();
        }
    }

    @Test
    public void testCodes() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        Codebook codebook = codebook(source);
        PQVectors encoded = StoreTester.encode(codebook.quantization(), source);
        VectorSegment segment = writer(source, graph(source)).codes(codebook, encoded::get).write();
        assertHolds(segment, source);
        byte[] code = new byte[codebook.codeBytes()];
        for (int i = 0; i < VECTORS; i++)
        {
            segment.codes().get(i, code, 0);
            for (int b = 0; b < code.length; b++)
                assertThat(code[b]).isEqualTo(encoded.get(i).get(b));
        }
        assertFindsItself(segment, source, 17, segment.codes().scoreFunction(source.vectors[17]));
        segment.release();
    }

    /** An ordinal without a node has an empty record, and its vector is in its place: with codes in the records too. */
    @Test
    public void testOrdinalsWithoutNode() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        int copies = 40;
        SharedNodeLists lists = sharedBy(copies, source);
        // the last ordinal has no node either
        source.vectors[VECTORS - 1] = source.vectors[VECTORS - 2];
        lists.startList(VECTORS - 2);
        lists.add(VECTORS - 1, true);
        lists.add(VECTORS - 2, false);
        ImmutableGraphIndex graph = graph(source, COSINE, ordinals(copies - 1, VECTORS - 1));
        Codebook codebook = codebook(source);
        PQVectors encoded = StoreTester.encode(codebook.quantization(), source);
        List<VectorSegment> segments = List.of(writer(source, graph).sharedNodes(lists).write(),
                                               writer(source, graph).sharedNodes(lists).codes(codebook, encoded::get).write(),
                                               writer(source, graph).sharedNodes(lists).codesInRecords(codebook, encoded::get).write());
        for (VectorSegment segment : segments)
        {
            assertHolds(segment, source);
            assertThat(segment.nodes()).isEqualTo(VECTORS - copies);
            SharedNodes shared = segment.sharedNodes();
            assertThat(shared.lists()).isEqualTo(2);
            assertThat(shared.vectorsWithoutNode()).isEqualTo(copies);
            assertThat(shared.nodeOf(0)).isEqualTo(copies - 1);
            assertThat(shared.nodeOf(copies)).isEqualTo(copies);
            assertThat(shared.nodeOf(VECTORS - 1)).isEqualTo(VECTORS - 2);
            assertFindsItself(segment, source, VECTORS - 1, segment.codes() == null ? null : segment.codes().scoreFunction(source.vectors[VECTORS - 1]));
            try (RecordReader reader = segment.newRecordReader(2))
            {
                reader.seek(segment.entry.layout.start(copies - 1));
                assertThatThrownBy(() -> reader.seek(segment.entry.layout.start(0)))
                .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("node 0 is that of -1");
            }
            segment.release();
        }
        assertThat(segments.get(2).entry.layout.recordBytes).isGreaterThan(segments.get(0).entry.layout.recordBytes);
    }

    @Test
    public void testNodesInAnotherOrderThanTheIds() throws IOException
    {
        Source inserted = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        ImmutableGraphIndex graph = graph(inserted);
        Source byId = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        for (int i = 0; i < VECTORS; i++)
            byId.vectors[VECTORS - 1 - i] = inserted.vectors[i];
        OrdinalMapper reversed = new OrdinalMapper()
        {
            @Override
            public int maxOrdinal()
            {
                return VECTORS - 1;
            }

            @Override
            public int oldToNew(int node)
            {
                return VECTORS - 1 - node;
            }

            @Override
            public int newToOld(int ordinal)
            {
                return VECTORS - 1 - ordinal;
            }
        };
        Codebook codebook = codebook(byId);
        PQVectors encoded = StoreTester.encode(codebook.quantization(), byId);
        for (SegmentWriter writer : List.of(writer(byId, graph), writer(byId, graph).codesInRecords(codebook, encoded::get)))
        {
            VectorSegment segment = writer.nodes(reversed).write();
            assertHolds(segment, byId);
            for (int i = 0; i < VECTORS; i += 37)
                assertFindsItself(segment, byId, i, null);
            segment.release();
        }
    }

    @Test
    public void testLengthsOfVectors() throws IOException
    {
        Source source = source(10, NVQ_DIMENSION, FIRST_ID);
        source.vectors[3] = source.vectors[3].copy();
        source.vectors[3].set(0, 5);
        VectorSegment segment = writer(source, graph(source)).write();
        assertThat(segment.areUnitLength()).isFalse();
        segment.release();
    }

    @Test
    public void testScoresOfCodesAreThoseOfJvector() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        for (boolean isCentered : new boolean[]{ false, true })
        {
            PQVectors encoded = StoreTester.encode(StoreTester.quantization(source, isCentered), source);
            Path file = path.resolve("codes-" + isCentered);
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE))
            {
                CodeFiles.write(encoded, channel);
                MappedFile mapped = new MappedFile(channel);
                for (VectorSimilarityFunction similarity : List.of(VectorSimilarityFunction.COSINE, VectorSimilarityFunction.DOT_PRODUCT,
                                                                   VectorSimilarityFunction.EUCLIDEAN))
                {
                    VectorFloat<?> query = source.vectors[3].copy();
                    query.set(0, 2);
                    ScoreFunction expected = encoded.precomputedScoreFunctionFor(query, similarity);
                    ScoreFunction actual = MappedCodes.pq(mapped, encoded.getCompressor(), similarity).scoreFunction(query);
                    int[] nodes = ordinals(100, 150);
                    float[] scores = new float[nodes.length];
                    actual.similarityTo(nodes, nodes.length, scores);
                    for (int i = 0; i < nodes.length; i++)
                    {
                        assertThat(scores[i]).isEqualTo(expected.similarityTo(nodes[i]), offset(1e-6f));
                        assertThat(actual.similarityTo(nodes[i])).isEqualTo(scores[i]);
                    }
                }
                mapped.close();
            }
        }
    }

    @Test
    public void testSimilarityIsThatOfTheStore() throws IOException
    {
        Source source = source(50, NVQ_DIMENSION, FIRST_ID);
        StoreDirectory euclidean = StoreTester.directory(path, NVQ_DIMENSION, VectorSimilarityFunction.EUCLIDEAN);
        VectorSegment segment = new SegmentWriter(euclidean, 1, source,
                                                  graph(source, VectorSimilarityFunction.EUCLIDEAN, ordinals(0, 50))).write();
        segment.release();
        VectorSegment cosine = VectorSegment.open(directory(NVQ_DIMENSION), segment.entry, null);
        assertThat(cosine.state()).isEqualTo(State.REBUILDABLE);
        cosine.release();
    }

    @Test
    public void testWrongInputIsRefusedAndLeavesNoFile() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, FIRST_ID);
        ImmutableGraphIndex graph = graph(source);
        ImmutableGraphIndex withoutFirst = graph(source, COSINE, ordinals(1, 20));

        Source empty = source(0, NVQ_DIMENSION, FIRST_ID);
        assertRefused(new SegmentWriter(directory(NVQ_DIMENSION), 50, empty, graph), "at least one vector");
        assertRefused(new SegmentWriter(directory(NVQ_DIMENSION + 1), 50, source, graph), "dimension 32, not 33");
        assertRefused(writer(source, withoutFirst), "Vector 0 has no node and is in no list");
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(1);
        lists.add(0, true);
        lists.add(1, true);
        assertRefused(writer(source, graph).sharedNodes(lists), "Vector 0 has a node and is listed");
        SharedNodeLists outside = new SharedNodeLists();
        outside.startList(1);
        outside.add(1, true);
        outside.add(20, true);
        assertRefused(writer(source, graph).sharedNodes(outside), "Vector 20 shares a node");
        assertRefused(writer(source(19, NVQ_DIMENSION, FIRST_ID), graph), "The graph has 20 nodes for 19");
        assertRefused(writer(source, graph).nodes(new OrdinalMapper.IdentityMapper(19)
        {
            @Override
            public int newToOld(int ordinal)
            {
                return ordinal == 3 ? 4 : ordinal;
            }
        }), "The node of vector 3 is mapped to vector 4");

        Codebook codebook = codebook(source(VECTORS, NVQ_DIMENSION, 1));
        assertRefused(writer(source, graph).codes(codebook, i -> VectorData.TYPES.createByteSequence(3)), "has 3 bytes, not 16");
        source.keys[7] = Bytes.wrap(new byte[SegmentKeys.MAX_KEY_BYTES + 1]);
        assertRefused(writer(source, graph), "65536 bytes");
        source.keys[7] = Bytes.wrap(new byte[SegmentKeys.MAX_KEY_BYTES]);
        VectorSegment segment = writer(source, graph).write();
        assertHolds(segment, source);
        segment.discard();
        source.ids[1] = source.ids[0];
        assertRefused(writer(source, graph), "The id of vector 1 does not follow");
    }

    private void assertRefused(SegmentWriter writer, String message) throws IOException
    {
        assertThatThrownBy(writer::write).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
        assertThat(files()).allMatch(file -> file.startsWith("codebook"));
    }

    private List<String> files() throws IOException
    {
        List<String> names = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(path))
        {
            for (Path file : stream)
                names.add(file.getFileName().toString());
        }
        return names;
    }

    /** What the source of the vectors throws while jvector writes comes out as it is. */
    @Test
    public void testFailureOfTheSource() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, FIRST_ID);
        String before = openResources(path);
        for (int failing : new int[]{ 5, 25 })
        {
            int[] calls = new int[1];
            VectorSource broken = new VectorSource()
            {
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
                public VectorFloat<?> vector(int ordinal) throws IOException
                {
                    if (calls[0]++ == failing)
                        throw new IOException("broken");
                    return source.vector(ordinal);
                }
            };
            SegmentWriter writer = new SegmentWriter(directory(NVQ_DIMENSION), nextNumber++, broken, graph(source));
            assertThatThrownBy(writer::write).isInstanceOf(IOException.class).hasMessage("broken");
            assertThat(files()).isEmpty();
        }
        assertThat(openResources(path)).isEqualTo(before);
    }

    /** One byte is changed in turn in every part of every file, and the files are cut, deleted and mixed up. */
    @Test
    public void testDamage() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        SharedNodeLists lists = sharedBy(40, source);
        Codebook codebook = codebook(source);
        PQVectors encoded = StoreTester.encode(codebook.quantization(), source);
        SegmentEntry entry;
        long records;
        VectorSegment written = writer(source, graph(source, COSINE, ordinals(39, VECTORS))).sharedNodes(lists)
                                                                                         .codes(codebook, encoded::get).write();
        entry = written.entry;
        records = entry.layout.firstRecord;
        written.release();
        String before = openResources(path);

        long vectorsEnd = entry.fullVectorsOffset + entry.fullVectorsLength(NVQ_DIMENSION);
        Map<Kind, State> whenDamaged = Map.of(Kind.IDS, State.LOST, Kind.TOKENS, State.LOST, Kind.KEYS, State.LOST,
                                              Kind.GRAPH, State.REBUILDABLE, Kind.CODES, State.REBUILDABLE,
                                              Kind.SHARED_NODES, State.REBUILDABLE);
        for (Map.Entry<Kind, State> expected : whenDamaged.entrySet())
        {
            Kind kind = expected.getKey();
            Path file = directory(NVQ_DIMENSION).file(kind, entry.number);
            long length = Files.size(file);
            long step = Math.max(1, length / 97);
            for (long position = 0; position < length; position = position < 200 ? position + 4 : position + step)
                assertDamage(file, entry, codebook, position, position >= entry.fullVectorsOffset && position < vectorsEnd && kind == Kind.GRAPH
                                                              ? State.LOST : expected.getValue());
            assertDamage(file, entry, codebook, length - 1, expected.getValue());

            byte[] content = Files.readAllBytes(file);
            for (int cut : new int[]{ 0, 1, 63, 64, content.length - 1 })
            {
                Files.write(file, Arrays.copyOf(content, cut));
                // without its last byte the graph file still has the vectors
                State state = kind == Kind.GRAPH && cut < content.length - 1 ? State.LOST : expected.getValue();
                assertState(entry, codebook, state, true);
            }
            Files.delete(file);
            assertState(entry, codebook, kind == Kind.GRAPH ? State.LOST : expected.getValue(), true);
            Files.write(file, content);
        }

        // every kind of record: the first, an empty one, one in the middle and the last
        Path graph = directory(NVQ_DIMENSION).file(Kind.GRAPH, entry.number);
        for (int ordinal : new int[]{ 0, 1, 150, VECTORS - 1 })
            assertDamage(graph, entry, codebook, entry.layout.start(ordinal), State.REBUILDABLE);
        assertThat(records).isGreaterThan(VectorFileHeader.BYTES);

        // the same file of another segment has a good checksum, and another number in its header
        VectorSegment other = writer(source, graph(source, COSINE, ordinals(39, VECTORS))).sharedNodes(lists)
                                                                                       .codes(codebook, encoded::get).write();
        other.release();
        for (Kind kind : whenDamaged.keySet())
        {
            Path file = directory(NVQ_DIMENSION).file(kind, entry.number);
            byte[] content = Files.readAllBytes(file);
            Files.copy(directory(NVQ_DIMENSION).file(kind, other.number()), file, StandardCopyOption.REPLACE_EXISTING);
            assertState(entry, codebook, whenDamaged.get(kind), true);
            Files.write(file, content);
        }

        assertState(entry, null, State.REBUILDABLE, true);
        assertState(entry, codebook, State.READY, true);
        assertThat(openResources(path)).isEqualTo(before);
    }

    private void assertDamage(Path file, SegmentEntry entry, Codebook codebook, long position, State expected) throws IOException
    {
        FileDamage.flip(file, position, 1);
        assertState(entry, codebook, expected, false);
        FileDamage.flip(file, position, 1);
    }

    /** What only a whole checksum tells is found by the verification, and not when the segment is opened. */
    private void assertState(SegmentEntry entry, Codebook codebook, State expected, boolean isSeenWhenOpened) throws IOException
    {
        VectorSegment segment = VectorSegment.open(directory(NVQ_DIMENSION), entry, codebook);
        try
        {
            assertThat(segment.verify()).isEqualTo(expected);
            if (isSeenWhenOpened || segment.state() != State.READY)
                assertThat(segment.state()).isEqualTo(expected);
            assertThat(segment.failure() == null).isEqualTo(segment.state() == State.READY);
            if (segment.state() == State.REBUILDABLE)
                assertThat(segment.newSource().vector(VECTORS - 1)).isNotNull();
        }
        finally
        {
            segment.release();
        }
    }

    /** The damage of each file that is checked whole when the segment is opened is seen then. */
    @Test
    public void testChecksWhenOpened() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        SharedNodeLists lists = sharedBy(40, source);
        VectorSegment written = writer(source, graph(source, COSINE, ordinals(39, VECTORS))).sharedNodes(lists).write();
        SegmentEntry entry = written.entry;
        written.release();
        StoreDirectory directory = directory(NVQ_DIMENSION);
        Map<Path, State> whole = Map.of(directory.file(Kind.IDS, entry.number), State.LOST,
                                        directory.file(Kind.SHARED_NODES, entry.number), State.REBUILDABLE);
        for (Map.Entry<Path, State> file : whole.entrySet())
        {
            for (long position = 64; position < Files.size(file.getKey()); position += 4)
            {
                FileDamage.flip(file.getKey(), position, 1);
                assertState(entry, null, file.getValue(), true);
                FileDamage.flip(file.getKey(), position, 1);
            }
        }
        Path graph = directory.file(Kind.GRAPH, entry.number);
        long end = Files.size(graph);
        for (long position : new long[]{ 64, 70, entry.layout.firstRecord - 1, entry.fullVectorsOffset + entry.fullVectorsLength(NVQ_DIMENSION), end - 9, end - 1 })
        {
            FileDamage.flip(graph, position, 1);
            assertState(entry, null, State.REBUILDABLE, true);
            FileDamage.flip(graph, position, 1);
        }
    }

    @Test
    public void testWrongLayoutIsRefused() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        VectorSegment written = writer(source, graph(source)).write();
        written.release();
        SegmentEntry entry = written.entry;
        RecordLayout layout = entry.layout;
        // more than one record in a page
        assertThat(layout.recordsPerGroup).isGreaterThan(1);
        assertThat(layout.groupBytes).isEqualTo(4096);
        assertThat(layout.firstRecord % 4096).isZero();
        for (RecordLayout wrong : List.of(new RecordLayout(layout.firstRecord, layout.recordBytes + 4, layout.recordsPerGroup, layout.groupBytes, layout.size),
                                          new RecordLayout(layout.firstRecord, layout.recordBytes, layout.recordsPerGroup - 1, layout.groupBytes, layout.size),
                                          new RecordLayout(layout.firstRecord, layout.recordBytes, layout.recordsPerGroup, 2 * layout.groupBytes, layout.size),
                                          new RecordLayout(layout.firstRecord + 4, layout.recordBytes, layout.recordsPerGroup, layout.groupBytes, layout.size)))
        {
            assertThat(wrong).isNotEqualTo(layout);
            int header = entry.graphHeaderChecksum;
            try (FileChannel file = FileChannel.open(directory(NVQ_DIMENSION).file(Kind.GRAPH, entry.number)))
            {
                // so that the layout is what does not match
                header = VectorSegment.headerChecksum(file, wrong, entry.fullVectorsOffset, entry.fullVectorsLength(NVQ_DIMENSION));
            }
            SegmentEntry changed = new SegmentEntry(entry.number, entry.vectors, entry.nodes, true, entry.codePlacement, entry.codebook,
                                                    entry.graph, header, entry.fullVectorsOffset, entry.fullVectorsChecksum, wrong,
                                                    entry.ids, entry.tokens, entry.keys, null, null);
            VectorSegment segment = VectorSegment.open(directory(NVQ_DIMENSION), changed, null);
            assertThat(segment.state()).isEqualTo(State.REBUILDABLE);
            assertThat(segment.failure()).hasMessageContaining(wrong.toString());
            segment.release();
        }

        try (FileChannel file = FileChannel.open(directory(NVQ_DIMENSION).file(Kind.GRAPH, entry.number)))
        {
            layout.check(file, ordinal -> true);
            assertThatThrownBy(() -> layout.check(file, ordinal -> ordinal != 1)).hasMessageContaining("node -1 is that of 1");
        }
    }

    /** Records longer than a page take whole pages, or follow each other without a gap, as jvector finds better. */
    @Test
    public void testRecordsLongerThanAPage() throws IOException
    {
        for (int dimension : new int[]{ 3900, 4500 })
        {
            Source source = source(5, dimension, FIRST_ID);
            VectorSegment segment = writer(source, graph(source)).write();
            assertHolds(segment, source);
            RecordLayout layout = segment.entry.layout;
            assertThat(layout.recordsPerGroup).isEqualTo(1);
            assertThat(layout.groupBytes).isEqualTo(dimension == 3900 ? 4096 : layout.recordBytes);
            for (int i = 0; i < 5; i++)
                assertFindsItself(segment, source, i, null);
            segment.release();
        }
    }

    @Test
    public void testPositionsOutsideTheRecords()
    {
        RecordLayout layout = new RecordLayout(4096, 1000, 4, 4096, 6);
        assertThat(layout.ordinalAt(4095)).isEqualTo(-1);
        assertThat(layout.ordinalAt(4096)).isEqualTo(0);
        assertThat(layout.ordinalAt(4096 + 3999)).isEqualTo(3);
        assertThat(layout.ordinalAt(4096 + 4000)).isEqualTo(-1);
        assertThat(layout.start(5)).isEqualTo(8192 + 1000);
        assertThat(layout.ordinalAt(8192 + 1999)).isEqualTo(5);
        assertThat(layout.ordinalAt(8192 + 2000)).isEqualTo(-1);
        // far beyond 2 GB
        RecordLayout large = new RecordLayout(4096, 2000, 2, 4096, Integer.MAX_VALUE);
        int last = Integer.MAX_VALUE - 1;
        assertThat(large.ordinalAt(large.start(last) + 1999)).isEqualTo(last);
        assertThat(ByteBuffer.allocate(8).putLong(0, large.start(last)).getLong(0)).isEqualTo(4096 + 4096L * (last / 2));
    }
}
