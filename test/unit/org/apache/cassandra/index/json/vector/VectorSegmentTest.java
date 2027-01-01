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
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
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

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.SharedFiles.Listing;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.index.json.vector.VectorSegment.Part;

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

    private SegmentWriter writer(VectorSource source, ImmutableGraphIndex graph)
    {
        return new SegmentWriter(directory(graph.getDimension()), nextNumber++, source, graph);
    }

    private Codebook codebook(Source source) throws IOException
    {
        return codebook(CODEBOOK, source);
    }

    private Codebook codebook(long number, Source source) throws IOException
    {
        return Codebook.write(directory(NVQ_DIMENSION), number, StoreTester.quantization(source, false), 3, VECTORS);
    }

    /** The first ordinals share the node of the last one of them. */
    private static SharedNodeLists sharedBy(int copies, Source source)
    {
        StoreTester.makeCopies(source, copies);
        SharedNodeLists lists = new SharedNodeLists();
        lists.startList(copies - 1);
        for (int i = 0; i < copies; i++)
            lists.add(i, false);
        return lists;
    }

    /** Opens the files as those of a manifest: they stay when the segment is closed. */
    private VectorSegment open(SegmentEntry entry, Codebook codebook) throws IOException
    {
        return VectorSegment.open(directory(NVQ_DIMENSION), entry, codebook, Listing.LISTED, null);
    }

    /** Closes the segment, and leaves its files. */
    private static SegmentEntry closed(VectorSegment segment)
    {
        segment.setListing(Listing.LISTED);
        segment.release();
        return segment.entry;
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
            assertThat(segment.verify()).isEqualTo(FileState.READY);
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
            assertThat(segment.newVectorReader().read(found)).isEqualTo(source.stored(ordinal));
            assertThat(reader.storedVector(found)).isEqualTo(source.stored(ordinal));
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

    /** The record of an ordinal without a node has its stored vector in the same place, with codes in the records too. */
    @Test
    public void testOrdinalsWithoutNode() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        int copies = 40;
        SharedNodeLists lists = sharedBy(copies, source);
        // the last ordinal has no node either
        source.vectors[VECTORS - 1] = source.vectors[VECTORS - 2];
        lists.startList(VECTORS - 2);
        source.tokens[VECTORS - 1] = source.tokens[VECTORS - 2] - 1;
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
                for (int ordinal : new int[]{ 0, 1, copies - 1, copies, VECTORS - 2, VECTORS - 1 })
                    assertThat(reader.storedVector(ordinal)).isEqualTo(source.stored(ordinal));
                assertThatThrownBy(() -> reader.storedVector(VECTORS)).isInstanceOf(IndexOutOfBoundsException.class);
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

    /** One vector just outside the unit length is enough for the codes to be compared by the dot product. */
    @Test
    public void testSimilarityOfCodes() throws IOException
    {
        for (float length : new float[]{ 1, 1.0005f, 1.002f })
        {
            Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
            for (int i = 0; i < NVQ_DIMENSION; i++)
                source.vectors[8].set(i, source.vectors[8].get(i) * length);
            StoreDirectory directory = StoreTester.directory(path, NVQ_DIMENSION, VectorSimilarityFunction.DOT_PRODUCT);
            Codebook codebook = Codebook.write(directory, nextNumber++, StoreTester.quantization(source, false), 1, VECTORS);
            PQVectors encoded = codebook.encodeAll(source);
            VectorSegment segment = new SegmentWriter(directory, nextNumber++, source,
                                                      graph(source, VectorSimilarityFunction.DOT_PRODUCT, ordinals(0, VECTORS)))
                                    .codes(codebook, encoded::get).write();
            VectorSimilarityFunction expected = length == 1.002f ? VectorSimilarityFunction.DOT_PRODUCT : VectorSimilarityFunction.COSINE;
            assertThat(segment.codeSimilarity()).isEqualTo(expected);
            VectorFloat<?> query = source.vectors[20];
            assertThat(segment.codes().scoreFunction(query).similarityTo(8))
            .isEqualTo(encoded.precomputedScoreFunctionFor(query, expected).similarityTo(8), offset(1e-6f));
            segment.release();
            codebook.release();
        }
    }

    @Test
    public void testScoresOfCodesAreThoseOfJvector() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        for (boolean isCentered : new boolean[]{ false, true })
        {
            PQVectors encoded = StoreTester.encode(StoreTester.quantization(source, isCentered), source);
            Path file = path.resolve("codes-" + isCentered);
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                 ReadFile read = new ReadFile(file))
            {
                CodeFiles.write(encoded, channel);
                MappedFile mapped = new MappedFile(read);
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
        closed(segment);
        VectorSegment cosine = open(segment.entry, null);
        assertThat(cosine.state()).isEqualTo(FileState.REBUILDABLE);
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
        segment.release();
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
        // the last one only when everything is read
        for (int failing : new int[]{ 0, 15, Integer.MAX_VALUE })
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
                public boolean areUnitLength()
                {
                    return source.areUnitLength();
                }

                @Override
                public ByteBuffer stored(int ordinal) throws IOException
                {
                    if (calls[0]++ == failing)
                        throw new IOException("broken");
                    return source.stored(ordinal);
                }

                @Override
                public void finish() throws IOException
                {
                    throw new IOException("broken");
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
        closed(written);
        String before = openResources(path);

        int firstNode;
        VectorSegment intact = open(entry, codebook);
        try (OnDiskGraphIndex.View view = intact.graph().getView())
        {
            firstNode = view.entryNode().node;
        }
        intact.release();
        StoreDirectory directory = directory(NVQ_DIMENSION);
        List<Kind> kinds = List.of(Kind.TOKENS, Kind.KEYS, Kind.GRAPH, Kind.CODES, Kind.SHARED_NODES);
        for (Kind kind : kinds)
        {
            Path file = directory.file(kind, entry.number);
            long length = Files.size(file);
            long step = Math.max(1, length / 97);
            for (long position = 0; position < length; position = position < 200 ? position + 4 : position + step)
            {
                int ordinal = kind == Kind.GRAPH ? vectorAt(entry.layout, position) : -1;
                if (ordinal < 0 || ordinal == firstNode)
                    assertDamage(file, entry, codebook, position, FileState.REBUILDABLE);
                else
                    assertOnlyVectorIsDamaged(file, entry, codebook, position, ordinal);
            }
            assertDamage(file, entry, codebook, length - 1, FileState.REBUILDABLE);

            byte[] content = Files.readAllBytes(file);
            for (int cut : new int[]{ 0, 1, 63, 64, content.length - 1 })
            {
                Files.write(file, Arrays.copyOf(content, cut));
                // without its last byte the graph file still has the vectors
                boolean isLost = kind == Kind.GRAPH && cut < content.length - 1;
                assertState(entry, codebook, isLost ? FileState.LOST : FileState.REBUILDABLE, !isLost);
            }
            Files.delete(file);
            assertState(entry, codebook, kind == Kind.GRAPH ? FileState.LOST : FileState.REBUILDABLE, true);
            Files.write(file, content);
        }

        // every kind of record: the first, one without a node, one in the middle and the last
        Path graph = directory.file(Kind.GRAPH, entry.number);
        for (int ordinal : new int[]{ 0, 1, 150, VECTORS - 1 })
        {
            assertDamage(graph, entry, codebook, entry.layout.start(ordinal), FileState.REBUILDABLE);
            if (ordinal == firstNode)
                continue;
            long vector = entry.layout.storedVector(ordinal);
            for (long position : new long[]{ vector, vector + directory.vectors.bytes() - 1 })
                assertOnlyVectorIsDamaged(graph, entry, codebook, position, ordinal);
        }
        assertThat(records).isGreaterThan(VectorFileHeader.BYTES);

        // the same file of another segment has a good checksum, and another number in its header
        VectorSegment other = writer(source, graph(source, COSINE, ordinals(39, VECTORS))).sharedNodes(lists)
                                                                                       .codes(codebook, encoded::get).write();
        closed(other);
        for (Kind kind : kinds)
        {
            Path file = directory.file(kind, entry.number);
            byte[] content = Files.readAllBytes(file);
            Files.copy(directory.file(kind, other.number()), file, StandardCopyOption.REPLACE_EXISTING);
            assertState(entry, codebook, FileState.REBUILDABLE, true);
            Files.write(file, content);
        }

        assertState(entry, null, FileState.REBUILDABLE, true);
        assertState(entry, codebook, FileState.READY, true);
        assertThat(openResources(path)).isEqualTo(before);
    }

    /** @return the ordinal whose stored vector has the position, -1 for none */
    private int vectorAt(RecordLayout layout, long position)
    {
        int ordinal = (int) layout.ordinalAt(position);
        return ordinal >= 0 && position >= layout.storedVector(ordinal)
               && position < layout.storedVector(ordinal) + directory(NVQ_DIMENSION).vectors.bytes() ? ordinal : -1;
    }

    private void assertOnlyVectorIsDamaged(Path file, SegmentEntry entry, Codebook codebook, long position, int ordinal)
    throws IOException
    {
        FileDamage.flip(file, position, 1);
        VectorSegment segment = open(entry, codebook);
        try
        {
            assertThat(segment.verify()).isEqualTo(FileState.READY);
            assertThat(segment.newlyDamaged()).isEqualTo(OrdinalSet.of(ordinal));
        }
        finally
        {
            segment.release();
        }
        FileDamage.flip(file, position, 1);
    }

    private void assertDamage(Path file, SegmentEntry entry, Codebook codebook, long position, FileState expected) throws IOException
    {
        FileDamage.flip(file, position, 1);
        assertState(entry, codebook, expected, false);
        FileDamage.flip(file, position, 1);
    }

    /** What only a whole checksum tells is found by the verification, and not when the segment is opened. */
    private void assertState(SegmentEntry entry, Codebook codebook, FileState expected, boolean isSeenWhenOpened) throws IOException
    {
        VectorSegment segment = open(entry, codebook);
        try
        {
            if (isSeenWhenOpened)
                assertThat(segment.state()).isEqualTo(expected);
            else
                assertThat(segment.state()).isLessThanOrEqualTo(expected);
            assertThat(segment.verify()).isEqualTo(expected);
            assertThat(segment.state()).isEqualTo(expected);
            assertThat(segment.failure() == null).isEqualTo(expected == FileState.READY);
            if (expected != FileState.LOST)
                assertThat(segment.damagedParts().isEmpty()).isEqualTo(expected == FileState.READY);
            assertThat(segment.hasNewDamage()).isFalse();
            if (segment.state() == FileState.REBUILDABLE)
                assertThat(segment.newVectorReader().read(VECTORS - 1)).isNotNull();
        }
        finally
        {
            segment.release();
        }
    }

    /** One byte that no read notices is changed: no segment is made with it, and the others can be copied. */
    @Test
    public void testDamageIsNotCopied() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        ImmutableGraphIndex graph = graph(source);
        Codebook codebook = codebook(source);
        SegmentEntry entry = closed(writer(source, graph).write());
        StoreDirectory directory = directory(NVQ_DIMENSION);
        Path vectors = directory.file(Kind.GRAPH, entry.number);
        for (int ordinal : new int[]{ 0, 7, VECTORS - 1 })
        {
            long position = entry.layout.storedVector(ordinal) + 40;
            FileDamage.flip(vectors, position, 1);
            assertNotCopied(entry, graph, codebook, ordinal);
            FileDamage.flip(vectors, position, 1);
        }
        for (Kind kind : List.of(Kind.TOKENS, Kind.KEYS))
        {
            Path file = directory.file(kind, entry.number);
            VectorSegment segment = open(entry, null);
            VectorSource copied = segment.newSource();
            FileDamage.flip(file, 70, 1);
            // after it was verified for the first time
            assertThatThrownBy(copied::finish).isInstanceOf(CorruptVectorFileException.class);
            assertThat(segment.damagedParts()).containsExactly(Part.NAMES);
            segment.release();

            VectorSegment damaged = open(entry, null);
            assertThat(damaged.state()).isEqualTo(FileState.READY);
            assertThatThrownBy(() -> SegmentWriter.withCodes(directory(NVQ_DIMENSION), damaged, codebook, nextNumber++))
            .isInstanceOf(CorruptVectorFileException.class);
            assertThat(damaged.damagedParts()).containsExactly(Part.NAMES);
            assertThatThrownBy(damaged::newSource).isInstanceOf(CorruptVectorFileException.class);
            damaged.release();
            FileDamage.flip(file, 70, 1);
        }
        VectorSegment intact = open(entry, null);
        VectorSegment copy = writer(intact.newSource(), graph).write();
        assertHolds(copy, source);
        copy.release();
        intact.release();
    }

    private void assertNotCopied(SegmentEntry entry, ImmutableGraphIndex graph, Codebook codebook, int ordinal) throws IOException
    {
        List<String> before = files();
        VectorSegment segment = open(entry, null);
        SegmentWriter writer = writer(segment.newSource(), graph);
        assertThat(segment.hasNewDamage()).isFalse();
        assertThatThrownBy(writer::write).isInstanceOf(CorruptVectorFileException.class)
                                         .hasMessageContaining("The stored vector " + ordinal + " in");
        assertThat(segment.newlyDamaged()).isEqualTo(OrdinalSet.of(ordinal));
        // whoever uses it goes on
        assertThat(segment.ids().get(0)).isEqualTo(FIRST_ID);
        StoredVectorReader reader = segment.newVectorReader();
        for (int i = 0; i < VECTORS; i++)
        {
            if (i != ordinal)
                assertThat(reader.read(i).remaining()).isEqualTo(NVQ_DIMENSION + 32);
        }
        segment.release();

        VectorSegment encoded = open(entry, null);
        if (ordinal == firstNode(encoded))
        {
            assertThatThrownBy(() -> SegmentWriter.withCodes(directory(NVQ_DIMENSION), encoded, codebook, nextNumber++))
            .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("has to be built again");
        }
        else
        {
            VectorSegment withCodes = SegmentWriter.withCodes(directory(NVQ_DIMENSION), encoded, codebook, nextNumber++);
            assertThat(withCodes.entry.damaged).isEqualTo(OrdinalSet.of(ordinal));
            withCodes.release();
        }
        assertThat(encoded.newlyDamaged()).isEqualTo(OrdinalSet.of(ordinal));
        encoded.release();
        assertThat(files()).containsExactlyInAnyOrderElementsOf(before);
    }

    private static int firstNode(VectorSegment segment) throws IOException
    {
        try (OnDiskGraphIndex.View view = segment.graph().getView())
        {
            return view.entryNode().node;
        }
    }

    /** The disk changes the second copy of the ids, and it cannot be repaired. */
    @Test
    public void testBothCopiesOfTheIdsAreReadBack() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, FIRST_ID);
        long number = nextNumber++;
        Path copy = directory(NVQ_DIMENSION).copies(Kind.IDS, number).get(1);
        Path inTheWay = StoreDirectory.temporary(copy);
        VectorSource damaging = new VectorSource()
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
            public ByteBuffer stored(int ordinal)
            {
                return source.stored(ordinal);
            }

            @Override
            public boolean areUnitLength()
            {
                return source.areUnitLength();
            }

            @Override
            public void finish() throws IOException
            {
                FileDamage.flip(copy, 50, 1);
                Files.createDirectories(inTheWay.resolve("file"));
            }
        };
        assertThatThrownBy(() -> new SegmentWriter(directory(NVQ_DIMENSION), number, damaging, graph(source)).write())
        .isInstanceOf(IOException.class).hasMessageContaining("is not what was written");
        Files.delete(inTheWay.resolve("file"));
        Files.delete(inTheWay);
        assertThat(files()).isEmpty();
    }

    @Test
    public void testVectorsAreReadInAnyOrder() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, FIRST_ID);
        VectorSegment segment = writer(source, graph(source)).write();
        VectorSource read = segment.newSource();
        for (int ordinal : new int[]{ 3, 3, 7, 19, 0, 1, 1, 15, 2, 19, 19, 18 })
            assertThat(read.stored(ordinal)).isEqualTo(source.stored(ordinal));
        read.finish();
        read.finish();
        assertThat(read.stored(4)).isEqualTo(source.stored(4));
        for (int outside : new int[]{ -1, 20 })
            assertThatThrownBy(() -> read.stored(outside)).isInstanceOf(IndexOutOfBoundsException.class);
        segment.release();
    }

    @Test
    public void testStateOfTheCodebook() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        ImmutableGraphIndex graph = graph(source);
        Codebook codebook = codebook(source);
        PQVectors encoded = StoreTester.encode(codebook.quantization(), source);
        SegmentEntry inFile = closed(writer(source, graph).codes(codebook, encoded::get).write());
        SegmentEntry inRecords = closed(writer(source, graph).codesInRecords(codebook, encoded::get).write());
        codebook.setListing(Listing.LISTED);

        List<Path> copies = directory(NVQ_DIMENSION).copies(Kind.CODEBOOK, CODEBOOK);
        FileDamage.flip(copies.get(0), 500, 1);
        Codebook repaired = Codebook.open(directory(NVQ_DIMENSION), codebook.entry, Listing.LISTED);
        assertThat(repaired.state()).isEqualTo(FileState.READY);
        assertThat(repaired.training()).isEqualTo(3);
        assertThat(repaired.trainedVectors()).isEqualTo(VECTORS);
        assertThat(Files.readAllBytes(copies.get(0))).isEqualTo(Files.readAllBytes(copies.get(1)));
        FileDamage.flip(copies.get(1), 500, 1);
        assertThat(repaired.verify()).isEqualTo(FileState.READY);
        assertThat(Files.readAllBytes(copies.get(0))).isEqualTo(Files.readAllBytes(copies.get(1)));

        for (Path copy : copies)
            FileDamage.flip(copy, 500, 1);
        assertThat(repaired.verify()).isEqualTo(FileState.LOST);
        Codebook lost = Codebook.open(directory(NVQ_DIMENSION), codebook.entry, Listing.LISTED);
        assertThat(lost.state()).isEqualTo(FileState.LOST);
        assertThatThrownBy(lost::quantization).isInstanceOf(IllegalStateException.class).hasMessageContaining("is LOST");
        VectorSegment withoutCodes = open(inFile, lost);
        assertThat(withoutCodes.state()).isEqualTo(FileState.REBUILDABLE);
        assertThat(withoutCodes.damagedParts()).containsExactly(Part.CODES);
        assertThat(withoutCodes.graph()).isNotNull();
        assertThatThrownBy(withoutCodes::codes).isInstanceOf(IllegalStateException.class).hasMessageContaining("without [CODES]");
        withoutCodes.release();
        // the graph file has its own codebook
        VectorSegment walked = open(inRecords, lost);
        assertThat(walked.state()).isEqualTo(FileState.READY);
        assertFindsItself(walked, source, 11, null);
        assertThatThrownBy(() -> SegmentWriter.withCodes(directory(NVQ_DIMENSION), walked, codebook, 77))
        .isInstanceOf(IllegalArgumentException.class);
        walked.release();
    }

    @Test
    public void testAccessorsOfALostSegment() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, FIRST_ID);
        SegmentEntry entry = closed(writer(source, graph(source)).write());
        for (Path copy : directory(NVQ_DIMENSION).copies(Kind.IDS, entry.number))
            Files.delete(copy);
        VectorSegment segment = open(entry, null);
        List<ThrowingCallable> calls = List.of(segment::ids, segment::tokens, segment::keys, segment::graph, segment::newSource,
                                               segment::newVectorReader, () -> segment.newRecordReader(1));
        for (ThrowingCallable call : calls)
            assertThatThrownBy(call).isInstanceOf(IllegalStateException.class).hasMessageContaining("is LOST");
        assertThat(segment.lockedBytes()).isZero();
        segment.release();
    }

    @Test
    public void testSecondWriteIsRefused() throws IOException
    {
        Source source = source(20, NVQ_DIMENSION, FIRST_ID);
        SegmentWriter writer = writer(source, graph(source));
        VectorSegment segment = writer.write();
        assertThatThrownBy(writer::write).isInstanceOf(IllegalStateException.class).hasMessageContaining("written already");
        assertThat(files()).hasSize(5);
        assertHolds(segment, source);
        segment.release();
        assertThat(files()).isEmpty();
    }

    /** A run has vectors with the same bytes, in the order of token then key. */
    @Test
    public void testWrongRunsAreRefused() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        SharedNodeLists lists = sharedBy(40, source);
        ImmutableGraphIndex graph = graph(source, COSINE, ordinals(39, VECTORS));
        source.tokens[6] = -1;
        assertRefused(writer(source, graph).sharedNodes(lists), "Vector 6 comes before vector 5 in the order");
        StoreTester.makeCopies(source, 40);
        // unsigned, and of the same token as the one before
        source.keys[7] = Bytes.wrap(new byte[]{ 1 });
        assertRefused(writer(source, graph).sharedNodes(lists), "Vector 7 comes before vector 6 in the order");
        StoreTester.makeCopies(source, 40);
        source.keys[7] = Bytes.wrap(new byte[]{ (byte) 200 });
        source.vectors[8] = source.vectors[0].copy();
        source.vectors[8].set(3, source.vectors[0].get(3) + 0.1f);
        assertRefused(writer(source, graph).sharedNodes(lists), "Vector 8 is in a run and has other bytes");

        // a run of its own in the same list, whatever its order
        SharedNodeLists runs = new SharedNodeLists();
        runs.startList(39);
        runs.add(8, true);
        for (int i = 0; i < 40; i++)
        {
            if (i != 8)
                runs.add(i, i == 0);
        }
        VectorSegment segment = writer(source, graph).sharedNodes(runs).write();
        assertHolds(segment, source);
        segment.release();
    }

    /** Each operation on the files fails in turn: no file is left, and none is open. */
    @Test
    public void testFailureOfEveryOperation() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        SharedNodeLists lists = sharedBy(40, source);
        ImmutableGraphIndex graph = graph(source, COSINE, ordinals(39, VECTORS));
        Codebook codebook = codebook(source);
        PQVectors encoded = StoreTester.encode(codebook.quantization(), source);
        List<String> before = files();
        FileFaults faults = new FileFaults();
        Path real = path.toRealPath();
        try (WithProperties ignored = FaultyFileSystem.properties())
        {
            path = FaultyFileSystem.create(FileSystems.getDefault(), faults).getPath(real.toString());
            int failed = 0;
            boolean isEachDone = false;
            while (!isEachDone)
            {
                int[] left = { failed };
                StoreDirectory directory = directory(NVQ_DIMENSION);
                try (Fault fault = faults.beforeEachOperation(file -> true, () -> {
                    if (left[0]-- == 0)
                        throw new IOException("Operation fails");
                }))
                {
                    // one copy of the ids that is not read is written again, or the whole fails
                    VectorSegment segment = new SegmentWriter(directory, 1, source, graph).sharedNodes(lists)
                                                                                          .codes(codebook, encoded::get).write();
                    isEachDone = left[0] >= 0;
                    left[0] = Integer.MAX_VALUE;
                    assertThat(segment.areIdsTwice()).isTrue();
                    segment.release();
                }
                catch (IOException e)
                {
                    assertThat(left[0]).isNegative();
                }
                assertThat(files()).as("After operation %s", failed).containsExactlyInAnyOrderElementsOf(before);
                assertThat(openResources(real)).doesNotContain(real.toString());
                failed++;
            }
            assertThat(failed).isGreaterThan(50);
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
        closed(written);
        StoreDirectory directory = directory(NVQ_DIMENSION);
        Path shared = directory.file(Kind.SHARED_NODES, entry.number);
        for (long position = 64; position < Files.size(shared); position += 4)
        {
            FileDamage.flip(shared, position, 1);
            assertState(entry, null, FileState.REBUILDABLE, true);
            FileDamage.flip(shared, position, 1);
        }
        List<Path> ids = directory.copies(Kind.IDS, entry.number);
        byte[] intact = Files.readAllBytes(ids.get(0));
        for (int position = 0; position < intact.length; position += 12)
        {
            // the first copy is repaired from the other at once, and the other way round when both are read whole
            for (Path copy : ids)
            {
                FileDamage.flip(copy, position, 1);
                assertState(entry, null, FileState.READY, true);
                assertThat(Files.readAllBytes(copy)).isEqualTo(intact);
            }
            for (Path copy : ids)
                FileDamage.flip(copy, position, 1);
            assertState(entry, null, FileState.LOST, true);
            for (Path copy : ids)
                FileDamage.flip(copy, position, 1);
        }
        Path graph = directory.file(Kind.GRAPH, entry.number);
        long end = Files.size(graph);
        for (long position : new long[]{ 64, 70, entry.layout.firstRecord - 1, entry.layout.end(), end - 9, end - 1 })
        {
            FileDamage.flip(graph, position, 1);
            assertState(entry, null, FileState.REBUILDABLE, true);
            FileDamage.flip(graph, position, 1);
        }
    }

    @Test
    public void testWrongLayoutIsRefused() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, FIRST_ID);
        VectorSegment written = writer(source, graph(source)).write();
        closed(written);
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
            try (ReadFile file = directory(NVQ_DIMENSION).open(Kind.GRAPH, entry.number))
            {
                // so that the layout is what does not match
                header = VectorSegment.headerChecksum(file, wrong);
            }
            SegmentEntry changed = new SegmentEntry(entry.number, entry.vectors, entry.nodes, true, entry.codePlacement, entry.codebook,
                                                    entry.graph, header, wrong, entry.ids, entry.number, entry.tokens, entry.keys,
                                                    entry.number, null, null, OrdinalSet.EMPTY, OrdinalSet.EMPTY);
            VectorSegment segment = open(changed, null);
            assertThat(segment.state()).isEqualTo(FileState.REBUILDABLE);
            assertThat(segment.failure()).hasMessageContaining(wrong.toString());
            segment.release();
        }

        try (ReadFile file = directory(NVQ_DIMENSION).open(Kind.GRAPH, entry.number))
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
