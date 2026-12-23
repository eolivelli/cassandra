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

package org.apache.cassandra.index.json;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.IntFunction;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.disk.BufferedRandomAccessWriter;
import io.github.jbellis.jvector.disk.RandomAccessReader;
import io.github.jbellis.jvector.disk.ReaderSupplier;
import io.github.jbellis.jvector.disk.ReaderSupplierFactory;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.NodesIterator;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.disk.feature.SeparatedVectors;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Writes and opens the JVector file versions in use: those of SAI (2, 4 and 6), and version 7, which the vector
 * segments of the JSON index are designed to use. The JSON index shares JVector with SAI, so a JVector upgrade has to
 * keep all of them.
 * <p>
 * The files in {@code test/data/jvector} were written by {@link #main} with JVector 4.1.0-rc.2. Those of versions 2, 4
 * and 6 must stay readable, so they are not written again when JVector is upgraded; a new version or feature gets new
 * files. Nothing writes version 7 yet: until the JSON index does, its files may be written again. The command below,
 * after {@code ant dtest-jar}, writes all the files in a directory. Their bytes differ at each run: copy only the new
 * ones.
 * <pre>
 * java -cp build/dtest-&lt;version&gt;.jar org.apache.cassandra.index.json.JVectorFileVersionsTest &lt;directory&gt;
 * </pre>
 */
public class JVectorFileVersionsTest
{
    private static final Set<Integer> SAI_VERSIONS = Set.of(2, 4, 6);
    private static final int[] VERSIONS = { 2, 4, 6, 7 };
    private static final Path STORED_FILES = Paths.get("test", "data", "jvector");

    private static final int DIMENSION = 8;
    private static final int VECTORS = 256;
    private static final int MAX_DEGREE = 8;
    private static final int PAGE_BYTES = 4096;
    private static final VectorSimilarityFunction SIMILARITY = VectorSimilarityFunction.EUCLIDEAN;

    private static final List<GraphFile> GRAPHS =
        List.of(new GraphFile("graph-2-inline.bin", 2, FeatureId.INLINE_VECTORS),
                new GraphFile("graph-4-inline.bin", 4, FeatureId.INLINE_VECTORS),
                new GraphFile("graph-4-nvq.bin", 4, FeatureId.NVQ_VECTORS),
                new GraphFile("graph-6-inline.bin", 6, FeatureId.INLINE_VECTORS),
                new GraphFile("graph-6-nvq.bin", 6, FeatureId.NVQ_VECTORS),
                new GraphFile("graph-6-inline-fused.bin", 6, FeatureId.INLINE_VECTORS, FeatureId.FUSED_PQ),
                new GraphFile("graph-6-nvq-fused.bin", 6, FeatureId.NVQ_VECTORS, FeatureId.FUSED_PQ),
                new GraphFile("graph-7-nvq-separated.bin", 7, FeatureId.NVQ_VECTORS, FeatureId.SEPARATED_VECTORS),
                new GraphFile("graph-7-nvq-separated-fused.bin", 7,
                              FeatureId.NVQ_VECTORS, FeatureId.SEPARATED_VECTORS, FeatureId.FUSED_PQ));

    private static RandomAccessVectorValues vectors;
    private static ProductQuantization pq;
    private static PQVectors pqVectors;
    private static NVQuantization nvq;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void createVectors()
    {
        Random random = new Random(42);
        List<VectorFloat<?>> list = new ArrayList<>();
        for (int i = 0; i < VECTORS; i++)
        {
            float[] values = new float[DIMENSION];
            for (int j = 0; j < DIMENSION; j++)
                values[j] = random.nextFloat();
            list.add(VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(values));
        }
        vectors = new ListRandomAccessVectorValues(list, DIMENSION);
        pq = ProductQuantization.compute(vectors, DIMENSION / 2, 256, false);
        pqVectors = (PQVectors) pq.encodeAll(vectors);
        nvq = NVQuantization.compute(vectors, 1);
    }

    /** Writes the files of {@code test/data/jvector} in the existing directory given as the argument. */
    public static void main(String[] args) throws IOException
    {
        createVectors();
        Path directory = Paths.get(args[0]);
        for (GraphFile graph : GRAPHS)
        {
            try (GraphIndexBuilder builder = graphBuilder(graph.version))
            {
                writeGraph(builder.build(vectors), graph, directory.resolve(graph.name));
            }
        }
        for (int version : VERSIONS)
            writePQ(version, directory.resolve(pqName(version)));
    }

    @Test
    public void testVersionsOfSai()
    {
        Set<Integer> versions = new TreeSet<>();
        for (Version version : Version.ALL)
        {
            if (version.onOrAfter(Version.JVECTOR_EARLIEST))
                versions.add(version.onDiskFormat().jvectorFileFormatVersion());
        }
        assertEquals("SAI uses other JVector file versions: test them all here", SAI_VERSIONS, versions);
    }

    @Test
    public void testWrittenGraphs() throws IOException
    {
        for (GraphFile graph : GRAPHS)
        {
            Path file = folder.getRoot().toPath().resolve(graph.name);
            try (GraphIndexBuilder builder = graphBuilder(graph.version))
            {
                ImmutableGraphIndex expected = builder.build(vectors);
                writeGraph(expected, graph, file);
                checkGraph(graph, file, expected);
            }
        }
    }

    @Test
    public void testStoredGraphs() throws IOException
    {
        for (GraphFile graph : GRAPHS)
            checkGraph(graph, STORED_FILES.resolve(graph.name), null);
    }

    @Test
    public void testWrittenProductQuantization() throws IOException
    {
        for (int version : VERSIONS)
        {
            Path file = folder.getRoot().toPath().resolve(pqName(version));
            writePQ(version, file);
            assertEquals("file version " + version, pqVectors, checkPQ(version, file));
        }
    }

    @Test
    public void testStoredProductQuantization() throws IOException
    {
        for (int version : VERSIONS)
            checkPQ(version, STORED_FILES.resolve(pqName(version)));
    }

    private static String pqName(int version)
    {
        return "pq-" + version + ".bin";
    }

    private static void writePQ(int version, Path file) throws IOException
    {
        try (BufferedRandomAccessWriter out = new BufferedRandomAccessWriter(file))
        {
            pqVectors.write(out, version);
        }
    }

    private static PQVectors checkPQ(int version, Path file) throws IOException
    {
        try (ReaderSupplier supplier = ReaderSupplierFactory.open(file);
             RandomAccessReader reader = supplier.get())
        {
            PQVectors opened = PQVectors.load(reader, 0);
            assertEquals("file version " + version, VECTORS, opened.count());
            for (int i = 0; i < VECTORS; i++)
            {
                assertEquals("file version " + version + ", vector " + i,
                             opened.getCompressor().encode(vectors.getVector(i)), opened.get(i));
            }
            return opened;
        }
    }

    /** Versions 4 and 6 get a graph with several layers, as SAI can write them; versions 2 and 7 a single layer. */
    private static GraphIndexBuilder graphBuilder(int version)
    {
        return new GraphIndexBuilder(vectors, SIMILARITY, MAX_DEGREE, 100, 1.2f, 1.2f, hasSeveralLayers(version));
    }

    private static boolean hasSeveralLayers(int version)
    {
        return version == 4 || version == 6;
    }

    private static void writeGraph(ImmutableGraphIndex graph, GraphFile target, Path file) throws IOException
    {
        OnDiskGraphIndexWriter.Builder builder = new OnDiskGraphIndexWriter.Builder(graph, file);
        builder.withVersion(target.version);
        if (target.version == 7)
            builder.withPageAlignment(PAGE_BYTES);
        for (FeatureId feature : target.features)
            builder.with(feature(feature));

        try (OnDiskGraphIndexWriter writer = builder.build();
             ImmutableGraphIndex.View view = graph.getView())
        {
            Map<FeatureId, IntFunction<Feature.State>> states = new EnumMap<>(FeatureId.class);
            for (FeatureId feature : target.features)
                states.put(feature, node -> state(feature, view, node));
            writer.write(states);
        }
    }

    private static Feature feature(FeatureId feature)
    {
        switch (feature)
        {
            case INLINE_VECTORS:
                return new InlineVectors(DIMENSION);
            case SEPARATED_VECTORS:
                return new SeparatedVectors(DIMENSION, 0);
            case NVQ_VECTORS:
                return new NVQ(nvq);
            case FUSED_PQ:
                return new FusedPQ(MAX_DEGREE, pq);
            default:
                throw new IllegalArgumentException(feature.toString());
        }
    }

    private static Feature.State state(FeatureId feature, ImmutableGraphIndex.View view, int node)
    {
        switch (feature)
        {
            case INLINE_VECTORS:
            case SEPARATED_VECTORS:
                return new InlineVectors.State(vectors.getVector(node));
            case NVQ_VECTORS:
                return new NVQ.State(nvq.encode(vectors.getVector(node)));
            case FUSED_PQ:
                return new FusedPQ.State(view, pqVectors, node);
            default:
                throw new IllegalArgumentException(feature.toString());
        }
    }

    /** @param expected the graph that was written, or null when it is not known */
    private static void checkGraph(GraphFile graph, Path file, ImmutableGraphIndex expected) throws IOException
    {
        checkHeader(graph, file);
        try (ReaderSupplier supplier = ReaderSupplierFactory.open(file);
             OnDiskGraphIndex opened = OnDiskGraphIndex.load(supplier, 0, false))
        {
            // the alignment of the records is recorded as one more feature
            Set<FeatureId> features = EnumSet.copyOf(opened.getFeatureSet());
            assertEquals(graph.name, graph.version == 7, features.remove(FeatureId.PAGE_ALIGNMENT));
            assertEquals(graph.name, EnumSet.copyOf(graph.features), features);
            assertEquals(graph.name, VECTORS, opened.size(0));
            assertEquals(graph.name, DIMENSION, opened.getDimension());
            if (expected != null)
                checkEdges(graph, expected, opened);
            else
                checkStoredLayers(graph, opened);
            checkVectors(graph, opened);
            checkSearch(graph, opened);
        }
    }

    /** The header has a magic number and the version, except in version 2, which starts with the number of vectors. */
    private static void checkHeader(GraphFile graph, Path file) throws IOException
    {
        try (DataInputStream in = new DataInputStream(Files.newInputStream(file)))
        {
            int first = in.readInt();
            int second = in.readInt();
            assertEquals(graph.name, graph.version == 2 ? VECTORS : 0xFFFF0D61, first);
            assertEquals(graph.name, graph.version == 2 ? DIMENSION : graph.version, second);
        }
    }

    private static void checkStoredLayers(GraphFile graph, OnDiskGraphIndex actual)
    {
        assertEquals(graph.name, hasSeveralLayers(graph.version) ? 3 : 0, actual.getMaxLevel());
        for (int level = 1; level <= actual.getMaxLevel(); level++)
            assertTrue(graph.name + ", level " + level, actual.size(level) > 0);
    }

    private static void checkEdges(GraphFile graph, ImmutableGraphIndex expected, OnDiskGraphIndex actual)
    throws IOException
    {
        assertEquals(graph.name, expected.getMaxLevel(), actual.getMaxLevel());
        try (ImmutableGraphIndex.View expectedView = expected.getView();
             OnDiskGraphIndex.View actualView = actual.getView())
        {
            assertEquals(graph.name, expectedView.entryNode(), actualView.entryNode());
            for (int level = 0; level <= expected.getMaxLevel(); level++)
            {
                assertEquals(graph.name, expected.size(level), actual.size(level));
                for (NodesIterator nodes = expected.getNodes(level); nodes.hasNext(); )
                {
                    int node = nodes.nextInt();
                    assertEquals(graph.name + ", node " + node + " of level " + level,
                                 toSet(expectedView.getNeighborsIterator(level, node)),
                                 toSet(actualView.getNeighborsIterator(level, node)));
                }
            }
        }
    }

    private static Set<Integer> toSet(NodesIterator nodes)
    {
        Set<Integer> set = new TreeSet<>();
        nodes.forEachRemaining((int node) -> set.add(node));
        return set;
    }

    private static void checkVectors(GraphFile graph, OnDiskGraphIndex actual) throws IOException
    {
        if (!graph.features.contains(FeatureId.INLINE_VECTORS) && !graph.features.contains(FeatureId.SEPARATED_VECTORS))
            return;

        try (OnDiskGraphIndex.View view = actual.getView())
        {
            for (int node = 0; node < VECTORS; node++)
                assertEquals(graph.name + ", node " + node, vectors.getVector(node), view.getVector(node));
        }
    }

    /** Each vector must be the best result of a search for itself. */
    private static void checkSearch(GraphFile graph, OnDiskGraphIndex actual) throws IOException
    {
        try (GraphSearcher searcher = new GraphSearcher(actual))
        {
            ImmutableGraphIndex.ScoringView view = (ImmutableGraphIndex.ScoringView) searcher.getView();
            for (int node = 0; node < VECTORS; node++)
            {
                VectorFloat<?> query = vectors.getVector(node);
                ScoreFunction.ExactScoreFunction exact = view.rerankerFor(query, SIMILARITY);
                ScoreFunction scores = graph.features.contains(FeatureId.FUSED_PQ)
                                       ? view.approximateScoreFunctionFor(query, SIMILARITY)
                                       : exact;
                SearchResult result = searcher.search(new DefaultSearchScoreProvider(scores, exact),
                                                      1, VECTORS, 0f, 0f, Bits.ALL);
                assertEquals(graph.name, node, result.getNodes()[0].node);
            }
        }
    }

    private static class GraphFile
    {
        final String name;
        final int version;
        final List<FeatureId> features;

        GraphFile(String name, int version, FeatureId... features)
        {
            this.name = name;
            this.version = version;
            this.features = Arrays.asList(features);
        }
    }
}
