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

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.ASHVectors;
import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;

/**
 * What the vector stores need of jvector is there without a change of jvector: codes scored from a mapped file, a graph
 * record and a full vector read with one positional read each, a walk that stops at a limit or at a deadline, and a live
 * set given with each search.
 */
public class GraphSearchTest
{
    private static final int VECTORS = 3000;
    private static final int DIMENSION = 128;
    private static final int K = 10;
    private static final int BEAM = 64;
    /** Clusters of about 30 vectors: a walk needs more than one of them. */
    private static final VectorFloat<?>[] QUERIES = VectorData.clustered(20, DIMENSION, 8);

    @ClassRule
    public static final TemporaryFolder folder = new TemporaryFolder();

    private static ForkJoinPool pool;
    private static VectorFloat<?>[] vectors;
    private static PQVectors pqVectors;
    private static ImmutableGraphIndex heapGraph;
    private static GraphFile file;
    private static FileChannel pqFile;
    private static MappedCodes pqCodes;

    @BeforeClass
    public static void createSegment() throws IOException
    {
        pool = new ForkJoinPool(2);
        vectors = VectorData.clustered(VECTORS, DIMENSION, 7);
        ProductQuantization pq = ProductQuantization.compute(VectorData.values(vectors), DIMENSION / 4, 256, false, -1, pool, pool);
        pqVectors = pq.encodeAll(VectorData.values(vectors), pool);
        heapGraph = VectorData.build(BuildScoreProvider.pqBuildScoreProvider(COSINE, pqVectors), vectors, pool);
        Path path = folder.getRoot().toPath().resolve("graph");
        GraphFile.write(path, heapGraph, VectorData.values(vectors));
        file = new GraphFile(path);
        pqFile = create("pq");
        CodeFiles.write(pqVectors, pqFile);
        pqCodes = CodeFiles.cosine(pq, folder.getRoot().toPath().resolve("pq"));
    }

    private static FileChannel create(String name) throws IOException
    {
        return FileChannel.open(new File(folder.getRoot(), name).toPath(), StandardOpenOption.CREATE_NEW,
                                StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    @AfterClass
    public static void close() throws IOException
    {
        pool.shutdown();
        file.close();
        pqFile.close();
    }

    private static long never()
    {
        return System.nanoTime() + TimeUnit.DAYS.toNanos(1);
    }

    @Test
    public void testMappedProductQuantizationScoresAsItsHeapCodes()
    {
        assertThat(pqCodes.codeBytes).isEqualTo(DIMENSION / 4);
        assertSameScores(pqVectors, pqCodes, 1e-6f);
    }

    @Test
    public void testMappedAsymmetricHashingScoresAsItsHeapCodes() throws IOException
    {
        for (int bits : new int[]{ 2, 4 })
        {
            int dimensions = DIMENSION / 2;
            AsymmetricHashing ash = AsymmetricHashing.initialize(VectorData.values(vectors), COSINE, AsymmetricHashing.RANDOM,
                                                                 AsymmetricHashing.HEADER_BITS + dimensions * bits, 1, bits,
                                                                 pool);
            ASHVectors ashVectors = ash.encodeAll(VectorData.values(vectors), pool);
            try (FileChannel ashFile = create("ash-" + bits))
            {
                CodeFiles.write(ashVectors, ashFile);
                assertSameScores(ashVectors, CodeFiles.cosine(ash, folder.getRoot().toPath().resolve("ash-" + bits)), 1e-5f);
            }
        }
    }

    /** Batches of one code, of a full buffer, and of more than one. */
    private static void assertSameScores(CompressedVectors heap, MappedCodes mapped, float tolerance)
    {
        int[] nodes = new int[70];
        for (int i = 0; i < nodes.length; i++)
            nodes[i] = i * 41 % VECTORS;
        nodes[1] = VECTORS - 1;
        float[] scores = new float[nodes.length];
        for (VectorFloat<?> query : QUERIES)
        {
            ScoreFunction expected = heap.precomputedScoreFunctionFor(query, COSINE);
            ScoreFunction actual = mapped.scoreFunction(query);
            assertThat(actual.supportsBatchScoring()).isTrue();
            for (int count : new int[]{ 1, 32, 70 })
            {
                actual.similarityTo(nodes, count, scores);
                for (int i = 0; i < count; i++)
                    assertThat(scores[i]).isEqualTo(expected.similarityTo(nodes[i]), offset(tolerance));
            }
            assertThat(actual.similarityTo(5)).isEqualTo(expected.similarityTo(5), offset(tolerance));
        }
    }

    @Test
    public void testFullVectorIsReadAtTheOffsetOfTheManifest() throws IOException
    {
        FullVectors full = file.fullVectors();
        for (int ordinal : new int[]{ 0, 1, 1234, VECTORS - 1 })
            assertThat(full.read(ordinal)).isEqualTo(vectors[ordinal]);
        assertThatThrownBy(() -> new FullVectors(file.file, file.vectorsOffset, file.vectorsLength - 1, DIMENSION))
        .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> new FullVectors(file.file, file.file.size(), file.vectorsLength, DIMENSION))
        .isInstanceOf(IOException.class);
    }

    /**
     * One read for each node expanded, and none for the scores of the nodes found: neither the neighbours nor the NVQ
     * vector of a node is read apart.
     */
    @Test
    public void testEachRecordIsReadOnce() throws IOException
    {
        assertThat(file.layout.recordBytes).isLessThan(GraphFile.PAGE_BYTES / 2);
        try (GraphFile.Searcher searcher = file.new Searcher(BEAM))
        {
            for (VectorFloat<?> query : QUERIES)
            {
                long before = searcher.reader.reads();
                SearchResult result = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE,
                                                      never());
                assertThat(result.getNodes()).hasSize(BEAM);
                assertThat(searcher.view.isStopped()).isFalse();
                assertThat(result.getExpandedCount()).isEqualTo(searcher.view.expanded());
                // an old record that made room is read again
                assertThat(searcher.reader.reads() - before)
                .isBetween((long) searcher.view.expanded(), searcher.view.expanded() + 2L);
            }
        }
    }

    @Test
    public void testSearchFindsTheNearest() throws IOException
    {
        float[] kth = VectorData.kthSimilarities(vectors, QUERIES, K, Bits.ALL, pool);
        FullVectors full = file.fullVectors();
        int found = 0;
        try (GraphFile.Searcher searcher = file.new Searcher(BEAM))
        {
            for (int q = 0; q < QUERIES.length; q++)
            {
                SearchResult result = searcher.search(QUERIES[q], pqCodes.scoreFunction(QUERIES[q]), BEAM, Bits.ALL,
                                                      Integer.MAX_VALUE, never());
                for (SearchResult.NodeScore node : result.getNodes())
                    found += COSINE.compare(QUERIES[q], full.read(node.node)) >= kth[q] ? 1 : 0;
            }
        }
        assertThat(found / (double) (K * QUERIES.length)).isGreaterThan(0.9);
    }

    @Test
    public void testLimitStopsTheWalk() throws IOException
    {
        try (GraphFile.Searcher searcher = file.new Searcher(BEAM))
        {
            VectorFloat<?> query = QUERIES[0];
            ScoreFunction exact = exact(query);
            for (int limit : new int[]{ 0, 1, 5, 20 })
            {
                long before = searcher.reader.reads();
                SearchResult result = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, limit, never());
                assertThat(searcher.view.isStopped()).isTrue();
                assertThat(searcher.view.expanded()).isEqualTo(limit);
                assertBestFirst(result);
                assertThat(result.getNodes()).hasSizeBetween(1, BEAM);
                for (SearchResult.NodeScore node : result.getNodes())
                    assertThat(node.score).isEqualTo(exact.similarityTo(node.node), offset(0.01f));
                // the nodes that were scored and not expanded have no record yet: a stop costs up to a beam of reads
                assertThat(searcher.reader.reads() - before).isLessThanOrEqualTo(limit + BEAM);
            }
            // no trace of the stop in the next search
            SearchResult result = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE, never());
            assertThat(searcher.view.isStopped()).isFalse();
            assertThat(result.getNodes()).hasSize(BEAM);
        }
    }

    @Test
    public void testDeadlineStopsTheWalkAndTheReads() throws IOException
    {
        VectorFloat<?> query = QUERIES[0];
        long[] now = new long[1];
        try (GraphFile.Searcher searcher = file.new Searcher(BEAM, () -> now[0], null))
        {
            SearchResult late = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE, 0);
            assertThat(searcher.view.isStopped()).isTrue();
            assertThat(searcher.view.expanded()).isZero();
            assertThat(searcher.reader.reads()).isZero();
            assertThat(late.getNodes()).hasSize(1);

            // passes while the walk runs
            ScoreFunction.ApproximateScoreFunction codes = pqCodes.scoreFunction(query);
            int[] scored = new int[1];
            SearchResult result = searcher.search(query, (ScoreFunction.ApproximateScoreFunction) node -> {
                if (scored[0]++ == 100)
                    now[0] = 1000;
                return codes.similarityTo(node);
            }, BEAM, Bits.ALL, Integer.MAX_VALUE, 1000);
            assertThat(searcher.view.isStopped()).isTrue();
            // no expansion starts after the deadline, and the nodes found are scored without a read
            assertThat(searcher.view.expanded()).isBetween(1, 101);
            assertThat(searcher.reader.reads()).isEqualTo(searcher.view.expanded());
            assertThat(result.getNodes()).hasSizeGreaterThan(searcher.view.expanded());
            assertBestFirst(result);
        }
    }

    /** The codes of the neighbours are in the records, which then take several pages or one. */
    @Test
    public void testGraphWithFusedCodes() throws IOException
    {
        int size = 1000;
        for (int dimension : new int[]{ 128, 1536 })
        {
            VectorFloat<?>[] fewVectors = VectorData.clustered(size, dimension, 7);
            VectorFloat<?>[] queries = VectorData.clustered(10, dimension, 8);
            ProductQuantization pq = ProductQuantization.compute(VectorData.values(fewVectors), dimension / 4, 256, false, -1,
                                                                 pool, pool);
            PQVectors codes = pq.encodeAll(VectorData.values(fewVectors), pool);
            ImmutableGraphIndex graph = VectorData.build(BuildScoreProvider.pqBuildScoreProvider(COSINE, codes), fewVectors, pool);
            float[] kth = VectorData.kthSimilarities(fewVectors, queries, K, Bits.ALL, pool);
            for (boolean aligned : new boolean[]{ true, false })
            {
                Path path = folder.getRoot().toPath().resolve("fused-" + dimension + '-' + aligned);
                GraphFile.write(path, graph, VectorData.values(fewVectors), codes, aligned);
                try (GraphFile fused = new GraphFile(path);
                     GraphFile.Searcher searcher = fused.new Searcher(BEAM))
                {
                    FullVectors full = fused.fullVectors();
                    int found = 0;
                    int expanded = 0;
                    for (int q = 0; q < queries.length; q++)
                    {
                        SearchResult result = searcher.search(queries[q], searcher.fusedScores(queries[q]), BEAM, Bits.ALL,
                                                              Integer.MAX_VALUE, never());
                        for (SearchResult.NodeScore node : result.getNodes())
                            found += COSINE.compare(queries[q], full.read(node.node)) >= kth[q] ? 1 : 0;
                        expanded += searcher.view.expanded();
                    }
                    assertThat(found / (double) (K * queries.length)).isGreaterThan(0.9);
                    assertThat(searcher.reader.reads()).isBetween((long) expanded, expanded + 2L * queries.length);
                }
            }
        }
    }

    /** The upper levels are on heap, and change neither the records nor how they are read. */
    @Test
    public void testGraphWithUpperLevels() throws IOException
    {
        ImmutableGraphIndex graph = VectorData.build(BuildScoreProvider.pqBuildScoreProvider(COSINE, pqVectors),
                                                     VectorData.values(vectors), pool, ordinals(0), true, true);
        assertThat(graph.getMaxLevel()).isPositive();
        for (boolean isFused : new boolean[]{ false, true })
        {
            Path path = folder.getRoot().toPath().resolve("levels-" + isFused);
            GraphFile.write(path, graph, VectorData.values(vectors), isFused ? pqVectors : null, true);
            try (GraphFile levels = new GraphFile(path);
                 GraphFile.Searcher searcher = levels.new Searcher(BEAM))
            {
                if (!isFused)
                    assertThat(levels.layout.recordBytes).isEqualTo(file.layout.recordBytes);
                assertThat(levels.graph.ramBytesUsed()).isGreaterThan(file.graph.ramBytesUsed() + VECTORS);
                FullVectors full = levels.fullVectors();
                float[] kth = VectorData.kthSimilarities(vectors, QUERIES, K, Bits.ALL, pool);
                int found = 0;
                for (int q = 0; q < QUERIES.length; q++)
                {
                    long before = searcher.reader.reads();
                    ScoreFunction codes = isFused ? searcher.fusedScores(QUERIES[q]) : pqCodes.scoreFunction(QUERIES[q]);
                    SearchResult result = searcher.search(QUERIES[q], codes, BEAM, Bits.ALL, Integer.MAX_VALUE, never());
                    for (SearchResult.NodeScore node : result.getNodes())
                        found += COSINE.compare(QUERIES[q], full.read(node.node)) >= kth[q] ? 1 : 0;
                    // the nodes expanded in the upper levels are not read
                    assertThat(searcher.reader.reads() - before)
                    .isBetween((long) BEAM, (long) result.getExpandedCountBaseLayer() + 2);
                    assertThat(result.getExpandedCountBaseLayer()).isLessThan(searcher.view.expanded());
                }
                assertThat(found / (double) (K * QUERIES.length)).isGreaterThan(0.9);
            }
        }
    }

    /** A copy can keep its ordinal without having a node. */
    @Test
    public void testOrdinalsWithoutNode() throws IOException
    {
        int first = 1000;
        ImmutableGraphIndex graph = VectorData.build(BuildScoreProvider.pqBuildScoreProvider(COSINE, pqVectors),
                                                     VectorData.values(vectors), pool, ordinals(first), false, false);
        Path path = folder.getRoot().toPath().resolve("gaps");
        GraphFile.write(path, graph, VectorData.values(vectors));
        try (GraphFile gaps = new GraphFile(path);
             GraphFile.Searcher searcher = gaps.new Searcher(BEAM))
        {
            assertThat(gaps.graph.size(0)).isEqualTo(VECTORS - first + 1);
            assertThat(gaps.graph.getIdUpperBound()).isEqualTo(VECTORS);
            Bits withNode = node -> node == 0 || node >= first;
            FullVectors full = gaps.fullVectors();
            float[] kth = VectorData.kthSimilarities(vectors, QUERIES, K, withNode, pool);
            int found = 0;
            for (int q = 0; q < QUERIES.length; q++)
            {
                SearchResult result = searcher.search(QUERIES[q], pqCodes.scoreFunction(QUERIES[q]), BEAM, Bits.ALL,
                                                      Integer.MAX_VALUE, never());
                for (SearchResult.NodeScore node : result.getNodes())
                {
                    assertThat(withNode.get(node.node)).isTrue();
                    found += COSINE.compare(QUERIES[q], full.read(node.node)) >= kth[q] ? 1 : 0;
                }
            }
            assertThat(found / (double) (K * QUERIES.length)).isGreaterThan(0.9);

            // jvector writes no vector for an ordinal without a node, but there is room for it
            int copy = first / 2;
            ByteBuffer vector = ByteBuffer.allocate(DIMENSION * Float.BYTES);
            for (int d = 0; d < DIMENSION; d++)
                vector.putFloat(vectors[copy].get(d));
            vector.flip();
            try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE))
            {
                channel.write(vector, gaps.vectorsOffset + copy * (long) DIMENSION * Float.BYTES);
            }
            assertThat(COSINE.compare(full.read(copy), vectors[copy])).isCloseTo(1, offset(1e-6f));
        }
    }

    /** @return the first ordinal and those from the given one on */
    private static int[] ordinals(int from)
    {
        return IntStream.range(0, VECTORS).filter(i -> i == 0 || i >= from).toArray();
    }

    /** The walk can begin at any node, but with codes in the records only the entry node of the file has a score. */
    @Test
    public void testWalkBeginsAtTheNodeGiven() throws IOException
    {
        int entry = VECTORS / 2;
        VectorFloat<?> query = QUERIES[0];
        try (GraphFile.Searcher searcher = file.new Searcher(BEAM))
        {
            searcher.view.enterAt(entry);
            SearchResult result = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, 0, never());
            assertThat(result.getNodes()).hasSize(1).allMatch(node -> node.node == entry);
        }
        Path path = folder.getRoot().toPath().resolve("fused-entry");
        GraphFile.write(path, heapGraph, VectorData.values(vectors), pqVectors, true);
        try (GraphFile fused = new GraphFile(path);
             GraphFile.Searcher searcher = fused.new Searcher(BEAM))
        {
            searcher.view.enterAt(entry);
            assertThatThrownBy(() -> searcher.search(query, searcher.fusedScores(query), BEAM, Bits.ALL, 0, never()))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("not in the hierarchy");
        }
    }

    @Test
    public void testRecordOfAnotherNodeIsRefused() throws IOException
    {
        Path path = folder.getRoot().toPath().resolve("damaged");
        GraphFile.write(path, heapGraph, VectorData.values(vectors));
        try (GraphFile damaged = new GraphFile(path);
             FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE))
        {
            channel.write(ByteBuffer.allocate(Integer.BYTES).putInt(0, 7), damaged.layout.start(5));
            RecordReader reader = reader(damaged, damaged.layout, 2);
            reader.seek(damaged.layout.start(4));
            assertThat(reader.readInt()).isEqualTo(4);
            for (int i = 0; i < 2; i++)
            {
                assertThatThrownBy(() -> reader.seek(damaged.layout.start(5))).isInstanceOf(IOException.class)
                                                                              .hasMessageContaining("node 5");
            }
        }
    }

    /** Every byte of the neighbours of a node is changed in turn: a walk never sees a node that does not exist. */
    @Test
    public void testDamagedNeighboursAreReportedAsDamage() throws IOException
    {
        Path path = folder.getRoot().toPath().resolve("damaged-neighbours");
        GraphFile.write(path, heapGraph, VectorData.values(vectors));
        try (GraphFile damaged = new GraphFile(path);
             FileChannel channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            RecordLayout layout = damaged.layout;
            int degree = damaged.graph.getDegree(0);
            int bytes = (1 + degree) * Integer.BYTES;
            long count = layout.start(5) + layout.recordBytes - bytes;
            ByteBuffer content = ByteBuffer.allocate(bytes);
            channel.read(content, count);
            int used = (1 + content.getInt(0)) * Integer.BYTES;
            int refused = 0;
            for (int i = 0; i < used; i++)
            {
                channel.write(ByteBuffer.wrap(new byte[]{ (byte) ~content.get(i) }), count + i);
                RecordReader reader = reader(damaged, layout, 1);
                int number = content.getInt(i / 4 * 4) ^ 0xFF << 8 * (3 - i % 4);
                boolean isValid = number >= 0 && (i < 4 ? number <= degree : number < layout.size);
                if (isValid)
                {
                    reader.seek(layout.start(5));
                }
                else
                {
                    assertThatThrownBy(() -> reader.seek(layout.start(5)))
                    .isInstanceOf(CorruptVectorFileException.class).hasMessageContaining("node 5 has neighbours");
                    refused++;
                }
                channel.write(ByteBuffer.wrap(new byte[]{ content.get(i) }), count + i);
            }
            assertThat(refused).isGreaterThan(used / 2);
            assertThatThrownBy(() -> reader(damaged, layout, 0)).isInstanceOf(IllegalArgumentException.class);
            RecordReader reader = reader(damaged, layout, 1);
            assertThatThrownBy(() -> reader.seek(layout.firstRecord - 1)).isInstanceOf(CorruptVectorFileException.class);
        }
    }

    /** A searcher that is kept, and moved after a walk that was stopped, finds what a new one does. */
    @Test
    public void testSearcherMovesBetweenGraphs() throws IOException
    {
        Path path = folder.getRoot().toPath().resolve("other");
        VectorFloat<?>[] others = VectorData.clustered(500, DIMENSION, 9);
        GraphFile.write(path, VectorData.build(BuildScoreProvider.randomAccessScoreProvider(VectorData.values(others), COSINE),
                                               others, pool), VectorData.values(others));
        VectorFloat<?> query = QUERIES[0];
        BoundedView heapView = new BoundedView(heapGraph.getView());
        try (GraphFile other = new GraphFile(path);
             GraphFile.ViewSearcher pooled = new GraphFile.ViewSearcher(heapView);
             GraphFile.Searcher fresh = file.new Searcher(BEAM))
        {
            heapView.start(3, never());
            pooled.search(new DefaultSearchScoreProvider(exact(query)), BEAM, Bits.ALL);
            assertThat(heapView.isStopped()).isTrue();

            ScoreFunction.ExactScoreFunction ofOthers = node -> COSINE.compare(query, others[node]);
            SearchResult stopped = other.new Searcher(BEAM, System::nanoTime, pooled)
                                   .search(query, ofOthers, BEAM, Bits.ALL, 5, never());
            assertThat(stopped.getNodes()).isNotEmpty().allMatch(node -> node.node < others.length);

            SearchResult expected = fresh.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE, never());
            SearchResult moved = file.new Searcher(BEAM, System::nanoTime, pooled)
                                 .search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE, never());
            assertThat(nodes(moved)).isEqualTo(nodes(expected));

            // and back to the graph on heap
            heapView.start(Integer.MAX_VALUE, never());
            pooled.setView(heapView);
            SearchResult again = pooled.search(new DefaultSearchScoreProvider(exact(query)), BEAM, Bits.ALL);
            assertThat(again.getNodes()).hasSize(BEAM);
            assertBestFirst(again);
        }
    }

    @Test
    public void testHeapGraphHasTheSameLimits() throws IOException
    {
        BoundedView view = new BoundedView(heapGraph.getView());
        try (GraphFile.ViewSearcher searcher = new GraphFile.ViewSearcher(view))
        {
            VectorFloat<?> query = QUERIES[0];
            view.start(3, never());
            SearchResult result = searcher.search(new DefaultSearchScoreProvider(exact(query)), BEAM, Bits.ALL);
            assertThat(view.isStopped()).isTrue();
            assertThat(view.expanded()).isEqualTo(3);
            assertThat(result.getNodes()).isNotEmpty();
            view.start(Integer.MAX_VALUE, never());
            result = searcher.search(new DefaultSearchScoreProvider(exact(query)), BEAM, Bits.ALL);
            assertThat(view.isStopped()).isFalse();
            assertThat(result.getNodes()).hasSize(BEAM);
        }
    }

    @Test
    public void testLiveSetIsThatOfTheSearch() throws IOException
    {
        VectorFloat<?> query = QUERIES[0];
        LiveVersion none = LiveVersion.empty(VECTORS);
        long[] all = new long[VECTORS];
        for (int i = 0; i < VECTORS; i++)
            all[i] = LiveVersion.position(0, i);
        LiveVersion live = none.with(new long[0], all);
        try (GraphFile.Searcher searcher = file.new Searcher(BEAM))
        {
            List<Integer> found = search(searcher, query, live);
            assertThat(found).hasSize(BEAM);
            long[] dead = new long[K];
            for (int i = 0; i < K; i++)
                dead[i] = LiveVersion.position(0, found.get(i));
            LiveVersion next = live.with(dead, new long[0]);
            assertThat(search(searcher, query, next)).hasSize(BEAM).doesNotContainAnyElementsOf(found.subList(0, K));
            assertThat(search(searcher, query, live)).isEqualTo(found);
            // walks the whole graph
            assertThat(search(searcher, query, none)).isEmpty();
        }
    }

    private static List<Integer> search(GraphFile.Searcher searcher, VectorFloat<?> query, LiveVersion live)
    {
        return nodes(searcher.search(query, pqCodes.scoreFunction(query), BEAM, live.bits(0), Integer.MAX_VALUE, never()));
    }

    private static List<Integer> nodes(SearchResult result)
    {
        List<Integer> nodes = new ArrayList<>();
        for (SearchResult.NodeScore node : result.getNodes())
            nodes.add(node.node);
        return nodes;
    }

    private static ScoreFunction.ExactScoreFunction exact(VectorFloat<?> query)
    {
        return node -> COSINE.compare(query, vectors[node]);
    }

    private static void assertBestFirst(SearchResult result)
    {
        for (int i = 1; i < result.getNodes().length; i++)
            assertThat(result.getNodes()[i].score).isLessThanOrEqualTo(result.getNodes()[i - 1].score);
    }

    private static RecordReader reader(GraphFile file, RecordLayout layout, int kept)
    {
        return new RecordReader(file.file, layout, new StoredVectors(file.graph.getDimension()).bytes(), file.graph.getDegree(0), kept, OrdinalSet.EMPTY, new AtomicLong());
    }
}
