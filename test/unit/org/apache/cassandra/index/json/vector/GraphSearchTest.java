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
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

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
        MappedCodes.write(pqVectors, pqFile);
        pqCodes = MappedCodes.cosine(pq, pqFile);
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
                MappedCodes.write(ashVectors, ashFile);
                assertSameScores(ashVectors, MappedCodes.cosine(ash, ashFile), 1e-5f);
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
        assertThatThrownBy(() -> new FullVectors(file.channel, file.vectorsOffset, file.vectorsLength - 1, DIMENSION))
        .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> new FullVectors(file.channel, file.channel.size(), file.vectorsLength, DIMENSION))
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
                long before = searcher.records.reads();
                SearchResult result = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE,
                                                      never());
                assertThat(result.getNodes()).hasSize(BEAM);
                assertThat(searcher.view.isStopped()).isFalse();
                assertThat(result.getExpandedCount()).isEqualTo(searcher.view.expanded());
                // an old record that made room is read again
                assertThat(searcher.records.reads() - before)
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
                long before = searcher.records.reads();
                SearchResult result = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, limit, never());
                assertThat(searcher.view.isStopped()).isTrue();
                assertThat(searcher.view.expanded()).isEqualTo(limit);
                assertBestFirst(result);
                assertThat(result.getNodes()).hasSizeBetween(1, BEAM);
                for (SearchResult.NodeScore node : result.getNodes())
                    assertThat(node.score).isEqualTo(exact.similarityTo(node.node), offset(0.01f));
                // the nodes that were scored and not expanded have no record yet: a stop costs up to a beam of reads
                assertThat(searcher.records.reads() - before).isLessThanOrEqualTo(limit + BEAM);
            }
            // no trace of the stop in the next search
            SearchResult result = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE, never());
            assertThat(searcher.view.isStopped()).isFalse();
            assertThat(result.getNodes()).hasSize(BEAM);
        }
    }

    @Test
    public void testDeadlineStopsTheWalk() throws IOException
    {
        VectorFloat<?> query = QUERIES[0];
        try (GraphFile.Searcher searcher = file.new Searcher(BEAM))
        {
            SearchResult late = searcher.search(query, pqCodes.scoreFunction(query), BEAM, Bits.ALL, Integer.MAX_VALUE,
                                                System.nanoTime());
            assertThat(searcher.view.isStopped()).isTrue();
            assertThat(searcher.view.expanded()).isZero();
            assertThat(late.getNodes()).hasSize(1);

            // passes while the walk runs
            ScoreFunction.ApproximateScoreFunction codes = pqCodes.scoreFunction(query);
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200);
            int[] scored = new int[1];
            SearchResult result = searcher.search(query, (ScoreFunction.ApproximateScoreFunction) node -> {
                if (scored[0]++ == 100)
                {
                    while (System.nanoTime() - deadline < 0)
                        Thread.onSpinWait();
                }
                return codes.similarityTo(node);
            }, BEAM, Bits.ALL, Integer.MAX_VALUE, deadline);
            assertThat(searcher.view.isStopped()).isTrue();
            // no expansion starts after the deadline
            assertThat(scored[0]).isBetween(101, 100 + VectorData.DEGREE);
            assertThat(result.getNodes()).isNotEmpty();
            assertBestFirst(result);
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
        List<Integer> nodes = new ArrayList<>();
        for (SearchResult.NodeScore node : searcher.search(query, pqCodes.scoreFunction(query), BEAM, live.bits(0),
                                                           Integer.MAX_VALUE, never()).getNodes())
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
}
