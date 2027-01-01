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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ForkJoinPool;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A walk goes through every node that it may not return and that is nearer than its results. When such nodes are together
 * near the query, copies of one vector or not, a limit made for nodes spread evenly stops it before it is out of them.
 */
public class IdenticalVectorsTest
{
    private static final int VECTORS = 3000;
    private static final int GROUP = 1000;
    private static final int DIMENSION = 64;
    private static final int BEAM = 32;
    private static final int K = 10;
    /** Four times what is expected when the nodes that are not accepted are spread evenly. */
    private static final int LIMIT = 4 * BEAM * VECTORS / (VECTORS - GROUP);
    private static final long NEVER = Long.MAX_VALUE / 2;

    /** One thread: the graph is the same in each run. */
    private static ForkJoinPool pool;

    @BeforeClass
    public static void createPool()
    {
        pool = new ForkJoinPool(1);
    }

    @AfterClass
    public static void closePool()
    {
        pool.shutdown();
    }

    @Test
    public void testLimitLosesTheNeighboursOfCopies() throws IOException
    {
        try (Search search = new Search(1000, GROUP, 0))
        {
            // also when the copies are results: the walk stops at a node that is worse, not at one as good
            assertThat(search.recall(Bits.ALL, Integer.MAX_VALUE)).isEqualTo(1);
            assertThat(search.meanExpanded).isGreaterThan(GROUP * 3 / 4);

            assertLimitLosesNeighbours(search);

            // a few of the copies are enough: they have the same neighbours
            search.view.limitCopies(search::copyHash, 8);
            assertThat(search.recall(search.others, Integer.MAX_VALUE)).isGreaterThan(0.9);
            assertThat(search.meanExpanded).isLessThan(2 * BEAM);
        }
    }

    @Test
    public void testLimitLosesTheNeighboursOfVectorsNearOneAnother() throws IOException
    {
        try (Search search = new Search(1000, GROUP, 0.04f))
        {
            assertLimitLosesNeighbours(search);
        }
    }

    /** The first vectors of a graph only have one another as neighbours: the walk does not come out of a few of them. */
    @Test
    public void testFewCopiesLeadNowhereWhenTheyWereTheFirst() throws IOException
    {
        try (Search search = new Search(0, GROUP, 0))
        {
            search.view.limitCopies(search::copyHash, 8);
            assertThat(search.recall(search.others, Integer.MAX_VALUE)).isZero();
            assertThat(search.meanExpanded).isEqualTo(8);
        }
    }

    /**
     * The first vector that is inserted is the one where every walk begins. When it has many copies, walks do not come out
     * of them, and no query finds its neighbours, whatever it accepts.
     */
    @Test
    public void testCopiesOfTheEntryNodeSpoilTheGraph() throws IOException
    {
        VectorFloat<?>[] anywhere = VectorData.clustered(100, DIMENSION, 8);
        List<Integer> order = IntStream.range(0, VECTORS).boxed().collect(Collectors.toList());
        Collections.shuffle(order, new Random(5));
        List<Integer> copyFirst = new ArrayList<>(order);
        Collections.swap(copyFirst, 0, copyFirst.indexOf(0));
        List<Integer> otherFirst = new ArrayList<>(order);
        Collections.swap(otherFirst, 0, otherFirst.indexOf(2000));
        try (Search inOrder = new Search(0, 100, 0);
             Search copy = new Search(0, 100, 0, array(copyFirst));
             Search other = new Search(0, 100, 0, array(otherFirst)))
        {
            assertThat(inOrder.recall(anywhere, Bits.ALL, Integer.MAX_VALUE)).isLessThan(0.7);
            assertThat(copy.recall(anywhere, Bits.ALL, Integer.MAX_VALUE)).isLessThan(0.7);
            assertThat(other.recall(anywhere, Bits.ALL, Integer.MAX_VALUE)).isGreaterThan(0.9);
        }
    }

    /** One node for the copies, which is accepted when one of them is: where they were loaded does not matter any more. */
    @Test
    public void testOneNodeForCopiesThatWereTheFirst() throws IOException
    {
        VectorFloat<?>[] anywhere = VectorData.clustered(100, DIMENSION, 8);
        int[] distinct = IntStream.range(0, VECTORS).filter(i -> i == 0 || i >= GROUP).toArray();
        try (Search search = new Search(0, GROUP, 0, distinct))
        {
            Bits withCopy = node -> node == 0 || search.others.get(node);
            assertThat(search.recall(anywhere, withCopy, Integer.MAX_VALUE)).isGreaterThan(0.9);
            assertThat(search.recall(withCopy, Integer.MAX_VALUE)).isGreaterThan(0.9);
            assertThat(search.recall(search.others, Integer.MAX_VALUE)).isGreaterThan(0.9);
            assertThat(search.meanExpanded).isLessThan(2 * BEAM);
        }
    }

    private static int[] array(List<Integer> order)
    {
        return order.stream().mapToInt(i -> i).toArray();
    }

    private static void assertLimitLosesNeighbours(Search search)
    {
        assertThat(search.recall(search.others, Integer.MAX_VALUE)).isGreaterThan(0.9);
        assertThat(search.meanExpanded).isGreaterThan(GROUP * 3 / 4);
        assertThat(search.recall(search.others, LIMIT)).isLessThan(0.7);
        assertThat(search.meanExpanded).isEqualTo(LIMIT);
    }

    /** Searches by exact scores, near a vector that has many others at its place or around it. */
    private static final class Search implements AutoCloseable
    {
        final BoundedView view;
        /** The vectors that are not of the group. */
        final Bits others;
        int meanExpanded;
        private final int first;
        private final VectorFloat<?>[] vectors = VectorData.clustered(VECTORS, DIMENSION, 7);
        private final VectorFloat<?>[] queries = VectorData.clustered(20, DIMENSION, 8);
        private final GraphFile.ViewSearcher searcher;

        /**
         * @param first the first ordinal of the group
         * @param size of the group
         * @param noise how far from one another its vectors are, 0 for copies
         */
        Search(int first, int size, float noise) throws IOException
        {
            this(first, size, noise, IntStream.range(0, VECTORS).toArray());
        }

        /**
         * @param order the ordinals to insert, in this order
         */
        Search(int first, int size, float noise, int[] order) throws IOException
        {
            this.first = first;
            others = node -> node < first || node >= first + size;
            VectorFloat<?> centre = vectors[first];
            Random random = new Random(3);
            for (int i = first + 1; i < first + size; i++)
            {
                float[] values = new float[DIMENSION];
                for (int d = 0; d < DIMENSION; d++)
                    values[d] = centre.get(d) + (float) random.nextGaussian() * noise;
                vectors[i] = noise == 0 ? centre : VectorData.unit(values);
            }
            for (int q = 0; q < queries.length; q++)
            {
                float[] values = new float[DIMENSION];
                for (int d = 0; d < DIMENSION; d++)
                    values[d] = 0.8f * centre.get(d) + 0.2f * queries[q].get(d);
                queries[q] = VectorData.unit(values);
            }
            BuildScoreProvider build = BuildScoreProvider.randomAccessScoreProvider(VectorData.values(vectors), COSINE);
            view = new BoundedView(VectorData.build(build, VectorData.values(vectors), pool, order, false, false).getView());
            searcher = new GraphFile.ViewSearcher(view);
        }

        /** Stands for a hash of the codes. */
        long copyHash(int node)
        {
            return others.get(node) ? node : first;
        }

        /** @return the recall of the ten nearest */
        double recall(Bits accepted, int maxExpanded)
        {
            return recall(queries, accepted, maxExpanded);
        }

        double recall(VectorFloat<?>[] queries, Bits accepted, int maxExpanded)
        {
            float[] kth = VectorData.kthSimilarities(vectors, queries, K, accepted, pool);
            long found = 0;
            long expanded = 0;
            for (int q = 0; q < queries.length; q++)
            {
                VectorFloat<?> query = queries[q];
                float worst = kth[q];
                ScoreFunction.ExactScoreFunction exact = node -> COSINE.compare(query, vectors[node]);
                view.start(maxExpanded, System.nanoTime() + NEVER);
                SearchResult result = searcher.search(new DefaultSearchScoreProvider(exact), BEAM, accepted);
                assertThat(result.getNodes()).allMatch(node -> accepted.get(node.node));
                found += Math.min(K, Arrays.stream(result.getNodes()).filter(node -> node.score >= worst).count());
                expanded += view.expanded();
            }
            meanExpanded = (int) (expanded / queries.length);
            return found / (double) (K * queries.length);
        }

        @Override
        public void close() throws IOException
        {
            searcher.close();
        }
    }
}
