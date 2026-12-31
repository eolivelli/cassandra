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
import java.util.Arrays;
import java.util.concurrent.ForkJoinPool;

import org.junit.Test;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What jvector does with many copies of one vector: a walk that reaches them goes through all of them, because it only
 * stops at a node that is worse than the last result, never at one as good.
 */
public class IdenticalVectorsTest
{
    private static final int VECTORS = 3000;
    /** The first ones. */
    private static final int COPIES = 1000;
    private static final int DIMENSION = 64;
    private static final int BEAM = 32;
    private static final long NEVER = Long.MAX_VALUE / 2;

    @Test
    public void testWalkGoesThroughAllTheCopies() throws IOException
    {
        VectorFloat<?>[] vectors = VectorData.clustered(VECTORS, DIMENSION, 7);
        Arrays.fill(vectors, 0, COPIES, vectors[0]);
        VectorFloat<?> query = vectors[0];
        ForkJoinPool pool = new ForkJoinPool(2);
        try
        {
            BuildScoreProvider build = BuildScoreProvider.randomAccessScoreProvider(VectorData.values(vectors), COSINE);
            ImmutableGraphIndex graph = VectorData.build(build, vectors, pool);
            BoundedView view = new BoundedView(graph.getView());
            try (GraphFile.ViewSearcher searcher = new GraphFile.ViewSearcher(view))
            {
                ScoreFunction.ExactScoreFunction exact = node -> COSINE.compare(query, vectors[node]);
                DefaultSearchScoreProvider scores = new DefaultSearchScoreProvider(exact);

                view.start(Integer.MAX_VALUE, System.nanoTime() + NEVER);
                SearchResult all = searcher.search(scores, BEAM, Bits.ALL);
                assertThat(all.getNodes()).hasSize(BEAM).allMatch(node -> node.node < COPIES);
                assertThat(view.expanded()).isGreaterThan(COPIES * 3 / 4);

                // the copies are only on the way to the results
                view.start(Integer.MAX_VALUE, System.nanoTime() + NEVER);
                SearchResult others = searcher.search(scores, BEAM, node -> node >= COPIES);
                assertThat(others.getNodes()).hasSize(BEAM).allMatch(node -> node.node >= COPIES);
                assertThat(view.expanded()).isGreaterThan(COPIES * 3 / 4);

                view.start(4 * BEAM, System.nanoTime() + NEVER);
                searcher.search(scores, BEAM, node -> node >= COPIES);
                assertThat(view.isStopped()).isTrue();
            }
        }
        finally
        {
            pool.shutdown();
        }
    }
}
