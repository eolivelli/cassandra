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
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.IntUnaryOperator;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.NodeQueue;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.util.BoundedLongHeap;
import io.github.jbellis.jvector.util.FixedBitSet;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.apache.cassandra.index.json.vector.VectorMeasurements.K;
import static org.apache.cassandra.index.json.vector.VectorMeasurements.print;

/**
 * Compares the rules for a walk that goes through many nodes that it may not return: recall and cost, with the records in
 * the page cache and with each read from the disk. The codes are in memory.
 */
final class VisitLimitMeasurements
{
    private static final int BEAM = 64;
    private static final int SAMPLES = 3;
    /** The most nodes that a walk expands, whatever the rule. */
    private static final int MAX_VISITS = 20_000;
    /** A node expanded costs as much as this number of codes scanned. */
    private static final int SCAN_COST_RATIO = 80;
    private static final int MAX_COPIES = 8;
    private static final int DISK_QUERIES = 20;
    private static final long NEVER = Long.MAX_VALUE / 2;

    private enum Group
    {
        COPIES("1,000 copies"),
        /** As when a bulk load begins with them. */
        FIRST_COPIES("1,000 copies, the first vectors of the segment"),
        CONSECUTIVE_COPIES("1,000 copies, one after the other in its middle"),
        NEAR("1,000 near one another"),
        FIRST_NEAR("1,000 near one another, the first vectors of the segment");

        final String description;

        Group(String description)
        {
            this.description = description;
        }
    }

    private enum Rule
    {
        /** Four times what is expected when the nodes that are not accepted are spread evenly. */
        EXPECTED("4 x expected", false),
        /** The same; when it leaves less than a beam of results, the accepted vectors are scanned. */
        EXPECTED_OR_SCAN("4 x expected, scan if beam not full", false),
        MAXIMUM("20,000", false),
        /** Stops when it has cost as much as the scan of the accepted vectors, which then always follows. */
        SCAN("cost of a scan, then always scan", false),
        MAXIMUM_FEW_COPIES("20,000, 8 of each code", true),
        SCAN_FEW_COPIES("cost of a scan, 8 of each code", true),
        EXPECTED_FEW_COPIES("4 x expected, 8 of each code", true);

        final String description;
        final boolean fewCopies;

        Rule(String description, boolean fewCopies)
        {
            this.description = description;
            this.fewCopies = fewCopies;
        }

        int limit(int accepted, int size)
        {
            int expected = (int) (4L * BEAM * size / accepted);
            switch (this)
            {
                case MAXIMUM:
                case MAXIMUM_FEW_COPIES:
                    return MAX_VISITS;
                case SCAN:
                case SCAN_FEW_COPIES:
                    return Math.min(MAX_VISITS, Math.max(expected, accepted / SCAN_COST_RATIO));
                default:
                    return Math.min(MAX_VISITS, expected);
            }
        }

        boolean scans(boolean isStopped, int results)
        {
            switch (this)
            {
                case SCAN:
                case SCAN_FEW_COPIES:
                    return isStopped;
                case EXPECTED_OR_SCAN:
                    return isStopped && results < BEAM;
                default:
                    return false;
            }
        }
    }

    /** The sum of the samples of a case with a rule. */
    private static final class Total
    {
        double recall;
        double worstRecall = 1;
        double expanded;
        double stopped;
        double scanned;
        double micros;
        double diskMicros;

        void add(double recall, double expanded, double stopped, double scanned, double micros, double diskMicros)
        {
            this.recall += recall / SAMPLES;
            worstRecall = Math.min(worstRecall, recall);
            this.expanded += expanded / SAMPLES;
            this.stopped += stopped / SAMPLES;
            this.scanned += scanned / SAMPLES;
            this.micros += micros / SAMPLES;
            this.diskMicros += diskMicros / SAMPLES;
        }
    }

    private final VectorMeasurements data;
    private final Map<String, Map<Rule, Total>> cases = new LinkedHashMap<>();

    VisitLimitMeasurements(VectorMeasurements data)
    {
        this.data = data;
    }

    void run() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        try (Graph graph = new Graph(untouched))
        {
            for (int sample = 0; sample < SAMPLES; sample++)
            {
                VectorFloat<?>[] part = Arrays.copyOfRange(queries, sample * 333, (sample + 1) * 333);
                measure("ordinary queries, all accepted", graph, part, all(true));
                measure("ordinary queries, a random 10% accepted", graph, part, VectorMeasurements.random(data.count, 10));
                VectorFloat<?> centre = untouched[sample];
                VectorFloat<?>[] near = data.near(centre, some);
                int[] nearest = byDistance(untouched, centre);
                FixedBitSet accepted = all(true);
                for (int i = 0; i < 1000; i++)
                    accepted.clear(nearest[i]);
                measure("the nearest 1,000 rejected, no copies", graph, near, accepted);
                accepted = all(false);
                Random random = new Random(sample);
                for (int i = data.count / 5; i < data.count; i++)
                {
                    if (random.nextInt(8) == 0)
                        accepted.set(nearest[i]);
                }
                measure("90% rejected, the nearest 20% among them", graph, near, accepted);
            }
        }
        for (int sample = 0; sample < SAMPLES; sample++)
        {
            for (Group kind : new Group[]{ Group.COPIES, Group.FIRST_COPIES, Group.NEAR })
            {
                VectorFloat<?>[] vectors = untouched.clone();
                VectorFloat<?> centre = vectors[sample];
                FixedBitSet group = group(vectors, sample, kind);
                FixedBitSet accepted = all(true);
                for (int i = 0; i < data.count; i++)
                {
                    if (group.get(i))
                        accepted.clear(i);
                }
                VectorFloat<?>[] near = data.near(centre, some);
                try (Graph graph = new Graph(vectors))
                {
                    measure(kind.description + ", rejected", graph, near, accepted);
                }
                if (kind != Group.COPIES)
                    continue;
                // as if a node had the ids of all the copies
                List<VectorFloat<?>> distinct = new ArrayList<>();
                distinct.add(centre);
                for (int i = 0; i < data.count; i++)
                {
                    if (!group.get(i))
                        distinct.add(vectors[i]);
                }
                try (Graph graph = new Graph(distinct.toArray(new VectorFloat<?>[0])))
                {
                    FixedBitSet others = new FixedBitSet(distinct.size());
                    others.set(1, distinct.size());
                    measure("1,000 copies with one node, rejected", graph, near, others);
                }
            }
        }
        report();
    }

    /**
     * Whether it matters when the copies are inserted, and whether an order of insertion that is not that of the ordinals
     * helps. Searches without a limit.
     */
    void placements() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        int[] shuffled = new Random(3).ints(0, data.count).distinct().limit(data.count).toArray();
        for (Group kind : new Group[]{ Group.COPIES, Group.FIRST_COPIES, Group.CONSECUTIVE_COPIES })
        {
            for (int way = 0; way < (kind == Group.COPIES ? 1 : 2); way++)
            {
                IntUnaryOperator order = way == 1 ? i -> shuffled[i] : IntUnaryOperator.identity();
                print(" %s, inserted %s", kind.description, way == 0 ? "in order" : "in any order");
                for (int sample = 0; sample < SAMPLES; sample++)
                {
                    VectorFloat<?>[] vectors = untouched.clone();
                    VectorFloat<?>[] near = data.near(vectors[sample], some);
                    FixedBitSet group = group(vectors, sample, kind);
                    try (Graph graph = new Graph(vectors, order, group))
                    {
                        FixedBitSet accepted = all(true);
                        for (int i = 0; i < data.count; i++)
                        {
                            if (group.get(i))
                                accepted.clear(i);
                        }
                        recalls(graph, "ordinary queries, all accepted", queries, all(true));
                        recalls(graph, "near the copies, all accepted", near, all(true));
                        recalls(graph, "near the copies, copies rejected", near, accepted);
                    }
                }
            }
        }
    }

    /** How many vectors at the beginning of a segment are enough to spoil its graph. */
    void firstVectors() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] untouched = data.base(data.count);
        for (Group kind : new Group[]{ Group.FIRST_COPIES, Group.FIRST_NEAR })
        {
            for (int size : new int[]{ 10, 33, 100, 300, 1000 })
            {
                if (kind == Group.FIRST_NEAR && size < 300)
                    continue;
                print(" the first %d vectors are %s", size, kind == Group.FIRST_COPIES ? "copies" : "near one another");
                VectorFloat<?>[] vectors = untouched.clone();
                FixedBitSet group = group(vectors, 0, kind, size);
                try (Graph graph = new Graph(vectors, IntUnaryOperator.identity(), group))
                {
                    recalls(graph, "ordinary queries, all accepted", queries, all(true));
                }
            }
        }
    }

    /** Whether it is enough that the first vector inserted, where every walk begins, is not a copy. */
    void entryNodes() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        int other = data.count / 2;
        for (int size : new int[]{ 100, 1000 })
        {
            for (int sample = 0; sample < SAMPLES; sample++)
            {
                print(" the first %d vectors are copies, another one is inserted before them", size);
                VectorFloat<?>[] vectors = untouched.clone();
                VectorFloat<?>[] near = data.near(vectors[sample], some);
                FixedBitSet group = group(vectors, sample, Group.FIRST_COPIES, size);
                FixedBitSet accepted = all(true);
                for (int i = 0; i < size; i++)
                    accepted.clear(i);
                try (Graph graph = new Graph(vectors, i -> i == 0 ? other : i == other ? 0 : i, group))
                {
                    recalls(graph, "ordinary queries, all accepted", queries, all(true));
                    recalls(graph, "near the copies, copies rejected", near, accepted);
                }
            }
        }
    }

    private void recalls(Graph graph, String name, VectorFloat<?>[] queries, FixedBitSet accepted) throws IOException
    {
        float[] kth = VectorData.kthSimilarities(graph.vectors, queries, K, accepted, data.pool);
        for (Rule rule : new Rule[]{ Rule.MAXIMUM, Rule.MAXIMUM_FEW_COPIES })
        {
            try (Searches searches = new Searches(graph, graph.file, rule))
            {
                int found = 0;
                long expanded = 0;
                for (int q = 0; q < queries.length; q++)
                {
                    found += searches.search(queries[q], kth[q], accepted, data.count);
                    expanded += searches.expanded;
                }
                print("    %-34s %-24s recall@10 %.3f, %d expanded", name, rule.description, found / (double) (K * queries.length),
                      expanded / queries.length);
            }
        }
    }

    private void report()
    {
        for (Map.Entry<String, Map<Rule, Total>> each : cases.entrySet())
        {
            print(" %s", each.getKey());
            for (Map.Entry<Rule, Total> rule : each.getValue().entrySet())
            {
                Total total = rule.getValue();
                print("  %-36s recall@10 %.3f (worst %.3f), %6.0f expanded, %3.0f%% stopped, %3.0f%% scanned, %7.0f us,"
                      + " %8.0f us with reads from the disk", rule.getKey().description, total.recall, total.worstRecall,
                      total.expanded, total.stopped * 100, total.scanned * 100, total.micros, total.diskMicros);
            }
        }
    }

    private FixedBitSet all(boolean value)
    {
        FixedBitSet bits = new FixedBitSet(data.count);
        if (value)
            bits.set(0, data.count);
        return bits;
    }

    private static int[] byDistance(VectorFloat<?>[] vectors, VectorFloat<?> centre)
    {
        float[] similarities = new float[vectors.length];
        Integer[] order = new Integer[vectors.length];
        for (int i = 0; i < vectors.length; i++)
        {
            order[i] = i;
            similarities[i] = COSINE.compare(centre, vectors[i]);
        }
        Arrays.sort(order, (a, b) -> Float.compare(similarities[b], similarities[a]));
        return Arrays.stream(order).mapToInt(i -> i).toArray();
    }

    /**
     * Replaces 1,000 vectors by copies of one, or by vectors near it, as those of texts of which a few words differ.
     */
    private FixedBitSet group(VectorFloat<?>[] vectors, int centre, Group kind)
    {
        return group(vectors, centre, kind, 1000);
    }

    private FixedBitSet group(VectorFloat<?>[] vectors, int centre, Group kind, int count)
    {
        boolean copies = kind != Group.NEAR && kind != Group.FIRST_NEAR;
        Random random = new Random(41 + centre);
        FixedBitSet group = new FixedBitSet(data.count);
        VectorFloat<?> same = vectors[centre];
        int first = kind == Group.CONSECUTIVE_COPIES ? data.count / 2 : 0;
        boolean isSpread = kind == Group.COPIES || kind == Group.NEAR;
        if (!isSpread)
            centre = first;
        group.set(centre);
        vectors[centre] = same;
        double similarity = 0;
        for (int size = 1; size < count; )
        {
            int i = isSpread ? SAMPLES + random.nextInt(data.count - SAMPLES) : first + size;
            if (group.getAndSet(i))
                continue;
            size++;
            if (copies)
            {
                vectors[i] = same;
                continue;
            }
            VectorFloat<?> other = vectors[random.nextInt(data.count)];
            float[] values = new float[data.dimension];
            for (int d = 0; d < data.dimension; d++)
                values[d] = 0.85f * same.get(d) + 0.15f * other.get(d);
            vectors[i] = VectorData.unit(values);
            similarity += 2 * COSINE.compare(same, vectors[i]) - 1;
        }
        if (!copies)
            print(" group %d: mean cosine to its centre %.3f", centre, similarity / (count - 1));
        return group;
    }

    private void measure(String name, Graph graph, VectorFloat<?>[] queries, FixedBitSet accepted) throws IOException
    {
        float[] kth = VectorData.kthSimilarities(graph.vectors, queries, K, accepted, data.pool);
        int matches = accepted.cardinality();
        for (Rule rule : Rule.values())
        {
            int found = 0;
            long expanded = 0;
            int stopped = 0;
            int scanned = 0;
            double[] micros = new double[4];
            try (Searches searches = new Searches(graph, graph.file, rule))
            {
                // the first one warms up
                for (int round = 0; round < micros.length; round++)
                {
                    found = stopped = scanned = 0;
                    expanded = 0;
                    long start = System.nanoTime();
                    for (int q = 0; q < queries.length; q++)
                    {
                        found += searches.search(queries[q], kth[q], accepted, matches);
                        expanded += searches.expanded;
                        stopped += searches.isStopped ? 1 : 0;
                        scanned += searches.isScanned ? 1 : 0;
                    }
                    micros[round] = (System.nanoTime() - start) / 1e3 / queries.length;
                }
            }
            double diskMicros;
            try (Searches searches = new Searches(graph, graph.uncached, rule))
            {
                long start = System.nanoTime();
                for (int q = 0; q < DISK_QUERIES; q++)
                    searches.search(queries[q], kth[q], accepted, matches);
                diskMicros = (System.nanoTime() - start) / 1e3 / DISK_QUERIES;
            }
            Arrays.sort(micros, 1, micros.length);
            double n = queries.length;
            cases.computeIfAbsent(name, key -> new LinkedHashMap<>())
                 .computeIfAbsent(rule, key -> new Total())
                 .add(found / (K * n), expanded / n, stopped / n, scanned / n, micros[2], diskMicros);
        }
    }

    /** A segment with its codes. */
    private final class Graph implements AutoCloseable
    {
        final VectorFloat<?>[] vectors;
        final MappedCodes codes;
        final GraphFile file;
        final GraphFile uncached;
        private final FileChannel codesFile;

        Graph(VectorFloat<?>[] vectors) throws Exception
        {
            this(vectors, IntUnaryOperator.identity(), new FixedBitSet(vectors.length));
        }

        /**
         * @param group the copies, of which the edges are counted
         */
        Graph(VectorFloat<?>[] vectors, IntUnaryOperator order, FixedBitSet group) throws Exception
        {
            this.vectors = vectors;
            ProductQuantization pq = data.trainPq(vectors, data.dimension / 4);
            PQVectors encoded = pq.encodeAll(VectorData.values(vectors), data.pool);
            codesFile = data.create("codes-limits");
            MappedCodes.write(encoded, codesFile);
            codes = MappedCodes.cosine(pq, codesFile);
            BuildScoreProvider scores = BuildScoreProvider.pqBuildScoreProvider(COSINE, encoded);
            ImmutableGraphIndex graph = VectorMeasurements.timed("graph", vectors.length, () ->
                VectorData.build(scores, VectorData.values(vectors), data.pool, order));
            VectorMeasurements.reachable(graph, group);
            Path path = data.directory.resolve("graph-limits");
            Files.deleteIfExists(path);
            GraphFile.write(path, graph, VectorData.values(vectors));
            try (FileChannel written = FileChannel.open(path, StandardOpenOption.WRITE))
            {
                // a read without the page cache would write the pages first
                written.force(true);
            }
            file = new GraphFile(path);
            uncached = new GraphFile(path, true);
        }

        @Override
        public void close() throws IOException
        {
            file.close();
            uncached.close();
            codesFile.close();
        }
    }

    /** The searches of a graph with one rule. */
    private static final class Searches implements AutoCloseable
    {
        private final Graph graph;
        private final Rule rule;
        private final GraphFile.Searcher searcher;
        private final FullVectors full;
        private final int[] batch = new int[VectorData.DEGREE];
        private final float[] scores = new float[VectorData.DEGREE];

        int expanded;
        boolean isStopped;
        boolean isScanned;

        Searches(Graph graph, GraphFile file, Rule rule) throws IOException
        {
            this.graph = graph;
            this.rule = rule;
            searcher = file.new Searcher(BEAM);
            full = graph.file.fullVectors();
            if (rule.fewCopies)
                searcher.view.limitCopies(graph.codes::hash, MAX_COPIES);
        }

        /** @return how many of the nearest are found */
        int search(VectorFloat<?> query, float kth, Bits accepted, int matches) throws IOException
        {
            ScoreFunction codes = graph.codes.scoreFunction(query);
            int size = graph.vectors.length;
            int limit = rule.limit(matches, size);
            SearchResult result = searcher.search(query, codes, BEAM, accepted, limit, System.nanoTime() + NEVER);
            expanded = searcher.view.expanded();
            isStopped = searcher.view.isStopped();
            isScanned = rule.scans(isStopped, result.getNodes().length);
            int found = 0;
            if (isScanned)
            {
                NodeQueue best = scan(codes, accepted, size);
                while (best.size() > 0)
                    found += isNear(query, best.pop(), kth);
            }
            else
            {
                for (SearchResult.NodeScore node : result.getNodes())
                    found += isNear(query, node.node, kth);
            }
            return Math.min(K, found);
        }

        private int isNear(VectorFloat<?> query, int node, float kth) throws IOException
        {
            return COSINE.compare(query, full.read(node)) >= kth ? 1 : 0;
        }

        private NodeQueue scan(ScoreFunction codes, Bits accepted, int size)
        {
            NodeQueue best = new NodeQueue(new BoundedLongHeap(BEAM), NodeQueue.Order.MIN_HEAP);
            int count = 0;
            for (int node = 0; node < size; node++)
            {
                if (accepted.get(node))
                    batch[count++] = node;
                if (count == batch.length || node == size - 1)
                {
                    codes.similarityTo(batch, count, scores);
                    for (int i = 0; i < count; i++)
                        best.push(batch[i], scores[i]);
                    count = 0;
                }
            }
            return best;
        }

        @Override
        public void close() throws IOException
        {
            searcher.close();
        }
    }
}
